#define _GNU_SOURCE
#include "cache.h"

#include "log.h"
#include "util.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define NBUCKETS 1024
#define PT_WINDOW 65536 /* окно «сквозной» передачи для записей, не помещающихся в кэш */

enum
{
    ST_PENDING = 0,
    ST_HEAD,
    ST_DONE,
    ST_FAILED
};

/*
 * Блокировки (порядок захвата: cache->mu -> entry->mu, обратный запрещён):
 *   cache->mu  — хэш-таблица, список живых записей, refcnt, учёт памяти, TTL.
 *   entry->mu  — состояние, заголовки и данные записи.
 */
struct entry
{
    char *key;
    uint64_t hash;
    struct entry *hnext;
    struct entry *lnext, *lprev; /* список всех живых записей */

    /* --- под cache->mu --- */
    int refcnt; /* карта + загрузчик + читатели */
    bool in_map;
    bool done; /* все данные в кэше, TTL тикает */
    uint64_t done_ms;
    uint64_t used_ms; /* для LRU */
    size_t accounted; /* байт, учтённых в cache->used */

    /* --- только поток-загрузчик --- */
    bool cacheable;

    /* --- под entry->mu --- */
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int state;
    bool has_head;
    int status;
    char *hdr;
    size_t hdr_len;
    char *ctype; /* MIME-метка ресурса */
    int err_code;
    char *err_msg;
    char *data;
    size_t len, cap;
    uint64_t base;     /* абсолютное смещение data[0] (!=0 только в passthrough) */
    bool passthrough;  /* ресурс не помещается в кэш: передача «насквозь» */
    bool abort;        /* passthrough: читателей не осталось */
    reader_t *readers; /* активные читатели и их позиции */
};

struct cache
{
    pthread_mutex_t mu;
    pthread_cond_t mgr_cv, space_cv;
    pthread_t mgr;
    bool mgr_started, stop;
    entry_t *buckets[NBUCKETS];
    entry_t *live;
    size_t used, capacity, max_size;
    uint64_t ttl_ms;
    size_t want; /* сколько байт ждут загрузчики */
    uint64_t fail_gen;
};

/*
 * hash_key — считает 64-битный хэш (FNV-1a) строки-ключа. Чтобы быстро находить запись URL в
 *   хэш-таблице кэша.
 */
static uint64_t hash_key(const char *s)
{
    uint64_t h = 1469598103934665603ULL;
    for (; *s; s++)
    {
        h ^= (unsigned char)*s;
        h *= 1099511628211ULL;
    }
    return h;
}

/* ============================ жизненный цикл ============================ */

/*
 * entry_free_locked — окончательно освобождает запись: убирает её из списка живых, возвращает
 *   её байты в учёт кэша, освобождает память. Вызывается с захваченным cache->mu. Запись можно
 *   удалять только когда на неё не осталось ссылок (refcnt == 0).
 */
static void entry_free_locked(cache_t *c, entry_t *e)
{
    if (e->lprev)
        e->lprev->lnext = e->lnext;
    else
        c->live = e->lnext;
    if (e->lnext)
        e->lnext->lprev = e->lprev;
    c->used -= e->accounted;
    pthread_cond_broadcast(&c->space_cv);

    pthread_mutex_destroy(&e->mu);
    pthread_cond_destroy(&e->cv);
    free(e->key);
    free(e->hdr);
    free(e->ctype);
    free(e->err_msg);
    free(e->data);
    free(e);
}

/*
 * unref_locked — уменьшает счётчик ссылок записи и освобождает её, если ссылок не осталось.
 *   Вызывается с захваченным cache->mu. Запись нельзя удалить, пока её читают клиенты или
 *   качает загрузчик (ссылки: карта + загрузчик + читатели).
 */
static void unref_locked(cache_t *c, entry_t *e)
{
    if (--e->refcnt == 0)
        entry_free_locked(c, e);
}

/*
 * unmap_locked — убирает запись из хэш-таблицы (новые клиенты её больше не найдут) и отдаёт
 *   ссылку карты; запись может быть освобождена. Так выполняются инвалидация по TTL, вытеснение
 *   и снятие сбойных/некэшируемых записей, не ломая тех, кто уже читает.
 */
static void unmap_locked(cache_t *c, entry_t *e)
{
    if (!e->in_map)
        return;
    entry_t **pp = &c->buckets[e->hash % NBUCKETS];
    while (*pp && *pp != e)
        pp = &(*pp)->hnext;
    if (*pp)
        *pp = e->hnext;
    e->in_map = false;
    unref_locked(c, e);
}

/*
 * entry_new — создаёт пустую запись: ключ, мьютекс и условную переменную. Первый клиент,
 *   запросивший URL, создаёт запись, в которую загрузчик будет складывать данные.
 */
static entry_t *entry_new(const char *key)
{
    entry_t *e = calloc(1, sizeof *e);
    if (!e)
        return NULL;
    e->key = strdup(key);
    if (!e->key)
    {
        free(e);
        return NULL;
    }
    if (pthread_mutex_init(&e->mu, NULL) != 0)
    {
        free(e->key);
        free(e);
        return NULL;
    }
    if (pthread_cond_init(&e->cv, NULL) != 0)
    {
        pthread_mutex_destroy(&e->mu);
        free(e->key);
        free(e);
        return NULL;
    }
    e->hash = hash_key(key);
    return e;
}

/* ============================ поток-менеджер ============================ */

/*
 * expire_locked — снимает с карты все завершённые записи, у которых истёк TTL. По заданию кэш
 *   инвалидируется: после TTL запрос по этому URL идёт на сервер заново.
 */
static void expire_locked(cache_t *c, uint64_t now)
{
    for (size_t b = 0; b < NBUCKETS; b++)
    {
        entry_t *e = c->buckets[b], *next;
        for (; e; e = next)
        {
            next = e->hnext;
            if (e->done && now - e->done_ms >= c->ttl_ms)
            {
                LOGD(-1, e->key, "cache: entry expired (TTL)");
                unmap_locked(c, e);
            }
        }
    }
}

/*
 * lru_victim_locked — выбирает кандидата на вытеснение: наименее недавно использованную
 *   завершённую запись, которую никто не читает (refcnt == 1, т.е. держит только карта). Это
 *   реализация LRU; читаемые в данный момент записи удалять нельзя.
 */
static entry_t *lru_victim_locked(cache_t *c)
{
    entry_t *best = NULL;
    for (size_t b = 0; b < NBUCKETS; b++)
        for (entry_t *e = c->buckets[b]; e; e = e->hnext)
            if (e->done && e->refcnt == 1 && (!best || e->used_ms < best->used_ms))
                best = e;
    return best;
}

/*
 * manager — тело потока-менеджера кэша: убирает записи с истёкшим TTL, увеличивает объём кэша
 *   до максимума и вытесняет LRU по запросу загрузчиков; между делами спит на условной
 *   переменной (до ближайшего TTL). Рост и «сборка мусора» должны идти в отдельном потоке и не
 *   мешать клиентам; без sleep и опроса.
 */
static void *manager(void *p)
{
    cache_t *c = p;

    pthread_mutex_lock(&c->mu);
    while (!c->stop)
    {
        expire_locked(c, now_ms());

        if (c->want > 0)
        {
            while (c->used + c->want > c->capacity)
            {
                if (c->capacity < c->max_size)
                { /* «аллокация нового сегмента» */
                    size_t ncap = c->capacity * 2;
                    if (ncap < c->used + c->want)
                        ncap = c->used + c->want;
                    if (ncap > c->max_size || ncap < c->capacity)
                        ncap = c->max_size;
                    c->capacity = ncap;
                    LOGD(-1, NULL, "cache: capacity grown to %zu bytes", ncap);
                    continue;
                }
                entry_t *v = lru_victim_locked(c); /* «GC»: вытесняем LRU */
                if (!v)
                {
                    c->fail_gen++;
                    break;
                }
                LOGD(-1, v->key, "cache: LRU eviction");
                unmap_locked(c, v);
            }
            c->want = 0;
            pthread_cond_broadcast(&c->space_cv);
            continue;
        }

        /* Спим до ближайшего истечения TTL или до новой работы. */
        bool have = false;
        uint64_t next = 0;
        for (size_t b = 0; b < NBUCKETS; b++)
            for (entry_t *e = c->buckets[b]; e; e = e->hnext)
                if (e->done && (!have || e->done_ms + c->ttl_ms < next))
                {
                    next = e->done_ms + c->ttl_ms;
                    have = true;
                }
        if (have)
        {
            struct timespec ts = {.tv_sec = (time_t)(next / 1000), .tv_nsec = (long)(next % 1000) * 1000000L};
            pthread_cond_timedwait(&c->mgr_cv, &c->mu, &ts);
        }
        else
        {
            pthread_cond_wait(&c->mgr_cv, &c->mu);
        }
    }
    pthread_mutex_unlock(&c->mu);
    return NULL;
}

/*
 * cache_create — создаёт кэш: мьютекс, условные переменные (с монотонными часами), начальный
 *   объём и лимиты. Точка входа модуля, вызывается один раз при старте.
 */
cache_t *cache_create(size_t initial_size, size_t max_size, uint64_t ttl_ms)
{
    cache_t *c = calloc(1, sizeof *c);
    if (!c)
        return NULL;
    pthread_condattr_t ca;
    if (pthread_mutex_init(&c->mu, NULL) != 0)
        goto e1;
    if (pthread_condattr_init(&ca) != 0)
        goto e2;
    if (pthread_condattr_setclock(&ca, CLOCK_MONOTONIC) != 0 || pthread_cond_init(&c->mgr_cv, &ca) != 0)
    {
        pthread_condattr_destroy(&ca);
        goto e2;
    }
    pthread_condattr_destroy(&ca);
    if (pthread_cond_init(&c->space_cv, NULL) != 0)
        goto e3;
    c->max_size = max_size;
    c->capacity = initial_size < max_size ? initial_size : max_size;
    c->ttl_ms = ttl_ms;
    return c;
e3:
    pthread_cond_destroy(&c->mgr_cv);
e2:
    pthread_mutex_destroy(&c->mu);
e1:
    free(c);
    return NULL;
}

/*
 * cache_start — запускает поток-менеджер кэша. Без него не работают TTL и вытеснение.
 */
int cache_start(cache_t *c)
{
    int rc = pthread_create(&c->mgr, NULL, manager, c);
    if (rc != 0)
    {
        LOGE(-1, NULL, "cache: cannot start manager thread: %s", strerror(rc));
        return -1;
    }
    c->mgr_started = true;
    return 0;
}

/*
 * cache_wake_all — будит всех, кто ждёт на условных переменных кэша и записей (читатели,
 *   загрузчики, менеджер). При остановке они должны заметить флаг остановки и выйти, а не спать
 *   вечно.
 */
void cache_wake_all(cache_t *c)
{
    pthread_mutex_lock(&c->mu);
    pthread_cond_broadcast(&c->space_cv);
    pthread_cond_broadcast(&c->mgr_cv);
    for (entry_t *e = c->live; e; e = e->lnext)
    {
        pthread_mutex_lock(&e->mu);
        pthread_cond_broadcast(&e->cv);
        pthread_mutex_unlock(&e->mu);
    }
    pthread_mutex_unlock(&c->mu);
}

/*
 * cache_stop — останавливает поток-менеджер и дожидается его завершения (join). Часть graceful
 *   shutdown: все потоки должны завершиться.
 */
void cache_stop(cache_t *c)
{
    pthread_mutex_lock(&c->mu);
    c->stop = true;
    pthread_cond_broadcast(&c->mgr_cv);
    pthread_cond_broadcast(&c->space_cv);
    pthread_mutex_unlock(&c->mu);
    if (c->mgr_started)
    {
        pthread_join(c->mgr, NULL);
        c->mgr_started = false;
    }
}

/*
 * cache_destroy — освобождает все записи и сам кэш. После завершения не должно оставаться
 *   утечек памяти (Valgrind).
 */
void cache_destroy(cache_t *c)
{
    if (!c)
        return;
    pthread_mutex_lock(&c->mu);
    for (size_t b = 0; b < NBUCKETS; b++)
    {
        entry_t *e = c->buckets[b], *next;
        for (; e; e = next)
        {
            next = e->hnext;
            unmap_locked(c, e);
        }
    }
    while (c->live)
    { /* записи, не попавшие в карту (не должно быть) */
        entry_t *e = c->live;
        c->live = e->lnext;
        if (c->live)
            c->live->lprev = NULL;
        e->lnext = e->lprev = NULL;
        e->refcnt = 1;
        e->accounted = 0;
        pthread_mutex_destroy(&e->mu);
        pthread_cond_destroy(&e->cv);
        free(e->key);
        free(e->hdr);
        free(e->ctype);
        free(e->err_msg);
        free(e->data);
        free(e);
    }
    pthread_mutex_unlock(&c->mu);
    pthread_cond_destroy(&c->space_cv);
    pthread_cond_destroy(&c->mgr_cv);
    pthread_mutex_destroy(&c->mu);
    free(c);
}

/* ============================ учёт памяти ============================ */

/*
 * cache_reserve — резервирует n байт в кэше под запись e; если места нет, будит менеджера и
 *   ждёт, пока он вырастит кэш или вытеснит LRU. Возвращает 0, если места хватило, и -1, если
 *   не удалось (запись перейдёт в «сквозной» режим) или идёт остановка. Рост и вытеснение
 *   делает менеджер, а не загрузчик; учёт занятой памяти остаётся точным.
 */
static int cache_reserve(cache_t *c, entry_t *e, size_t n)
{
    pthread_mutex_lock(&c->mu);
    uint64_t gen = c->fail_gen;
    for (;;)
    {
        if (c->stop || io_stopping())
        {
            pthread_mutex_unlock(&c->mu);
            return -1;
        }
        if (c->used + n <= c->capacity)
        {
            c->used += n;
            e->accounted += n;
            pthread_mutex_unlock(&c->mu);
            return 0;
        }
        if (c->want < n)
            c->want = n;
        pthread_cond_signal(&c->mgr_cv);
        pthread_cond_wait(&c->space_cv, &c->mu);
        if (c->fail_gen != gen)
        {
            pthread_mutex_unlock(&c->mu);
            return -1;
        }
    }
}

/* ============================ сторона читателя ============================ */

/*
 * cache_acquire — ищет запись по URL и присоединяет к ней читателя, либо создаёт новую (created
 *   = true — вызывающий обязан запустить загрузку). Запись с истёкшим TTL считается
 *   отсутствующей. Один запрос на сервер для всех клиентов, одновременно идущих по одному URL.
 */
entry_t *cache_acquire(cache_t *c, const char *key, reader_t *rd, bool *created)
{
    uint64_t h = hash_key(key);
    uint64_t now = now_ms();

    pthread_mutex_lock(&c->mu);
    entry_t *e = c->buckets[h % NBUCKETS];
    while (e && strcmp(e->key, key) != 0)
        e = e->hnext;

    if (e && e->done && now - e->done_ms >= c->ttl_ms)
    { /* запись инвалидирована */
        unmap_locked(c, e);
        e = NULL;
    }
    rd->pos = 0;
    rd->next = NULL;
    if (e)
    {
        /* В «сквозном» режиме начало ответа можно получить, только пока окно не сдвигалось. */
        pthread_mutex_lock(&e->mu);
        bool joinable = !(e->passthrough && e->base > 0);
        if (joinable)
        {
            rd->next = e->readers;
            e->readers = rd;
        }
        pthread_mutex_unlock(&e->mu);
        if (!joinable)
        {
            unmap_locked(c, e);
            e = NULL;
        }
    }
    if (e)
    {
        e->refcnt++;
        e->used_ms = now;
        *created = false;
        pthread_mutex_unlock(&c->mu);
        return e;
    }

    e = entry_new(key);
    if (!e)
    {
        pthread_mutex_unlock(&c->mu);
        return NULL;
    }
    e->refcnt = 3; /* карта + загрузчик + этот читатель */
    e->in_map = true;
    e->cacheable = true;
    e->readers = rd;
    e->used_ms = now;
    e->hnext = c->buckets[h % NBUCKETS];
    c->buckets[h % NBUCKETS] = e;
    e->lnext = c->live;
    if (c->live)
        c->live->lprev = e;
    c->live = e;
    *created = true;
    pthread_mutex_unlock(&c->mu);
    return e;
}

/*
 * cache_leave — отсоединяет читателя от записи и отдаёт его ссылку. В сквозном режиме будит
 *   загрузчика, а если читателей не осталось — отменяет загрузку. Клиент закончил или
 *   оборвался; загрузка при этом продолжается для остальных.
 */
void cache_leave(cache_t *c, entry_t *e, reader_t *rd)
{
    pthread_mutex_lock(&e->mu);
    for (reader_t **pp = &e->readers; *pp; pp = &(*pp)->next)
    {
        if (*pp == rd)
        {
            *pp = rd->next;
            break;
        }
    }
    if (e->passthrough)
    {
        if (!e->readers) /* смотреть больше некому — качать незачем */
            e->abort = true;
        pthread_cond_broadcast(&e->cv); /* загрузчик мог ждать именно этого читателя */
    }
    pthread_mutex_unlock(&e->mu);

    pthread_mutex_lock(&c->mu);
    unref_locked(c, e);
    pthread_mutex_unlock(&c->mu);
}

/*
 * entry_wait_head — блокируется, пока загрузчик не получит заголовки ответа (либо не случится
 *   ошибка или остановка). Клиенту нельзя отправлять заголовки раньше, чем получены статус и
 *   заголовки сервера.
 */
int entry_wait_head(entry_t *e, reader_t *rd)
{
    int rc = RD_STOP;
    pthread_mutex_lock(&e->mu);
    while (!io_stopping())
    {
        (void)rd;
        if (e->has_head)
        {
            rc = RD_OK;
            break;
        }
        if (e->state == ST_FAILED)
        {
            rc = RD_FAIL;
            break;
        }
        pthread_cond_wait(&e->cv, &e->mu);
    }
    pthread_mutex_unlock(&e->mu);
    return rc;
}

/*
 * entry_head — возвращает указатель на готовые заголовки ответа для клиента. После публикации
 *   заголовки не меняются, поэтому их можно отправлять без блокировки.
 */
void entry_head(entry_t *e, const char **hdr, size_t *len)
{
    pthread_mutex_lock(&e->mu);
    *hdr = e->hdr; /* после has_head не меняется */
    *len = e->hdr_len;
    pthread_mutex_unlock(&e->mu);
}

/*
 * entry_error — копирует код и текст ошибки, которой завершилась загрузка до получения
 *   заголовков. По ним клиентский поток формирует ответ 500/502/504.
 */
void entry_error(entry_t *e, int *code, char *msg, size_t cap)
{
    pthread_mutex_lock(&e->mu);
    *code = e->err_code ? e->err_code : 500;
    snprintf(msg, cap, "%s", e->err_msg ? e->err_msg : "Internal error");
    pthread_mutex_unlock(&e->mu);
}

/*
 * entry_read — отдаёт читателю следующую порцию тела; если данных пока нет — ждёт. Возвращает
 *   RD_OK (порция), RD_EOF (конец), RD_FAIL (обрыв загрузки) или RD_STOP (остановка). Клиент
 *   получает данные сразу по мере появления, не дожидаясь конца загрузки.
 */
int entry_read(entry_t *e, reader_t *rd, char *buf, size_t cap, size_t *n)
{
    int rc = RD_STOP;
    pthread_mutex_lock(&e->mu);
    while (!io_stopping())
    {
        uint64_t end = e->base + e->len;
        if (rd->pos < e->base)
        {
            rc = RD_FAIL;
            break;
        }
        if (rd->pos < end)
        {
            size_t avail = (size_t)(end - rd->pos);
            size_t k = avail < cap ? avail : cap;
            memcpy(buf, e->data + (rd->pos - e->base), k);
            rd->pos += k;
            if (e->passthrough)
                pthread_cond_broadcast(&e->cv); /* загрузчик может ждать освобождения окна */
            *n = k;
            rc = RD_OK;
            break;
        }
        if (e->state == ST_DONE)
        {
            rc = RD_EOF;
            break;
        }
        if (e->state == ST_FAILED)
        {
            rc = RD_FAIL;
            break;
        }
        pthread_cond_wait(&e->cv, &e->mu);
    }
    pthread_mutex_unlock(&e->mu);
    return rc;
}

/* ============================ сторона загрузчика ============================ */

/*
 * all_consumed — возвращает true, если все читатели дочитали данные окна до конца. В сквозном
 *   режиме окно можно сдвинуть, только когда его дочитали все.
 */
static bool all_consumed(const entry_t *e)
{
    for (const reader_t *r = e->readers; r; r = r->next)
        if (r->pos != e->base + e->len)
            return false;
    return true;
}

/*
 * switch_passthrough — переводит запись в «сквозной» режим: возвращает память кэшу и дальше
 *   передаёт данные через окно 64 КБ. Возвращает -1, если читателей нет и качать некому. Ресурс
 *   не помещается в кэш (или нет места), но должен дойти до всех клиентов целиком и с одним
 *   запросом на сервер.
 */
static int switch_passthrough(cache_t *c, entry_t *e)
{
    pthread_mutex_lock(&c->mu);
    c->used -= e->accounted;
    e->accounted = 0;
    pthread_cond_broadcast(&c->space_cv);
    pthread_mutex_unlock(&c->mu);

    pthread_mutex_lock(&e->mu);
    e->passthrough = true;
    int rc = 0;
    if (!e->readers)
    {
        e->abort = true;
        rc = -1;
    }
    pthread_cond_broadcast(&e->cv);
    pthread_mutex_unlock(&e->mu);
    LOGD(-1, e->key, "cache: resource does not fit into cache, switching to pass-through");
    return rc;
}

/*
 * entry_set_head — сохраняет заголовки ответа сервера в записи и будит читателей; решает судьбу
 *   записи: ответ не 200 снимается с карты, Content-Length больше максимума — сквозной режим.
 *   Публикует статус и заголовки, после чего клиенты могут начинать отвечать.
 */
int entry_set_head(cache_t *c, entry_t *e, int status, const char *hdr, size_t hdr_len, const char *ctype,
                   long content_length)
{
    char *h = malloc(hdr_len + 1);
    char *ct = ctype ? strdup(ctype) : NULL;
    if (!h || (ctype && !ct))
    {
        free(h);
        free(ct);
        return -2;
    }
    memcpy(h, hdr, hdr_len);
    h[hdr_len] = '\0';

    e->cacheable = (status == 200);
    if (!e->cacheable)
    { /* не 200 — не кэшируем, но текущим читателям отдаём */
        pthread_mutex_lock(&c->mu);
        unmap_locked(c, e);
        pthread_mutex_unlock(&c->mu);
    }
    int rc = 0;
    if (content_length >= 0 && (uint64_t)content_length > c->max_size)
        rc = switch_passthrough(c, e);

    pthread_mutex_lock(&e->mu);
    e->hdr = h;
    e->hdr_len = hdr_len;
    e->ctype = ct;
    e->status = status;
    e->has_head = true;
    e->state = ST_HEAD;
    pthread_cond_broadcast(&e->cv);
    pthread_mutex_unlock(&e->mu);
    return rc;
}

/*
 * entry_append — добавляет порцию тела в запись: резервирует место в кэше, при нехватке
 *   переходит в сквозной режим, будит читателей. Возвращает 0 (ок), -1 (прекратить загрузку)
 *   или -2 (нет памяти). Именно здесь данные «текут» от сервера к клиентам, пока файл ещё
 *   скачивается.
 */
int entry_append(cache_t *c, entry_t *e, const char *data, size_t n)
{
    /* passthrough пишет только этот поток, поэтому чтение без блокировки безопасно */
    if (!e->passthrough)
    {
        if (e->len + n > c->max_size || cache_reserve(c, e, n) != 0)
        {
            if (io_stopping())
                return -1;
            if (switch_passthrough(c, e) != 0)
                return -1;
        }
    }

    int rc = 0;
    pthread_mutex_lock(&e->mu);
    for (;;)
    {
        if (e->abort || io_stopping())
        {
            rc = -1;
            break;
        }
        if (e->passthrough && e->len + n > PT_WINDOW)
        {
            if (!all_consumed(e))
            { /* кто-то из читателей ещё не дочитал окно */
                pthread_cond_wait(&e->cv, &e->mu);
                continue;
            }
            e->base += e->len;
            e->len = 0;
            if (e->cap > PT_WINDOW)
            {
                free(e->data);
                e->data = NULL;
                e->cap = 0;
            }
        }
        break;
    }
    if (rc == 0)
    {
        if (e->len + n > e->cap)
        {
            size_t ncap = e->cap ? e->cap * 2 : 4096;
            if (ncap < e->len + n)
                ncap = e->len + n;
            char *nd = realloc(e->data, ncap);
            if (!nd)
            {
                rc = -2;
            }
            else
            {
                e->data = nd;
                e->cap = ncap;
            }
        }
        if (rc == 0)
        {
            memcpy(e->data + e->len, data, n);
            e->len += n;
            pthread_cond_broadcast(&e->cv);
        }
    }
    pthread_mutex_unlock(&e->mu);
    return rc;
}

/*
 * entry_done — завершает загрузку (успех или ошибка), будит читателей и отдаёт ссылку
 *   загрузчика. Успешная запись остаётся в кэше, и с этого момента идёт TTL; остальные
 *   снимаются с карты. Фиксирует момент, когда все данные попали в кэш, и убирает неудачные
 *   записи.
 */
void entry_done(cache_t *c, entry_t *e, bool ok, int code, const char *msg)
{
    if (!ok)
    { /* новые клиенты не должны попасть на сбойную запись */
        pthread_mutex_lock(&c->mu);
        unmap_locked(c, e);
        pthread_mutex_unlock(&c->mu);
    }

    char *m = (!ok && msg) ? strdup(msg) : NULL;
    pthread_mutex_lock(&e->mu);
    if (ok)
    {
        e->state = ST_DONE;
    }
    else
    {
        e->state = ST_FAILED;
        e->err_code = code;
        e->err_msg = m;
    }
    pthread_cond_broadcast(&e->cv);
    pthread_mutex_unlock(&e->mu);

    pthread_mutex_lock(&c->mu);
    if (ok && e->cacheable && e->in_map && !e->passthrough)
    {
        e->done = true; /* с этого момента тикает TTL */
        e->done_ms = now_ms();
        pthread_cond_signal(&c->mgr_cv); /* пересчитать ближайшее истечение */
    }
    else
    {
        unmap_locked(c, e);
    }
    unref_locked(c, e); /* ссылка загрузчика */
    pthread_mutex_unlock(&c->mu);
}
