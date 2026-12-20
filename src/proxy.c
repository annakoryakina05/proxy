#define _GNU_SOURCE
#include "cache.h"
#include "http.h"
#include "log.h"
#include "pool.h"
#include "upstream.h"
#include "util.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

typedef struct
{
    int port;
    size_t client_threads, server_threads, queue_size;
    size_t cache_initial, cache_max;
    uint64_t cache_ttl_ms;
    log_level_t level;
} config_t;

static config_t g_cfg;
static cache_t *g_cache;
static tp_t *g_client_pool, *g_dl_pool;
static int g_stop_wr = -1;

/* ============================== сигналы ============================== */

/*
 * on_signal — обработчик SIGINT/SIGTERM: пишет один байт в self-pipe (единственное безопасное
 *   действие в обработчике). По этому байту просыпаются все poll() во всех потоках, и
 *   начинается корректная остановка.
 */
static void on_signal(int sig)
{
    (void)sig;
    int saved = errno;
    ssize_t r = write(g_stop_wr, "x", 1); /* async-signal-safe */
    (void)r;
    errno = saved;
}

/* ============================== ошибки клиенту ============================== */

/*
 * send_err — логирует ошибку (ERROR для 5xx, WARN для 4xx, с fd и URL) и отправляет клиенту
 *   ответ-ошибку. Единое место, где любая ошибка попадает и в лог, и клиенту.
 */
static void send_err(int fd, const request_t *req, int code, const char *msg)
{
    const char *url = (req && req->url) ? req->url : NULL;
    if (code >= 500)
        LOGE(fd, url, "responding %d %s: %s", code, http_reason(code), msg);
    else
        LOGW(fd, url, "responding %d %s: %s", code, http_reason(code), msg);
    if (http_send_error(fd, code, msg) != 0 && !io_stopping())
        LOGW(fd, url, "cannot deliver error response to client");
}

/* ============================== серверные потоки (загрузчики) ============================== */

typedef struct
{
    entry_t *entry;
    request_t req;
} dl_task_t;

/*
 * dl_on_head — колбэк загрузчика: передаёт полученные от сервера заголовки в запись кэша.
 *   Связывает модуль работы с сервером с кэшем.
 */
static int dl_on_head(void *ctx, int status, const char *hdr, size_t hl, const char *ctype, long clen)
{
    dl_task_t *t = ctx;
    int rc = entry_set_head(g_cache, t->entry, status, hdr, hl, ctype, clen);
    return rc == 0 ? SINK_OK : (rc == -1 ? SINK_ABORT : SINK_NOMEM);
}

/*
 * dl_on_body — колбэк загрузчика: добавляет очередную порцию тела в запись кэша. Данные
 *   попадают в кэш, а значит и к клиентам, сразу по мере получения.
 */
static int dl_on_body(void *ctx, const char *d, size_t n)
{
    dl_task_t *t = ctx;
    int rc = entry_append(g_cache, t->entry, d, n);
    return rc == 0 ? SINK_OK : (rc == -1 ? SINK_ABORT : SINK_NOMEM);
}

/*
 * download_run — задача серверного потока: скачивает ресурс с сервера в запись кэша и завершает
 *   запись (успех или ошибка). Загрузка выполняется один раз на URL независимо от того, сколько
 *   клиентов её ждут.
 */
static void download_run(void *arg)
{
    dl_task_t *t = arg;
    static const sink_t sink = {dl_on_head, dl_on_body};
    char err[256];

    LOGL(-1, t->req.url, "downloading from %s:%d", t->req.host, t->req.port);
    int rc = upstream_fetch(&t->req, true, -1, &sink, t, err, sizeof err);
    if (rc == UP_OK)
    {
        entry_done(g_cache, t->entry, true, 0, NULL);
        LOGL(-1, t->req.url, "download complete");
    }
    else if (rc == UP_ABORT)
    {
        entry_done(g_cache, t->entry, false, 503, "Download was aborted");
        LOGL(-1, t->req.url, "download aborted");
    }
    else
    {
        entry_done(g_cache, t->entry, false, rc, err);
    }
    request_free(&t->req);
    free(t);
}

/*
 * download_drop — освобождает задачу загрузки, не успевшую начаться к моменту остановки, и
 *   помечает запись как сбойную. При graceful shutdown ничего не должно утекать, а ждущие
 *   клиенты не должны зависнуть.
 */
static void download_drop(void *arg)
{
    dl_task_t *t = arg;
    entry_done(g_cache, t->entry, false, 503, "Proxy is shutting down");
    request_free(&t->req);
    free(t);
}

/*
 * start_download — создаёт задачу загрузки для новой записи и ставит её в пул серверных
 *   потоков; при неудаче завершает запись ошибкой 500. Только создавший запись клиент запускает
 *   загрузку, остальные просто ждут данных.
 */
static void start_download(entry_t *e, const request_t *req)
{
    dl_task_t *t = calloc(1, sizeof *t);
    if (t && request_clone(&t->req, req) == 0)
    {
        t->entry = e;
        if (tp_submit(g_dl_pool, t) == 0)
            return;
        request_free(&t->req);
    }
    free(t);
    entry_done(g_cache, e, false, 500, "Cannot start download task");
}

/* ============================== клиентские сессии ============================== */

/*
 * serve_get — обрабатывает GET через кэш: находит или создаёт запись, ждёт заголовки,
 *   отправляет их клиенту и затем передаёт тело по мере появления. Основной путь прокси:
 *   кэширование, один запрос на URL и отдача данных без ожидания конца загрузки.
 */
static void serve_get(int fd, const request_t *req)
{
    for (int attempt = 0; attempt < 32; attempt++)
    {
        reader_t rd;
        bool created = false;
        entry_t *e = cache_acquire(g_cache, req->url, &rd, &created);
        if (!e)
        {
            send_err(fd, req, 500, "Out of memory");
            return;
        }
        if (created)
            start_download(e, req);
        else
            LOGL(fd, req->url, "joined existing cache entry");

        int rc = entry_wait_head(e, &rd);
        if (rc == RD_RETRY)
        {
            cache_leave(g_cache, e, &rd);
            continue;
        }
        if (rc == RD_STOP)
        {
            cache_leave(g_cache, e, &rd);
            return;
        }
        if (rc == RD_FAIL)
        {
            int code;
            char msg[256];
            entry_error(e, &code, msg, sizeof msg);
            cache_leave(g_cache, e, &rd);
            send_err(fd, req, code, msg);
            return;
        }

        const char *hdr;
        size_t hl;
        entry_head(e, &hdr, &hl);
        int io = io_send_all(fd, hdr, hl, IO_TIMEOUT_MS);
        if (io == 0)
        {
            char buf[32768];
            size_t n;
            for (;;)
            {
                rc = entry_read(e, &rd, buf, sizeof buf, &n);
                if (rc == RD_OK)
                {
                    io = io_send_all(fd, buf, n, IO_TIMEOUT_MS);
                    if (io != 0)
                        break;
                    continue;
                }
                if (rc == RD_EOF)
                    LOGL(fd, req->url, "served %llu bytes", (unsigned long long)rd.pos);
                else if (rc == RD_FAIL)
                    LOGW(fd, req->url, "response truncated (upstream failure), closing connection");
                break;
            }
        }
        if (io != 0 && io != IO_STOP)
            LOGW(fd, req->url, "client connection lost (%s), session dropped; download continues for others",
                 io == IO_TIMEOUT ? "write timeout" : strerror(errno));
        cache_leave(g_cache, e, &rd);
        return;
    }
    send_err(fd, req, 503, "Resource is busy, try again later");
}

typedef struct
{
    int fd;
    const char *url;
    bool head_sent;
} pt_ctx_t;

/*
 * pt_on_head — колбэк сквозной передачи: отправляет заголовки ответа сервера прямо клиенту. Для
 *   методов без кэширования ответ идёт клиенту напрямую.
 */
static int pt_on_head(void *ctx, int status, const char *hdr, size_t hl, const char *ctype, long clen)
{
    pt_ctx_t *p = ctx;
    (void)status;
    (void)ctype;
    (void)clen;
    int io = io_send_all(p->fd, hdr, hl, IO_TIMEOUT_MS);
    if (io != 0)
    {
        if (io != IO_STOP)
            LOGW(p->fd, p->url, "client connection lost while sending headers");
        return SINK_ABORT;
    }
    p->head_sent = true;
    return SINK_OK;
}

/*
 * pt_on_body — колбэк сквозной передачи: отправляет очередную порцию тела клиенту. То же:
 *   данные не накапливаются, а сразу пересылаются.
 */
static int pt_on_body(void *ctx, const char *d, size_t n)
{
    pt_ctx_t *p = ctx;
    int io = io_send_all(p->fd, d, n, IO_TIMEOUT_MS);
    if (io != 0)
    {
        if (io != IO_STOP)
            LOGW(p->fd, p->url, "client connection lost while sending body");
        return SINK_ABORT;
    }
    return SINK_OK;
}

/*
 * serve_passthrough — обрабатывает HEAD/POST/PUT/DELETE без кэша: пересылает запрос (и тело)
 *   серверу, а ответ клиенту; ошибки до заголовков превращает в 5xx. Эти методы не кэшируются,
 *   поэтому клиентский поток работает с сервером напрямую.
 */
static void serve_passthrough(int fd, const request_t *req)
{
    static const sink_t sink = {pt_on_head, pt_on_body};
    pt_ctx_t ctx = {fd, req->url, false};
    char err[256];

    int rc = upstream_fetch(req, false, fd, &sink, &ctx, err, sizeof err);
    if (rc == UP_OK || rc == UP_ABORT)
        return;
    if (!ctx.head_sent)
        send_err(fd, req, rc, err);
    else
        LOGW(fd, req->url, "response truncated: %s", err);
}

/*
 * client_session — выполняет одну клиентскую сессию: читает и разбирает запрос, выбирает GET-
 *   через-кэш или сквозную обработку, отвечает ошибкой при проблемах и закрывает сокет.
 *   Функция, которую исполняют потоки клиентского пула.
 */
static void client_session(void *arg)
{
    int fd = (int)(intptr_t)arg;
    char buf[MAX_HEADER_SIZE + 4096];
    size_t len = 0;
    request_t req;
    char err[256];
    int pr;

    for (;;)
    {
        ssize_t n = io_recv(fd, buf + len, sizeof buf - len, IO_TIMEOUT_MS);
        if (n == IO_STOP)
            goto out;
        if (n == IO_TIMEOUT)
        {
            if (len > 0)
                send_err(fd, NULL, 408, "Timed out waiting for the request");
            else
                LOGL(fd, NULL, "idle client timed out");
            goto out;
        }
        if (n <= 0)
        {
            if (len > 0)
                LOGW(fd, NULL, "client closed connection in the middle of the request");
            else
                LOGD(fd, NULL, "client closed connection without a request");
            goto out;
        }
        len += (size_t)n;
        pr = http_parse_request(buf, len, &req, err, sizeof err);
        if (pr != HP_INCOMPLETE)
            break;
        if (len == sizeof buf)
        { /* недостижимо: HP_BAD срабатывает раньше */
            send_err(fd, NULL, 400, "Request headers too large");
            goto out;
        }
    }

    if (pr == HP_BAD)
        send_err(fd, NULL, 400, err);
    else if (pr == HP_UNSUPPORTED)
        send_err(fd, NULL, 501, err);
    else if (pr == HP_NOMEM)
        send_err(fd, NULL, 500, err);
    else
    {
        LOGL(fd, req.url, "%s request (HTTP/1.%d)", req.method, req.minor);
        if (strcmp(req.method, "GET") == 0)
            serve_get(fd, &req);
        else
            serve_passthrough(fd, &req);
        request_free(&req);
    }
out:
    shutdown(fd, SHUT_WR);
    close(fd);
}

/*
 * client_drop — закрывает сокет сессии, не успевшей начаться к моменту остановки. Чтобы не
 *   терять дескрипторы при graceful shutdown.
 */
static void client_drop(void *arg)
{
    close((int)(intptr_t)arg);
}

/* ============================== CLI ============================== */

/*
 * usage — печатает справку по запуску и флагам. Флаг --help.
 */
static void usage(const char *prog)
{
    printf(
        "Использование: %s [опции]\n\n"
        "Многопоточный кэширующий HTTP-прокси (HTTP/1.0, GET кэшируется; HEAD/POST/PUT/DELETE — сквозные).\n\n"
        "Опции:\n"
        "  -p, --port <N>                 порт прокси (по умолчанию 8080)\n"
        "  -t, --max-client-threads <N>   размер пула клиентских потоков (по умолчанию 4)\n"
        "  -s, --max-server-threads <N>   размер пула серверных потоков-загрузчиков (по умолчанию 4)\n"
        "  -q, --queue-size <N>           размер очереди ожидающих сессий; при переполнении — 503 (по умолчанию 1024)\n"
        "  -i, --cache-initial-size <S>   начальный размер кэша, суффиксы K/M/G (по умолчанию 1M)\n"
        "  -m, --cache-max-size <S>       максимальный размер кэша (по умолчанию 10M)\n"
        "  -T, --cache-ttl <сек>          время жизни записи кэша, можно дробное (по умолчанию 5)\n"
        "  -l, --log-level <уровень>      ERROR, WARN, NOTICE, LOG, DEBUG (по умолчанию LOG)\n"
        "  -h, --help                     показать эту справку\n",
        prog);
}

/*
 * parse_size — разбирает размер с суффиксами K/M/G (например, 1M) с проверкой переполнения.
 *   Флаги --cache-initial-size и --cache-max-size.
 */
static int parse_size(const char *s, size_t *out)
{
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || end == s || *s == '-')
        return -1;
    unsigned long long mul = 1;
    if (*end)
    {
        switch (toupper((unsigned char)*end))
        {
        case 'K':
            mul = 1ULL << 10;
            break;
        case 'M':
            mul = 1ULL << 20;
            break;
        case 'G':
            mul = 1ULL << 30;
            break;
        default:
            return -1;
        }
        end++;
        if (*end == 'b' || *end == 'B')
            end++;
        if (*end)
            return -1;
    }
    if (v > (unsigned long long)SIZE_MAX / mul)
        return -1;
    *out = (size_t)(v * mul);
    return 0;
}

/*
 * parse_uint — разбирает целое число в заданных границах. Проверка числовых флагов (порт, число
 *   потоков, размер очереди).
 */
static int parse_uint(const char *s, size_t lo, size_t hi, size_t *out)
{
    char *end;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || end == s || *end || *s == '-' || v < lo || v > hi)
        return -1;
    *out = (size_t)v;
    return 0;
}

/*
 * parse_args — разбирает флаги командной строки (getopt_long) и выставляет значения по
 *   умолчанию. Настройка прокси при запуске.
 */
static int parse_args(int argc, char **argv, config_t *c)
{
    static const struct option longopts[] = {{"port", required_argument, 0, 'p'},
                                             {"max-client-threads", required_argument, 0, 't'},
                                             {"max-server-threads", required_argument, 0, 's'},
                                             {"queue-size", required_argument, 0, 'q'},
                                             {"cache-initial-size", required_argument, 0, 'i'},
                                             {"cache-max-size", required_argument, 0, 'm'},
                                             {"cache-ttl", required_argument, 0, 'T'},
                                             {"log-level", required_argument, 0, 'l'},
                                             {"help", no_argument, 0, 'h'},
                                             {0, 0, 0, 0}};
    c->port = 8080;
    c->client_threads = 4;
    c->server_threads = 4;
    c->queue_size = 1024;
    c->cache_initial = 1u << 20;
    c->cache_max = 10u << 20;
    c->cache_ttl_ms = 5000;
    c->level = LVL_LOG;

    int opt;
    while ((opt = getopt_long(argc, argv, "p:t:s:q:i:m:T:l:h", longopts, NULL)) != -1)
    {
        size_t v;
        switch (opt)
        {
        case 'p':
            if (parse_uint(optarg, 1, 65535, &v) != 0)
            {
                fprintf(stderr, "Некорректный порт: %s\n", optarg);
                return -1;
            }
            c->port = (int)v;
            break;
        case 't':
            if (parse_uint(optarg, 1, 4096, &c->client_threads) != 0)
            {
                fprintf(stderr, "Некорректное число потоков: %s\n", optarg);
                return -1;
            }
            break;
        case 's':
            if (parse_uint(optarg, 1, 4096, &c->server_threads) != 0)
            {
                fprintf(stderr, "Некорректное число потоков: %s\n", optarg);
                return -1;
            }
            break;
        case 'q':
            if (parse_uint(optarg, 1, 1000000, &c->queue_size) != 0)
            {
                fprintf(stderr, "Некорректный размер очереди: %s\n", optarg);
                return -1;
            }
            break;
        case 'i':
            if (parse_size(optarg, &c->cache_initial) != 0)
            {
                fprintf(stderr, "Некорректный размер кэша: %s\n", optarg);
                return -1;
            }
            break;
        case 'm':
            if (parse_size(optarg, &c->cache_max) != 0 || c->cache_max == 0)
            {
                fprintf(stderr, "Некорректный размер кэша: %s\n", optarg);
                return -1;
            }
            break;
        case 'T': {
            char *end;
            double d = strtod(optarg, &end);
            if (end == optarg || *end || d < 0 || d > 86400.0 * 365)
            {
                fprintf(stderr, "Некорректный TTL: %s\n", optarg);
                return -1;
            }
            c->cache_ttl_ms = (uint64_t)(d * 1000.0);
            break;
        }
        case 'l':
            if (log_level_from_name(optarg, &c->level) != 0)
            {
                fprintf(stderr, "Неизвестный уровень логирования: %s\n", optarg);
                return -1;
            }
            break;
        case 'h':
            usage(argv[0]);
            exit(0);
        default:
            usage(argv[0]);
            return -1;
        }
    }
    if (optind < argc)
    {
        fprintf(stderr, "Лишние аргументы: %s\n", argv[optind]);
        return -1;
    }
    if (c->cache_initial > c->cache_max)
        c->cache_initial = c->cache_max;
    return 0;
}

/* ============================== сокеты и главный цикл ============================== */

/*
 * make_listener — создаёт неблокирующий слушающий сокет (IPv6 с приёмом IPv4, при неудаче —
 *   только IPv4) и начинает слушать порт. Принимает подключения клиентов.
 */
static int make_listener(int port)
{
    int fd = socket(AF_INET6, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1, zero = 0;
    if (fd >= 0)
    {
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof zero);
        struct sockaddr_in6 a6;
        memset(&a6, 0, sizeof a6);
        a6.sin6_family = AF_INET6;
        a6.sin6_addr = in6addr_any;
        a6.sin6_port = htons((uint16_t)port);
        if (bind(fd, (struct sockaddr *)&a6, sizeof a6) == 0 && listen(fd, SOMAXCONN) == 0)
            return fd;
        close(fd);
    }
    fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0)
    {
        LOGE(-1, NULL, "socket(): %s", strerror(errno));
        return -1;
    }
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in a4;
    memset(&a4, 0, sizeof a4);
    a4.sin_family = AF_INET;
    a4.sin_addr.s_addr = htonl(INADDR_ANY);
    a4.sin_port = htons((uint16_t)port);
    if (bind(fd, (struct sockaddr *)&a4, sizeof a4) != 0 || listen(fd, SOMAXCONN) != 0)
    {
        LOGE(fd, NULL, "cannot listen on port %d: %s", port, strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}

typedef struct
{
    int fd;
    uint64_t deadline;
} pending_t;

/*
 * reject — отправляет короткий ответ с ошибкой, не блокируя главный поток, и закрывает сокет.
 *   Отказы вроде 503 при переполнении очереди или 408 по таймауту простоя.
 */
static void reject(int fd, int code, const char *msg)
{
    char body[256], out[512];
    int bl = snprintf(body, sizeof body, "%d %s: %s\n", code, http_reason(code), msg);
    int ol = snprintf(out, sizeof out,
                      "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\n"
                      "Content-Length: %d\r\nConnection: close\r\n\r\n%s",
                      code, http_reason(code), bl, body);
    if (ol > 0)
        (void)!send(fd, out, (size_t)ol, MSG_NOSIGNAL | MSG_DONTWAIT); /* главный поток не блокируется */
    close(fd);
}

/*
 * raise_nofile — поднимает мягкий лимит открытых файлов до максимального. Число клиентских
 *   сессий ограничено только дескрипторами.
 */
static void raise_nofile(void)
{
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max)
    {
        rl.rlim_cur = rl.rlim_max;
        if (setrlimit(RLIMIT_NOFILE, &rl) != 0)
            LOGW(-1, NULL, "setrlimit(RLIMIT_NOFILE): %s", strerror(errno));
    }
}

/*
 * main — точка входа: разбирает флаги, настраивает сигналы и сокет, создаёт кэш и пулы потоков,
 *   в цикле на poll принимает клиентов, а по сигналу выполняет graceful shutdown с сообщениями
 *   в лог. Собирает все модули в работающий прокси.
 */
int main(int argc, char **argv)
{
    if (parse_args(argc, argv, &g_cfg) != 0)
        return 2;
    log_set_level(g_cfg.level);

    int sp[2];
    if (pipe2(sp, O_CLOEXEC | O_NONBLOCK) != 0)
    {
        LOGE(-1, NULL, "pipe2(): %s", strerror(errno));
        return 1;
    }
    g_stop_wr = sp[1];
    io_set_stop_fd(sp[0]);

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) != 0 || sigaction(SIGTERM, &sa, NULL) != 0)
    {
        LOGE(-1, NULL, "sigaction(): %s", strerror(errno));
        return 1;
    }
    signal(SIGPIPE, SIG_IGN);
    raise_nofile();

    int spare = open("/dev/null", O_RDONLY | O_CLOEXEC); /* запас дескриптора на случай EMFILE */
    int lfd = make_listener(g_cfg.port);
    int status = 1;
    if (lfd < 0)
        goto cleanup;
    g_cache = cache_create(g_cfg.cache_initial, g_cfg.cache_max, g_cfg.cache_ttl_ms);
    if (!g_cache || cache_start(g_cache) != 0)
    {
        LOGE(-1, NULL, "cannot initialize cache");
        goto cleanup;
    }
    g_dl_pool = tp_create("server", g_cfg.server_threads, 0, download_run, download_drop);
    g_client_pool =
        g_dl_pool ? tp_create("client", g_cfg.client_threads, g_cfg.queue_size, client_session, client_drop) : NULL;
    if (!g_client_pool)
    {
        LOGE(-1, NULL, "cannot create thread pools");
        goto cleanup;
    }

    LOGN("Proxy listening on port %d: %zu client threads, %zu server threads, queue %zu, "
         "cache %zu/%zu bytes, TTL %llu ms",
         g_cfg.port, g_cfg.client_threads, g_cfg.server_threads, g_cfg.queue_size, g_cfg.cache_initial, g_cfg.cache_max,
         (unsigned long long)g_cfg.cache_ttl_ms);

    pending_t *pend = NULL;
    size_t npend = 0, cappend = 0;
    struct pollfd *pfd = NULL;
    size_t cappfd = 0;
    status = 0;

    for (;;)
    {
        if (cappfd < npend + 2)
        {
            size_t nc = (npend + 2) * 2;
            struct pollfd *np = realloc(pfd, nc * sizeof *np);
            if (!np)
            {
                LOGE(-1, NULL, "out of memory in accept loop");
                status = 1;
                break;
            }
            pfd = np;
            cappfd = nc;
        }
        pfd[0] = (struct pollfd){.fd = sp[0], .events = POLLIN};
        pfd[1] = (struct pollfd){.fd = lfd, .events = POLLIN};
        uint64_t now = now_ms(), nearest = UINT64_MAX;
        for (size_t i = 0; i < npend; i++)
        {
            pfd[2 + i] = (struct pollfd){.fd = pend[i].fd, .events = POLLIN};
            if (pend[i].deadline < nearest)
                nearest = pend[i].deadline;
        }
        int timeout = npend == 0 ? -1 : (nearest <= now ? 0 : (int)(nearest - now));

        int r = poll(pfd, 2 + npend, timeout); /* в простое процесс спит в poll без таймаута */
        if (r < 0)
        {
            if (errno == EINTR)
                continue;
            LOGE(-1, NULL, "poll(): %s", strerror(errno));
            status = 1;
            break;
        }
        if (pfd[0].revents)
            break;

        /* ожидающие соединения: пришёл запрос -> в очередь пула; таймаут -> закрыть */
        now = now_ms();
        for (size_t i = npend; i-- > 0;)
        {
            bool ready = pfd[2 + i].revents != 0;
            bool late = pend[i].deadline <= now;
            if (!ready && !late)
                continue;
            int fd = pend[i].fd;
            pend[i] = pend[--npend];
            if (!ready)
            {
                LOGL(fd, NULL, "idle connection timed out");
                reject(fd, 408, "Timed out waiting for the request");
                continue;
            }
            int sr = tp_submit(g_client_pool, (void *)(intptr_t)fd);
            if (sr == -1)
            {
                LOGW(fd, NULL, "session queue is full, responding 503");
                reject(fd, 503, "Proxy is overloaded, try again later");
            }
            else if (sr != 0)
            {
                LOGE(fd, NULL, "cannot queue session");
                reject(fd, 500, "Cannot queue the session");
            }
        }

        if (pfd[1].revents & POLLIN)
        {
            for (;;)
            {
                int cfd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                if (cfd < 0)
                {
                    if (errno == EINTR || errno == ECONNABORTED)
                        continue;
                    if (errno == EAGAIN || errno == EWOULDBLOCK)
                        break;
                    if ((errno == EMFILE || errno == ENFILE) && spare >= 0)
                    {
                        close(spare); /* освобождаем слот, чтобы отказать клиенту */
                        int xfd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
                        if (xfd >= 0)
                        {
                            LOGE(xfd, NULL, "out of file descriptors, responding 503");
                            reject(xfd, 503, "Proxy is out of file descriptors");
                        }
                        spare = open("/dev/null", O_RDONLY | O_CLOEXEC);
                        continue;
                    }
                    LOGE(lfd, NULL, "accept(): %s", strerror(errno));
                    break;
                }
                if (npend == cappend)
                {
                    size_t nc = cappend ? cappend * 2 : 64;
                    pending_t *np = realloc(pend, nc * sizeof *np);
                    if (!np)
                    {
                        LOGE(cfd, NULL, "out of memory, responding 500");
                        reject(cfd, 500, "Out of memory");
                        continue;
                    }
                    pend = np;
                    cappend = nc;
                }
                pend[npend++] = (pending_t){cfd, now_ms() + IO_TIMEOUT_MS};
                LOGD(cfd, NULL, "connection accepted");
            }
        }
    }

    /* ---------------- graceful shutdown ---------------- */
    LOGN("Received shutdown signal");
    close(lfd);
    lfd = -1;
    LOGN("Listening socket closed, no new connections are accepted");
    for (size_t i = 0; i < npend; i++)
        close(pend[i].fd);
    free(pend);
    free(pfd);
    io_set_stopping();
    cache_wake_all(g_cache);

cleanup:
    tp_destroy(g_client_pool); /* активные сессии прерываются, очередь закрывается */
    g_client_pool = NULL;
    if (status == 0 || g_dl_pool)
        LOGN("All connections closed");
    io_set_stopping();
    if (g_cache)
        cache_wake_all(g_cache);
    tp_destroy(g_dl_pool);
    g_dl_pool = NULL;
    if (g_cache)
        cache_stop(g_cache);
    LOGN("All threads have finished");
    cache_destroy(g_cache);
    if (lfd >= 0)
        close(lfd);
    if (spare >= 0)
        close(spare);
    close(sp[0]);
    close(sp[1]);
    LOGN("Proxy finished");
    return status;
}
