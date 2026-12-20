#define _GNU_SOURCE
#include "pool.h"

#include "log.h"

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

typedef struct node
{
    void *arg;
    struct node *next;
} node_t;

struct tp
{
    const char *name;
    pthread_t *th;
    size_t nth, started;
    tp_fn fn, drop;
    node_t *head, *tail;
    size_t count, max_queue;
    bool stop;
    pthread_mutex_t mu;
    pthread_cond_t cv;
};

/*
 * worker — цикл рабочего потока: ждёт задачу в очереди, выполняет её, снова ждёт; на остановке
 *   выходит. Потоки пула создаются заранее и переиспользуются; ожидание — на условной
 *   переменной, без холостых циклов.
 */
static void *worker(void *p)
{
    tp_t *tp = p;

    pthread_mutex_lock(&tp->mu);
    for (;;)
    {
        while (!tp->stop && !tp->head)
            pthread_cond_wait(&tp->cv, &tp->mu);
        if (tp->stop)
            break;

        node_t *n = tp->head;
        tp->head = n->next;
        if (!tp->head)
            tp->tail = NULL;
        tp->count--;
        pthread_mutex_unlock(&tp->mu);

        void *arg = n->arg;
        free(n);
        tp->fn(arg);

        pthread_mutex_lock(&tp->mu);
    }
    pthread_mutex_unlock(&tp->mu);
    return NULL;
}

/*
 * tp_create — создаёт пул из заданного числа потоков с ограниченной (или неограниченной)
 *   очередью задач. Общий механизм и для клиентских потоков, и для потоков-загрузчиков.
 */
tp_t *tp_create(const char *name, size_t nthreads, size_t max_queue, tp_fn fn, tp_fn drop)
{
    tp_t *tp = calloc(1, sizeof *tp);
    if (!tp)
        return NULL;
    tp->name = name;
    tp->nth = nthreads;
    tp->max_queue = max_queue;
    tp->fn = fn;
    tp->drop = drop;
    tp->th = calloc(nthreads, sizeof *tp->th);
    if (!tp->th)
    {
        free(tp);
        return NULL;
    }
    if (pthread_mutex_init(&tp->mu, NULL) != 0 || pthread_cond_init(&tp->cv, NULL) != 0)
    {
        free(tp->th);
        free(tp);
        return NULL;
    }
    for (size_t i = 0; i < nthreads; i++)
    {
        int rc = pthread_create(&tp->th[i], NULL, worker, tp);
        if (rc != 0)
        {
            LOGE(-1, NULL, "pool '%s': pthread_create failed: %s", name, strerror(rc));
            tp_destroy(tp);
            return NULL;
        }
        tp->started++;
    }
    return tp;
}

/*
 * tp_submit — ставит задачу в очередь. Возвращает 0 (принята), -1 (очередь переполнена) или -2
 *   (пул останавливается или нет памяти). Переполнение очереди — сигнал отвечать клиенту 503, а
 *   не зависать.
 */
int tp_submit(tp_t *tp, void *arg)
{
    node_t *n = malloc(sizeof *n);
    if (!n)
        return -2;
    n->arg = arg;
    n->next = NULL;

    pthread_mutex_lock(&tp->mu);
    if (tp->stop)
    {
        pthread_mutex_unlock(&tp->mu);
        free(n);
        return -2;
    }
    if (tp->max_queue && tp->count >= tp->max_queue)
    {
        pthread_mutex_unlock(&tp->mu);
        free(n);
        return -1;
    }
    if (tp->tail)
        tp->tail->next = n;
    else
        tp->head = n;
    tp->tail = n;
    tp->count++;
    pthread_cond_signal(&tp->cv);
    pthread_mutex_unlock(&tp->mu);
    return 0;
}

/*
 * tp_destroy — останавливает пул, дожидается потоков и освобождает задачи, не успевшие
 *   начаться. Часть graceful shutdown: все потоки завершены, память освобождена.
 */
void tp_destroy(tp_t *tp)
{
    if (!tp)
        return;
    pthread_mutex_lock(&tp->mu);
    tp->stop = true;
    pthread_cond_broadcast(&tp->cv);
    pthread_mutex_unlock(&tp->mu);

    for (size_t i = 0; i < tp->started; i++)
        pthread_join(tp->th[i], NULL);

    node_t *n = tp->head;
    while (n)
    {
        node_t *next = n->next;
        if (tp->drop)
            tp->drop(n->arg);
        free(n);
        n = next;
    }
    pthread_mutex_destroy(&tp->mu);
    pthread_cond_destroy(&tp->cv);
    free(tp->th);
    free(tp);
}
