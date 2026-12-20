#ifndef POOL_H
#define POOL_H

#include <stddef.h>

typedef struct tp tp_t;
typedef void (*tp_fn)(void *arg);

/* Пул из nthreads потоков и очередью задач не более max_queue (0 = без лимита).
 * fn исполняется в рабочем потоке, drop — для задач, не успевших начаться к
 * моменту остановки (освобождение ресурсов задачи). */
tp_t *tp_create(const char *name, size_t nthreads, size_t max_queue, tp_fn fn, tp_fn drop);

/* 0 — принято, -1 — очередь переполнена, -2 — пул останавливается / нет памяти. */
int tp_submit(tp_t *tp, void *arg);

/* Останавливает пул, дожидается потоков, вызывает drop для оставшихся задач. */
void tp_destroy(tp_t *tp);

#endif
