#ifndef CACHE_H
#define CACHE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct cache cache_t;
typedef struct entry entry_t;

/* Состояние читателя (клиентской сессии) относительно записи кэша. */
typedef struct reader
{
    uint64_t pos;        /* сколько байт тела уже отправлено клиенту */
    struct reader *next; /* список читателей записи (под entry->mu) */
} reader_t;

enum
{
    RD_OK = 0,
    RD_EOF,
    RD_FAIL,
    RD_RETRY,
    RD_STOP
};

cache_t *cache_create(size_t initial_size, size_t max_size, uint64_t ttl_ms);
int cache_start(cache_t *c);     /* запускает поток-менеджер (рост/GC/TTL) */
void cache_wake_all(cache_t *c); /* разбудить всех ждущих (при остановке) */
void cache_stop(cache_t *c);     /* остановить и join менеджера */
void cache_destroy(cache_t *c);

/* ---- сторона клиентской сессии (читатель) ---- */
entry_t *cache_acquire(cache_t *c, const char *key, reader_t *rd, bool *created);
void cache_leave(cache_t *c, entry_t *e, reader_t *rd);
int entry_wait_head(entry_t *e, reader_t *rd);
void entry_head(entry_t *e, const char **hdr, size_t *len);
void entry_error(entry_t *e, int *code, char *msg, size_t cap);
int entry_read(entry_t *e, reader_t *rd, char *buf, size_t cap, size_t *n);

/* ---- сторона загрузчика (серверный поток) ---- */
/* 0 — ок, -1 — загрузку нужно прекратить, -2 — нет памяти. */
int entry_set_head(cache_t *c, entry_t *e, int status, const char *hdr, size_t hdr_len, const char *ctype,
                   long content_length);
int entry_append(cache_t *c, entry_t *e, const char *data, size_t n);
/* Завершает загрузку (успех или ошибка) и отдаёт ссылку загрузчика. */
void entry_done(cache_t *c, entry_t *e, bool ok, int code, const char *msg);

#endif
