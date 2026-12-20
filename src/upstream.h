#ifndef UPSTREAM_H
#define UPSTREAM_H

#include "http.h"

#include <stdbool.h>

#include <stddef.h>

/* Коды возврата sink-колбэков. */
enum
{
    SINK_OK = 0,
    SINK_ABORT = 1,
    SINK_NOMEM = 2
};
/* upstream_fetch: 0 — успех, UP_ABORT — прервано получателем/остановкой, иначе HTTP-код (500/502/504). */
enum
{
    UP_OK = 0,
    UP_ABORT = 1
};

typedef struct
{
    /* Заголовки ответа уже переписаны для клиента (HTTP/1.0, Connection: close). */
    int (*on_head)(void *ctx, int status, const char *hdr, size_t hdr_len, const char *ctype, long content_length);
    int (*on_body)(void *ctx, const char *data, size_t n);
} sink_t;

/*
 * Выполняет запрос к целевому серверу и «стримит» ответ в sink.
 * Для GET (shared_get = true) отправляется канонический запрос (кэш общий для клиентов),
 * иначе пробрасываются заголовки и тело запроса (тело читается из body_fd).
 */
int upstream_fetch(const request_t *req, bool shared_get, int body_fd, const sink_t *sink, void *ctx, char *err,
                   size_t errsz);

#endif
