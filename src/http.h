#ifndef HTTP_H
#define HTTP_H

#include <stddef.h>

typedef struct
{
    char method[16];
    int minor;  /* версия клиента: HTTP/1.<minor> */
    char *host; /* имя хоста (в нижнем регистре, без [] ) */
    int port;
    char *host_hdr;      /* значение заголовка Host для сервера */
    char *path;          /* путь + query string, всегда начинается с '/' */
    char *url;           /* ключ кэша: http://host:port/path?query */
    char *fwd;           /* пробрасываемые end-to-end заголовки */
    long content_length; /* -1, если заголовка нет */
    const char *body;    /* уже прочитанные байты тела (не владеем) */
    size_t body_len;
} request_t;

enum
{
    HP_OK = 0,
    HP_INCOMPLETE = 1,
    HP_BAD = -1,         /* 400 */
    HP_UNSUPPORTED = -2, /* 501 */
    HP_NOMEM = -3        /* 500 */
};

int http_parse_request(const char *buf, size_t len, request_t *r, char *err, size_t errsz);
void request_free(request_t *r);
int request_clone(request_t *dst, const request_t *src);

const char *http_reason(int code);
/* Отправляет клиенту валидный HTTP-ответ с text/plain телом. */
int http_send_error(int fd, int code, const char *text);

#endif
