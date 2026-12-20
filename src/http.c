#define _GNU_SOURCE
#include "http.h"

#include "util.h"

#include <ctype.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

/*
 * is_tchar — проверяет, что символ допустим в «токене» HTTP (имена методов и заголовков).
 *   Строгая проверка синтаксиса: некорректный запрос получает 400.
 */
static bool is_tchar(unsigned char c)
{
    return isalnum(c) || (c != 0 && strchr("!#$%&'*+-.^_`|~", c) != NULL);
}

/*
 * name_is — сравнивает имя заголовка с эталоном без учёта регистра. Имена заголовков в HTTP
 *   регистронезависимы.
 */
static bool name_is(const char *name, const char *want)
{
    return strcasecmp(name, want) == 0;
}

/*
 * is_dropped_header — возвращает true для заголовков, которые прокси не пробрасывает серверу
 *   (hop-by-hop и те, что пересобирает сам: Host, Connection, Content-Length и др.). Эти
 *   заголовки относятся только к соединению клиент—прокси.
 */
static bool is_dropped_header(const char *name)
{
    static const char *const L[] = {
        "host",    "connection", "proxy-connection", "keep-alive", "proxy-authorization", "proxy-authenticate", "te",
        "trailer", "upgrade",    "content-length",   NULL};
    for (int i = 0; L[i]; i++)
        if (name_is(name, L[i]))
            return true;
    return false;
}

/*
 * parse_port — разбирает номер порта (1..65535) из строки. Проверка адреса в запросе.
 */
static int parse_port(const char *s, size_t n, int *port)
{
    if (n == 0 || n > 5)
        return -1;
    int v = 0;
    for (size_t i = 0; i < n; i++)
    {
        if (!isdigit((unsigned char)s[i]))
            return -1;
        v = v * 10 + (s[i] - '0');
    }
    if (v < 1 || v > 65535)
        return -1;
    *port = v;
    return 0;
}

/*
 * parse_authority — разбирает «host[:port]» или «[ipv6][:port]»: заполняет host, port и
 *   значение заголовка Host для сервера. Возвращает 0, -1 (синтаксис) или -2 (нет памяти). Из
 *   абсолютного URI или заголовка Host узнаём, к какому серверу идти.
 */
static int parse_authority(const char *s, size_t n, request_t *r)
{
    const char *hs;
    size_t hl;
    int port = 80;
    bool v6 = false;

    if (n == 0)
        return -1;
    if (s[0] == '[')
    {
        const char *rb = memchr(s, ']', n);
        if (!rb)
            return -1;
        hs = s + 1;
        hl = (size_t)(rb - s) - 1;
        size_t rn = n - (size_t)(rb + 1 - s);
        if (rn > 0 && (rb[1] != ':' || parse_port(rb + 2, rn - 1, &port) != 0))
            return -1;
        v6 = true;
    }
    else
    {
        const char *c = memchr(s, ':', n);
        hs = s;
        if (c)
        {
            hl = (size_t)(c - s);
            if (parse_port(c + 1, n - hl - 1, &port) != 0)
                return -1;
        }
        else
        {
            hl = n;
        }
    }
    if (hl == 0 || hl > 253)
        return -1;
    for (size_t i = 0; i < hl; i++)
    {
        unsigned char ch = (unsigned char)hs[i];
        if (!(isalnum(ch) || ch == '-' || ch == '.' || ch == '_' || (v6 && (ch == ':' || ch == '%'))))
            return -1;
    }

    r->host = malloc(hl + 1);
    if (!r->host)
        return -2;
    for (size_t i = 0; i < hl; i++)
        r->host[i] = (char)tolower((unsigned char)hs[i]);
    r->host[hl] = '\0';
    r->port = port;

    sbuf_t sb;
    sb_init(&sb);
    if (v6)
        sb_printf(&sb, "[%s]", r->host);
    else
        sb_puts(&sb, r->host);
    if (port != 80)
        sb_printf(&sb, ":%d", port);
    if (sb.oom)
    {
        sb_free(&sb);
        return -2;
    }
    r->host_hdr = sb.p;
    return 0;
}

/*
 * path_ok — проверяет, что путь не содержит пробелов и управляющих символов. Защита от
 *   некорректных запросов (400).
 */
static bool path_ok(const char *p)
{
    for (; *p; p++)
        if ((unsigned char)*p <= 0x20 || (unsigned char)*p == 0x7f)
            return false;
    return true;
}

/*
 * request_free — освобождает все строки запроса и обнуляет структуру. Чтобы не было утечек;
 *   безопасно вызывать повторно.
 */
void request_free(request_t *r)
{
    free(r->host);
    free(r->host_hdr);
    free(r->path);
    free(r->url);
    free(r->fwd);
    memset(r, 0, sizeof *r);
}

/*
 * dupstr — strdup, допускающий NULL. Упрощает копирование необязательных полей.
 */
static char *dupstr(const char *s)
{
    return s ? strdup(s) : NULL;
}

/*
 * request_clone — делает копию запроса для задачи загрузчика (без заголовков клиента и тела).
 *   Загрузка идёт в другом потоке и живёт дольше буфера клиентской сессии.
 */
int request_clone(request_t *dst, const request_t *src)
{
    *dst = *src;
    dst->host = dupstr(src->host);
    dst->host_hdr = dupstr(src->host_hdr);
    dst->path = dupstr(src->path);
    dst->url = dupstr(src->url);
    dst->fwd = NULL; /* общий GET отправляется в каноническом виде, заголовки клиента не нужны */
    dst->body = NULL;
    dst->body_len = 0;
    if ((src->host && !dst->host) || (src->host_hdr && !dst->host_hdr) || (src->path && !dst->path) ||
        (src->url && !dst->url))
    {
        request_free(dst);
        return -1;
    }
    return 0;
}

#define FAIL(code, ...)                                                                                                \
    do                                                                                                                 \
    {                                                                                                                  \
        snprintf(err, errsz, __VA_ARGS__);                                                                             \
        rc = (code);                                                                                                   \
        goto fail;                                                                                                     \
    } while (0)

/*
 * http_parse_request — разбирает запрос клиента: стартовую строку, версию, заголовки, адрес;
 *   проверяет лимит 16 КБ и формирует ключ кэша. Возвращает HP_OK, HP_INCOMPLETE (нужно
 *   дочитать), HP_BAD (400), HP_UNSUPPORTED (501) или HP_NOMEM (500); при ошибке пишет
 *   пояснение в err. Превращает байты из сокета в структуру запроса и отсекает некорректные
 *   запросы.
 */
int http_parse_request(const char *buf, size_t len, request_t *r, char *err, size_t errsz)
{
    int rc = HP_BAD;
    sbuf_t fwd;
    char *origin_path = NULL, *host_val = NULL;
    bool have_cl = false;

    memset(r, 0, sizeof *r);
    r->content_length = -1;
    sb_init(&fwd);
    err[0] = '\0';

    const char *end = memmem(buf, len, "\r\n\r\n", 4);
    if (!end)
    {
        if (len >= MAX_HEADER_SIZE)
            FAIL(HP_BAD, "Request headers exceed %d bytes", MAX_HEADER_SIZE);
        return HP_INCOMPLETE;
    }
    size_t head_len = (size_t)(end - buf);
    if (head_len + 4 > MAX_HEADER_SIZE)
        FAIL(HP_BAD, "Request headers exceed %d bytes", MAX_HEADER_SIZE);
    r->body = buf + head_len + 4;
    r->body_len = len - head_len - 4;

    char line[MAX_HEADER_SIZE];
    size_t pos = 0;
    int lineno = 0;

    while (pos <= head_len)
    {
        const char *ls = buf + pos;
        const char *eol = memmem(ls, head_len + 2 - pos, "\r\n", 2);
        size_t ll = (size_t)(eol - ls);
        memcpy(line, ls, ll);
        line[ll] = '\0';

        if (lineno == 0)
        {
            /* ---- стартовая строка ---- */
            char *sp1 = strchr(line, ' ');
            if (!sp1)
                FAIL(HP_BAD, "Malformed request line");
            *sp1 = '\0';
            char *target = sp1 + 1;
            char *sp2 = strchr(target, ' ');
            if (!sp2)
                FAIL(HP_BAD, "Malformed request line");
            *sp2 = '\0';
            char *ver = sp2 + 1;

            size_t ml = strlen(line);
            if (ml == 0 || ml >= sizeof r->method)
                FAIL(HP_BAD, "Invalid method");
            for (size_t i = 0; i < ml; i++)
                if (!is_tchar((unsigned char)line[i]))
                    FAIL(HP_BAD, "Invalid method");
            memcpy(r->method, line, ml + 1);

            if (strcmp(ver, "HTTP/1.0") == 0)
                r->minor = 0;
            else if (strcmp(ver, "HTTP/1.1") == 0)
                r->minor = 1;
            else
                FAIL(HP_BAD, "Unsupported or malformed HTTP version");

            if (strcmp(r->method, "GET") && strcmp(r->method, "HEAD") && strcmp(r->method, "POST") &&
                strcmp(r->method, "PUT") && strcmp(r->method, "DELETE"))
                FAIL(HP_UNSUPPORTED, "Method %s is not supported", r->method);

            if (strncasecmp(target, "http://", 7) == 0)
            {
                const char *auth = target + 7;
                size_t al = strcspn(auth, "/?");
                int pr = parse_authority(auth, al, r);
                if (pr == -2)
                    FAIL(HP_NOMEM, "Out of memory");
                if (pr != 0)
                    FAIL(HP_BAD, "Invalid host in request URI");
                const char *rest = auth + al;
                origin_path = (*rest == '/') ? strdup(rest) : (*rest == '?' ? NULL : strdup("/"));
                if (*rest == '?')
                {
                    sbuf_t t;
                    sb_init(&t);
                    sb_printf(&t, "/%s", rest);
                    origin_path = t.p;
                }
            }
            else if (target[0] == '/')
            {
                origin_path = strdup(target);
            }
            else
            {
                FAIL(HP_BAD, "Request target must be an absolute http:// URI or a path");
            }
            if (!origin_path)
                FAIL(HP_NOMEM, "Out of memory");
            if (!path_ok(origin_path))
                FAIL(HP_BAD, "Invalid characters in request URI");
        }
        else
        {
            /* ---- заголовок ---- */
            if (ll == 0)
                FAIL(HP_BAD, "Empty header line");
            if (line[0] == ' ' || line[0] == '\t')
                FAIL(HP_BAD, "Folded headers are not supported");
            char *colon = strchr(line, ':');
            if (!colon || colon == line)
                FAIL(HP_BAD, "Malformed header line");
            *colon = '\0';
            for (char *c = line; *c; c++)
                if (!is_tchar((unsigned char)*c))
                    FAIL(HP_BAD, "Invalid character in header name");
            char *val = colon + 1;
            while (*val == ' ' || *val == '\t')
                val++;
            size_t vl = strlen(val);
            while (vl > 0 && (val[vl - 1] == ' ' || val[vl - 1] == '\t'))
                val[--vl] = '\0';
            for (size_t i = 0; i < vl; i++)
            {
                unsigned char ch = (unsigned char)val[i];
                if ((ch < 0x20 && ch != '\t') || ch == 0x7f)
                    FAIL(HP_BAD, "Invalid character in header value");
            }

            if (name_is(line, "host"))
            {
                if (!host_val)
                {
                    host_val = strdup(val);
                    if (!host_val)
                        FAIL(HP_NOMEM, "Out of memory");
                }
            }
            else if (name_is(line, "content-length"))
            {
                if (vl == 0 || vl > 12)
                    FAIL(HP_BAD, "Invalid Content-Length");
                long v = 0;
                for (size_t i = 0; i < vl; i++)
                {
                    if (!isdigit((unsigned char)val[i]))
                        FAIL(HP_BAD, "Invalid Content-Length");
                    v = v * 10 + (val[i] - '0');
                }
                if (have_cl && v != r->content_length)
                    FAIL(HP_BAD, "Conflicting Content-Length headers");
                have_cl = true;
                r->content_length = v;
            }
            else if (name_is(line, "transfer-encoding"))
            {
                FAIL(HP_BAD, "Transfer-Encoding in requests is not supported");
            }
            if (!is_dropped_header(line))
                sb_printf(&fwd, "%s: %s\r\n", line, val);
        }
        pos += ll + 2;
        lineno++;
    }

    if (!r->host)
    { /* origin-form: хост берём из Host */
        if (!host_val)
            FAIL(HP_BAD, "Missing Host header");
        int pr = parse_authority(host_val, strlen(host_val), r);
        if (pr == -2)
            FAIL(HP_NOMEM, "Out of memory");
        if (pr != 0)
            FAIL(HP_BAD, "Invalid Host header");
    }

    r->path = origin_path;
    origin_path = NULL;
    {
        sbuf_t u;
        sb_init(&u);
        sb_printf(&u, "http://%s:%d%s", r->host, r->port, r->path);
        if (u.oom)
        {
            sb_free(&u);
            FAIL(HP_NOMEM, "Out of memory");
        }
        r->url = u.p;
    }
    if (fwd.oom)
        FAIL(HP_NOMEM, "Out of memory");
    if (fwd.p)
    {
        r->fwd = fwd.p;
        fwd.p = NULL;
    }
    else
    {
        r->fwd = strdup("");
        if (!r->fwd)
            FAIL(HP_NOMEM, "Out of memory");
    }
    free(host_val);
    return HP_OK;

fail:
    free(origin_path);
    free(host_val);
    sb_free(&fwd);
    request_free(r);
    return rc;
}

/*
 * http_reason — возвращает текстовое пояснение HTTP-статуса по коду. Для строки статуса в
 *   ответах-ошибках.
 */
const char *http_reason(int code)
{
    switch (code)
    {
    case 200:
        return "OK";
    case 400:
        return "Bad Request";
    case 408:
        return "Request Timeout";
    case 500:
        return "Internal Server Error";
    case 501:
        return "Not Implemented";
    case 502:
        return "Bad Gateway";
    case 503:
        return "Service Unavailable";
    case 504:
        return "Gateway Timeout";
    default:
        return "Error";
    }
}

/*
 * http_send_error — отправляет клиенту ответ-ошибку: HTTP/1.0, Content-Type: text/plain и
 *   пояснение в теле. При любом сбое клиент должен получить валидный HTTP-ответ, а не обрыв
 *   соединения.
 */
int http_send_error(int fd, int code, const char *text)
{
    char body[512], out[1024];
    int bl = snprintf(body, sizeof body, "%d %s: %s\n", code, http_reason(code), text);
    if (bl < 0)
        bl = 0;
    if ((size_t)bl >= sizeof body)
        bl = (int)sizeof body - 1;
    int ol = snprintf(out, sizeof out,
                      "HTTP/1.0 %d %s\r\nContent-Type: text/plain; charset=utf-8\r\n"
                      "Content-Length: %d\r\nConnection: close\r\n\r\n%.*s",
                      code, http_reason(code), bl, bl, body);
    if (ol < 0)
        return IO_ERR;
    if ((size_t)ol >= sizeof out)
        ol = (int)sizeof out - 1;
    return io_send_all(fd, out, (size_t)ol, IO_TIMEOUT_MS);
}
