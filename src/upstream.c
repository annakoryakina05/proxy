#define _GNU_SOURCE
#include "upstream.h"

#include "log.h"
#include "util.h"

#include <ctype.h>
#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#define BODY_BUF 32768

/* ------------------------------ соединение ------------------------------ */

/*
 * connect_upstream — находит адрес сервера (getaddrinfo) и устанавливает соединение с таймаутом
 *   10 с. Возвращает 0 или код ошибки (502 — DNS/отказ, 504 — таймаут, 500 — ресурсы). Первый
 *   шаг общения с сервером, результат сразу превращается в нужный HTTP-статус.
 */
static int connect_upstream(const request_t *req, int *out_fd, char *err, size_t errsz)
{
    struct addrinfo hints, *res = NULL;
    char port[8];

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    snprintf(port, sizeof port, "%d", req->port);

    int gai = getaddrinfo(req->host, port, &hints, &res);
    if (gai != 0)
    {
        snprintf(err, errsz, "Cannot resolve host '%s': %s", req->host, gai_strerror(gai));
        LOGW(-1, req->url, "%s", err);
        return gai == EAI_MEMORY ? 500 : 502;
    }

    int last = 502;
    snprintf(err, errsz, "Cannot connect to %s:%d", req->host, req->port);

    for (struct addrinfo *ai = res; ai; ai = ai->ai_next)
    {
        int fd = socket(ai->ai_family, ai->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0)
        {
            if (errno == EMFILE || errno == ENFILE || errno == ENOMEM || errno == ENOBUFS)
            {
                last = 500;
                snprintf(err, errsz, "Cannot create socket: %s", strerror(errno));
                LOGE(-1, req->url, "%s", err);
                break;
            }
            continue;
        }
        int r = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (r < 0 && (errno == EINPROGRESS || errno == EINTR))
        {
            int w = io_wait(fd, POLLOUT, IO_TIMEOUT_MS);
            if (w == IO_STOP)
            {
                close(fd);
                freeaddrinfo(res);
                return UP_ABORT;
            }
            if (w == IO_TIMEOUT)
            {
                last = 504;
                snprintf(err, errsz, "Timeout while connecting to %s:%d", req->host, req->port);
                LOGW(fd, req->url, "%s", err);
                close(fd);
                break;
            }
            int soerr = 0;
            socklen_t sl = sizeof soerr;
            if (w < 0 || getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &sl) != 0)
                soerr = errno ? errno : EIO;
            if (soerr != 0)
            {
                last = 502;
                snprintf(err, errsz, "Cannot connect to %s:%d: %s", req->host, req->port, strerror(soerr));
                LOGW(fd, req->url, "%s", err);
                close(fd);
                continue;
            }
            r = 0;
        }
        if (r < 0)
        {
            last = 502;
            snprintf(err, errsz, "Cannot connect to %s:%d: %s", req->host, req->port, strerror(errno));
            LOGW(fd, req->url, "%s", err);
            close(fd);
            continue;
        }
        freeaddrinfo(res);
        *out_fd = fd;
        return 0;
    }
    freeaddrinfo(res);
    return last;
}

/* ------------------------------ запрос серверу ------------------------------ */

/*
 * build_request — собирает запрос к серверу по HTTP/1.0: для общего GET — канонический, для
 *   остальных методов — с заголовками и длиной тела клиента. Сервер должен знать версию
 *   протокола, а кэш — не зависеть от заголовков конкретного клиента.
 */
static int build_request(const request_t *r, bool shared_get, sbuf_t *sb)
{
    sb_printf(sb, "%s %s HTTP/1.0\r\nHost: %s\r\n", r->method, r->path, r->host_hdr);
    if (shared_get)
    {
        sb_puts(sb, "User-Agent: os-proxy/1.0\r\nAccept: */*\r\n");
    }
    else
    {
        sb_puts(sb, r->fwd);
        if (r->content_length >= 0)
            sb_printf(sb, "Content-Length: %ld\r\n", r->content_length);
    }
    sb_puts(sb, "Connection: close\r\n\r\n");
    return sb->oom ? -1 : 0;
}

/*
 * io_to_code — переводит код ошибки ввода-вывода в HTTP-статус и текст: таймаут → 504,
 *   остальное → 502, остановка → UP_ABORT. Единые правила сопоставления сетевых сбоев с кодами
 *   из задания.
 */
static int io_to_code(int io, char *err, size_t errsz, const char *what)
{
    if (io == IO_STOP)
        return UP_ABORT;
    if (io == IO_TIMEOUT)
    {
        snprintf(err, errsz, "Timeout while %s the target server", what);
        return 504;
    }
    snprintf(err, errsz, "Network error while %s the target server: %s", what, strerror(errno));
    return 502;
}

/* ------------------------------ разбор ответа ------------------------------ */

/*
 * find_head_end — ищет конец заголовков ответа (пустую строку, CRLF или LF) и возвращает индекс
 *   первого байта тела или -1. Понять, что заголовки получены целиком; терпимость к серверам с
 *   «голым» LF.
 */
static ssize_t find_head_end(const char *b, size_t n)
{
    for (size_t i = 0; i < n; i++)
    {
        if (b[i] != '\n')
            continue;
        if (i + 1 < n && b[i + 1] == '\n')
            return (ssize_t)(i + 2);
        if (i + 2 < n && b[i + 1] == '\r' && b[i + 2] == '\n')
            return (ssize_t)(i + 3);
    }
    return -1;
}

typedef struct
{
    int status;
    long clen;
    bool chunked;
    char ctype[256];
    sbuf_t out; /* заголовки для клиента */
} resp_head_t;

/*
 * hdr_is — сравнивает имя заголовка с эталоном без учёта регистра. Разбор заголовков ответа.
 */
static bool hdr_is(const char *n, const char *want)
{
    return strcasecmp(n, want) == 0;
}

/*
 * parse_response_head — разбирает статус и заголовки ответа сервера: проверяет корректность,
 *   находит Content-Length, chunked и Content-Type и собирает заголовки для клиента (HTTP/1.0,
 *   Connection: close). Возвращает 0, -1 (невалидный ответ → 502) или -2 (нет памяти).
 *   Невалидный ответ сервера должен давать 502, а клиент — получать заголовки в согласованном
 *   виде.
 */
static int parse_response_head(char *hb, size_t head_end, resp_head_t *h, char *err, size_t errsz)
{
    memset(h, 0, sizeof *h);
    h->clen = -1;
    sb_init(&h->out);

    char *p = hb, *end = hb + head_end;
    char *eol = memchr(p, '\n', (size_t)(end - p));
    if (!eol)
    {
        snprintf(err, errsz, "Invalid response from target server");
        return -1;
    }
    *eol = '\0';
    if (eol > p && eol[-1] == '\r')
        eol[-1] = '\0';

    /* "HTTP/1.x NNN [reason]" */
    if (strncmp(p, "HTTP/1.", 7) != 0 || (p[7] != '0' && p[7] != '1') || p[8] != ' ' || !isdigit((unsigned char)p[9]) ||
        !isdigit((unsigned char)p[10]) || !isdigit((unsigned char)p[11]) || (p[12] != '\0' && p[12] != ' '))
    {
        snprintf(err, errsz, "Invalid status line in response from target server");
        return -1;
    }
    h->status = (p[9] - '0') * 100 + (p[10] - '0') * 10 + (p[11] - '0');
    if (h->status < 100)
    {
        snprintf(err, errsz, "Invalid status code in response from target server");
        return -1;
    }
    const char *reason = p[12] == ' ' ? p + 13 : "";
    sb_printf(&h->out, "HTTP/1.0 %d %s\r\n", h->status, *reason ? reason : http_reason(h->status));

    p = eol + 1;
    while (p < end)
    {
        char *line = p;
        eol = memchr(line, '\n', (size_t)(end - line));
        if (!eol)
            break;
        p = eol + 1;
        *eol = '\0';
        char *le = eol;
        if (le > line && le[-1] == '\r')
            *--le = '\0';
        if (le == line) /* пустая строка — конец заголовков */
            break;
        if (*line == ' ' || *line == '\t')
        {
            snprintf(err, errsz, "Folded header in response from target server");
            return -1;
        }
        char *colon = strchr(line, ':');
        if (!colon || colon == line)
        {
            snprintf(err, errsz, "Malformed header in response from target server");
            return -1;
        }
        *colon = '\0';
        char *val = colon + 1;
        while (*val == ' ' || *val == '\t')
            val++;
        size_t vl = strlen(val);
        while (vl > 0 && (val[vl - 1] == ' ' || val[vl - 1] == '\t'))
            val[--vl] = '\0';

        if (hdr_is(line, "content-length"))
        {
            if (vl == 0 || vl > 12)
            {
                snprintf(err, errsz, "Invalid Content-Length in response from target server");
                return -1;
            }
            long v = 0;
            for (size_t i = 0; i < vl; i++)
            {
                if (!isdigit((unsigned char)val[i]))
                {
                    snprintf(err, errsz, "Invalid Content-Length in response from target server");
                    return -1;
                }
                v = v * 10 + (val[i] - '0');
            }
            h->clen = v;
        }
        else if (hdr_is(line, "transfer-encoding"))
        {
            if (strcasestr(val, "chunked"))
                h->chunked = true;
            continue; /* перекодируем сами */
        }
        else if (hdr_is(line, "connection") || hdr_is(line, "keep-alive") || hdr_is(line, "proxy-connection") ||
                 hdr_is(line, "trailer") || hdr_is(line, "upgrade"))
        {
            continue;
        }
        else if (hdr_is(line, "content-type"))
        {
            snprintf(h->ctype, sizeof h->ctype, "%s", val);
        }
        sb_printf(&h->out, "%s: %s\r\n", line, val);
    }
    if (h->chunked)
    {
        /* тело декодируется, поэтому длина заранее неизвестна: Content-Length убираем */
        h->clen = -1;
        sbuf_t clean;
        sb_init(&clean);
        char *s = h->out.p;
        while (s && *s)
        {
            char *nl = strstr(s, "\r\n");
            size_t ll = nl ? (size_t)(nl - s) + 2 : strlen(s);
            if (strncasecmp(s, "content-length:", 15) != 0)
                sb_append(&clean, s, ll);
            s += ll;
        }
        sb_free(&h->out);
        h->out = clean;
    }
    sb_puts(&h->out, "Connection: close\r\n\r\n");
    return h->out.oom ? -2 : 0;
}

/* ------------------------------ тело ответа ------------------------------ */

enum
{
    M_EOF,
    M_LEN,
    M_CHUNK
};
enum
{
    CS_SIZE,
    CS_DATA,
    CS_DATA_END,
    CS_TRAILER,
    CS_END
};

typedef struct
{
    int mode;
    uint64_t remaining; /* M_LEN */
    bool complete;
    int cs; /* M_CHUNK */
    uint64_t crem;
    int ndig;
    bool ext;
    size_t tline;
} body_t;

/*
 * deliver — передаёт кусок тела получателю (кэшу или клиенту) и переводит его результат в код
 *   ошибки. Единая точка передачи данных дальше по цепочке.
 */
static int deliver(const sink_t *s, void *ctx, const char *d, size_t n, char *err, size_t errsz)
{
    if (n == 0)
        return 0;
    int r = s->on_body(ctx, d, n);
    if (r == SINK_ABORT)
        return UP_ABORT;
    if (r == SINK_NOMEM)
    {
        snprintf(err, errsz, "Out of memory");
        return 500;
    }
    return 0;
}

/*
 * body_feed — обрабатывает пришедшие байты тела в зависимости от способа обрамления: до
 *   закрытия соединения, по Content-Length или chunked (с декодированием). Возвращает 0,
 *   UP_ABORT или HTTP-код ошибки. По заданию нужно корректно определять конец ответа и ловить
 *   обрыв до полного ответа.
 */
static int body_feed(body_t *b, const sink_t *s, void *ctx, const char *d, size_t n, char *err, size_t errsz)
{
    if (b->complete)
        return 0;
    if (b->mode == M_EOF)
        return deliver(s, ctx, d, n, err, errsz);

    if (b->mode == M_LEN)
    {
        size_t take = n < b->remaining ? n : (size_t)b->remaining;
        int r = deliver(s, ctx, d, take, err, errsz);
        b->remaining -= take;
        if (b->remaining == 0)
            b->complete = true;
        return r;
    }

    size_t i = 0;
    while (i < n && !b->complete)
    {
        unsigned char c = (unsigned char)d[i];
        switch (b->cs)
        {
        case CS_SIZE:
            i++;
            if (c == '\n')
            {
                if (b->ndig == 0)
                    goto bad;
                b->ext = false;
                if (b->crem == 0)
                {
                    b->cs = CS_TRAILER;
                    b->tline = 0;
                }
                else
                {
                    b->cs = CS_DATA;
                }
            }
            else if (b->ext || c == '\r' || c == ' ' || c == '\t')
            {
                /* расширения и пробелы игнорируем */
            }
            else if (c == ';')
            {
                b->ext = true;
            }
            else if (isxdigit(c))
            {
                if (++b->ndig > 15)
                    goto bad;
                b->crem = b->crem * 16 + (uint64_t)(isdigit(c) ? c - '0' : (tolower(c) - 'a' + 10));
            }
            else
            {
                goto bad;
            }
            break;
        case CS_DATA: {
            size_t avail = n - i;
            size_t take = avail < b->crem ? avail : (size_t)b->crem;
            int r = deliver(s, ctx, d + i, take, err, errsz);
            if (r != 0)
                return r;
            i += take;
            b->crem -= take;
            if (b->crem == 0)
                b->cs = CS_DATA_END;
            break;
        }
        case CS_DATA_END:
            i++;
            if (c == '\n')
            {
                b->cs = CS_SIZE;
                b->crem = 0;
                b->ndig = 0;
            }
            else if (c != '\r')
            {
                goto bad;
            }
            break;
        case CS_TRAILER:
            i++;
            if (c == '\n')
            {
                if (b->tline == 0)
                {
                    b->cs = CS_END;
                    b->complete = true;
                }
                b->tline = 0;
            }
            else if (c != '\r')
            {
                b->tline++;
            }
            break;
        default:
            b->complete = true;
        }
    }
    return 0;
bad:
    snprintf(err, errsz, "Invalid chunked encoding in response from target server");
    return 502;
}

/* ------------------------------ основная функция ------------------------------ */

/*
 * upstream_fetch — выполняет весь обмен с целевым сервером: соединение, отправка запроса (и
 *   тела), чтение заголовков и тела с таймаутами 10 с; данные по мере поступления отдаёт
 *   получателю (sink). Возвращает 0, UP_ABORT или код ошибки 500/502/504. Единая точка работы с
 *   сервером и для загрузчиков кэша, и для сквозных методов.
 */
int upstream_fetch(const request_t *req, bool shared_get, int body_fd, const sink_t *sink, void *ctx, char *err,
                   size_t errsz)
{
    int fd = -1, rc;
    sbuf_t rq;
    char hb[MAX_HEADER_SIZE];
    char rb[BODY_BUF];
    resp_head_t h;
    bool have_head = false;

    err[0] = '\0';
    rc = connect_upstream(req, &fd, err, errsz);
    if (rc != 0)
        return rc;
    LOGD(fd, req->url, "connected to %s:%d", req->host, req->port);

    /* ---- запрос ---- */
    sb_init(&rq);
    if (build_request(req, shared_get, &rq) != 0)
    {
        sb_free(&rq);
        snprintf(err, errsz, "Out of memory");
        LOGE(fd, req->url, "%s", err);
        close(fd);
        return 500;
    }
    int io = io_send_all(fd, rq.p, rq.len, IO_TIMEOUT_MS);
    sb_free(&rq);
    if (io != 0)
    {
        rc = io_to_code(io, err, errsz, "sending the request to");
        if (rc != UP_ABORT)
            LOGW(fd, req->url, "%s", err);
        goto out;
    }

    /* ---- тело запроса (POST/PUT) ---- */
    if (!shared_get && body_fd >= 0 && req->content_length > 0)
    {
        uint64_t left = (uint64_t)req->content_length;
        size_t pre = req->body_len < left ? req->body_len : (size_t)left;
        if (pre > 0 && (io = io_send_all(fd, req->body, pre, IO_TIMEOUT_MS)) != 0)
        {
            rc = io_to_code(io, err, errsz, "sending the request body to");
            if (rc != UP_ABORT)
                LOGW(fd, req->url, "%s", err);
            goto out;
        }
        left -= pre;
        while (left > 0)
        {
            size_t want = left < sizeof rb ? (size_t)left : sizeof rb;
            ssize_t n = io_recv(body_fd, rb, want, IO_TIMEOUT_MS);
            if (n <= 0)
            {
                snprintf(err, errsz, "Client closed the connection while sending the request body");
                LOGW(body_fd, req->url, "%s", err);
                rc = UP_ABORT;
                goto out;
            }
            if ((io = io_send_all(fd, rb, (size_t)n, IO_TIMEOUT_MS)) != 0)
            {
                rc = io_to_code(io, err, errsz, "sending the request body to");
                if (rc != UP_ABORT)
                    LOGW(fd, req->url, "%s", err);
                goto out;
            }
            left -= (uint64_t)n;
        }
    }

    /* ---- заголовки ответа ---- */
    size_t hl = 0;
    ssize_t head_end;
    for (;;)
    {
        head_end = find_head_end(hb, hl);
        if (head_end >= 0)
            break;
        if (hl == sizeof hb)
        {
            snprintf(err, errsz, "Response headers from target server are too large");
            LOGW(fd, req->url, "%s", err);
            rc = 502;
            goto out;
        }
        ssize_t n = io_recv(fd, hb + hl, sizeof hb - hl, IO_TIMEOUT_MS);
        if (n == 0)
        {
            snprintf(err, errsz,
                     hl ? "Target server closed the connection in the middle of the response headers"
                        : "Target server closed the connection without sending a response");
            LOGW(fd, req->url, "%s", err);
            rc = 502;
            goto out;
        }
        if (n < 0)
        {
            rc = io_to_code((int)n, err, errsz, "reading the response from");
            if (rc != UP_ABORT)
                LOGW(fd, req->url, "%s", err);
            goto out;
        }
        hl += (size_t)n;
    }

    int pr = parse_response_head(hb, (size_t)head_end, &h, err, errsz);
    have_head = true;
    if (pr != 0)
    {
        if (pr == -2)
            snprintf(err, errsz, "Out of memory");
        LOGW(fd, req->url, "%s", err);
        rc = pr == -2 ? 500 : 502;
        goto out;
    }

    body_t b;
    memset(&b, 0, sizeof b);
    bool no_body = strcmp(req->method, "HEAD") == 0 || h.status < 200 || h.status == 204 || h.status == 304;
    if (no_body)
    {
        b.complete = true;
    }
    else if (h.chunked)
    {
        b.mode = M_CHUNK;
    }
    else if (h.clen >= 0)
    {
        b.mode = M_LEN;
        b.remaining = (uint64_t)h.clen;
        b.complete = (h.clen == 0);
    }
    else
    {
        b.mode = M_EOF;
    }

    int sr = sink->on_head(ctx, h.status, h.out.p, h.out.len, h.ctype[0] ? h.ctype : NULL, no_body ? 0 : h.clen);
    if (sr == SINK_ABORT)
    {
        rc = UP_ABORT;
        goto out;
    }
    if (sr == SINK_NOMEM)
    {
        snprintf(err, errsz, "Out of memory");
        LOGE(fd, req->url, "%s", err);
        rc = 500;
        goto out;
    }

    /* ---- тело ---- */
    rc = body_feed(&b, sink, ctx, hb + head_end, hl - (size_t)head_end, err, errsz);
    while (rc == 0 && !b.complete)
    {
        ssize_t n = io_recv(fd, rb, sizeof rb, IO_TIMEOUT_MS);
        if (n == 0)
        {
            if (b.mode == M_EOF)
            {
                b.complete = true;
                break;
            }
            snprintf(err, errsz, "Target server closed the connection before the full response was received");
            LOGW(fd, req->url, "%s", err);
            rc = 502;
            break;
        }
        if (n < 0)
        {
            rc = io_to_code((int)n, err, errsz, "reading the response from");
            if (rc != UP_ABORT)
                LOGW(fd, req->url, "%s", err);
            break;
        }
        rc = body_feed(&b, sink, ctx, rb, (size_t)n, err, errsz);
    }
    if (rc != 0 && rc != UP_ABORT && err[0] != '\0' && rc == 502)
        LOGW(fd, req->url, "%s", err);

out:
    if (have_head)
        sb_free(&h.out);
    close(fd);
    return rc;
}
