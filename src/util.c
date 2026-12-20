#define _GNU_SOURCE
#include "util.h"

#include <errno.h>
#include <poll.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>

static int g_stop_fd = -1;
static atomic_bool g_stopping;

/*
 * now_ms — возвращает монотонное время в миллисекундах. Таймауты и TTL не должны зависеть от
 *   перевода системных часов.
 */
uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

/*
 * io_set_stop_fd — запоминает читающий конец self-pipe остановки. Его слушают все poll(), чтобы
 *   мгновенно реагировать на SIGINT/SIGTERM.
 */
void io_set_stop_fd(int fd)
{
    g_stop_fd = fd;
}
/*
 * io_set_stopping — устанавливает глобальный флаг остановки. Потоки проверяют его в циклах
 *   ожидания и завершаются.
 */
void io_set_stopping(void)
{
    atomic_store(&g_stopping, true);
}
/*
 * io_stopping — возвращает флаг остановки. Проверка «пора заканчивать» из любого потока.
 */
bool io_stopping(void)
{
    return atomic_load(&g_stopping);
}

/*
 * io_wait — ждёт готовности сокета с таймаутом и одновременно следит за сигналом остановки.
 *   Возвращает 1 (готов), IO_TIMEOUT, IO_ERR или IO_STOP. Блокирующее ожидание без холостых
 *   циклов и sleep, с мгновенной реакцией на завершение.
 */
int io_wait(int fd, short events, int timeout_ms)
{
    uint64_t deadline = now_ms() + (uint64_t)timeout_ms;

    for (;;)
    {
        struct pollfd p[2] = {
            {.fd = fd, .events = events},
            {.fd = g_stop_fd, .events = POLLIN},
        };
        uint64_t now = now_ms();
        int left = now >= deadline ? 0 : (int)(deadline - now);
        int r = poll(p, 2, left);

        if (r < 0)
        {
            if (errno == EINTR)
                continue;
            return IO_ERR;
        }
        if (r == 0)
            return IO_TIMEOUT;
        if (p[1].revents)
            return IO_STOP;
        return 1;
    }
}

/*
 * io_recv — читает из неблокирующего сокета, при необходимости ожидая данные. Возвращает число
 *   байт, 0 (EOF) или IO_ERR/IO_TIMEOUT/IO_STOP. Чтение с таймаутом 10 с и прерыванием при
 *   остановке.
 */
ssize_t io_recv(int fd, void *buf, size_t n, int timeout_ms)
{
    for (;;)
    {
        ssize_t r = recv(fd, buf, n, 0);
        if (r >= 0)
            return r;
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
        {
            int w = io_wait(fd, POLLIN, timeout_ms);
            if (w == 1)
                continue;
            return w;
        }
        return IO_ERR;
    }
}

/*
 * io_send_all — отправляет все n байт, при необходимости ожидая готовности сокета. Возвращает 0
 *   или IO_ERR/IO_TIMEOUT/IO_STOP. Запись с таймаутом, без SIGPIPE и без зависания на медленных
 *   клиентах.
 */
int io_send_all(int fd, const void *buf, size_t n, int timeout_ms)
{
    const char *p = buf;

    while (n > 0)
    {
        ssize_t r = send(fd, p, n, MSG_NOSIGNAL);
        if (r > 0)
        {
            p += r;
            n -= (size_t)r;
            continue;
        }
        if (r < 0 && errno == EINTR)
            continue;
        if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            int w = io_wait(fd, POLLOUT, timeout_ms);
            if (w == 1)
                continue;
            return w;
        }
        return IO_ERR;
    }
    return 0;
}

/*
 * sb_init — инициализирует пустой строковый буфер. Подготовка к сборке заголовков и запросов.
 */
void sb_init(sbuf_t *sb)
{
    sb->p = NULL;
    sb->len = sb->cap = 0;
    sb->oom = false;
}

/*
 * sb_reserve — гарантирует место под extra байт (с запасом удваивает); при нехватке памяти
 *   ставит флаг oom. Буфер растёт сам, а ошибки памяти проверяются один раз в конце.
 */
static bool sb_reserve(sbuf_t *sb, size_t extra)
{
    if (sb->oom)
        return false;
    if (sb->len + extra + 1 <= sb->cap)
        return true;
    size_t ncap = sb->cap ? sb->cap : 256;
    while (ncap < sb->len + extra + 1)
        ncap *= 2;
    char *np = realloc(sb->p, ncap);
    if (!np)
    {
        sb->oom = true;
        return false;
    }
    sb->p = np;
    sb->cap = ncap;
    return true;
}

/*
 * sb_append — дописывает n байт в конец буфера. Сборка заголовков и запросов.
 */
void sb_append(sbuf_t *sb, const char *s, size_t n)
{
    if (!sb_reserve(sb, n))
        return;
    memcpy(sb->p + sb->len, s, n);
    sb->len += n;
    sb->p[sb->len] = '\0';
}

/*
 * sb_puts — дописывает C-строку в конец буфера. То же, для строковых литералов.
 */
void sb_puts(sbuf_t *sb, const char *s)
{
    sb_append(sb, s, strlen(s));
}

/*
 * sb_printf — дописывает форматированный текст (как printf) в конец буфера. Удобная сборка
 *   строк вида «Host: %s».
 */
void sb_printf(sbuf_t *sb, const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(NULL, 0, fmt, ap);
    va_end(ap);
    if (n < 0)
    {
        sb->oom = true;
        return;
    }
    if (!sb_reserve(sb, (size_t)n))
        return;
    va_start(ap, fmt);
    vsnprintf(sb->p + sb->len, (size_t)n + 1, fmt, ap);
    va_end(ap);
    sb->len += (size_t)n;
}

/*
 * sb_free — освобождает буфер и сбрасывает его. Нет утечек памяти.
 */
void sb_free(sbuf_t *sb)
{
    free(sb->p);
    sb_init(sb);
}
