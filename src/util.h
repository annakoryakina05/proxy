#ifndef UTIL_H
#define UTIL_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define IO_TIMEOUT_MS 10000   /* таймаут на connect/read/write, мс */
#define MAX_HEADER_SIZE 16384 /* максимальный размер заголовков, байт */

/* Коды ошибок ввода-вывода (отрицательные, чтобы не пересекаться с длиной). */
enum
{
    IO_ERR = -1,
    IO_TIMEOUT = -2,
    IO_STOP = -3
};

uint64_t now_ms(void); /* CLOCK_MONOTONIC, мс */

/* Глобальный «флаг остановки»: читающий конец self-pipe, в который пишет
 * обработчик SIGINT/SIGTERM. Его никто не вычитывает, поэтому он остаётся
 * «готовым к чтению» и будит ВСЕ poll() во всех потоках. */
void io_set_stop_fd(int fd);
void io_set_stopping(void);
bool io_stopping(void);

/* Ждёт готовности fd или сигнала остановки.
 * Возвращает 1 (готов), IO_TIMEOUT, IO_ERR или IO_STOP. */
int io_wait(int fd, short events, int timeout_ms);
/* recv с ожиданием: >0 байт, 0 = EOF, либо IO_ERR/IO_TIMEOUT/IO_STOP. */
ssize_t io_recv(int fd, void *buf, size_t n, int timeout_ms);
/* Отправляет всё: 0 либо IO_ERR/IO_TIMEOUT/IO_STOP. */
int io_send_all(int fd, const void *buf, size_t n, int timeout_ms);

/* Простой растущий строковый буфер (всегда NUL-терминирован, если p != NULL). */
typedef struct
{
    char *p;
    size_t len, cap;
    bool oom;
} sbuf_t;

void sb_init(sbuf_t *sb);
void sb_append(sbuf_t *sb, const char *s, size_t n);
void sb_puts(sbuf_t *sb, const char *s);
void sb_printf(sbuf_t *sb, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
void sb_free(sbuf_t *sb);

#endif
