#define _GNU_SOURCE
#include "log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <strings.h>
#include <time.h>

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static atomic_int g_level = LVL_LOG;

static const char *const NAMES[] = {"ERROR", "WARN", "NOTICE", "LOG", "DEBUG"};

/*
 * log_set_level — задаёт минимальную важность сообщений, которые будут выводиться. Уровень
 *   выбирается флагом --log-level.
 */
void log_set_level(log_level_t lvl)
{
    atomic_store(&g_level, (int)lvl);
}

/*
 * log_level_from_name — переводит имя уровня (ERROR, WARN, NOTICE, LOG, DEBUG) в число.
 *   Возвращает 0 при успехе и -1 при неизвестном имени. Разбор флага --log-level.
 */
int log_level_from_name(const char *name, log_level_t *out)
{
    for (int i = 0; i < 5; i++)
    {
        if (strcasecmp(name, NAMES[i]) == 0)
        {
            *out = (log_level_t)i;
            return 0;
        }
    }
    return -1;
}

/*
 * log_msg — печатает строку лога: время, уровень, сокет (fd), URL и текст; запись защищена
 *   мьютексом. Единый потокобезопасный модуль логирования; ошибки фиксируются с идентификатором
 *   сокета и URL.
 */
void log_msg(log_level_t lvl, int fd, const char *url, const char *fmt, ...)
{
    if ((int)lvl > atomic_load(&g_level))
        return;

    char msg[1024];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);

    struct timespec ts;
    struct tm tm;
    char tbuf[32];
    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm);
    strftime(tbuf, sizeof tbuf, "%H:%M:%S", &tm);

    char ctx[320] = "";
    int off = 0;
    if (fd >= 0)
        off += snprintf(ctx + off, sizeof ctx - (size_t)off, " [fd=%d]", fd);
    if (url)
        snprintf(ctx + off, sizeof ctx - (size_t)off, " [url=%.200s]", url);

    pthread_mutex_lock(&g_mu);
    fprintf(stdout, "%s.%03ld %-6s%s %s\n", tbuf, ts.tv_nsec / 1000000, NAMES[lvl], ctx, msg);
    fflush(stdout);
    pthread_mutex_unlock(&g_mu);
}
