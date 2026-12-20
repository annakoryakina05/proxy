#ifndef LOG_H
#define LOG_H

/* Уровни важности: чем меньше число, тем важнее сообщение. */
typedef enum
{
    LVL_ERROR = 0,
    LVL_WARN,
    LVL_NOTICE,
    LVL_LOG,
    LVL_DEBUG
} log_level_t;

void log_set_level(log_level_t lvl);
int log_level_from_name(const char *name, log_level_t *out);

/* fd  — идентификатор проблемного сокета (или -1), url — URL запроса (или NULL). */
void log_msg(log_level_t lvl, int fd, const char *url, const char *fmt, ...) __attribute__((format(printf, 4, 5)));

#define LOGE(fd, url, ...) log_msg(LVL_ERROR, (fd), (url), __VA_ARGS__)
#define LOGW(fd, url, ...) log_msg(LVL_WARN, (fd), (url), __VA_ARGS__)
#define LOGN(...) log_msg(LVL_NOTICE, -1, NULL, __VA_ARGS__)
#define LOGL(fd, url, ...) log_msg(LVL_LOG, (fd), (url), __VA_ARGS__)
#define LOGD(fd, url, ...) log_msg(LVL_DEBUG, (fd), (url), __VA_ARGS__)

#endif
