// log_shim.h: what log.dx cannot do in Dex. Writes records to a file
// descriptor in one locked write each, optionally through a buffer that a
// background thread flushes; formats timestamps and doubles; and keeps the
// counters a sampler needs, shared by every copy of a logger.
#ifndef LOG_SHIM_H
#define LOG_SHIM_H

#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

// Sinks.

typedef struct log_sink {
    int fd;
    int owns; // close fd when freed
    pthread_mutex_t mu;
    char *buf; // NULL when unbuffered
    size_t len, cap;
    int flushMs;
    int stop;
    int threaded;
    pthread_t th;
    pthread_cond_t cv;
    int err; // errno of the last failed write, 0 when none
    struct log_sink *next, *prev;
} log_sink;

static pthread_mutex_t log_shim_registry_mu = PTHREAD_MUTEX_INITIALIZER;
static log_sink *log_shim_registry = NULL;
static pthread_once_t log_shim_once = PTHREAD_ONCE_INIT;
static __thread char log_shim_err[256];

static inline const char *log_shim_last_error(void) {
    return log_shim_err;
}

// Write all n bytes, through short writes and signals. 0, or the errno.
static inline int log_shim_write_all(int fd, const char *p, size_t n) {
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            return errno;
        }
        p += w;
        n -= (size_t)w;
    }
    return 0;
}

// The buffer, written out. The caller holds s->mu.
static inline int log_shim_drain(log_sink *s) {
    if (s->len == 0) return 0;
    int e = log_shim_write_all(s->fd, s->buf, s->len);
    s->len = 0;
    if (e) s->err = e;
    return e;
}

static void log_shim_flush_all(void) {
    pthread_mutex_lock(&log_shim_registry_mu);
    for (log_sink *s = log_shim_registry; s; s = s->next) {
        pthread_mutex_lock(&s->mu);
        log_shim_drain(s);
        pthread_mutex_unlock(&s->mu);
    }
    pthread_mutex_unlock(&log_shim_registry_mu);
}

static void log_shim_at_exit(void) {
    atexit(log_shim_flush_all);
}

static inline log_sink *log_shim_sink_new(int fd, int owns) {
    log_sink *s = (log_sink *)calloc(1, sizeof(log_sink));
    if (!s) return NULL;
    s->fd = fd;
    s->owns = owns;
    pthread_mutex_init(&s->mu, NULL);
    pthread_cond_init(&s->cv, NULL);
    return s;
}

// fd 1 or 2, never closed.
static inline log_sink *log_shim_std(int fd) {
    return log_shim_sink_new(fd, 0);
}

// A file opened for appending, created 0644. NULL when it cannot be opened.
static inline log_sink *log_shim_file(const char *path) {
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd < 0) {
        snprintf(log_shim_err, sizeof log_shim_err, "%s", strerror(errno));
        return NULL;
    }
    log_sink *s = log_shim_sink_new(fd, 1);
    if (!s) close(fd);
    return s;
}

static void *log_shim_flusher(void *arg) {
    log_sink *s = (log_sink *)arg;
    pthread_mutex_lock(&s->mu);
    while (!s->stop) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        long ns = ts.tv_nsec + (long)(s->flushMs % 1000) * 1000000L;
        ts.tv_sec += s->flushMs / 1000 + ns / 1000000000L;
        ts.tv_nsec = ns % 1000000000L;
        pthread_cond_timedwait(&s->cv, &s->mu, &ts);
        log_shim_drain(s);
    }
    pthread_mutex_unlock(&s->mu);
    return NULL;
}

// The same destination as base, through a buffer of bytes that is written out
// when full, every flushMs (0: only when full or flushed), and at exit.
static inline log_sink *log_shim_buffered(log_sink *base, long bytes, int flushMs) {
    int fd = base->fd;
    int owns = 0;
    if (base->owns) {
        fd = fcntl(base->fd, F_DUPFD_CLOEXEC, 0);
        if (fd < 0) {
            snprintf(log_shim_err, sizeof log_shim_err, "%s", strerror(errno));
            return NULL;
        }
        owns = 1;
    }
    log_sink *s = log_shim_sink_new(fd, owns);
    if (!s) {
        if (owns) close(fd);
        return NULL;
    }
    if (bytes < 256) bytes = 256;
    s->cap = (size_t)bytes;
    s->buf = (char *)malloc(s->cap);
    s->flushMs = flushMs;
    pthread_once(&log_shim_once, log_shim_at_exit);
    pthread_mutex_lock(&log_shim_registry_mu);
    s->next = log_shim_registry;
    if (log_shim_registry) log_shim_registry->prev = s;
    log_shim_registry = s;
    pthread_mutex_unlock(&log_shim_registry_mu);
    if (flushMs > 0 && pthread_create(&s->th, NULL, log_shim_flusher, s) == 0) s->threaded = 1;
    return s;
}

// One record, written whole: lines from different threads never interleave.
// 0, or the errno of a failed write.
static inline int log_shim_write(log_sink *s, const char *line, long n) {
    int e = 0;
    pthread_mutex_lock(&s->mu);
    if (!s->buf) {
        e = log_shim_write_all(s->fd, line, (size_t)n);
        if (e) s->err = e;
    } else {
        if (s->len + (size_t)n > s->cap) e = log_shim_drain(s);
        if ((size_t)n > s->cap) {
            int w = log_shim_write_all(s->fd, line, (size_t)n);
            if (w) s->err = e = w;
        } else {
            memcpy(s->buf + s->len, line, (size_t)n);
            s->len += (size_t)n;
        }
    }
    pthread_mutex_unlock(&s->mu);
    return e;
}

static inline int log_shim_flush(log_sink *s) {
    pthread_mutex_lock(&s->mu);
    int e = s->buf ? log_shim_drain(s) : 0;
    if (s->fd > 2) fsync(s->fd);
    pthread_mutex_unlock(&s->mu);
    return e;
}

// The errno of the last failed write, as text, "" when none failed.
static inline const char *log_shim_sink_error(log_sink *s) {
    pthread_mutex_lock(&s->mu);
    int e = s->err;
    pthread_mutex_unlock(&s->mu);
    return e ? strerror(e) : "";
}

static inline void log_shim_sink_free(log_sink *s) {
    if (!s) return;
    if (s->buf) {
        pthread_mutex_lock(&log_shim_registry_mu);
        if (s->prev) s->prev->next = s->next;
        else log_shim_registry = s->next;
        if (s->next) s->next->prev = s->prev;
        pthread_mutex_unlock(&log_shim_registry_mu);
    }
    pthread_mutex_lock(&s->mu);
    s->stop = 1;
    pthread_cond_signal(&s->cv);
    pthread_mutex_unlock(&s->mu);
    if (s->threaded) pthread_join(s->th, NULL);
    if (s->buf) log_shim_drain(s);
    if (s->owns) close(s->fd);
    pthread_cond_destroy(&s->cv);
    pthread_mutex_destroy(&s->mu);
    free(s->buf);
    free(s);
}

// Formatting.

static __thread char log_shim_time_buf[32];
static __thread time_t log_shim_time_sec = -1;

// Now, UTC, to the millisecond: 2026-12-24T10:00:00.123Z. The date and time
// are formatted once a second per thread.
static inline const char *log_shim_now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    if (ts.tv_sec != log_shim_time_sec) {
        struct tm tm;
        gmtime_r(&ts.tv_sec, &tm);
        strftime(log_shim_time_buf, sizeof log_shim_time_buf, "%Y-%m-%dT%H:%M:%S", &tm);
        log_shim_time_sec = ts.tv_sec;
    }
    int ms = (int)(ts.tv_nsec / 1000000L);
    log_shim_time_buf[19] = '.';
    log_shim_time_buf[20] = (char)('0' + ms / 100);
    log_shim_time_buf[21] = (char)('0' + ms / 10 % 10);
    log_shim_time_buf[22] = (char)('0' + ms % 10);
    log_shim_time_buf[23] = 'Z';
    log_shim_time_buf[24] = '\0';
    return log_shim_time_buf;
}

static __thread char log_shim_num_buf[40];

// The shortest decimal that reads back as v; NaN, +Inf and -Inf by name.
static inline const char *log_shim_double(double v) {
    if (isnan(v)) return "NaN";
    if (isinf(v)) return v > 0 ? "+Inf" : "-Inf";
    for (int p = 1; p <= 17; p++) {
        snprintf(log_shim_num_buf, sizeof log_shim_num_buf, "%.*g", p, v);
        if (strtod(log_shim_num_buf, NULL) == v) break;
    }
    return log_shim_num_buf;
}

static inline int log_shim_finite(double v) {
    return isfinite(v) ? 1 : 0;
}

// Sampling: per level and message, the first `first` records of each window of
// perMs are kept, then every `thereafter`-th (none when 0). Counters live in a
// fixed table, so two messages that hash alike share one.

#define LOG_SHIM_SLOTS 4096

typedef struct {
    long count;
    long resetAt;
} log_slot;

typedef struct {
    log_slot slots[LOG_SHIM_SLOTS];
    long first, thereafter, perNs;
    long dropped;
} log_sampler;

static inline log_sampler *log_shim_sampler(int first, int thereafter, long perMs) {
    log_sampler *s = (log_sampler *)calloc(1, sizeof(log_sampler));
    if (!s) return NULL;
    s->first = first;
    s->thereafter = thereafter;
    s->perNs = perMs * 1000000L;
    return s;
}

static inline void log_shim_sampler_free(log_sampler *s) {
    free(s);
}

static inline long log_shim_mono_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec * 1000000000L + ts.tv_nsec;
}

// 1 to keep this record, 0 to drop it.
static inline int log_shim_sample(log_sampler *s, int level, const char *msg, long n) {
    unsigned long h = 1469598103934665603UL ^ (unsigned long)(unsigned)level;
    for (long i = 0; i < n; i++) {
        h ^= (unsigned char)msg[i];
        h *= 1099511628211UL;
    }
    log_slot *slot = &s->slots[h % LOG_SHIM_SLOTS];
    long now = log_shim_mono_ns();
    long reset = __atomic_load_n(&slot->resetAt, __ATOMIC_ACQUIRE);
    if (now >= reset && __atomic_compare_exchange_n(&slot->resetAt, &reset, now + s->perNs, 0, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
        __atomic_store_n(&slot->count, 0, __ATOMIC_RELEASE);
    }
    long c = __atomic_add_fetch(&slot->count, 1, __ATOMIC_ACQ_REL);
    if (c <= s->first || (s->thereafter > 0 && (c - s->first) % s->thereafter == 0)) return 1;
    __atomic_add_fetch(&s->dropped, 1, __ATOMIC_RELAXED);
    return 0;
}

static inline long log_shim_dropped(log_sampler *s) {
    return __atomic_load_n(&s->dropped, __ATOMIC_RELAXED);
}

#endif
