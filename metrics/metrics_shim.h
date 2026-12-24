// metrics_shim.h: the storage behind metrics.dx. A store is a growing array
// of 64-bit cells, each updated atomically, so a metric is incremented from
// any thread without a lock. Cells live in fixed chunks that never move, so a
// cell handed out stays valid while the store grows. The store also carries the
// mutex that guards the registry's own bookkeeping, which lives in Dex arrays.
#ifndef METRICS_SHIM_H
#define METRICS_SHIM_H

#include <math.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <mach/mach.h>
#endif

#define METRICS_CHUNK_BITS 12
#define METRICS_CHUNK (1 << METRICS_CHUNK_BITS)
#define METRICS_MAX_CHUNKS 4096 // 16M cells

typedef struct metrics_store {
    _Atomic(_Atomic uint64_t *) chunks[METRICS_MAX_CHUNKS];
    long used;
    pthread_mutex_t mu;
} metrics_store;

static inline metrics_store *metrics_shim_store_new(void) {
    // Out of memory before the first metric: nothing else would work either.
    metrics_store *s = (metrics_store *)calloc(1, sizeof(metrics_store));
    if (s == NULL) {
        abort();
    }
    pthread_mutex_init(&s->mu, NULL);
    return s;
}

static inline void metrics_shim_store_free(metrics_store *s) {
    if (s == NULL) {
        return;
    }
    for (int i = 0; i < METRICS_MAX_CHUNKS; i++) {
        free((void *)atomic_load(&s->chunks[i]));
    }
    pthread_mutex_destroy(&s->mu);
    free(s);
}

static inline void metrics_shim_lock(metrics_store *s) {
    pthread_mutex_lock(&s->mu);
}

static inline void metrics_shim_unlock(metrics_store *s) {
    pthread_mutex_unlock(&s->mu);
}

// Reserve n consecutive cells, all zero, and return the first one's index; -1
// when the store is full. Call it with the lock held. A run never spans two
// chunks, so a series' cells are always next to each other.
static inline long metrics_shim_alloc(metrics_store *s, long n) {
    if (n <= 0 || n > METRICS_CHUNK) {
        return -1;
    }
    long at = s->used;
    if ((at & (METRICS_CHUNK - 1)) + n > METRICS_CHUNK) {
        at = (at + METRICS_CHUNK - 1) & ~(long)(METRICS_CHUNK - 1);
    }
    long last = at + n - 1;
    if ((last >> METRICS_CHUNK_BITS) >= METRICS_MAX_CHUNKS) {
        return -1;
    }
    for (long c = at >> METRICS_CHUNK_BITS; c <= last >> METRICS_CHUNK_BITS; c++) {
        if (atomic_load(&s->chunks[c]) == NULL) {
            _Atomic uint64_t *chunk = (_Atomic uint64_t *)calloc(METRICS_CHUNK, sizeof(uint64_t));
            if (chunk == NULL) {
                return -1;
            }
            atomic_store_explicit(&s->chunks[c], chunk, memory_order_release);
        }
    }
    s->used = last + 1;
    return at;
}

static inline _Atomic uint64_t *metrics_cell(metrics_store *s, long i) {
    _Atomic uint64_t *chunk = atomic_load_explicit(&s->chunks[i >> METRICS_CHUNK_BITS], memory_order_acquire);
    return &chunk[i & (METRICS_CHUNK - 1)];
}

static inline uint64_t metrics_bits(double v) {
    uint64_t b;
    memcpy(&b, &v, sizeof b);
    return b;
}

static inline double metrics_double(uint64_t b) {
    double v;
    memcpy(&v, &b, sizeof v);
    return v;
}

// Cells holding a double: counters, gauges, histogram sums.
static inline void metrics_shim_add(metrics_store *s, long i, double v) {
    _Atomic uint64_t *c = metrics_cell(s, i);
    uint64_t old = atomic_load_explicit(c, memory_order_relaxed);
    while (!atomic_compare_exchange_weak_explicit(c, &old, metrics_bits(metrics_double(old) + v), memory_order_relaxed,
                                                  memory_order_relaxed)) {
    }
}

static inline void metrics_shim_set(metrics_store *s, long i, double v) {
    atomic_store_explicit(metrics_cell(s, i), metrics_bits(v), memory_order_relaxed);
}

static inline double metrics_shim_get(metrics_store *s, long i) {
    return metrics_double(atomic_load_explicit(metrics_cell(s, i), memory_order_relaxed));
}

// Cells holding a count: histogram buckets. One fetch-add, no retry loop.
static inline void metrics_shim_count(metrics_store *s, long i) {
    atomic_fetch_add_explicit(metrics_cell(s, i), 1, memory_order_relaxed);
}

static inline long metrics_shim_counted(metrics_store *s, long i) {
    return (long)atomic_load_explicit(metrics_cell(s, i), memory_order_relaxed);
}

// A sample value as the text format writes it: the shortest form that reads
// back as the same double, and +Inf, -Inf and NaN.
static inline const char *metrics_shim_format(double v) {
    static _Thread_local char buf[40];
    if (isnan(v)) {
        return "NaN";
    }
    if (isinf(v)) {
        return v > 0 ? "+Inf" : "-Inf";
    }
    if (v == 0) {
        return "0";
    }
    if (fabs(v) < 1e15 && v == (double)(long long)v) {
        snprintf(buf, sizeof buf, "%lld", (long long)v);
        return buf;
    }
    for (int p = 15; p <= 17; p++) {
        snprintf(buf, sizeof buf, "%.*g", p, v);
        if (strtod(buf, NULL) == v) {
            break;
        }
    }
    return buf;
}

static inline double metrics_shim_inf(int sign) {
    return sign < 0 ? -INFINITY : INFINITY;
}

static inline double metrics_shim_nan(void) {
    return NAN;
}

static inline int metrics_shim_is_finite(double v) {
    return isfinite(v) ? 1 : 0;
}

// Seconds since the epoch, with the fraction.
static inline double metrics_shim_now(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (double)tv.tv_sec + (double)tv.tv_usec / 1e6;
}

// This process's user and system CPU time, in seconds.
static inline double metrics_shim_cpu_seconds(void) {
    struct rusage ru;
    if (getrusage(RUSAGE_SELF, &ru) != 0) {
        return 0;
    }
    return (double)ru.ru_utime.tv_sec + (double)ru.ru_utime.tv_usec / 1e6 + (double)ru.ru_stime.tv_sec +
           (double)ru.ru_stime.tv_usec / 1e6;
}

// This process's resident memory now, in bytes; 0 when it cannot be read.
static inline double metrics_shim_rss(void) {
#if defined(__APPLE__)
    mach_task_basic_info_data_t info;
    mach_msg_type_number_t n = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, (task_info_t)&info, &n) != KERN_SUCCESS) {
        return 0;
    }
    return (double)info.resident_size;
#else
    FILE *f = fopen("/proc/self/statm", "r");
    if (f == NULL) {
        return 0;
    }
    long pages = 0, resident = 0;
    int got = fscanf(f, "%ld %ld", &pages, &resident);
    fclose(f);
    if (got != 2) {
        return 0;
    }
    return (double)resident * (double)sysconf(_SC_PAGESIZE);
#endif
}

#endif
