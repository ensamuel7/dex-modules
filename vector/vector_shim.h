// vector_shim.h: an HNSW index over float32 vectors, for vector.dx.
//
// Dex hands a vector over one element at a time into a per-thread staging
// buffer (vector_shim_stage), then calls add or search, which read it. Searches
// hold a read lock and run in parallel; adds, removals and compaction hold the
// write lock. Results are copied out into a Hits handle, so nothing a caller
// holds points into the index after the lock is released.
//
// The graph follows Malkov and Yashunin's HNSW: a node's level is drawn from a
// geometric distribution, layer 0 keeps up to 2M links per node, upper layers
// M, and neighbours are chosen with the paper's heuristic (keep a candidate
// only if it is closer to the new node than to any neighbour already kept).
// Removal marks a node deleted: it stays in the graph as a waypoint and is left
// out of results. compact() rebuilds the graph without them.
#ifndef VECTOR_SHIM_H
#define VECTOR_SHIM_H

#include <errno.h>
#include <math.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define VECTOR_SHIM_L2 1
#define VECTOR_SHIM_COSINE 2
#define VECTOR_SHIM_DOT 3

static __thread char vector_shim_err[256];

static inline const char *vector_shim_last_error(void) {
    return vector_shim_err;
}

static void vector_shim_fail(const char *msg) {
    snprintf(vector_shim_err, sizeof vector_shim_err, "%s", msg);
}

// The per-thread staging buffer a vector crosses into C through. A key with a
// destructor frees it when its thread ends.
static __thread float *vector_shim_buf = NULL;
static __thread int vector_shim_buf_cap = 0;
static __thread int vector_shim_buf_len = 0;
static pthread_key_t vector_shim_buf_key;
static pthread_once_t vector_shim_buf_once = PTHREAD_ONCE_INIT;

static void vector_shim_buf_free(void *p) {
    free(p);
}

static void vector_shim_buf_init(void) {
    pthread_key_create(&vector_shim_buf_key, vector_shim_buf_free);
}

static inline int vector_shim_stage_begin(int n) {
    if (n < 0) n = 0;
    if (n > vector_shim_buf_cap) {
        float *b = (float *)realloc(vector_shim_buf, (size_t)n * sizeof(float));
        if (!b) return -1;
        vector_shim_buf = b;
        vector_shim_buf_cap = n;
        pthread_once(&vector_shim_buf_once, vector_shim_buf_init);
        pthread_setspecific(vector_shim_buf_key, b);
    }
    vector_shim_buf_len = n;
    return 0;
}

static inline void vector_shim_stage(int i, double x) {
    if (i >= 0 && i < vector_shim_buf_len) vector_shim_buf[i] = (float)x;
}

static inline double vector_shim_staged(int i) {
    if (i >= 0 && i < vector_shim_buf_len) return (double)vector_shim_buf[i];
    return 0.0;
}

// A double as the shortest text that reads back as the same double.
static __thread char vector_shim_num[40];

static inline const char *vector_shim_format(double d) {
    for (int prec = 1; prec <= 17; prec++) {
        snprintf(vector_shim_num, sizeof vector_shim_num, "%.*g", prec, d);
        if (strtod(vector_shim_num, NULL) == d) break;
    }
    return vector_shim_num;
}

// Distance kernels. The portable ones use eight independent accumulators,
// which the compiler can keep in vector registers without reassociating a
// float sum (which -O3 alone will not do). ARM gets NEON, always present on
// arm64; x86-64 gets AVX2 with FMA when the CPU has them, checked once.
static inline float vector_shim_dot_portable(const float *a, const float *b, int n) {
    float acc[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    int i = 0;
    for (; i + 8 <= n; i += 8) {
        for (int j = 0; j < 8; j++) acc[j] += a[i + j] * b[i + j];
    }
    float s = ((acc[0] + acc[1]) + (acc[2] + acc[3])) + ((acc[4] + acc[5]) + (acc[6] + acc[7]));
    for (; i < n; i++) s += a[i] * b[i];
    return s;
}

static inline float vector_shim_l2sq_portable(const float *a, const float *b, int n) {
    float acc[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    int i = 0;
    for (; i + 8 <= n; i += 8) {
        for (int j = 0; j < 8; j++) {
            float d = a[i + j] - b[i + j];
            acc[j] += d * d;
        }
    }
    float s = ((acc[0] + acc[1]) + (acc[2] + acc[3])) + ((acc[4] + acc[5]) + (acc[6] + acc[7]));
    for (; i < n; i++) {
        float d = a[i] - b[i];
        s += d * d;
    }
    return s;
}

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>

static inline float vector_shim_dot(const float *a, const float *b, int n) {
    float32x4_t s0 = vdupq_n_f32(0), s1 = vdupq_n_f32(0), s2 = vdupq_n_f32(0), s3 = vdupq_n_f32(0);
    int i = 0;
    for (; i + 16 <= n; i += 16) {
        s0 = vfmaq_f32(s0, vld1q_f32(a + i), vld1q_f32(b + i));
        s1 = vfmaq_f32(s1, vld1q_f32(a + i + 4), vld1q_f32(b + i + 4));
        s2 = vfmaq_f32(s2, vld1q_f32(a + i + 8), vld1q_f32(b + i + 8));
        s3 = vfmaq_f32(s3, vld1q_f32(a + i + 12), vld1q_f32(b + i + 12));
    }
    for (; i + 4 <= n; i += 4) s0 = vfmaq_f32(s0, vld1q_f32(a + i), vld1q_f32(b + i));
    float s = vaddvq_f32(vaddq_f32(vaddq_f32(s0, s1), vaddq_f32(s2, s3)));
    for (; i < n; i++) s += a[i] * b[i];
    return s;
}

static inline float vector_shim_l2sq(const float *a, const float *b, int n) {
    float32x4_t s0 = vdupq_n_f32(0), s1 = vdupq_n_f32(0), s2 = vdupq_n_f32(0), s3 = vdupq_n_f32(0);
    int i = 0;
    for (; i + 16 <= n; i += 16) {
        float32x4_t d0 = vsubq_f32(vld1q_f32(a + i), vld1q_f32(b + i));
        float32x4_t d1 = vsubq_f32(vld1q_f32(a + i + 4), vld1q_f32(b + i + 4));
        float32x4_t d2 = vsubq_f32(vld1q_f32(a + i + 8), vld1q_f32(b + i + 8));
        float32x4_t d3 = vsubq_f32(vld1q_f32(a + i + 12), vld1q_f32(b + i + 12));
        s0 = vfmaq_f32(s0, d0, d0);
        s1 = vfmaq_f32(s1, d1, d1);
        s2 = vfmaq_f32(s2, d2, d2);
        s3 = vfmaq_f32(s3, d3, d3);
    }
    for (; i + 4 <= n; i += 4) {
        float32x4_t d = vsubq_f32(vld1q_f32(a + i), vld1q_f32(b + i));
        s0 = vfmaq_f32(s0, d, d);
    }
    float s = vaddvq_f32(vaddq_f32(vaddq_f32(s0, s1), vaddq_f32(s2, s3)));
    for (; i < n; i++) {
        float d = a[i] - b[i];
        s += d * d;
    }
    return s;
}

#elif defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
#include <immintrin.h>

__attribute__((target("avx2,fma"))) static float vector_shim_dot_avx2(const float *a, const float *b, int n) {
    __m256 s0 = _mm256_setzero_ps(), s1 = _mm256_setzero_ps();
    int i = 0;
    for (; i + 16 <= n; i += 16) {
        s0 = _mm256_fmadd_ps(_mm256_loadu_ps(a + i), _mm256_loadu_ps(b + i), s0);
        s1 = _mm256_fmadd_ps(_mm256_loadu_ps(a + i + 8), _mm256_loadu_ps(b + i + 8), s1);
    }
    for (; i + 8 <= n; i += 8) s0 = _mm256_fmadd_ps(_mm256_loadu_ps(a + i), _mm256_loadu_ps(b + i), s0);
    __m256 s = _mm256_add_ps(s0, s1);
    __m128 h = _mm_add_ps(_mm256_castps256_ps128(s), _mm256_extractf128_ps(s, 1));
    h = _mm_add_ps(h, _mm_movehl_ps(h, h));
    h = _mm_add_ss(h, _mm_shuffle_ps(h, h, 1));
    float r = _mm_cvtss_f32(h);
    for (; i < n; i++) r += a[i] * b[i];
    return r;
}

__attribute__((target("avx2,fma"))) static float vector_shim_l2sq_avx2(const float *a, const float *b, int n) {
    __m256 s0 = _mm256_setzero_ps(), s1 = _mm256_setzero_ps();
    int i = 0;
    for (; i + 16 <= n; i += 16) {
        __m256 d0 = _mm256_sub_ps(_mm256_loadu_ps(a + i), _mm256_loadu_ps(b + i));
        __m256 d1 = _mm256_sub_ps(_mm256_loadu_ps(a + i + 8), _mm256_loadu_ps(b + i + 8));
        s0 = _mm256_fmadd_ps(d0, d0, s0);
        s1 = _mm256_fmadd_ps(d1, d1, s1);
    }
    for (; i + 8 <= n; i += 8) {
        __m256 d = _mm256_sub_ps(_mm256_loadu_ps(a + i), _mm256_loadu_ps(b + i));
        s0 = _mm256_fmadd_ps(d, d, s0);
    }
    __m256 s = _mm256_add_ps(s0, s1);
    __m128 h = _mm_add_ps(_mm256_castps256_ps128(s), _mm256_extractf128_ps(s, 1));
    h = _mm_add_ps(h, _mm_movehl_ps(h, h));
    h = _mm_add_ss(h, _mm_shuffle_ps(h, h, 1));
    float r = _mm_cvtss_f32(h);
    for (; i < n; i++) {
        float d = a[i] - b[i];
        r += d * d;
    }
    return r;
}

// 1 when AVX2 and FMA are there, 0 when not, -1 before the first check. A race
// on the first check only repeats it.
static volatile int vector_shim_avx2 = -1;

static inline int vector_shim_has_avx2(void) {
    if (vector_shim_avx2 < 0) {
        __builtin_cpu_init();
        vector_shim_avx2 = __builtin_cpu_supports("avx2") && __builtin_cpu_supports("fma");
    }
    return vector_shim_avx2;
}

static inline float vector_shim_dot(const float *a, const float *b, int n) {
    return vector_shim_has_avx2() ? vector_shim_dot_avx2(a, b, n) : vector_shim_dot_portable(a, b, n);
}

static inline float vector_shim_l2sq(const float *a, const float *b, int n) {
    return vector_shim_has_avx2() ? vector_shim_l2sq_avx2(a, b, n) : vector_shim_l2sq_portable(a, b, n);
}

#else

static inline float vector_shim_dot(const float *a, const float *b, int n) {
    return vector_shim_dot_portable(a, b, n);
}

static inline float vector_shim_l2sq(const float *a, const float *b, int n) {
    return vector_shim_l2sq_portable(a, b, n);
}

#endif

// Scale to unit length; a zero vector stays zero.
static void vector_shim_normalize(float *v, int n) {
    float s = vector_shim_dot(v, v, n);
    if (s > 0) {
        float inv = 1.0f / sqrtf(s);
        for (int i = 0; i < n; i++) v[i] *= inv;
    }
}

typedef struct {
    float d;
    int id;
} vector_shim_pair;

// A binary heap of pairs: max-heap when max is set, else min-heap.
typedef struct {
    vector_shim_pair *a;
    int len, cap, max;
} vector_shim_heap;

static int vector_shim_heap_init(vector_shim_heap *h, int cap, int max) {
    h->a = (vector_shim_pair *)malloc((size_t)(cap > 0 ? cap : 1) * sizeof(vector_shim_pair));
    h->len = 0;
    h->cap = cap > 0 ? cap : 1;
    h->max = max;
    return h->a ? 0 : -1;
}

static inline int vector_shim_before(const vector_shim_heap *h, float x, float y) {
    return h->max ? x > y : x < y;
}

static int vector_shim_heap_push(vector_shim_heap *h, float d, int id) {
    if (h->len == h->cap) {
        int nc = h->cap * 2;
        vector_shim_pair *a = (vector_shim_pair *)realloc(h->a, (size_t)nc * sizeof(vector_shim_pair));
        if (!a) return -1;
        h->a = a;
        h->cap = nc;
    }
    int i = h->len++;
    while (i > 0) {
        int p = (i - 1) / 2;
        if (!vector_shim_before(h, d, h->a[p].d)) break;
        h->a[i] = h->a[p];
        i = p;
    }
    h->a[i].d = d;
    h->a[i].id = id;
    return 0;
}

static vector_shim_pair vector_shim_heap_pop(vector_shim_heap *h) {
    vector_shim_pair top = h->a[0];
    vector_shim_pair last = h->a[--h->len];
    int i = 0;
    for (;;) {
        int l = 2 * i + 1, r = l + 1, best = i;
        float bd = last.d;
        if (l < h->len && vector_shim_before(h, h->a[l].d, bd)) {
            best = l;
            bd = h->a[l].d;
        }
        if (r < h->len && vector_shim_before(h, h->a[r].d, bd)) best = r;
        if (best == i) break;
        h->a[i] = h->a[best];
        i = best;
    }
    if (h->len > 0) h->a[i] = last;
    return top;
}

// Visited marks for one search: a tag per node, cleared by bumping the tag.
typedef struct vector_shim_visited {
    uint16_t *tags;
    int cap;
    uint16_t cur;
    struct vector_shim_visited *next;
} vector_shim_visited;

typedef struct {
    pthread_rwlock_t lock;
    pthread_mutex_t pool_mu;
    vector_shim_visited *pool;
    int dim, metric, m, m0, ef_construction;
    volatile int ef;
    double level_mult;
    uint64_t rng;
    int n, cap, live, max_level, entry;
    float *vecs;
    int *levels;
    int *links0;   // per node: [count, ids...], m0 + 1 ints
    int **upper;   // per node: levels * (m + 1) ints, or NULL
    char **keys;
    char **payloads;
    unsigned char *deleted;
    int *table;    // key hash table of node ids, -1 for empty; power of two
    int table_cap;
} vector_shim_index;

typedef vector_shim_index VxIndex;

static inline float *vector_shim_vec(vector_shim_index *x, int id) {
    return x->vecs + (size_t)id * (size_t)x->dim;
}

static inline float vector_shim_dist(const vector_shim_index *x, const float *a, const float *b) {
    if (x->metric == VECTOR_SHIM_L2) return vector_shim_l2sq(a, b, x->dim);
    if (x->metric == VECTOR_SHIM_COSINE) return 1.0f - vector_shim_dot(a, b, x->dim);
    return -vector_shim_dot(a, b, x->dim);
}

static inline int *vector_shim_links(vector_shim_index *x, int id, int layer) {
    if (layer == 0) return x->links0 + (size_t)id * (size_t)(x->m0 + 1);
    return x->upper[id] + (size_t)(layer - 1) * (size_t)(x->m + 1);
}

static uint64_t vector_shim_hash(const char *s) {
    uint64_t h = 1469598103934665603ULL;
    for (; *s; s++) {
        h ^= (unsigned char)*s;
        h *= 1099511628211ULL;
    }
    return h;
}

static int vector_shim_find(const vector_shim_index *x, const char *key) {
    if (x->table_cap == 0) return -1;
    size_t mask = (size_t)x->table_cap - 1;
    for (size_t i = vector_shim_hash(key) & mask;; i = (i + 1) & mask) {
        int id = x->table[i];
        if (id < 0) return -1;
        if (strcmp(x->keys[id], key) == 0) return id;
    }
}

static int vector_shim_table_put(vector_shim_index *x, int id);

static int vector_shim_table_grow(vector_shim_index *x) {
    int nc = x->table_cap ? x->table_cap * 2 : 64;
    int *t = (int *)malloc((size_t)nc * sizeof(int));
    if (!t) return -1;
    for (int i = 0; i < nc; i++) t[i] = -1;
    int *old = x->table;
    int oc = x->table_cap;
    x->table = t;
    x->table_cap = nc;
    for (int i = 0; i < oc; i++) {
        if (old[i] >= 0) vector_shim_table_put(x, old[i]);
    }
    free(old);
    return 0;
}

static int vector_shim_table_put(vector_shim_index *x, int id) {
    if ((x->live + 1) * 2 > x->table_cap && vector_shim_table_grow(x) != 0) return -1;
    size_t mask = (size_t)x->table_cap - 1;
    size_t i = vector_shim_hash(x->keys[id]) & mask;
    while (x->table[i] >= 0) i = (i + 1) & mask;
    x->table[i] = id;
    return 0;
}

// Linear probing with backward-shift deletion, so no tombstones build up.
static void vector_shim_table_remove(vector_shim_index *x, const char *key) {
    size_t mask = (size_t)x->table_cap - 1;
    size_t i = vector_shim_hash(key) & mask;
    while (x->table[i] >= 0 && strcmp(x->keys[x->table[i]], key) != 0) i = (i + 1) & mask;
    if (x->table[i] < 0) return;
    size_t j = i;
    for (;;) {
        x->table[i] = -1;
        for (;;) {
            j = (j + 1) & mask;
            if (x->table[j] < 0) return;
            size_t home = vector_shim_hash(x->keys[x->table[j]]) & mask;
            // Move j back to i unless its home lies cyclically in (i, j].
            if (i <= j ? (home <= i || home > j) : (home <= i && home > j)) break;
        }
        x->table[i] = x->table[j];
        i = j;
    }
}

static vector_shim_index *vector_shim_alloc(int dim, int metric, int m, int ef_construction, int ef, uint64_t seed) {
    vector_shim_index *x = (vector_shim_index *)calloc(1, sizeof *x);
    if (!x) return NULL;
    pthread_rwlock_init(&x->lock, NULL);
    pthread_mutex_init(&x->pool_mu, NULL);
    x->dim = dim;
    x->metric = metric;
    x->m = m;
    x->m0 = 2 * m;
    x->ef_construction = ef_construction;
    x->ef = ef;
    x->level_mult = 1.0 / log((double)m);
    x->rng = seed ? seed : 0x9E3779B97F4A7C15ULL;
    x->max_level = -1;
    x->entry = -1;
    return x;
}

static inline vector_shim_index *vector_shim_new(int dim, int metric, int m, int ef_construction, int ef, long seed) {
    if (dim <= 0 || dim > 65536) {
        vector_shim_fail("the dimension must be between 1 and 65536");
        return NULL;
    }
    if (metric < VECTOR_SHIM_L2 || metric > VECTOR_SHIM_DOT) {
        vector_shim_fail("unknown metric");
        return NULL;
    }
    if (m < 2 || m > 256 || ef_construction < 1 || ef < 1) {
        vector_shim_fail("m must be between 2 and 256, and ef and efConstruction at least 1");
        return NULL;
    }
    vector_shim_index *x = vector_shim_alloc(dim, metric, m, ef_construction, ef, (uint64_t)seed);
    if (!x) vector_shim_fail("out of memory");
    return x;
}

static void vector_shim_release(vector_shim_index *x) {
    for (int i = 0; i < x->n; i++) {
        free(x->upper[i]);
        free(x->keys[i]);
        free(x->payloads[i]);
    }
    free(x->vecs);
    free(x->levels);
    free(x->links0);
    free(x->upper);
    free(x->keys);
    free(x->payloads);
    free(x->deleted);
    free(x->table);
    while (x->pool) {
        vector_shim_visited *v = x->pool;
        x->pool = v->next;
        free(v->tags);
        free(v);
    }
}

static inline void vector_shim_free(vector_shim_index *x) {
    if (!x) return;
    vector_shim_release(x);
    pthread_rwlock_destroy(&x->lock);
    pthread_mutex_destroy(&x->pool_mu);
    free(x);
}

static int vector_shim_reserve(vector_shim_index *x, int need) {
    if (need <= x->cap) return 0;
    int nc = x->cap ? x->cap : 64;
    while (nc < need) nc *= 2;
    float *v = (float *)realloc(x->vecs, (size_t)nc * (size_t)x->dim * sizeof(float));
    if (!v) return -1;
    x->vecs = v;
    int *lv = (int *)realloc(x->levels, (size_t)nc * sizeof(int));
    if (!lv) return -1;
    x->levels = lv;
    int *l0 = (int *)realloc(x->links0, (size_t)nc * (size_t)(x->m0 + 1) * sizeof(int));
    if (!l0) return -1;
    x->links0 = l0;
    int **up = (int **)realloc(x->upper, (size_t)nc * sizeof(int *));
    if (!up) return -1;
    x->upper = up;
    char **k = (char **)realloc(x->keys, (size_t)nc * sizeof(char *));
    if (!k) return -1;
    x->keys = k;
    char **p = (char **)realloc(x->payloads, (size_t)nc * sizeof(char *));
    if (!p) return -1;
    x->payloads = p;
    unsigned char *d = (unsigned char *)realloc(x->deleted, (size_t)nc);
    if (!d) return -1;
    x->deleted = d;
    x->cap = nc;
    return 0;
}

static vector_shim_visited *vector_shim_visit_get(vector_shim_index *x) {
    pthread_mutex_lock(&x->pool_mu);
    vector_shim_visited *v = x->pool;
    if (v) x->pool = v->next;
    pthread_mutex_unlock(&x->pool_mu);
    if (!v) {
        v = (vector_shim_visited *)calloc(1, sizeof *v);
        if (!v) return NULL;
    }
    if (v->cap < x->n) {
        int nc = x->cap > x->n ? x->cap : x->n;
        uint16_t *t = (uint16_t *)calloc((size_t)nc, sizeof(uint16_t));
        if (!t) {
            free(v->tags);
            free(v);
            return NULL;
        }
        free(v->tags);
        v->tags = t;
        v->cap = nc;
        v->cur = 0;
    }
    if (++v->cur == 0) {
        memset(v->tags, 0, (size_t)v->cap * sizeof(uint16_t));
        v->cur = 1;
    }
    return v;
}

static void vector_shim_visit_put(vector_shim_index *x, vector_shim_visited *v) {
    pthread_mutex_lock(&x->pool_mu);
    v->next = x->pool;
    x->pool = v;
    pthread_mutex_unlock(&x->pool_mu);
}

// Greedy descent through one upper layer: the closest node reachable.
static int vector_shim_greedy(vector_shim_index *x, const float *q, int ep, int layer) {
    float best = vector_shim_dist(x, q, vector_shim_vec(x, ep));
    int changed = 1;
    while (changed) {
        changed = 0;
        int *l = vector_shim_links(x, ep, layer);
        for (int i = 1; i <= l[0]; i++) {
            float d = vector_shim_dist(x, q, vector_shim_vec(x, l[i]));
            if (d < best) {
                best = d;
                ep = l[i];
                changed = 1;
            }
        }
    }
    return ep;
}

// The ef closest nodes to q on one layer, as a max-heap. With skipDeleted,
// deleted nodes are walked through but not returned.
static int vector_shim_search_layer(vector_shim_index *x, const float *q, int ep, int ef, int layer, int skip_deleted,
                                    vector_shim_heap *out) {
    vector_shim_visited *vis = vector_shim_visit_get(x);
    if (!vis) return -1;
    vector_shim_heap cand;
    if (vector_shim_heap_init(&cand, ef * 2 + 8, 0) != 0) {
        vector_shim_visit_put(x, vis);
        return -1;
    }
    float d0 = vector_shim_dist(x, q, vector_shim_vec(x, ep));
    float bound = INFINITY;
    vis->tags[ep] = vis->cur;
    vector_shim_heap_push(&cand, d0, ep);
    if (!(skip_deleted && x->deleted[ep])) {
        vector_shim_heap_push(out, d0, ep);
        bound = d0;
    }
    while (cand.len > 0) {
        vector_shim_pair c = vector_shim_heap_pop(&cand);
        if (c.d > bound && out->len >= ef) break;
        int *l = vector_shim_links(x, c.id, layer);
        for (int i = 1; i <= l[0]; i++) {
            int nb = l[i];
            if (vis->tags[nb] == vis->cur) continue;
            vis->tags[nb] = vis->cur;
            float d = vector_shim_dist(x, q, vector_shim_vec(x, nb));
            if (out->len < ef || d < bound) {
                vector_shim_heap_push(&cand, d, nb);
                if (!(skip_deleted && x->deleted[nb])) {
                    vector_shim_heap_push(out, d, nb);
                    if (out->len > ef) vector_shim_heap_pop(out);
                }
                if (out->len > 0) bound = out->a[0].d;
            }
        }
    }
    free(cand.a);
    vector_shim_visit_put(x, vis);
    return 0;
}

// The paper's neighbour heuristic over candidates sorted nearest first: keep a
// candidate only if it is closer to the base than to every one kept so far.
static int vector_shim_select(vector_shim_index *x, vector_shim_pair *sorted, int n, int limit, int *out) {
    int kept = 0;
    for (int i = 0; i < n && kept < limit; i++) {
        int ok = 1;
        const float *v = vector_shim_vec(x, sorted[i].id);
        for (int j = 0; j < kept; j++) {
            if (vector_shim_dist(x, v, vector_shim_vec(x, out[j])) < sorted[i].d) {
                ok = 0;
                break;
            }
        }
        if (ok) out[kept++] = sorted[i].id;
    }
    return kept;
}

static int vector_shim_pair_cmp(const void *a, const void *b) {
    float x = ((const vector_shim_pair *)a)->d, y = ((const vector_shim_pair *)b)->d;
    return x < y ? -1 : x > y ? 1 : 0;
}

// Give node nb a link to id on a layer, pruning nb's links if they overflow.
static void vector_shim_link_back(vector_shim_index *x, int nb, int id, int layer) {
    int limit = layer == 0 ? x->m0 : x->m;
    int *l = vector_shim_links(x, nb, layer);
    for (int i = 1; i <= l[0]; i++) {
        if (l[i] == id) return;
    }
    if (l[0] < limit) {
        l[++l[0]] = id;
        return;
    }
    vector_shim_pair cand[257 * 2];
    int n = 0;
    const float *base = vector_shim_vec(x, nb);
    for (int i = 1; i <= l[0]; i++) {
        cand[n].id = l[i];
        cand[n++].d = vector_shim_dist(x, base, vector_shim_vec(x, l[i]));
    }
    cand[n].id = id;
    cand[n++].d = vector_shim_dist(x, base, vector_shim_vec(x, id));
    qsort(cand, (size_t)n, sizeof *cand, vector_shim_pair_cmp);
    int kept[512];
    int k = vector_shim_select(x, cand, n, limit, kept);
    l[0] = k;
    for (int i = 0; i < k; i++) l[i + 1] = kept[i];
}

static int vector_shim_random_level(vector_shim_index *x) {
    // xorshift64*, then a uniform double in (0, 1].
    x->rng ^= x->rng >> 12;
    x->rng ^= x->rng << 25;
    x->rng ^= x->rng >> 27;
    uint64_t r = x->rng * 2685821657736338717ULL;
    double u = ((double)(r >> 11) + 1.0) / 9007199254740993.0;
    int level = (int)(-log(u) * x->level_mult);
    return level > 31 ? 31 : level;
}

// Insert a node whose vector, key and payload are already stored at id.
static int vector_shim_connect(vector_shim_index *x, int id, int level) {
    const float *q = vector_shim_vec(x, id);
    vector_shim_links(x, id, 0)[0] = 0;
    if (x->entry < 0) {
        x->entry = id;
        x->max_level = level;
        return 0;
    }
    int ep = x->entry;
    for (int lc = x->max_level; lc > level; lc--) ep = vector_shim_greedy(x, q, ep, lc);
    int top = level < x->max_level ? level : x->max_level;
    for (int lc = top; lc >= 0; lc--) {
        vector_shim_heap w;
        if (vector_shim_heap_init(&w, x->ef_construction + 1, 1) != 0) return -1;
        if (vector_shim_search_layer(x, q, ep, x->ef_construction, lc, 0, &w) != 0) {
            free(w.a);
            return -1;
        }
        // The heap is a max-heap; sort its contents nearest first.
        qsort(w.a, (size_t)w.len, sizeof *w.a, vector_shim_pair_cmp);
        int kept[256];
        int k = vector_shim_select(x, w.a, w.len, x->m, kept);
        int *l = vector_shim_links(x, id, lc);
        l[0] = k;
        for (int i = 0; i < k; i++) {
            l[i + 1] = kept[i];
            vector_shim_link_back(x, kept[i], id, lc);
        }
        if (w.len > 0) ep = w.a[0].id;
        free(w.a);
    }
    if (level > x->max_level) {
        x->max_level = level;
        x->entry = id;
    }
    return 0;
}

// Store a vector (already in final form: normalized for cosine) under key, and
// link it into the graph. Takes ownership of nothing; copies key and payload.
static int vector_shim_insert(vector_shim_index *x, const float *v, const char *key, const char *payload, int level) {
    if (vector_shim_reserve(x, x->n + 1) != 0) return -1;
    int id = x->n;
    memcpy(vector_shim_vec(x, id), v, (size_t)x->dim * sizeof(float));
    x->levels[id] = level;
    x->deleted[id] = 0;
    vector_shim_links(x, id, 0)[0] = 0;
    x->upper[id] = NULL;
    if (level > 0) {
        x->upper[id] = (int *)calloc((size_t)level * (size_t)(x->m + 1), sizeof(int));
        if (!x->upper[id]) return -1;
    }
    x->keys[id] = strdup(key);
    x->payloads[id] = strdup(payload ? payload : "");
    if (!x->keys[id] || !x->payloads[id]) {
        free(x->upper[id]);
        free(x->keys[id]);
        free(x->payloads[id]);
        return -1;
    }
    x->n++;
    if (vector_shim_table_put(x, id) != 0) return -1;
    x->live++;
    return vector_shim_connect(x, id, level);
}

static void vector_shim_mark_deleted(vector_shim_index *x, int id) {
    vector_shim_table_remove(x, x->keys[id]);
    x->deleted[id] = 1;
    x->live--;
}

// Add the staged vector under key, replacing any vector with that key.
static inline int vector_shim_add(vector_shim_index *x, const char *key, const char *payload) {
    if (vector_shim_buf_len != x->dim) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "the vector has %d dimensions, the index %d", vector_shim_buf_len,
                 x->dim);
        return -1;
    }
    float *v = (float *)malloc((size_t)x->dim * sizeof(float));
    if (!v) {
        vector_shim_fail("out of memory");
        return -1;
    }
    memcpy(v, vector_shim_buf, (size_t)x->dim * sizeof(float));
    for (int i = 0; i < x->dim; i++) {
        if (!isfinite(v[i])) {
            free(v);
            vector_shim_fail("the vector holds a NaN or an infinity");
            return -1;
        }
    }
    if (x->metric == VECTOR_SHIM_COSINE) vector_shim_normalize(v, x->dim);
    pthread_rwlock_wrlock(&x->lock);
    int old = vector_shim_find(x, key);
    if (old >= 0) vector_shim_mark_deleted(x, old);
    int rc = vector_shim_insert(x, v, key, payload, vector_shim_random_level(x));
    pthread_rwlock_unlock(&x->lock);
    free(v);
    if (rc != 0) vector_shim_fail("out of memory");
    return rc;
}

static inline int vector_shim_remove(vector_shim_index *x, const char *key) {
    pthread_rwlock_wrlock(&x->lock);
    int id = vector_shim_find(x, key);
    if (id >= 0) vector_shim_mark_deleted(x, id);
    pthread_rwlock_unlock(&x->lock);
    return id >= 0;
}

static inline int vector_shim_has(vector_shim_index *x, const char *key) {
    pthread_rwlock_rdlock(&x->lock);
    int id = vector_shim_find(x, key);
    pthread_rwlock_unlock(&x->lock);
    return id >= 0;
}

static inline long vector_shim_len(vector_shim_index *x) {
    pthread_rwlock_rdlock(&x->lock);
    long n = x->live;
    pthread_rwlock_unlock(&x->lock);
    return n;
}

// Nodes in the graph, deleted ones included: what compact() would reclaim.
static inline long vector_shim_nodes(vector_shim_index *x) {
    pthread_rwlock_rdlock(&x->lock);
    long n = x->n;
    pthread_rwlock_unlock(&x->lock);
    return n;
}

static inline int vector_shim_dim(vector_shim_index *x) {
    return x->dim;
}

static inline int vector_shim_metric(vector_shim_index *x) {
    return x->metric;
}

static inline void vector_shim_set_ef(vector_shim_index *x, int ef) {
    if (ef >= 1) x->ef = ef;
}

static inline int vector_shim_get_ef(vector_shim_index *x) {
    return x->ef;
}

// Copy a stored vector into the staging buffer (normalized, for cosine).
// Returns its dimension, or -1 when there is no such key.
static inline int vector_shim_get(vector_shim_index *x, const char *key) {
    pthread_rwlock_rdlock(&x->lock);
    int id = vector_shim_find(x, key);
    int rc = -1;
    if (id >= 0 && vector_shim_stage_begin(x->dim) == 0) {
        memcpy(vector_shim_buf, vector_shim_vec(x, id), (size_t)x->dim * sizeof(float));
        rc = x->dim;
    }
    pthread_rwlock_unlock(&x->lock);
    return rc;
}

static inline char *vector_shim_payload(vector_shim_index *x, const char *key) {
    pthread_rwlock_rdlock(&x->lock);
    int id = vector_shim_find(x, key);
    char *p = strdup(id >= 0 ? x->payloads[id] : "");
    pthread_rwlock_unlock(&x->lock);
    return p;
}

// Search results, copied out of the index.
typedef struct {
    int n;
    char **keys;
    char **payloads;
    float *dists;
} vector_shim_hits;

typedef vector_shim_hits VxHits;

static inline void vector_shim_hits_free(vector_shim_hits *h) {
    if (!h) return;
    for (int i = 0; i < h->n; i++) {
        free(h->keys[i]);
        free(h->payloads[i]);
    }
    free(h->keys);
    free(h->payloads);
    free(h->dists);
    free(h);
}

static inline int vector_shim_hits_len(vector_shim_hits *h) {
    return h->n;
}

static inline const char *vector_shim_hits_key(vector_shim_hits *h, int i) {
    return i >= 0 && i < h->n ? h->keys[i] : "";
}

static inline const char *vector_shim_hits_payload(vector_shim_hits *h, int i) {
    return i >= 0 && i < h->n ? h->payloads[i] : "";
}

// The distance as callers know it: euclidean for L2, 1 - cosine similarity
// for cosine, the negated inner product for dot. The same as pgvector's
// <->, <=> and <#>.
static inline double vector_shim_hits_distance(vector_shim_hits *h, int i) {
    return i >= 0 && i < h->n ? (double)h->dists[i] : 0.0;
}

// The k nearest to the staged vector: through the graph with this ef (0 for
// the index's own), or by comparing with every vector when exact is set.
static inline vector_shim_hits *vector_shim_search(vector_shim_index *x, int k, int ef, int exact) {
    if (vector_shim_buf_len != x->dim) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "the query has %d dimensions, the index %d", vector_shim_buf_len,
                 x->dim);
        return NULL;
    }
    if (k < 0) k = 0;
    float *q = (float *)malloc((size_t)x->dim * sizeof(float));
    vector_shim_hits *h = (vector_shim_hits *)calloc(1, sizeof *h);
    vector_shim_heap top;
    top.a = NULL;
    if (!q || !h) goto oom;
    memcpy(q, vector_shim_buf, (size_t)x->dim * sizeof(float));
    if (x->metric == VECTOR_SHIM_COSINE) vector_shim_normalize(q, x->dim);
    if (ef <= 0) ef = x->ef;
    if (ef < k) ef = k;

    pthread_rwlock_rdlock(&x->lock);
    if (vector_shim_heap_init(&top, (exact ? k : ef) + 1, 1) != 0) {
        pthread_rwlock_unlock(&x->lock);
        goto oom;
    }
    int rc = 0;
    if (k > 0 && x->live > 0) {
        if (exact) {
            for (int i = 0; i < x->n; i++) {
                if (x->deleted[i]) continue;
                float d = vector_shim_dist(x, q, vector_shim_vec(x, i));
                if (top.len < k) {
                    vector_shim_heap_push(&top, d, i);
                } else if (d < top.a[0].d) {
                    vector_shim_heap_pop(&top);
                    vector_shim_heap_push(&top, d, i);
                }
            }
        } else {
            int ep = x->entry;
            for (int lc = x->max_level; lc > 0; lc--) ep = vector_shim_greedy(x, q, ep, lc);
            rc = vector_shim_search_layer(x, q, ep, ef, 0, 1, &top);
            while (top.len > k) vector_shim_heap_pop(&top);
        }
    }
    if (rc == 0) {
        int n = top.len;
        h->keys = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
        h->payloads = (char **)calloc((size_t)(n > 0 ? n : 1), sizeof(char *));
        h->dists = (float *)calloc((size_t)(n > 0 ? n : 1), sizeof(float));
        if (!h->keys || !h->payloads || !h->dists) rc = -1;
        // Popping a max-heap gives the farthest first; fill from the back.
        for (int i = n - 1; rc == 0 && i >= 0; i--) {
            vector_shim_pair p = vector_shim_heap_pop(&top);
            h->keys[i] = strdup(x->keys[p.id]);
            h->payloads[i] = strdup(x->payloads[p.id]);
            if (!h->keys[i] || !h->payloads[i]) rc = -1;
            float d = p.d;
            if (x->metric == VECTOR_SHIM_L2) d = sqrtf(d > 0 ? d : 0);
            h->dists[i] = d;
            h->n++;
        }
    }
    pthread_rwlock_unlock(&x->lock);
    free(top.a);
    free(q);
    if (rc != 0) {
        vector_shim_hits_free(h);
        vector_shim_fail("out of memory");
        return NULL;
    }
    return h;

oom:
    free(q);
    free(h);
    vector_shim_fail("out of memory");
    return NULL;
}

// Rebuild the graph from the live vectors, dropping deleted ones.
static inline int vector_shim_compact(vector_shim_index *x) {
    pthread_rwlock_wrlock(&x->lock);
    vector_shim_index *y = vector_shim_alloc(x->dim, x->metric, x->m, x->ef_construction, x->ef, x->rng);
    int rc = y ? 0 : -1;
    for (int i = 0; rc == 0 && i < x->n; i++) {
        if (x->deleted[i]) continue;
        rc = vector_shim_insert(y, vector_shim_vec(x, i), x->keys[i], x->payloads[i], x->levels[i]);
    }
    if (rc == 0) {
        // Swap the contents; the locks and the visited pool stay with x.
        vector_shim_release(x);
        x->pool = NULL;
        x->n = y->n;
        x->cap = y->cap;
        x->live = y->live;
        x->max_level = y->max_level;
        x->entry = y->entry;
        x->vecs = y->vecs;
        x->levels = y->levels;
        x->links0 = y->links0;
        x->upper = y->upper;
        x->keys = y->keys;
        x->payloads = y->payloads;
        x->deleted = y->deleted;
        x->table = y->table;
        x->table_cap = y->table_cap;
        x->pool = y->pool;
        pthread_rwlock_destroy(&y->lock);
        pthread_mutex_destroy(&y->pool_mu);
        free(y);
    } else if (y) {
        vector_shim_free(y);
        vector_shim_fail("out of memory");
    }
    pthread_rwlock_unlock(&x->lock);
    return rc;
}

// Saving and loading. The file is the graph as it is in memory, in this
// machine's byte order, after an 8-byte magic and a version.
static const char vector_shim_magic[8] = {'D', 'X', 'V', 'E', 'C', 'T', 'O', 'R'};
#define VECTOR_SHIM_FORMAT 1

static int vector_shim_w(FILE *f, const void *p, size_t n) {
    return fwrite(p, 1, n, f) == n ? 0 : -1;
}

static int vector_shim_wstr(FILE *f, const char *s) {
    int32_t n = (int32_t)strlen(s);
    return vector_shim_w(f, &n, 4) || vector_shim_w(f, s, (size_t)n);
}

static inline int vector_shim_save(vector_shim_index *x, const char *path) {
    size_t plen = strlen(path);
    char *tmp = (char *)malloc(plen + 16);
    if (!tmp) {
        vector_shim_fail("out of memory");
        return -1;
    }
    snprintf(tmp, plen + 16, "%s.tmp%d", path, (int)(uintptr_t)tmp % 100000);
    FILE *f = fopen(tmp, "wb");
    if (!f) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "cannot write %s: %s", tmp, strerror(errno));
        free(tmp);
        return -1;
    }
    pthread_rwlock_rdlock(&x->lock);
    int32_t hdr[10] = {VECTOR_SHIM_FORMAT, x->dim, x->metric, x->m, x->ef_construction, x->ef,
                       x->n, x->max_level, x->entry, 0};
    int rc = vector_shim_w(f, vector_shim_magic, 8) || vector_shim_w(f, hdr, sizeof hdr) || vector_shim_w(f, &x->rng, 8);
    for (int i = 0; rc == 0 && i < x->n; i++) {
        int32_t lv = x->levels[i];
        rc = vector_shim_w(f, &x->deleted[i], 1) || vector_shim_w(f, &lv, 4) || vector_shim_wstr(f, x->keys[i]) ||
             vector_shim_wstr(f, x->payloads[i]) ||
             vector_shim_w(f, vector_shim_vec(x, i), (size_t)x->dim * sizeof(float)) ||
             vector_shim_w(f, vector_shim_links(x, i, 0), (size_t)(x->m0 + 1) * sizeof(int));
        if (rc == 0 && lv > 0) rc = vector_shim_w(f, x->upper[i], (size_t)lv * (size_t)(x->m + 1) * sizeof(int));
    }
    pthread_rwlock_unlock(&x->lock);
    if (fflush(f) != 0) rc = -1;
    if (fclose(f) != 0) rc = -1;
    if (rc == 0 && rename(tmp, path) != 0) rc = -1;
    if (rc != 0) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "cannot write %s: %s", path, strerror(errno));
        remove(tmp);
    }
    free(tmp);
    return rc;
}

static int vector_shim_r(FILE *f, void *p, size_t n) {
    return fread(p, 1, n, f) == n ? 0 : -1;
}

static char *vector_shim_rstr(FILE *f) {
    int32_t n;
    if (vector_shim_r(f, &n, 4) != 0 || n < 0 || n > (1 << 28)) return NULL;
    char *s = (char *)malloc((size_t)n + 1);
    if (!s) return NULL;
    if (vector_shim_r(f, s, (size_t)n) != 0) {
        free(s);
        return NULL;
    }
    s[n] = 0;
    return s;
}

static inline vector_shim_index *vector_shim_load(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "cannot read %s: %s", path, strerror(errno));
        return NULL;
    }
    char magic[8];
    int32_t hdr[10];
    uint64_t rng;
    vector_shim_index *x = NULL;
    if (vector_shim_r(f, magic, 8) != 0 || memcmp(magic, vector_shim_magic, 8) != 0 || vector_shim_r(f, hdr, sizeof hdr) != 0 ||
        vector_shim_r(f, &rng, 8) != 0 || hdr[0] != VECTOR_SHIM_FORMAT) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "%s is not a vector index this version can read", path);
        fclose(f);
        return NULL;
    }
    int dim = hdr[1], metric = hdr[2], m = hdr[3], efc = hdr[4], ef = hdr[5], n = hdr[6];
    if (dim <= 0 || dim > 65536 || metric < 1 || metric > 3 || m < 2 || m > 256 || efc < 1 || ef < 1 || n < 0 ||
        (n == 0 ? hdr[8] != -1 : (hdr[8] < 0 || hdr[8] >= n)) || hdr[7] < -1 || hdr[7] > 31) {
        snprintf(vector_shim_err, sizeof vector_shim_err, "%s has a corrupt header", path);
        fclose(f);
        return NULL;
    }
    x = vector_shim_alloc(dim, metric, m, efc, ef, rng);
    int rc = (!x || vector_shim_reserve(x, n > 0 ? n : 1) != 0) ? -1 : 0;
    for (int i = 0; rc == 0 && i < n; i++) {
        int32_t lv;
        unsigned char del;
        x->upper[i] = NULL;
        x->keys[i] = NULL;
        x->payloads[i] = NULL;
        x->n = i + 1;
        if (vector_shim_r(f, &del, 1) != 0 || vector_shim_r(f, &lv, 4) != 0 || lv < 0 || lv > 31) {
            rc = -1;
            break;
        }
        x->deleted[i] = del ? 1 : 0;
        x->levels[i] = lv;
        x->keys[i] = vector_shim_rstr(f);
        x->payloads[i] = vector_shim_rstr(f);
        if (!x->keys[i] || !x->payloads[i] ||
            vector_shim_r(f, vector_shim_vec(x, i), (size_t)dim * sizeof(float)) != 0 ||
            vector_shim_r(f, vector_shim_links(x, i, 0), (size_t)(x->m0 + 1) * sizeof(int)) != 0) {
            rc = -1;
            break;
        }
        if (lv > 0) {
            x->upper[i] = (int *)malloc((size_t)lv * (size_t)(m + 1) * sizeof(int));
            if (!x->upper[i] || vector_shim_r(f, x->upper[i], (size_t)lv * (size_t)(m + 1) * sizeof(int)) != 0) rc = -1;
        }
    }
    // Every link must name a node, within its layer's limit.
    for (int i = 0; rc == 0 && i < n; i++) {
        for (int lc = 0; rc == 0 && lc <= x->levels[i]; lc++) {
            int *l = vector_shim_links(x, i, lc);
            if (l[0] < 0 || l[0] > (lc == 0 ? x->m0 : m)) rc = -1;
            for (int j = 1; rc == 0 && j <= l[0]; j++) {
                if (l[j] < 0 || l[j] >= n || x->levels[l[j]] < lc) rc = -1;
            }
        }
    }
    if (rc == 0) {
        x->max_level = hdr[7];
        x->entry = hdr[8];
        if ((n == 0) != (x->entry < 0) || (n > 0 && x->levels[x->entry] != x->max_level)) rc = -1;
    }
    for (int i = 0; rc == 0 && i < n; i++) {
        if (x->deleted[i]) continue;
        if (vector_shim_find(x, x->keys[i]) >= 0 || vector_shim_table_put(x, i) != 0) rc = -1;
        else x->live++;
    }
    fclose(f);
    if (rc != 0) {
        if (x) vector_shim_free(x);
        snprintf(vector_shim_err, sizeof vector_shim_err, "%s is truncated or corrupt", path);
        return NULL;
    }
    return x;
}

#endif
