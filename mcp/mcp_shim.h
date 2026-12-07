#ifndef MCP_SHIM_H
#define MCP_SHIM_H

// What MCP's stdio transport needs and the standard library does not give:
//
// - Lines read from this process's stdin that say when the input has ended.
//   io.readLine returns "" both for a blank line and at end of input.
// - Lines written to stdout and flushed at once, and lines written to stderr.
// - A child process with pipes to its stdin and stdout, read a line at a
//   time with a deadline. This is the client's end of stdio.

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <spawn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

extern char **environ;

// This process's own streams.

// The next line from stdin, without its line ending; *eof is set to 1 at end
// of input, and the line is then "".
static inline char *mcp_shim_stdin_line(int *eof) {
    char *line = NULL;
    size_t cap = 0;
    ssize_t n = getline(&line, &cap, stdin);
    if (n < 0) {
        free(line);
        *eof = 1;
        char *empty = (char *)malloc(1);
        empty[0] = '\0';
        return empty;
    }
    *eof = 0;
    while (n > 0 && (line[n - 1] == '\n' || line[n - 1] == '\r')) line[--n] = '\0';
    return line;
}

static pthread_mutex_t mcp_shim_out_mu = PTHREAD_MUTEX_INITIALIZER;

// One line to stdout, flushed. 0, or -1 when stdout is gone.
static inline int mcp_shim_stdout_line(const char *s, long n) {
    pthread_mutex_lock(&mcp_shim_out_mu);
    size_t w = fwrite(s, 1, (size_t)n, stdout);
    int ok = w == (size_t)n && fputc('\n', stdout) != EOF && fflush(stdout) == 0;
    pthread_mutex_unlock(&mcp_shim_out_mu);
    return ok ? 0 : -1;
}

static inline void mcp_shim_stderr_line(const char *s) {
    fprintf(stderr, "%s\n", s);
    fflush(stderr);
}

// A child process.

typedef struct mcp_proc {
    pid_t pid;
    int in;  // the child's stdin, written here
    int out; // the child's stdout, read here
    char *buf;
    size_t len, cap;
    int eof;
    int reaped;
    int status;
    pthread_mutex_t mu;
} mcp_proc;

static inline void mcp_shim_ignore_sigpipe(void) {
    // A child that exits while a line is being written to it would otherwise
    // take this process with it.
    struct sigaction sa;
    if (sigaction(SIGPIPE, NULL, &sa) == 0 && sa.sa_handler == SIG_DFL) {
        signal(SIGPIPE, SIG_IGN);
    }
}

// Start argv, given as its arguments joined by newlines. stderr is
// inherited when errPath is "", discarded when it is "-", else appended to the
// file named. NULL when the program cannot be started; mcp_shim_last_error says why.
static char mcp_shim_err[256];

static inline const char *mcp_shim_last_error(void) {
    return mcp_shim_err;
}

static inline mcp_proc *mcp_shim_spawn(const char *joined, const char *errPath) {
    mcp_shim_ignore_sigpipe();
    size_t n = 1;
    for (const char *p = joined; *p; p++) if (*p == '\n') n++;
    char *copy = strdup(joined);
    char **argv = (char **)calloc(n + 1, sizeof(char *));
    size_t i = 0;
    char *start = copy;
    for (char *p = copy;; p++) {
        if (*p == '\n' || *p == '\0') {
            int end = *p == '\0';
            *p = '\0';
            argv[i++] = start;
            start = p + 1;
            if (end) break;
        }
    }
    argv[i] = NULL;

    int inPipe[2], outPipe[2];
    if (pipe(inPipe) != 0) {
        snprintf(mcp_shim_err, sizeof mcp_shim_err, "pipe: %s", strerror(errno));
        free(argv);
        free(copy);
        return NULL;
    }
    if (pipe(outPipe) != 0) {
        snprintf(mcp_shim_err, sizeof mcp_shim_err, "pipe: %s", strerror(errno));
        close(inPipe[0]);
        close(inPipe[1]);
        free(argv);
        free(copy);
        return NULL;
    }
    // This process's ends must not leak into the child, or the child would never
    // see its stdin close.
    fcntl(inPipe[1], F_SETFD, FD_CLOEXEC);
    fcntl(outPipe[0], F_SETFD, FD_CLOEXEC);

    posix_spawn_file_actions_t fa;
    posix_spawn_file_actions_init(&fa);
    posix_spawn_file_actions_adddup2(&fa, inPipe[0], 0);
    posix_spawn_file_actions_adddup2(&fa, outPipe[1], 1);
    posix_spawn_file_actions_addclose(&fa, inPipe[0]);
    posix_spawn_file_actions_addclose(&fa, outPipe[1]);
    if (errPath[0] == '-' && errPath[1] == '\0') {
        posix_spawn_file_actions_addopen(&fa, 2, "/dev/null", O_WRONLY, 0);
    } else if (errPath[0] != '\0') {
        posix_spawn_file_actions_addopen(&fa, 2, errPath, O_WRONLY | O_CREAT | O_APPEND, 0644);
    }

    pid_t pid;
    int rc = posix_spawnp(&pid, argv[0], &fa, NULL, argv, environ);
    posix_spawn_file_actions_destroy(&fa);
    close(inPipe[0]);
    close(outPipe[1]);
    if (rc != 0) {
        snprintf(mcp_shim_err, sizeof mcp_shim_err, "%s: %s", argv[0], strerror(rc));
        close(inPipe[1]);
        close(outPipe[0]);
        free(argv);
        free(copy);
        return NULL;
    }
    free(argv);
    free(copy);

    mcp_proc *p = (mcp_proc *)calloc(1, sizeof *p);
    p->pid = pid;
    p->in = inPipe[1];
    p->out = outPipe[0];
    p->cap = 4096;
    p->buf = (char *)malloc(p->cap);
    pthread_mutex_init(&p->mu, NULL);
    return p;
}

static inline long mcp_shim_proc_pid(mcp_proc *p) {
    return (long)p->pid;
}

// Requests are written and their replies read under this lock, so threads
// sharing a client take turns.
static inline void mcp_shim_proc_lock(mcp_proc *p) {
    pthread_mutex_lock(&p->mu);
}

static inline void mcp_shim_proc_unlock(mcp_proc *p) {
    pthread_mutex_unlock(&p->mu);
}

// One line to the child. 0, or -1 when its stdin is closed.
static inline int mcp_shim_proc_write(mcp_proc *p, const char *s, long n) {
    if (p->in < 0) return -1;
    size_t total = (size_t)n + 1;
    char *line = (char *)malloc(total);
    memcpy(line, s, (size_t)n);
    line[n] = '\n';
    size_t off = 0;
    while (off < total) {
        ssize_t w = write(p->in, line + off, total - off);
        if (w < 0) {
            if (errno == EINTR) continue;
            free(line);
            return -1;
        }
        off += (size_t)w;
    }
    free(line);
    return 0;
}

static inline long mcp_shim_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

// The next line from the child, waiting up to timeoutMs (forever when it is 0
// or less). *status is 0 for a line, 1 when the time ran out, 2 when the child
// closed its stdout.
static inline char *mcp_shim_proc_read_line(mcp_proc *p, int timeoutMs, int *status) {
    long deadline = timeoutMs > 0 ? mcp_shim_now_ms() + timeoutMs : 0;
    for (;;) {
        char *nl = p->len ? (char *)memchr(p->buf, '\n', p->len) : NULL;
        if (nl) {
            size_t n = (size_t)(nl - p->buf);
            size_t keep = n;
            if (keep > 0 && p->buf[keep - 1] == '\r') keep--;
            char *line = (char *)malloc(keep + 1);
            memcpy(line, p->buf, keep);
            line[keep] = '\0';
            memmove(p->buf, nl + 1, p->len - n - 1);
            p->len -= n + 1;
            *status = 0;
            return line;
        }
        if (p->eof) {
            *status = 2;
            char *empty = (char *)malloc(1);
            empty[0] = '\0';
            return empty;
        }
        int wait = -1;
        if (deadline) {
            long left = deadline - mcp_shim_now_ms();
            if (left <= 0) {
                *status = 1;
                char *empty = (char *)malloc(1);
                empty[0] = '\0';
                return empty;
            }
            wait = (int)left;
        }
        struct pollfd pfd = {p->out, POLLIN, 0};
        int r = poll(&pfd, 1, wait);
        if (r < 0 && errno == EINTR) continue;
        if (r == 0) continue;
        if (p->len + 4096 > p->cap) {
            p->cap = (p->len + 4096) * 2;
            p->buf = (char *)realloc(p->buf, p->cap);
        }
        ssize_t got = read(p->out, p->buf + p->len, p->cap - p->len);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) {
            p->eof = 1;
            continue;
        }
        p->len += (size_t)got;
    }
}

static inline int mcp_shim_proc_reap(mcp_proc *p, int timeoutMs) {
    long deadline = mcp_shim_now_ms() + timeoutMs;
    for (;;) {
        int st;
        pid_t r = waitpid(p->pid, &st, WNOHANG);
        if (r == p->pid || (r < 0 && errno == ECHILD)) {
            p->reaped = 1;
            p->status = r == p->pid ? st : 0;
            return 1;
        }
        if (mcp_shim_now_ms() >= deadline) return 0;
        usleep(10000);
    }
}

// Shut the child down the way the stdio transport asks: close its stdin, wait,
// then SIGTERM, then SIGKILL. Returns its exit code, or -1 if it was killed.
static inline int mcp_shim_proc_stop(mcp_proc *p) {
    if (!p->reaped) {
        if (p->in >= 0) {
            close(p->in);
            p->in = -1;
        }
        if (!mcp_shim_proc_reap(p, 2000)) {
            kill(p->pid, SIGTERM);
            if (!mcp_shim_proc_reap(p, 2000)) {
                kill(p->pid, SIGKILL);
                mcp_shim_proc_reap(p, 5000);
            }
        }
    }
    if (p->out >= 0) {
        close(p->out);
        p->out = -1;
    }
    if (WIFEXITED(p->status)) return WEXITSTATUS(p->status);
    return -1;
}

static inline void mcp_shim_proc_free(mcp_proc *p) {
    if (!p) return;
    mcp_shim_proc_stop(p);
    pthread_mutex_destroy(&p->mu);
    free(p->buf);
    free(p);
}

#endif
