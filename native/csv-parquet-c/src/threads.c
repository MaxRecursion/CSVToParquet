/*
 * Portable threads and the ordered parallel scheduler.
 *
 * Workers take task indices in order and run them concurrently; the calling thread hands finished results to the
 * consumer strictly in index order, so output is deterministic. At most `window` results are outstanding, which bounds
 * memory. When a task fails, tasks after it stop early, but tasks before it still finish, so the error reported is the
 * one a serial loop would have hit first. Only the calling thread invokes the host's cancellation callback.
 */
#if !defined(_WIN32) && !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#endif
#if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#define _DARWIN_C_SOURCE /* sysconf(_SC_NPROCESSORS_ONLN) */
#endif

#include "cp.h"

#if defined(_WIN32)
#include <windows.h>
typedef SRWLOCK cp_mutex;
typedef CONDITION_VARIABLE cp_cond;
typedef HANDLE cp_thread;
static void mutex_init(cp_mutex *m) { InitializeSRWLock(m); }
static void mutex_destroy(cp_mutex *m) { (void)m; }
static void mutex_lock(cp_mutex *m) { AcquireSRWLockExclusive(m); }
static void mutex_unlock(cp_mutex *m) { ReleaseSRWLockExclusive(m); }
static void cond_init(cp_cond *c) { InitializeConditionVariable(c); }
static void cond_destroy(cp_cond *c) { (void)c; }
static void cond_broadcast(cp_cond *c) { WakeAllConditionVariable(c); }
static void cond_wait(cp_cond *c, cp_mutex *m) { SleepConditionVariableSRW(c, m, INFINITE, 0); }
static void cond_wait_ms(cp_cond *c, cp_mutex *m, unsigned ms) { SleepConditionVariableSRW(c, m, ms, 0); }
static uint64_t now_ms(void) { return GetTickCount64(); }
#else
#include <errno.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>
typedef pthread_mutex_t cp_mutex;
typedef pthread_cond_t cp_cond;
typedef pthread_t cp_thread;
static void mutex_init(cp_mutex *m) { pthread_mutex_init(m, NULL); }
static void mutex_destroy(cp_mutex *m) { pthread_mutex_destroy(m); }
static void mutex_lock(cp_mutex *m) { pthread_mutex_lock(m); }
static void mutex_unlock(cp_mutex *m) { pthread_mutex_unlock(m); }
static void cond_init(cp_cond *c) { pthread_cond_init(c, NULL); }
static void cond_destroy(cp_cond *c) { pthread_cond_destroy(c); }
static void cond_broadcast(cp_cond *c) { pthread_cond_broadcast(c); }
static void cond_wait(cp_cond *c, cp_mutex *m) { pthread_cond_wait(c, m); }
static void cond_wait_ms(cp_cond *c, cp_mutex *m, unsigned ms) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    pthread_cond_timedwait(c, m, &ts);
}
static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}
#endif

#if defined(_MSC_VER)
#define LOAD_SIZE(x) (*(volatile size_t *)&(x))
#define LOAD_INT(x) (*(volatile int *)&(x))
#define STORE_SIZE(x, v) (*(volatile size_t *)&(x) = (v))
#define STORE_INT(x, v) (*(volatile int *)&(x) = (v))
#else
#define LOAD_SIZE(x) __atomic_load_n(&(x), __ATOMIC_RELAXED)
#define LOAD_INT(x) __atomic_load_n(&(x), __ATOMIC_RELAXED)
#define STORE_SIZE(x, v) __atomic_store_n(&(x), (v), __ATOMIC_RELAXED)
#define STORE_INT(x, v) __atomic_store_n(&(x), (v), __ATOMIC_RELAXED)
#endif

struct cp_stop {
    int stop;     /* cancelled, or the consumer failed */
    size_t limit; /* lowest failing task index, SIZE_MAX if none */
};

int cp_stop_requested(const cp_stop *s, size_t index) {
    return LOAD_INT(((cp_stop *)s)->stop) || LOAD_SIZE(((cp_stop *)s)->limit) < index;
}

int cp_cpu_count(void) {
    long n;
#if defined(_WIN32)
    n = (long)GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
#else
    n = sysconf(_SC_NPROCESSORS_ONLN);
#endif
    if (n < 1) n = 1;
    if (n > 256) n = 256;
    return (int)n;
}

int cp_poll_cancel(cp_cancel *c) {
    if (c == NULL) return 0;
    if (!c->cancelled && c->fn != NULL && c->fn(c->context) != 0) c->cancelled = 1;
    return c->cancelled;
}

enum { SLOT_EMPTY = 0, SLOT_DONE, SLOT_SKIPPED, SLOT_FAILED };

typedef struct sched {
    size_t n, window;
    cp_task_fn task;
    void *ctx;
    void **results;
    unsigned char *state;
    size_t next_task, next_consume;
    size_t err_index;
    cp_error err;
    int active;
    cp_stop stop;
    cp_mutex lock;
    cp_cond work, done;
} sched;

typedef struct worker_arg {
    sched *s;
    int id;
} worker_arg;

static void worker_loop(sched *s, int id) {
    mutex_lock(&s->lock);
    for (;;) {
        while (!s->stop.stop && s->next_task < s->n && s->next_task >= s->next_consume + s->window &&
               s->next_task <= s->err_index)
            cond_wait(&s->work, &s->lock);
        if (s->stop.stop || s->next_task >= s->n || s->next_task > s->err_index) break;
        size_t i = s->next_task++;
        mutex_unlock(&s->lock);

        void *result = NULL;
        cp_error e;
        e.code = CP_OK;
        e.msg[0] = 0;
        int rc = s->task(s->ctx, i, id, &s->stop, &result, &e);

        mutex_lock(&s->lock);
        size_t slot = i % s->window;
        if (rc == CP_OK) {
            s->results[slot] = result;
            s->state[slot] = SLOT_DONE;
        } else if (rc == CP_CANCELLED) {
            s->state[slot] = SLOT_SKIPPED;
        } else {
            s->state[slot] = SLOT_FAILED;
            if (i < s->err_index) {
                s->err_index = i;
                s->err = e;
                if (s->err.code == CP_OK) s->err.code = rc;
                STORE_SIZE(s->stop.limit, i);
            }
        }
        cond_broadcast(&s->done);
        cond_broadcast(&s->work);
    }
    s->active--;
    cond_broadcast(&s->done);
    mutex_unlock(&s->lock);
}

#if defined(_WIN32)
static DWORD WINAPI worker_main(LPVOID p) {
    worker_arg *a = (worker_arg *)p;
    worker_loop(a->s, a->id);
    return 0;
}
#else
static void *worker_main(void *p) {
    worker_arg *a = (worker_arg *)p;
    worker_loop(a->s, a->id);
    return NULL;
}
#endif

static int run_serial(size_t n, cp_task_fn task, cp_consume_fn consume, cp_discard_fn discard, void *ctx,
                      cp_cancel *cancel, cp_error *err) {
    cp_stop stop = {0, SIZE_MAX};
    for (size_t i = 0; i < n; i++) {
        if (cp_poll_cancel(cancel)) return CP_CANCELLED;
        void *result = NULL;
        int rc = task(ctx, i, 0, &stop, &result, err);
        if (rc != CP_OK) {
            if (result && discard) discard(ctx, result);
            if (err->code == CP_OK) err->code = rc;
            return rc;
        }
        rc = consume(ctx, i, result, err);
        if (rc != CP_OK) {
            if (err->code == CP_OK) err->code = rc;
            return rc;
        }
    }
    return CP_OK;
}

int cp_run_ordered(size_t n, int threads, size_t window, cp_task_fn task, cp_consume_fn consume,
                   cp_discard_fn discard, void *ctx, cp_cancel *cancel, cp_error *err) {
    if (n == 0) return cp_poll_cancel(cancel) ? CP_CANCELLED : CP_OK;
    if (threads < 1) threads = 1;
    if ((size_t)threads > n) threads = (int)n;
    if (window < (size_t)threads) window = (size_t)threads;
    if (window > n) window = n;
    if (threads == 1) return run_serial(n, task, consume, discard, ctx, cancel, err);

    sched *s = (sched *)calloc(1, sizeof(sched));
    void **results = (void **)cp_alloc_array(window, sizeof(void *));
    unsigned char *state = (unsigned char *)calloc(window, 1);
    cp_thread *handles = (cp_thread *)cp_alloc_array((size_t)threads, sizeof(cp_thread));
    worker_arg *args = (worker_arg *)cp_alloc_array((size_t)threads, sizeof(worker_arg));
    if (!s || !results || !state || !handles || !args) {
        free(s);
        free(results);
        free(state);
        free(handles);
        free(args);
        return run_serial(n, task, consume, discard, ctx, cancel, err);
    }
    memset(results, 0, window * sizeof(void *));
    s->n = n;
    s->window = window;
    s->task = task;
    s->ctx = ctx;
    s->results = results;
    s->state = state;
    s->err_index = SIZE_MAX;
    s->err.code = CP_OK;
    s->stop.stop = 0;
    s->stop.limit = SIZE_MAX;
    mutex_init(&s->lock);
    cond_init(&s->work);
    cond_init(&s->done);

    int started = 0;
    mutex_lock(&s->lock);
    for (int t = 0; t < threads; t++) {
        args[t].s = s;
        args[t].id = t;
#if defined(_WIN32)
        handles[started] = CreateThread(NULL, 0, worker_main, &args[t], 0, NULL);
        if (handles[started] == NULL) continue;
#else
        if (pthread_create(&handles[started], NULL, worker_main, &args[t]) != 0) continue;
#endif
        started++;
        s->active++;
    }
    mutex_unlock(&s->lock);

    int status = CP_OK;
    if (started == 0) {
        status = run_serial(n, task, consume, discard, ctx, cancel, err);
    } else {
        uint64_t last_poll = now_ms();
        mutex_lock(&s->lock);
        while (s->next_consume < n) {
            size_t slot = s->next_consume % window;
            if (s->state[slot] == SLOT_DONE) {
                void *result = s->results[slot];
                s->results[slot] = NULL;
                s->state[slot] = SLOT_EMPTY;
                size_t index = s->next_consume;
                mutex_unlock(&s->lock);
                int rc = consume(ctx, index, result, err);
                if (rc == CP_OK && now_ms() - last_poll >= 50) {
                    last_poll = now_ms();
                    if (cp_poll_cancel(cancel)) rc = CP_CANCELLED;
                }
                mutex_lock(&s->lock);
                s->next_consume++;
                cond_broadcast(&s->work);
                if (rc != CP_OK) {
                    status = rc;
                    if (err->code == CP_OK) err->code = rc;
                    break;
                }
                continue;
            }
            if (s->state[slot] == SLOT_FAILED && s->err_index == s->next_consume) {
                status = s->err.code;
                *err = s->err;
                break;
            }
            if (s->state[slot] == SLOT_SKIPPED || (cancel && cancel->cancelled)) {
                status = CP_CANCELLED;
                break;
            }
            if (s->active == 0) {
                /* every worker exited without producing this result */
                status = s->err_index != SIZE_MAX ? s->err.code : CP_CANCELLED;
                if (s->err_index != SIZE_MAX) *err = s->err;
                break;
            }
            cond_wait_ms(&s->done, &s->lock, 50);
            if (now_ms() - last_poll >= 50) {
                last_poll = now_ms();
                mutex_unlock(&s->lock);
                int cancelled = cp_poll_cancel(cancel);
                mutex_lock(&s->lock);
                if (cancelled) {
                    status = CP_CANCELLED;
                    break;
                }
            }
        }
        STORE_INT(s->stop.stop, 1);
        cond_broadcast(&s->work);
        mutex_unlock(&s->lock);
        for (int t = 0; t < started; t++) {
#if defined(_WIN32)
            WaitForSingleObject(handles[t], INFINITE);
            CloseHandle(handles[t]);
#else
            pthread_join(handles[t], NULL);
#endif
        }
        for (size_t k = 0; k < window; k++) {
            if (s->results[k] && discard) discard(ctx, s->results[k]);
        }
    }

    cond_destroy(&s->work);
    cond_destroy(&s->done);
    mutex_destroy(&s->lock);
    free(handles);
    free(args);
    free(state);
    free(results);
    free(s);
    if (status == CP_CANCELLED && err->code == CP_OK) cp_fail(err, CP_CANCELLED, "conversion cancelled");
    return status;
}
