/*
 * The process-wide worker pool shared by every conversion.
 *
 * A conversion registers a job and queues small tasks, each with a priority key. A free worker serves the oldest job
 * that has a task queued and fewer than its limit running, and takes that job's lowest key. One conversion alone
 * therefore keeps every core busy, and concurrent conversions fill each other's gaps (serial steps, the ordered
 * write-out) instead of each starting its own threads and oversubscribing the machine.
 *
 * Only a conversion's calling thread (its driver) talks to the host: it writes the output and polls for cancellation,
 * sleeping on the job's condition variable in between, which every finished task signals.
 *
 * If no worker thread can be started, tasks run inline on the thread that submits them, so conversions still finish,
 * serially. On Windows the workers are spread over every processor group, so machines with more than 64 logical
 * processors use all of them on Windows versions that do not do so by default.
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
#define CP_MUTEX_INIT SRWLOCK_INIT
#define CP_COND_INIT CONDITION_VARIABLE_INIT
static void mutex_lock(cp_mutex *m) { AcquireSRWLockExclusive(m); }
static void mutex_unlock(cp_mutex *m) { ReleaseSRWLockExclusive(m); }
static void cond_init(cp_cond *c) { InitializeConditionVariable(c); }
static void cond_destroy(cp_cond *c) { (void)c; }
static void cond_signal(cp_cond *c) { WakeConditionVariable(c); }
static void cond_broadcast(cp_cond *c) { WakeAllConditionVariable(c); }
static void cond_wait(cp_cond *c, cp_mutex *m) { SleepConditionVariableSRW(c, m, INFINITE, 0); }
static void cond_wait_ms(cp_cond *c, cp_mutex *m, unsigned ms) { SleepConditionVariableSRW(c, m, ms, 0); }
static uint64_t now_ms(void) { return GetTickCount64(); }
#else
#include <pthread.h>
#include <time.h>
#include <unistd.h>
typedef pthread_mutex_t cp_mutex;
typedef pthread_cond_t cp_cond;
#define CP_MUTEX_INIT PTHREAD_MUTEX_INITIALIZER
#define CP_COND_INIT PTHREAD_COND_INITIALIZER
static void mutex_lock(cp_mutex *m) { pthread_mutex_lock(m); }
static void mutex_unlock(cp_mutex *m) { pthread_mutex_unlock(m); }
static void cond_init(cp_cond *c) { pthread_cond_init(c, NULL); }
static void cond_destroy(cp_cond *c) { pthread_cond_destroy(c); }
static void cond_signal(cp_cond *c) { pthread_cond_signal(c); }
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

#define CP_MAX_POOL 1024
/* Each worker's stack: nested JSON recurses once per level (at most 512). */
#define WORKER_STACK ((size_t)8 << 20)

static int cpu_count(void) {
    long n;
#if defined(_WIN32)
    n = (long)GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
#else
    n = sysconf(_SC_NPROCESSORS_ONLN);
#endif
    if (n < 1) n = 1;
    if (n > CP_MAX_POOL) n = CP_MAX_POOL;
    return (int)n;
}

uint64_t cp_now_ms(void) { return now_ms(); }

int cp_poll_cancel(cp_cancel *c) {
    if (c == NULL) return 0;
    if (!c->cancelled && c->fn != NULL && c->fn(c->context) != 0) c->cancelled = 1;
    return c->cancelled;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Jobs and their task queues (binary min-heaps on the key)
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct pool_task {
    uint64_t key;
    cp_task_fn fn;
    uint64_t arg;
} pool_task;

struct cp_job {
    cp_job *prev, *next; /* registered jobs, oldest first */
    pool_task *heap;
    size_t queued, cap;
    int running, limit;
    size_t outstanding; /* queued + running */
    void *ctx;
    cp_cond done; /* signalled whenever one of this job's tasks finishes */
};

static cp_mutex pool_lock = CP_MUTEX_INIT;
static cp_cond pool_work = CP_COND_INIT;
static int pool_started, pool_size, pool_requested, pool_idle;
static cp_job *jobs_head, *jobs_tail;

static int heap_push(cp_job *j, pool_task t) {
    if (j->queued == j->cap) {
        pool_task *h = (pool_task *)cp_grow_array(j->heap, &j->cap, j->queued + 1, sizeof(pool_task));
        if (!h) return -1;
        j->heap = h;
    }
    size_t i = j->queued++;
    while (i > 0) {
        size_t parent = (i - 1) / 2;
        if (j->heap[parent].key <= t.key) break;
        j->heap[i] = j->heap[parent];
        i = parent;
    }
    j->heap[i] = t;
    return 0;
}

static pool_task heap_pop(cp_job *j) {
    pool_task top = j->heap[0], last = j->heap[--j->queued];
    size_t i = 0, n = j->queued;
    for (;;) {
        size_t child = 2 * i + 1;
        if (child >= n) break;
        if (child + 1 < n && j->heap[child + 1].key < j->heap[child].key) child++;
        if (last.key <= j->heap[child].key) break;
        j->heap[i] = j->heap[child];
        i = child;
    }
    if (n > 0) j->heap[i] = last;
    return top;
}

static cp_job *pick_locked(void) {
    for (cp_job *j = jobs_head; j; j = j->next) {
        if (j->queued && j->running < j->limit) return j;
    }
    return NULL;
}

static void worker_loop(int id) {
    mutex_lock(&pool_lock);
    for (;;) {
        cp_job *j = pick_locked();
        if (!j) {
            pool_idle++;
            cond_wait(&pool_work, &pool_lock);
            pool_idle--;
            continue;
        }
        pool_task t = heap_pop(j);
        j->running++;
        mutex_unlock(&pool_lock);
        t.fn(j, j->ctx, t.arg, id);
        mutex_lock(&pool_lock);
        j->running--;
        j->outstanding--;
        cond_broadcast(&j->done);
    }
}

#if defined(_WIN32)
/* Worker k runs in the processor group holding the k-th logical processor, so the workers cover every group. */
static void spread_over_groups(HANDLE thread, int id) {
    WORD groups = GetActiveProcessorGroupCount();
    if (groups <= 1) return;
    DWORD total = GetActiveProcessorCount(ALL_PROCESSOR_GROUPS);
    if (total == 0) return;
    DWORD position = (DWORD)id % total;
    for (WORD g = 0; g < groups; g++) {
        DWORD count = GetActiveProcessorCount(g);
        if (position < count) {
            GROUP_AFFINITY affinity;
            memset(&affinity, 0, sizeof affinity);
            affinity.Group = g;
            affinity.Mask = count >= (DWORD)(sizeof(KAFFINITY) * 8) ? ~(KAFFINITY)0 : (((KAFFINITY)1 << count) - 1);
            SetThreadGroupAffinity(thread, &affinity, NULL); /* on failure the thread keeps its default group */
            return;
        }
        position -= count;
    }
}

static DWORD WINAPI worker_main(LPVOID p) {
    worker_loop((int)(intptr_t)p);
    return 0;
}
#else
static void *worker_main(void *p) {
    worker_loop((int)(intptr_t)p);
    return NULL;
}
#endif

/* Starts the workers once; called with pool_lock held. The workers live as long as the process. */
static void pool_start_locked(void) {
    if (pool_started) return;
    pool_started = 1;
    int wanted = pool_requested > 0 ? pool_requested : cpu_count();
    if (wanted > CP_MAX_POOL) wanted = CP_MAX_POOL;
    for (int k = 0; k < wanted; k++) {
#if defined(_WIN32)
        /* the stack is reserved, not committed: a host process's default can be small (IIS: 256 KiB) */
        HANDLE h = CreateThread(NULL, WORKER_STACK, worker_main, (LPVOID)(intptr_t)k,
                                CREATE_SUSPENDED | STACK_SIZE_PARAM_IS_A_RESERVATION, NULL);
        if (h == NULL) break;
        spread_over_groups(h, k);
        ResumeThread(h);
        CloseHandle(h);
#else
        pthread_t t;
        pthread_attr_t attr;
        if (pthread_attr_init(&attr) != 0) break;
        pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        size_t stack = 0;
        if (pthread_attr_getstacksize(&attr, &stack) == 0 && stack < WORKER_STACK)
            pthread_attr_setstacksize(&attr, WORKER_STACK);
        int rc = pthread_create(&t, &attr, worker_main, (void *)(intptr_t)k);
        pthread_attr_destroy(&attr);
        if (rc != 0) break;
#endif
        pool_size++;
    }
}

int cp_pool_configure(int threads) {
    mutex_lock(&pool_lock);
    if (!pool_started && threads > 0) pool_requested = threads;
    pool_start_locked();
    int size = pool_size;
    mutex_unlock(&pool_lock);
    return size;
}

cp_job *cp_job_create(void *ctx, int limit) {
    cp_job *j = (cp_job *)calloc(1, sizeof(cp_job));
    if (!j) return NULL;
    j->ctx = ctx;
    cond_init(&j->done);
    mutex_lock(&pool_lock);
    pool_start_locked();
    int most = pool_size > 0 ? pool_size : 1;
    j->limit = limit > 0 && limit < most ? limit : most;
    j->prev = jobs_tail;
    if (jobs_tail) jobs_tail->next = j;
    else jobs_head = j;
    jobs_tail = j;
    mutex_unlock(&pool_lock);
    return j;
}

int cp_job_workers(const cp_job *j) { return j->limit; }

int cp_pool_workers(void) {
    mutex_lock(&pool_lock);
    int size = pool_size;
    mutex_unlock(&pool_lock);
    return size;
}

void cp_job_destroy(cp_job *j) {
    if (!j) return;
    mutex_lock(&pool_lock);
    while (j->outstanding) cond_wait(&j->done, &pool_lock); /* never free memory a task may still use */
    if (j->prev) j->prev->next = j->next;
    else jobs_head = j->next;
    if (j->next) j->next->prev = j->prev;
    else jobs_tail = j->prev;
    mutex_unlock(&pool_lock);
    cond_destroy(&j->done);
    free(j->heap);
    free(j);
}

int cp_job_submit(cp_job *j, uint64_t key, cp_task_fn fn, uint64_t arg) {
    mutex_lock(&pool_lock);
    if (pool_size == 0) {
        mutex_unlock(&pool_lock);
        fn(j, j->ctx, arg, 0);
        return 0;
    }
    pool_task t = {key, fn, arg};
    if (heap_push(j, t) != 0) {
        mutex_unlock(&pool_lock);
        return -1;
    }
    j->outstanding++;
    if (pool_idle > 0 && j->running < j->limit) cond_signal(&pool_work);
    mutex_unlock(&pool_lock);
    return 0;
}

void cp_pool_lock(void) { mutex_lock(&pool_lock); }
void cp_pool_unlock(void) { mutex_unlock(&pool_lock); }

size_t cp_job_outstanding_locked(const cp_job *j) { return j->outstanding; }

void cp_job_wait_locked(cp_job *j, unsigned ms) { cond_wait_ms(&j->done, &pool_lock, ms); }
