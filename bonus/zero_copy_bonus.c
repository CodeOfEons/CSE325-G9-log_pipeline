#define _GNU_SOURCE
#include <errno.h>
#include <inttypes.h>
#include <semaphore.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_SLOTS 64u
#define MAX_BYTES 65536u

typedef struct {
    sem_t empty, full, mutex;
    uint32_t data[MAX_SLOTS];
    uint32_t head, tail, capacity;
} index_queue_t;

typedef struct {
    uint32_t seq, len;
    unsigned char payload[MAX_BYTES];
} message_slot_t;

typedef struct {
    index_queue_t free_q, ready_q, done_q;
    message_slot_t slot[MAX_SLOTS];
    uint64_t consumed;
    uint64_t errors;
} shared_t;

static int sem_wait_intr(sem_t *s)
{
    int rc;
    do { rc = sem_wait(s); } while (rc == -1 && errno == EINTR);
    return rc;
}

static int queue_init(index_queue_t *q, uint32_t capacity, uint32_t initial)
{
    if (sem_init(&q->empty, 1, capacity - initial) == -1) return -1;
    if (sem_init(&q->full, 1, initial) == -1) return -1;
    if (sem_init(&q->mutex, 1, 1) == -1) return -1;
    q->head = q->tail = 0;
    q->capacity = capacity;
    return 0;
}

static int queue_push(index_queue_t *q, uint32_t value)
{
    if (sem_wait_intr(&q->empty) == -1) return -1;
    if (sem_wait_intr(&q->mutex) == -1) return -1;
    q->data[q->tail] = value;
    q->tail = (q->tail + 1u) % q->capacity;
    if (sem_post(&q->mutex) == -1) return -1;
    return sem_post(&q->full);
}

static int queue_pop(index_queue_t *q, uint32_t *value)
{
    if (sem_wait_intr(&q->full) == -1) return -1;
    if (sem_wait_intr(&q->mutex) == -1) return -1;
    *value = q->data[q->head];
    q->head = (q->head + 1u) % q->capacity;
    if (sem_post(&q->mutex) == -1) return -1;
    return sem_post(&q->empty);
}

static uint64_t monotonic_ns(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) == -1) return 0;
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static unsigned char original_byte(uint32_t seq, uint32_t offset)
{
    return (unsigned char)((seq * 31u + offset * 17u) & 0xffu);
}

static int parser_process(shared_t *sh, uint32_t items, int zero_copy, uint32_t bytes)
{
    uint32_t n;
    unsigned char *scratch = NULL;
    if (!zero_copy) {
        scratch = malloc(bytes);
        if (!scratch) return 1;
    }
    for (n = 0; n < items; ++n) {
        uint32_t index, i;
        message_slot_t *s;
        if (queue_pop(&sh->ready_q, &index) == -1) { free(scratch); return 1; }
        s = &sh->slot[index];
        if (s->len != bytes) { sh->errors++; free(scratch); return 1; }
        if (zero_copy) {
            for (i = 0; i < s->len; ++i) s->payload[i] = (unsigned char)(s->payload[i] + 1u);
        } else {
            memcpy(scratch, s->payload, s->len);
            for (i = 0; i < s->len; ++i) scratch[i] = (unsigned char)(scratch[i] + 1u);
            memcpy(s->payload, scratch, s->len);
        }
        if (queue_push(&sh->done_q, index) == -1) { free(scratch); return 1; }
    }
    free(scratch);
    return 0;
}

static int aggregator_process(shared_t *sh, uint32_t items, int zero_copy, uint32_t bytes)
{
    uint32_t n;
    unsigned char *scratch = NULL;
    if (!zero_copy) {
        scratch = malloc(bytes);
        if (!scratch) return 1;
    }
    for (n = 0; n < items; ++n) {
        uint32_t index, i;
        message_slot_t *s;
        const unsigned char *payload;
        if (queue_pop(&sh->done_q, &index) == -1) { free(scratch); return 1; }
        s = &sh->slot[index];
        if (zero_copy) payload = s->payload;
        else { memcpy(scratch, s->payload, s->len); payload = scratch; }
        if (s->len != bytes) sh->errors++;
        else {
            for (i = 0; i < bytes; ++i) {
                if (payload[i] != (unsigned char)(original_byte(s->seq, i) + 1u)) {
                    sh->errors++;
                    break;
                }
            }
        }
        sh->consumed++;
        if (queue_push(&sh->free_q, index) == -1) { free(scratch); return 1; }
    }
    free(scratch);
    return 0;
}

static void usage(const char *p)
{
    fprintf(stderr, "Usage: %s --mode copy|zero-copy [--items N] [--bytes N] [--slots N]\n", p);
}

int main(int argc, char **argv)
{
    const char *mode = "zero-copy";
    uint32_t items = 2000, bytes = MAX_BYTES, slots = 16;
    int zero_copy, status = 0;
    int parser_status = 0, aggregator_status = 0;
    int i;
    shared_t *sh;
    pid_t parser_pid, aggregator_pid;
    uint64_t start, end;
    double elapsed, mbps;

    for (i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--mode") && i + 1 < argc) mode = argv[++i];
        else if (!strcmp(argv[i], "--items") && i + 1 < argc) items = (uint32_t)strtoul(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--bytes") && i + 1 < argc) bytes = (uint32_t)strtoul(argv[++i], NULL, 10);
        else if (!strcmp(argv[i], "--slots") && i + 1 < argc) slots = (uint32_t)strtoul(argv[++i], NULL, 10);
        else { usage(argv[0]); return 2; }
    }
    if (strcmp(mode, "copy") && strcmp(mode, "zero-copy")) { usage(argv[0]); return 2; }
    if (!items || !bytes || bytes > MAX_BYTES || slots < 2 || slots > MAX_SLOTS) { usage(argv[0]); return 2; }
    zero_copy = !strcmp(mode, "zero-copy");

    sh = mmap(NULL, sizeof(*sh), PROT_READ | PROT_WRITE,
              MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (sh == MAP_FAILED) { perror("mmap"); return 1; }
    memset(sh, 0, sizeof(*sh));
    if (queue_init(&sh->free_q, slots, slots) ||
        queue_init(&sh->ready_q, slots, 0) ||
        queue_init(&sh->done_q, slots, 0)) { perror("sem_init"); return 1; }
    for (i = 0; i < (int)slots; ++i) sh->free_q.data[i] = (uint32_t)i;
    sh->free_q.tail = 0;
    sh->free_q.head = 0;

    aggregator_pid = fork();
    if (aggregator_pid == -1) { perror("fork aggregator"); return 1; }
    if (aggregator_pid == 0) _exit(aggregator_process(sh, items, zero_copy, bytes));
    parser_pid = fork();
    if (parser_pid == -1) { perror("fork parser"); kill(aggregator_pid, SIGTERM); return 1; }
    if (parser_pid == 0) _exit(parser_process(sh, items, zero_copy, bytes));

    start = monotonic_ns();
    for (i = 0; i < (int)items; ++i) {
        uint32_t index, j;
        message_slot_t *s;
        if (queue_pop(&sh->free_q, &index) == -1) { perror("free queue"); status = 1; break; }
        s = &sh->slot[index];
        s->seq = (uint32_t)i;
        s->len = bytes;
        for (j = 0; j < bytes; ++j) s->payload[j] = original_byte((uint32_t)i, j);
        if (queue_push(&sh->ready_q, index) == -1) { perror("ready queue"); status = 1; break; }
    }
    if (waitpid(parser_pid, &parser_status, 0) == -1) { perror("wait parser"); status = 1; }
    if (waitpid(aggregator_pid, &aggregator_status, 0) == -1) { perror("wait aggregator"); status = 1; }
    if (!WIFEXITED(parser_status) || WEXITSTATUS(parser_status) != 0 ||
        !WIFEXITED(aggregator_status) || WEXITSTATUS(aggregator_status) != 0)
        status = 1;
    end = monotonic_ns();
    elapsed = (double)(end - start) / 1e9;
    mbps = elapsed > 0.0 ? ((double)items * (double)bytes / (1024.0 * 1024.0)) / elapsed : 0.0;

    printf("mode=%s items=%u bytes=%u slots=%u elapsed_s=%.6f MB_per_s=%.3f\n",
           mode, items, bytes, slots, elapsed, mbps);
    printf("CHECK delivered: %s (%" PRIu64 "/%u)\n",
           sh->consumed == items ? "PASS" : "FAIL", sh->consumed, items);
    printf("CHECK integrity: %s (errors=%" PRIu64 ")\n",
           sh->errors == 0 ? "PASS" : "FAIL", sh->errors);
    if (sh->consumed != items || sh->errors != 0) status = 1;

    sem_destroy(&sh->free_q.empty); sem_destroy(&sh->free_q.full); sem_destroy(&sh->free_q.mutex);
    sem_destroy(&sh->ready_q.empty); sem_destroy(&sh->ready_q.full); sem_destroy(&sh->ready_q.mutex);
    sem_destroy(&sh->done_q.empty); sem_destroy(&sh->done_q.full); sem_destroy(&sh->done_q.mutex);
    munmap(sh, sizeof(*sh));
    return status;
}
