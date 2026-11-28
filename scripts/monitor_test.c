#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "common.h"

proc_result_t *g_res = NULL;

enum { CAPACITY = 5, PRODUCERS = 2, CONSUMERS = 2, PER_PRODUCER = 250 };

typedef struct {
    monitor_t mon;
    cond_t not_full;
    cond_t not_empty;
    int buf[CAPACITY];
    int in, out, count;
    int produced, consumed;
    long long consumed_sum;
    int errors;
} test_shared_t;

static void produce(test_shared_t *s, int id)
{
    int i;

    for (i = 0; i < PER_PRODUCER; i++) {
        int value = id * PER_PRODUCER + i;
        mon_enter(&s->mon);
        if (s->count == CAPACITY)
            cond_wait(&s->mon, &s->not_full);
        if (s->count == CAPACITY) {
            s->errors++;
            mon_leave(&s->mon);
            continue;
        }
        s->buf[s->in] = value;
        s->in = (s->in + 1) % CAPACITY;
        s->count++;
        s->produced++;
        cond_signal(&s->mon, &s->not_empty);
        mon_leave(&s->mon);
    }
}

static void consume(test_shared_t *s)
{
    int want = PRODUCERS * PER_PRODUCER / CONSUMERS;
    int i;

    for (i = 0; i < want; i++) {
        int value;
        mon_enter(&s->mon);
        if (s->count == 0)
            cond_wait(&s->mon, &s->not_empty);
        if (s->count == 0) {
            s->errors++;
            mon_leave(&s->mon);
            continue;
        }
        value = s->buf[s->out];
        s->out = (s->out + 1) % CAPACITY;
        s->count--;
        s->consumed++;
        s->consumed_sum += value;
        cond_signal(&s->mon, &s->not_full);
        mon_leave(&s->mon);
    }
}

int main(void)
{
    char name[64];
    int fd, status, bad = 0;
    test_shared_t *s;
    pid_t kids[PRODUCERS + CONSUMERS];
    int nk = 0, i;
    long long expected_sum;
    int expected_items = PRODUCERS * PER_PRODUCER;

    snprintf(name, sizeof(name), "/g9_monitor_test_%ld", (long)getpid());
    shm_unlink(name);
    fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd == -1) {
        perror("shm_open");
        return 1;
    }
    if (ftruncate(fd, (off_t)sizeof(*s)) == -1) {
        perror("ftruncate");
        shm_unlink(name);
        close(fd);
        return 1;
    }
    s = mmap(NULL, sizeof(*s), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (s == MAP_FAILED) {
        perror("mmap");
        shm_unlink(name);
        return 1;
    }
    memset(s, 0, sizeof(*s));
    mon_init(&s->mon);
    cond_init(&s->not_full);
    cond_init(&s->not_empty);
    shm_unlink(name);

    for (i = 0; i < PRODUCERS; i++) {
        pid_t pid = fork();
        if (pid == 0) {
            produce(s, i);
            _exit(0);
        }
        if (pid < 0) {
            perror("fork");
            return 1;
        }
        kids[nk++] = pid;
    }
    for (i = 0; i < CONSUMERS; i++) {
        pid_t pid = fork();
        if (pid == 0) {
            consume(s);
            _exit(0);
        }
        if (pid < 0) {
            perror("fork");
            return 1;
        }
        kids[nk++] = pid;
    }
    for (i = 0; i < nk; i++) {
        if (waitpid(kids[i], &status, 0) == -1 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
            bad = 1;
    }

    expected_sum = 0;
    for (i = 0; i < expected_items; i++)
        expected_sum += i;

    if (bad || s->errors || s->produced != expected_items || s->consumed != expected_items ||
        s->count != 0 || s->consumed_sum != expected_sum) {
        fprintf(stderr, "monitor_test FAIL produced=%d consumed=%d count=%d sum=%lld expected=%lld errors=%d\n",
                s->produced, s->consumed, s->count, s->consumed_sum, expected_sum, s->errors);
        munmap(s, sizeof(*s));
        return 1;
    }

    printf("monitor_test PASS produced=%d consumed=%d sum=%lld\n",
           s->produced, s->consumed, s->consumed_sum);
    munmap(s, sizeof(*s));
    return 0;
}
