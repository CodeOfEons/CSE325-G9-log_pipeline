#include "chan.h"

#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

enum { MAX_PRODUCERS = 4, MAX_CONSUMERS = 2, MAX_PER_PRODUCER = 64 };
enum { TEST_TIMEOUT_SECS = 15 };

#define STOP_SENDER UINT32_MAX
#define END_SEQ UINT32_MAX

typedef struct {
    uint32_t sender;
    uint32_t seq;
    uint32_t total_len;
    uint32_t checksum;
} test_hdr_t;

typedef struct {
    sem_t end_lock;
    uint32_t ends_seen;
    unsigned errors[MAX_CONSUMERS];
    unsigned char seen[MAX_CONSUMERS][MAX_PRODUCERS][MAX_PER_PRODUCER];
} test_results_t;

typedef struct {
    pid_t pid;
    int alive;
} test_child_t;

static volatile sig_atomic_t test_timed_out;

static void timeout_handler(int sig)
{
    if (sig == SIGALRM)
        test_timed_out = 1;
}

static void fill_payload(unsigned char *out, size_t n, uint32_t sender, uint32_t seq)
{
    uint32_t x = 0x9e3779b9u ^ (sender + 1u) * 0x85ebca6bu ^ (seq + 1u) * 0xc2b2ae35u;
    size_t i;

    for (i = 0; i < n; i++) {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        out[i] = (unsigned char)x;
    }
}

static void fnv_bytes(uint32_t *h, const void *data, size_t n)
{
    const unsigned char *p = data;
    size_t i;

    for (i = 0; i < n; i++) {
        *h ^= p[i];
        *h *= 16777619u;
    }
}

static uint32_t test_checksum(uint32_t sender, uint32_t seq, const unsigned char *payload, size_t n)
{
    uint32_t h = 2166136261u;

    fnv_bytes(&h, &sender, sizeof(sender));
    fnv_bytes(&h, &seq, sizeof(seq));
    fnv_bytes(&h, payload, n);
    return h;
}

static void build_message(unsigned char *msg, size_t payload_bytes, uint32_t sender, uint32_t seq)
{
    test_hdr_t hdr;
    unsigned char *payload = msg + sizeof(hdr);

    hdr.sender = sender;
    hdr.seq = seq;
    hdr.total_len = (uint32_t)(sizeof(hdr) + payload_bytes);
    fill_payload(payload, payload_bytes, sender, seq);
    hdr.checksum = test_checksum(sender, seq, payload, payload_bytes);
    memcpy(msg, &hdr, sizeof(hdr));
}

static int validate_wire(const unsigned char *msg, ssize_t len, size_t payload_bytes,
                         unsigned char *expected, test_hdr_t *hdr)
{
    size_t total = sizeof(*hdr) + payload_bytes;
    const unsigned char *payload;
    uint32_t want;

    if (len != (ssize_t)total)
        return -1;
    memcpy(hdr, msg, sizeof(*hdr));
    if (hdr->total_len != total)
        return -1;
    payload = msg + sizeof(*hdr);
    want = test_checksum(hdr->sender, hdr->seq, payload, payload_bytes);
    if (want != hdr->checksum)
        return -1;
    fill_payload(expected, payload_bytes, hdr->sender, hdr->seq);
    if (memcmp(expected, payload, payload_bytes) != 0)
        return -1;
    return 0;
}

static int validate_data(const test_hdr_t *hdr, test_results_t *results, int rid,
                         int producers, int per_producer)
{
    if ((int)hdr->sender >= producers || (int)hdr->seq >= per_producer)
        return -1;
    if (results->seen[rid][hdr->sender][hdr->seq])
        return -1;
    results->seen[rid][hdr->sender][hdr->seq] = 1;
    return 0;
}

static void sender_child(chan_t *ch, size_t payload_bytes, int per_producer, int id)
{
    unsigned char *msg = malloc(sizeof(test_hdr_t) + payload_bytes);
    int seq;

    if (!msg)
        _exit(1);
    for (seq = 0; seq < per_producer; seq++) {
        build_message(msg, payload_bytes, (uint32_t)id, (uint32_t)seq);
        if (chan_send(ch, msg, sizeof(test_hdr_t) + payload_bytes) == -1)
            _exit(1);
    }
    build_message(msg, payload_bytes, (uint32_t)id, END_SEQ);
    if (chan_send(ch, msg, sizeof(test_hdr_t) + payload_bytes) == -1)
        _exit(1);
    if (chan_flush(ch) == -1)
        _exit(1);
    free(msg);
    _exit(0);
}

static void receiver_child(chan_t *ch, size_t payload_bytes, int rid,
                           test_results_t *results, int producers, int per_producer,
                           int consumers)
{
    size_t total = sizeof(test_hdr_t) + payload_bytes;
    unsigned char *msg = malloc(total);
    unsigned char *expected = malloc(payload_bytes ? payload_bytes : 1);
    unsigned char *stop = malloc(total);
    int done = 0;

    if (!msg || !expected || !stop)
        _exit(1);
    build_message(stop, payload_bytes, STOP_SENDER, END_SEQ);

    while (!done) {
        test_hdr_t hdr;
        ssize_t n = chan_recv(ch, msg, total);

        if (n < 0 || validate_wire(msg, n, payload_bytes, expected, &hdr) == -1) {
            results->errors[rid]++;
            continue;
        }
        if (hdr.sender == STOP_SENDER && hdr.seq == END_SEQ) {
            done = 1;
        } else if (hdr.seq == END_SEQ && (int)hdr.sender < producers) {
            int final_end = 0;

            if (sync_wait(&results->end_lock) == 0) {
                results->ends_seen++;
                final_end = (int)results->ends_seen == producers;
                sync_post(&results->end_lock);
            }
            if (final_end) {
                int i;
                for (i = 1; i < consumers; i++) {
                    if (chan_send(ch, stop, total) == -1)
                        results->errors[rid]++;
                }
                if (chan_flush(ch) == -1)
                    results->errors[rid]++;
                done = 1;
            }
        } else if (validate_data(&hdr, results, rid, producers, per_producer) == -1) {
            results->errors[rid]++;
        }
    }

    free(stop);
    free(expected);
    free(msg);
    _exit(0);
}

static unsigned long parse_arg(const char *s, unsigned long min, unsigned long max)
{
    char *end = NULL;
    unsigned long v = strtoul(s, &end, 10);

    if (!s[0] || !end || *end != '\0' || v < min || v > max) {
        fprintf(stderr, "invalid numeric argument: %s\n", s);
        exit(2);
    }
    return v;
}

static void kill_remaining(test_child_t *children, int n)
{
    int i;

    for (i = 0; i < n; i++) {
        if (children[i].alive)
            kill(children[i].pid, SIGKILL);
    }
}

static int wait_children(test_child_t *children, int n)
{
    int remaining = n;
    int bad = 0;
    int killing = 0;

    while (remaining > 0) {
        int status = 0;
        pid_t pid;
        int i;

        if (test_timed_out && !killing) {
            kill_remaining(children, n);
            killing = 1;
            bad = 1;
        }
        pid = waitpid(-1, &status, 0);
        if (pid == -1) {
            if (errno == EINTR)
                continue;
            if (errno != ECHILD)
                bad = 1;
            break;
        }
        for (i = 0; i < n; i++) {
            if (children[i].alive && children[i].pid == pid) {
                children[i].alive = 0;
                remaining--;
                break;
            }
        }
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
            bad = 1;
    }
    return bad;
}

int main(int argc, char **argv)
{
    cfg_t cfg;
    shared_t *sh;
    chan_t ch;
    test_results_t *results;
    run_mode_t mode;
    size_t payload_bytes;
    int per_producer;
    int producers;
    int consumers;
    int batch;
    int slots;
    int total_messages;
    test_child_t children[MAX_PRODUCERS + MAX_CONSUMERS];
    int nc = 0;
    int i;
    int bad = 0;
    long mq_msgsize = 0;
    long mq_maxmsg = 0;
    struct sigaction sa;

    if (argc < 3 || argc > 8) {
        fprintf(stderr, "usage: %s mode payload_bytes [per_producer producers consumers batch slots]\n", argv[0]);
        return 2;
    }
    if (mode_parse(argv[1], &mode) == -1) {
        fprintf(stderr, "unknown mode: %s\n", argv[1]);
        return 2;
    }
    payload_bytes = parse_arg(argv[2], 16, 65536);
    per_producer = argc > 3 ? (int)parse_arg(argv[3], 1, MAX_PER_PRODUCER) : 8;
    producers = argc > 4 ? (int)parse_arg(argv[4], 1, MAX_PRODUCERS) : 4;
    consumers = argc > 5 ? (int)parse_arg(argv[5], 1, MAX_CONSUMERS) : 2;
    batch = argc > 6 ? (int)parse_arg(argv[6], 1, 64) : 1;
    slots = argc > 7 ? (int)parse_arg(argv[7], 1, 256) : 64;
    total_messages = producers * per_producer;

    memset(&cfg, 0, sizeof(cfg));
    cfg.mode = mode;
    cfg.sensors = producers;
    cfg.parsers = consumers;
    cfg.items = (uint32_t)per_producer;
    cfg.msg_bytes = (uint32_t)payload_bytes;
    cfg.slots = (uint32_t)slots;
    cfg.batch = (uint32_t)batch;
    cfg.rate = 100;
    cfg.seed = 325;

    setvbuf(stdout, NULL, _IONBF, 0);
    sh = ipc_create(&cfg);
    if (!sh)
        return 1;
    memset(&ch, 0, sizeof(ch));
    if (chan_setup(&ch, &cfg, sh, CH_T1) == -1) {
        perror("chan_setup");
        ipc_destroy(sh);
        return 1;
    }
    if (mode == MODE_MQ) {
        struct mq_attr attr;
        if (mq_getattr(ch.mq, &attr) == 0) {
            mq_msgsize = attr.mq_msgsize;
            mq_maxmsg = attr.mq_maxmsg;
        }
    }

    results = mmap(NULL, sizeof(*results), PROT_READ | PROT_WRITE,
                   MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (results == MAP_FAILED) {
        perror("mmap");
        chan_destroy(&ch);
        ipc_destroy(sh);
        return 1;
    }
    memset(results, 0, sizeof(*results));
    sem_init(&results->end_lock, 1, 1);
    memset(children, 0, sizeof(children));

    for (i = 0; i < consumers; i++) {
        pid_t pid = fork();
        if (pid == 0)
            receiver_child(&ch, payload_bytes, i, results, producers, per_producer, consumers);
        if (pid == -1) {
            perror("fork");
            return 1;
        }
        children[nc].pid = pid;
        children[nc].alive = 1;
        nc++;
    }
    for (i = 0; i < producers; i++) {
        pid_t pid = fork();
        if (pid == 0)
            sender_child(&ch, payload_bytes, per_producer, i);
        if (pid == -1) {
            perror("fork");
            return 1;
        }
        children[nc].pid = pid;
        children[nc].alive = 1;
        nc++;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = timeout_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);
    alarm(TEST_TIMEOUT_SECS);
    bad = wait_children(children, nc);
    alarm(0);

    for (i = 0; i < consumers; i++) {
        if (results->errors[i])
            bad = 1;
    }
    if (!bad) {
        int s, q, r;
        for (s = 0; s < producers; s++) {
            for (q = 0; q < per_producer; q++) {
                int copies = 0;
                for (r = 0; r < consumers; r++)
                    copies += results->seen[r][s][q] ? 1 : 0;
                if (copies != 1) {
                    bad = 1;
                    break;
                }
            }
            if (bad)
                break;
        }
    }

    if (bad) {
        fprintf(stderr, "channel_test FAIL mode=%s producers=%d consumers=%d payload_bytes=%zu batch=%d timeout=%d errors=%u,%u\n",
                mode_name(mode), producers, consumers, payload_bytes, batch,
                test_timed_out ? 1 : 0, results->errors[0], results->errors[1]);
    } else {
        printf("channel_test PASS mode=%s producers=%d consumers=%d payload_bytes=%zu messages=%d batch=%d mq_msgsize=%ld mq_maxmsg=%ld\n",
               mode_name(mode), producers, consumers, payload_bytes, total_messages,
               batch, mq_msgsize, mq_maxmsg);
    }

    sem_destroy(&results->end_lock);
    munmap(results, sizeof(*results));
    chan_destroy(&ch);
    ipc_destroy(sh);
    return bad ? 1 : 0;
}
