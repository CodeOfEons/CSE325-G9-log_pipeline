#include "chan.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

enum { SENDERS = 4, RECEIVERS = 2, MAX_PER_SENDER = 64 };

typedef struct {
    uint32_t sender;
    uint32_t seq;
    uint32_t total_len;
    uint32_t checksum;
} test_hdr_t;

typedef struct {
    unsigned errors[RECEIVERS];
    unsigned char seen[RECEIVERS][SENDERS][MAX_PER_SENDER];
} test_results_t;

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

static int validate_message(const unsigned char *msg, ssize_t len, size_t payload_bytes,
                            unsigned char *expected, test_results_t *results, int rid)
{
    test_hdr_t hdr;
    size_t total = sizeof(hdr) + payload_bytes;
    const unsigned char *payload;
    uint32_t want;

    if (len != (ssize_t)total)
        return -1;
    memcpy(&hdr, msg, sizeof(hdr));
    if (hdr.sender >= SENDERS || hdr.seq >= MAX_PER_SENDER || hdr.total_len != total)
        return -1;
    payload = msg + sizeof(hdr);
    want = test_checksum(hdr.sender, hdr.seq, payload, payload_bytes);
    if (want != hdr.checksum)
        return -1;
    fill_payload(expected, payload_bytes, hdr.sender, hdr.seq);
    if (memcmp(expected, payload, payload_bytes) != 0)
        return -1;
    if (results->seen[rid][hdr.sender][hdr.seq])
        return -1;
    results->seen[rid][hdr.sender][hdr.seq] = 1;
    return 0;
}

static void sender_child(chan_t *ch, size_t payload_bytes, int per_sender, int id)
{
    unsigned char *msg = malloc(sizeof(test_hdr_t) + payload_bytes);
    int seq;

    if (!msg)
        _exit(1);
    for (seq = 0; seq < per_sender; seq++) {
        build_message(msg, payload_bytes, (uint32_t)id, (uint32_t)seq);
        if (chan_send(ch, msg, sizeof(test_hdr_t) + payload_bytes) == -1)
            _exit(1);
    }
    free(msg);
    _exit(0);
}

static void receiver_child(chan_t *ch, size_t payload_bytes, int count, int rid, test_results_t *results)
{
    size_t total = sizeof(test_hdr_t) + payload_bytes;
    unsigned char *msg = malloc(total);
    unsigned char *expected = malloc(payload_bytes ? payload_bytes : 1);
    int i;

    if (!msg || !expected)
        _exit(1);
    for (i = 0; i < count; i++) {
        ssize_t n = chan_recv(ch, msg, total);
        if (n < 0 || validate_message(msg, n, payload_bytes, expected, results, rid) == -1)
            results->errors[rid]++;
    }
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

int main(int argc, char **argv)
{
    cfg_t cfg;
    shared_t *sh;
    chan_t ch;
    test_results_t *results;
    run_mode_t mode;
    size_t payload_bytes;
    int per_sender;
    int total_messages;
    int per_receiver;
    pid_t children[SENDERS + RECEIVERS];
    int nc = 0;
    int i;
    int bad = 0;
    long mq_msgsize = 0;
    long mq_maxmsg = 0;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s pipe|mq payload_bytes [per_sender]\n", argv[0]);
        return 2;
    }
    if (mode_parse(argv[1], &mode) == -1 || (mode != MODE_PIPE && mode != MODE_MQ)) {
        fprintf(stderr, "mode must be pipe or mq\n");
        return 2;
    }
    payload_bytes = parse_arg(argv[2], 16, 65536);
    per_sender = argc == 4 ? (int)parse_arg(argv[3], 1, MAX_PER_SENDER) : 8;
    total_messages = SENDERS * per_sender;
    per_receiver = total_messages / RECEIVERS;

    memset(&cfg, 0, sizeof(cfg));
    cfg.mode = mode;
    cfg.sensors = SENDERS;
    cfg.parsers = RECEIVERS;
    cfg.items = (uint32_t)per_sender;
    cfg.msg_bytes = (uint32_t)payload_bytes;
    cfg.slots = 64;
    cfg.batch = 1;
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

    for (i = 0; i < RECEIVERS; i++) {
        pid_t pid = fork();
        if (pid == 0)
            receiver_child(&ch, payload_bytes, per_receiver, i, results);
        if (pid == -1) {
            perror("fork");
            return 1;
        }
        children[nc++] = pid;
    }
    for (i = 0; i < SENDERS; i++) {
        pid_t pid = fork();
        if (pid == 0)
            sender_child(&ch, payload_bytes, per_sender, i);
        if (pid == -1) {
            perror("fork");
            return 1;
        }
        children[nc++] = pid;
    }

    for (i = 0; i < nc; i++) {
        int status;
        if (waitpid(children[i], &status, 0) == -1 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
            bad = 1;
    }

    for (i = 0; i < RECEIVERS; i++) {
        if (results->errors[i])
            bad = 1;
    }
    if (!bad) {
        int s, q, r;
        for (s = 0; s < SENDERS; s++) {
            for (q = 0; q < per_sender; q++) {
                int copies = 0;
                for (r = 0; r < RECEIVERS; r++)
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
        fprintf(stderr, "channel_test FAIL mode=%s payload_bytes=%zu errors=%u,%u\n",
                mode_name(mode), payload_bytes, results->errors[0], results->errors[1]);
    } else {
        printf("channel_test PASS mode=%s payload_bytes=%zu messages=%d mq_msgsize=%ld mq_maxmsg=%ld\n",
               mode_name(mode), payload_bytes, total_messages, mq_msgsize, mq_maxmsg);
    }

    munmap(results, sizeof(*results));
    chan_destroy(&ch);
    ipc_destroy(sh);
    return bad ? 1 : 0;
}
