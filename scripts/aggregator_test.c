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

enum { TEST_SENSORS = 4, TEST_FEEDERS = 2, TEST_ITEMS = 10000, TEST_PAYLOAD = 32 };
enum { TEST_TIMEOUT_SECS = 15 };

typedef struct {
    unsigned errors;
    unsigned end_seen;
    uint32_t count[MAX_SENSORS];
    uint64_t total;
} output_check_t;

typedef struct {
    pid_t pid;
    int alive;
} child_t;

static volatile sig_atomic_t timed_out;

static void alarm_handler(int sig)
{
    if (sig == SIGALRM)
        timed_out = 1;
}

static int32_t signal_value(int sensor, uint32_t seq)
{
    return sensor * 1000 + (int32_t)seq;
}

static void make_data(unsigned char *buf, const cfg_t *cfg, int sensor, uint32_t seq)
{
    msg_hdr_t hdr;
    unsigned char *payload = buf + sizeof(hdr);
    size_t i;

    memset(&hdr, 0, sizeof(hdr));
    hdr.type = MSG_DATA;
    hdr.sensor = (uint16_t)sensor;
    hdr.seq = seq;
    hdr.payload_len = cfg->msg_bytes;
    hdr.send_ns = now_ns();
    memcpy(buf, &hdr, sizeof(hdr));

    for (i = 0; i < 4; i++) {
        int32_t value = signal_value(sensor, seq) + (int32_t)i;
        memcpy(payload + i * sizeof(value), &value, sizeof(value));
    }
    for (i = 16; i < cfg->msg_bytes; i++)
        payload[i] = (unsigned char)(sensor * 17 + seq + i);
}

static void make_end(unsigned char *buf, int sensor, uint32_t items)
{
    msg_hdr_t hdr;

    memset(&hdr, 0, sizeof(hdr));
    hdr.type = MSG_END;
    hdr.sensor = (uint16_t)sensor;
    hdr.seq = items;
    hdr.payload_len = 0;
    hdr.send_ns = now_ns();
    memcpy(buf, &hdr, sizeof(hdr));
}

static void feeder_child(const cfg_t *cfg, chan_t *t2, int id)
{
    size_t cap = sizeof(msg_hdr_t) + cfg->msg_bytes;
    unsigned char *buf = malloc(cap);
    int sensor;
    uint32_t seq;

    if (!buf)
        _exit(1);
    if (id == 0) {
        struct timespec ts = {0, 5 * 1000 * 1000};
        nanosleep(&ts, NULL);
    }
    for (sensor = 0; sensor < cfg->sensors; sensor++) {
        for (seq = (uint32_t)id; seq < cfg->items; seq += TEST_FEEDERS) {
            make_data(buf, cfg, sensor, seq);
            if (chan_send(t2, buf, sizeof(msg_hdr_t) + cfg->msg_bytes) == -1)
                _exit(1);
        }
    }
    if (id == 0) {
        for (sensor = 0; sensor < cfg->sensors; sensor++) {
            make_end(buf, sensor, cfg->items);
            if (chan_send(t2, buf, sizeof(msg_hdr_t)) == -1)
                _exit(1);
        }
    }
    if (chan_flush(t2) == -1)
        _exit(1);
    free(buf);
    _exit(0);
}

static void output_child(const cfg_t *cfg, chan_t *t3, output_check_t *out)
{
    summary_t rec;

    for (;;) {
        ssize_t n = chan_recv(t3, &rec, sizeof(rec));
        if (n != (ssize_t)sizeof(rec)) {
            out->errors++;
            continue;
        }
        if (rec.type == MSG_END) {
            out->end_seen = 1;
            break;
        }
        if (rec.type != MSG_DATA || rec.sensor >= cfg->sensors)
            out->errors++;
        else {
            if (rec.seq != out->count[rec.sensor])
                out->errors++;
            if (rec.signal[0] != signal_value(rec.sensor, rec.seq))
                out->errors++;
            out->count[rec.sensor]++;
            out->total++;
        }
    }
    _exit(0);
}

static void kill_remaining(child_t *children, int n)
{
    int i;

    for (i = 0; i < n; i++) {
        if (children[i].alive)
            kill(children[i].pid, SIGKILL);
    }
}

static int wait_children(child_t *children, int n)
{
    int remaining = n;
    int bad = 0;
    int killing = 0;

    while (remaining > 0) {
        int status = 0;
        pid_t pid;
        int i;

        if (timed_out && !killing) {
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

static int check_stats(const cfg_t *cfg, shared_t *sh)
{
    int bad = 0;
    int s;

    if (!sh->finished || sh->torn_snapshots != 0)
        bad = 1;
    for (s = 0; s < cfg->sensors; s++) {
        int64_t base = (int64_t)s * 1000;
        int64_t want_sum = base * cfg->items + (int64_t)cfg->items * (cfg->items - 1) / 2;
        station_t *st = &sh->table[s];

        if (st->count != cfg->items || st->sum != want_sum ||
            st->min != (int32_t)base || st->max != (int32_t)(base + cfg->items - 1) ||
            st->guard != station_guard(st))
            bad = 1;
    }
    return bad;
}

int main(int argc, char **argv)
{
    cfg_t cfg;
    shared_t *sh;
    chan_t chans[N_CHANNELS];
    output_check_t *out;
    run_mode_t mode;
    child_t children[TEST_FEEDERS + 3];
    int nc = 0;
    int i;
    int bad = 0;
    struct sigaction sa;

    if (argc != 2 || mode_parse(argv[1], &mode) == -1 ||
        (mode != MODE_SHM_SEM && mode != MODE_SHM_MONITOR)) {
        fprintf(stderr, "usage: %s shm_sem|shm_monitor\n", argv[0]);
        return 2;
    }

    memset(&cfg, 0, sizeof(cfg));
    cfg.mode = mode;
    cfg.sensors = TEST_SENSORS;
    cfg.parsers = TEST_FEEDERS;
    cfg.items = TEST_ITEMS;
    cfg.msg_bytes = TEST_PAYLOAD;
    cfg.slots = 16;
    cfg.batch = 4;
    cfg.rate = 100;
    cfg.seed = 325;

    setvbuf(stdout, NULL, _IONBF, 0);
    sh = ipc_create(&cfg);
    if (!sh)
        return 1;
    memset(chans, 0, sizeof(chans));
    for (i = 0; i < N_CHANNELS; i++) {
        if (chan_setup(&chans[i], &cfg, sh, i) == -1) {
            perror("chan_setup");
            ipc_destroy(sh);
            return 1;
        }
    }
    out = mmap(NULL, sizeof(*out), PROT_READ | PROT_WRITE,
               MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (out == MAP_FAILED) {
        perror("mmap");
        return 1;
    }
    memset(out, 0, sizeof(*out));
    memset(children, 0, sizeof(children));

    for (i = 0; i < TEST_FEEDERS + 3; i++) {
        pid_t pid = fork();
        if (pid == 0) {
            if (i < TEST_FEEDERS) {
                g_res = &sh->res[res_slot(&cfg, ROLE_PARSER, i)];
                feeder_child(&cfg, &chans[CH_T2], i);
            } else if (i == TEST_FEEDERS) {
                g_res = &sh->res[res_slot(&cfg, ROLE_AGGREGATOR, 0)];
                _exit(aggregator_run(&cfg, sh, &chans[CH_T2], &chans[CH_T3]) == 0 ? 0 : 1);
            } else if (i == TEST_FEEDERS + 1) {
                g_res = &sh->res[res_slot(&cfg, ROLE_WRITER, 0)];
                output_child(&cfg, &chans[CH_T3], out);
            } else {
                g_res = &sh->res[res_slot(&cfg, ROLE_DASHBOARD, 0)];
                _exit(dashboard_run(&cfg, sh) == 0 ? 0 : 1);
            }
        }
        if (pid == -1) {
            perror("fork");
            return 1;
        }
        children[nc].pid = pid;
        children[nc].alive = 1;
        nc++;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = alarm_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);
    alarm(TEST_TIMEOUT_SECS);
    bad = wait_children(children, nc);
    alarm(0);

    if (out->errors || !out->end_seen || out->total != (uint64_t)cfg.sensors * cfg.items)
        bad = 1;
    if (check_stats(&cfg, sh))
        bad = 1;

    if (bad) {
        fprintf(stderr, "aggregator_test FAIL mode=%s errors=%u end=%u total=%llu snapshots=%llu torn=%llu timeout=%d\n",
                mode_name(mode), out->errors, out->end_seen,
                (unsigned long long)out->total,
                (unsigned long long)sh->snapshots,
                (unsigned long long)sh->torn_snapshots,
                timed_out ? 1 : 0);
    } else {
        printf("aggregator_test PASS mode=%s records=%llu snapshots=%llu torn=%llu\n",
               mode_name(mode), (unsigned long long)out->total,
               (unsigned long long)sh->snapshots,
               (unsigned long long)sh->torn_snapshots);
    }

    munmap(out, sizeof(*out));
    for (i = 0; i < N_CHANNELS; i++)
        chan_destroy(&chans[i]);
    ipc_destroy(sh);
    return bad ? 1 : 0;
}
