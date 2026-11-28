#ifndef COMMON_H
#define COMMON_H

#include <errno.h>
#include <semaphore.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#include "monitor.h"

#define MAX_SENSORS     16
#define MAX_PARSERS     8
#define MAX_PAYLOAD     65536u
#define REORDER_WINDOW  65536u
#define WATCHDOG_SECS   60
#define NOSYNC_WATCHDOG_SECS 15
#define IPC_PREFIX      "/g9_"
#define N_CHANNELS      3
#define GUARD_MUL       2654435761u

#define DEF_SENSORS     4
#define DEF_PARSERS     2
#define DEF_ITEMS       50000u
#define DEF_MSG_BYTES   256u
#define DEF_SLOTS       64u
#define DEF_BATCH       1u
#define DEF_RATE        100
#define DEF_SEED        325u

enum { MSG_DATA = 1, MSG_END = 2, MSG_STOP = 3 };
enum { CH_T1 = 0, CH_T2 = 1, CH_T3 = 2 };

typedef struct {
    uint16_t type, sensor;
    uint32_t seq;
    uint32_t payload_len;
    uint32_t checksum;
    uint64_t send_ns;
} msg_hdr_t;

typedef struct {
    uint16_t type, sensor;
    uint32_t seq;
    uint64_t send_ns;
    int32_t  signal[4];
} summary_t;

typedef enum {
    MODE_NOSYNC,
    MODE_PIPE,
    MODE_MQ,
    MODE_SHM_SEM,
    MODE_SHM_MONITOR
} run_mode_t;

typedef struct {
    run_mode_t mode;
    int sensors, parsers;
    uint32_t items;
    uint32_t msg_bytes, slots, batch;
    int rate;
    unsigned seed;
    int verbose;
    const char *csv, *experiment, *param_name, *param_value;
    int run;
} cfg_t;

typedef struct {
    uint64_t items, corrupt, dup, missing, out_of_order;
    uint64_t wait_ns_total, wait_ns_max, sem_ops;
} proc_result_t;

typedef struct {
    uint32_t count;
    int64_t  sum;
    int32_t  min, max;
    uint32_t guard;
} station_t;

typedef struct {
    sem_t empty, full, mutex_in, mutex_out;
    monitor_t mon;
    cond_t not_full, not_empty;
    uint32_t slots, in, out, count;
    uint32_t slot_bytes;
    size_t data_off;
} ring_t;

typedef struct {
    sem_t wr_lock, rd_lock;
} frame_lock_t;

typedef struct {
    sem_t mutex, wrt;
    int read_count;
    monitor_t mon;
    cond_t ok_to_read, ok_to_write;
    int readers, writing;
} rw_sync_t;

#define N_RES_SLOTS (MAX_SENSORS + MAX_PARSERS + 3)

typedef struct {
    sem_t ends_lock;
    uint32_t ends_seen;
    ring_t ring[N_CHANNELS];
    frame_lock_t flock[N_CHANNELS];
    rw_sync_t rw;
    station_t table[MAX_SENSORS];
    uint32_t finished;
    uint64_t snapshots, torn_snapshots;
    proc_result_t res[N_RES_SLOTS];
    size_t total_bytes;
    _Alignas(64) unsigned char data[];
} shared_t;

typedef enum {
    ROLE_SENSOR,
    ROLE_PARSER,
    ROLE_AGGREGATOR,
    ROLE_WRITER,
    ROLE_DASHBOARD
} role_t;

struct chan;
typedef struct chan chan_t;

extern proc_result_t *g_res;

static inline uint64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static inline int sync_wait(sem_t *s)
{
    uint64_t t0, dt;
    int r;

    if (g_res)
        g_res->sem_ops++;
    do {
        r = sem_trywait(s);
    } while (r == -1 && errno == EINTR);
    if (r == 0)
        return 0;
    t0 = now_ns();
    do {
        r = sem_wait(s);
    } while (r == -1 && errno == EINTR);
    if (g_res) {
        dt = now_ns() - t0;
        g_res->wait_ns_total += dt;
        if (dt > g_res->wait_ns_max)
            g_res->wait_ns_max = dt;
    }
    return r;
}

static inline int sync_post(sem_t *s)
{
    if (g_res)
        g_res->sem_ops++;
    return sem_post(s);
}

static inline uint32_t fnv_step(uint32_t h, uint32_t byte)
{
    return (h ^ (byte & 0xffu)) * 16777619u;
}

static inline uint32_t msg_checksum(uint16_t sensor, uint32_t seq,
                                    const unsigned char *payload, size_t len)
{
    uint32_t h = 2166136261u;
    size_t i;

    h = fnv_step(h, sensor);
    h = fnv_step(h, sensor >> 8);
    for (i = 0; i < 4; i++)
        h = fnv_step(h, seq >> (8 * i));
    for (i = 0; i < len; i++)
        h = fnv_step(h, payload[i]);
    return h;
}

static inline int res_slot(const cfg_t *cfg, role_t role, int idx)
{
    switch (role) {
    case ROLE_SENSOR:     return idx;
    case ROLE_PARSER:     return MAX_SENSORS + idx;
    case ROLE_AGGREGATOR: return MAX_SENSORS + MAX_PARSERS;
    case ROLE_WRITER:     return MAX_SENSORS + MAX_PARSERS + 1;
    default:              (void)cfg; return MAX_SENSORS + MAX_PARSERS + 2;
    }
}

const char *mode_name(run_mode_t m);
int mode_parse(const char *s, run_mode_t *out);

shared_t *ipc_create(const cfg_t *cfg);
void ipc_name(char *buf, size_t n, const char *tag);
void ipc_destroy(shared_t *sh);

void stats_begin_read(const cfg_t *cfg, shared_t *sh);
void stats_end_read(const cfg_t *cfg, shared_t *sh);
void stats_begin_write(const cfg_t *cfg, shared_t *sh);
void stats_end_write(const cfg_t *cfg, shared_t *sh);
uint32_t station_guard(const station_t *st);
int report_run(const cfg_t *cfg, shared_t *sh, double elapsed_s);

int sensor_run(const cfg_t *cfg, shared_t *sh, chan_t *t1, int id);
int parser_run(const cfg_t *cfg, shared_t *sh, chan_t *t1, chan_t *t2, int id);
int aggregator_run(const cfg_t *cfg, shared_t *sh, chan_t *t2, chan_t *t3);
int writer_run(const cfg_t *cfg, shared_t *sh, chan_t *t3);
int dashboard_run(const cfg_t *cfg, shared_t *sh);

#endif
