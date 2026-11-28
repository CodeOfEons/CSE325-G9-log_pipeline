#include "common.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CSV_HEADER "group,experiment,mode,param_name,param_value,run,elapsed_s,ops,throughput_ops_s,avg_wait_ms,max_wait_ms,violations,msg_bytes,mb_per_s,lat_p50_us,lat_p99_us,lost,duplicated,corrupt,out_of_order,sem_ops,lat_avg_us"

typedef struct {
    uint64_t count;
    int64_t sum;
    int32_t min, max;
} recount_t;

typedef struct {
    uint64_t *values;
    size_t count, cap;
    uint64_t sum;
    int alloc_failed;
} latency_list_t;

typedef struct {
    int opened;
    uint64_t records;
    uint64_t bad_lines;
    recount_t station[MAX_SENSORS];
    latency_list_t latency;
} log_scan_t;

static int use_monitor_stats(run_mode_t mode)
{
    return mode == MODE_SHM_MONITOR;
}

static void sem_begin_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    sync_wait(&rw->mutex);
    rw->read_count++;
    if (rw->read_count == 1)
        sync_wait(&rw->wrt);
    sync_post(&rw->mutex);
}

static void sem_end_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    sync_wait(&rw->mutex);
    rw->read_count--;
    if (rw->read_count == 0)
        sync_post(&rw->wrt);
    sync_post(&rw->mutex);
}

static void mon_begin_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    while (rw->writing)
        cond_wait(&rw->mon, &rw->ok_to_read);
    rw->readers++;
    cond_signal(&rw->mon, &rw->ok_to_read);
    mon_leave(&rw->mon);
}

static void mon_end_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    rw->readers--;
    if (rw->readers == 0)
        cond_signal(&rw->mon, &rw->ok_to_write);
    mon_leave(&rw->mon);
}

static void mon_begin_write(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    while (rw->writing || rw->readers > 0)
        cond_wait(&rw->mon, &rw->ok_to_write);
    rw->writing = 1;
    mon_leave(&rw->mon);
}

static void mon_end_write(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    rw->writing = 0;
    cond_signal(&rw->mon, &rw->ok_to_write);
    cond_signal(&rw->mon, &rw->ok_to_read);
    mon_leave(&rw->mon);
}

void stats_begin_read(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_begin_read(sh);
    else
        sem_begin_read(sh);
}

void stats_end_read(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_end_read(sh);
    else
        sem_end_read(sh);
}

void stats_begin_write(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_begin_write(sh);
    else
        sync_wait(&sh->rw.wrt);
}

void stats_end_write(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_end_write(sh);
    else
        sync_post(&sh->rw.wrt);
}

uint32_t station_guard(const station_t *st)
{
    return st->count * GUARD_MUL ^ (uint32_t)st->sum;
}

static int latency_add(latency_list_t *list, uint64_t value)
{
    uint64_t *next;
    size_t cap;

    if (list->count == list->cap) {
        cap = list->cap ? list->cap * 2 : 4096;
        if (cap < list->cap) {
            list->alloc_failed = 1;
            return -1;
        }
        next = realloc(list->values, cap * sizeof(*next));
        if (!next) {
            list->alloc_failed = 1;
            return -1;
        }
        list->values = next;
        list->cap = cap;
    }
    list->values[list->count++] = value;
    list->sum += value;
    return 0;
}

static int trailing_space_only(const char *line, int pos)
{
    if (pos < 0)
        return 0;
    while (line[pos] == ' ' || line[pos] == '\t' || line[pos] == '\r' || line[pos] == '\n')
        pos++;
    return line[pos] == '\0';
}

static void scan_log(const cfg_t *cfg, log_scan_t *scan)
{
    char line[256];
    FILE *log;

    memset(scan, 0, sizeof(*scan));
    log = fopen("out.log", "r");
    if (!log)
        return;
    scan->opened = 1;

    while (fgets(line, sizeof(line), log)) {
        unsigned sensor, seq;
        int s0, s1, s2, s3;
        unsigned long long latency;
        int pos = 0;
        int fields;
        recount_t *st;

        fields = sscanf(line, "%u %u %d %d %d %d %llu %n",
                        &sensor, &seq, &s0, &s1, &s2, &s3, &latency, &pos);
        if (fields != 7 || !trailing_space_only(line, pos) ||
            sensor >= (unsigned)cfg->sensors || seq >= cfg->items) {
            scan->bad_lines++;
            continue;
        }

        st = &scan->station[sensor];
        if (st->count == 0 || s0 < st->min)
            st->min = s0;
        if (st->count == 0 || s0 > st->max)
            st->max = s0;
        st->count++;
        st->sum += s0;
        scan->records++;
        latency_add(&scan->latency, latency);
    }
    fclose(log);
}

static int compare_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;

    return x < y ? -1 : x > y ? 1 : 0;
}

static double percentile_us(const uint64_t *values, size_t count, unsigned pct)
{
    uint64_t rank;

    if (!count)
        return 0.0;
    rank = ((uint64_t)pct * count + 99) / 100;
    if (rank == 0)
        rank = 1;
    return (double)values[rank - 1] / 1000.0;
}

static void sum_results(shared_t *sh, proc_result_t *total)
{
    int i;

    memset(total, 0, sizeof(*total));
    for (i = 0; i < N_RES_SLOTS; i++) {
        total->items += sh->res[i].items;
        total->corrupt += sh->res[i].corrupt;
        total->dup += sh->res[i].dup;
        total->missing += sh->res[i].missing;
        total->out_of_order += sh->res[i].out_of_order;
        total->wait_ns_total += sh->res[i].wait_ns_total;
        if (sh->res[i].wait_ns_max > total->wait_ns_max)
            total->wait_ns_max = sh->res[i].wait_ns_max;
        total->sem_ops += sh->res[i].sem_ops;
    }
}

static int stats_mismatch_count(const cfg_t *cfg, shared_t *sh, const log_scan_t *scan)
{
    int bad = 0;
    int i;

    (void)cfg;
    for (i = 0; i < MAX_SENSORS; i++) {
        const recount_t *got = &scan->station[i];
        const station_t *want = &sh->table[i];

        if ((uint64_t)want->count != got->count || want->sum != got->sum ||
            want->min != got->min || want->max != got->max ||
            want->guard != station_guard(want))
            bad++;
    }
    return bad;
}

static int append_csv(const cfg_t *cfg, double elapsed_s, uint64_t ops,
                      double throughput, double avg_wait_ms, double max_wait_ms,
                      uint64_t violations, double mb_per_s, double lat_p50_us,
                      double lat_p99_us, uint64_t lost, uint64_t duplicated,
                      uint64_t corrupt, uint64_t out_of_order, uint64_t sem_ops,
                      double lat_avg_us)
{
    FILE *csv;
    long size;
    int rc = 0;

    csv = fopen(cfg->csv, "a+");
    if (!csv)
        return -1;
    if (fseek(csv, 0, SEEK_END) == -1)
        rc = -1;
    size = rc == 0 ? ftell(csv) : 0;
    if (rc == 0 && size == 0) {
        if (fprintf(csv, CSV_HEADER "\n") < 0)
            rc = -1;
    }
    if (rc == 0 &&
        fprintf(csv, "9,%s,%s,%s,%s,%d,%.6f,%llu,%.3f,%.6f,%.6f,%llu,%u,%.3f,%.3f,%.3f,%llu,%llu,%llu,%llu,%llu,%.3f\n",
                cfg->experiment, mode_name(cfg->mode), cfg->param_name,
                cfg->param_value, cfg->run, elapsed_s,
                (unsigned long long)ops, throughput, avg_wait_ms, max_wait_ms,
                (unsigned long long)violations, cfg->msg_bytes, mb_per_s,
                lat_p50_us, lat_p99_us, (unsigned long long)lost,
                (unsigned long long)duplicated, (unsigned long long)corrupt,
                (unsigned long long)out_of_order,
                (unsigned long long)sem_ops, lat_avg_us) < 0)
        rc = -1;
    if (fclose(csv) != 0)
        rc = -1;
    return rc;
}

int report_run(const cfg_t *cfg, shared_t *sh, double elapsed_s)
{
    log_scan_t scan;
    proc_result_t total;
    const proc_result_t *writer;
    uint64_t expected = (uint64_t)cfg->sensors * cfg->items;
    uint64_t ops, lost, corrupt, out_of_order;
    uint64_t violations = 0;
    double throughput = 0.0, mb_per_s = 0.0;
    double avg_wait_ms = 0.0, max_wait_ms;
    double lat_avg_us = 0.0, lat_p50_us = 0.0, lat_p99_us = 0.0;
    int delivered_ok, unique_ok, checksum_ok, order_ok, stats_ok, dashboard_ok;
    int stats_bad;
    int rc = 0;

    scan_log(cfg, &scan);
    sum_results(sh, &total);
    writer = &sh->res[res_slot(cfg, ROLE_WRITER, 0)];

    ops = writer->items;
    lost = total.missing;
    if (lost == 0 && ops < expected)
        lost = expected - ops;
    corrupt = total.corrupt + scan.bad_lines;
    out_of_order = total.out_of_order;

    if (!scan.opened || scan.latency.alloc_failed)
        stats_bad = MAX_SENSORS;
    else
        stats_bad = stats_mismatch_count(cfg, sh, &scan);

    delivered_ok = ops == expected;
    unique_ok = total.dup == 0 && lost == 0;
    checksum_ok = corrupt == 0;
    order_ok = out_of_order == 0;
    stats_ok = stats_bad == 0;
    dashboard_ok = sh->torn_snapshots == 0;

    if (!delivered_ok) violations++;
    if (!unique_ok) violations++;
    if (!checksum_ok) violations++;
    if (!order_ok) violations++;
    if (!stats_ok) violations++;
    if (!dashboard_ok) violations++;

    if (elapsed_s > 0.0) {
        throughput = (double)ops / elapsed_s;
        mb_per_s = (double)ops * cfg->msg_bytes / elapsed_s / 1000000.0;
    }
    if (total.sem_ops)
        avg_wait_ms = (double)total.wait_ns_total / (double)total.sem_ops / 1000000.0;
    max_wait_ms = (double)total.wait_ns_max / 1000000.0;

    if (scan.latency.count) {
        qsort(scan.latency.values, scan.latency.count, sizeof(scan.latency.values[0]), compare_u64);
        lat_avg_us = (double)scan.latency.sum / scan.latency.count / 1000.0;
        lat_p50_us = percentile_us(scan.latency.values, scan.latency.count, 50);
        lat_p99_us = percentile_us(scan.latency.values, scan.latency.count, 99);
    }

    printf("CHECK delivered: %s (ops=%llu expected=%llu)\n",
           delivered_ok ? "PASS" : "FAIL",
           (unsigned long long)ops, (unsigned long long)expected);
    printf("CHECK unique: %s (missing=%llu duplicates=%llu)\n",
           unique_ok ? "PASS" : "FAIL",
           (unsigned long long)lost, (unsigned long long)total.dup);
    printf("CHECK checksum: %s (corrupt=%llu)\n",
           checksum_ok ? "PASS" : "FAIL", (unsigned long long)corrupt);
    printf("CHECK order: %s (out_of_order=%llu)\n",
           order_ok ? "PASS" : "FAIL", (unsigned long long)out_of_order);
    printf("CHECK stats: %s (mismatched_stations=%d log_records=%llu)\n",
           stats_ok ? "PASS" : "FAIL", stats_bad,
           (unsigned long long)scan.records);
    printf("CHECK dashboard: %s (snapshots=%llu torn=%llu)\n",
           dashboard_ok ? "PASS" : "FAIL",
           (unsigned long long)sh->snapshots,
           (unsigned long long)sh->torn_snapshots);
    printf("SUMMARY elapsed_s=%.6f ops=%llu throughput_ops_s=%.3f mb_per_s=%.3f lat_avg_us=%.3f lat_p50_us=%.3f lat_p99_us=%.3f avg_wait_ms=%.6f max_wait_ms=%.6f sem_ops=%llu violations=%llu snapshots=%llu torn=%llu\n",
           elapsed_s, (unsigned long long)ops, throughput, mb_per_s,
           lat_avg_us, lat_p50_us, lat_p99_us, avg_wait_ms, max_wait_ms,
           (unsigned long long)total.sem_ops, (unsigned long long)violations,
           (unsigned long long)sh->snapshots,
           (unsigned long long)sh->torn_snapshots);

    if (cfg->csv && append_csv(cfg, elapsed_s, ops, throughput, avg_wait_ms,
                               max_wait_ms, violations, mb_per_s, lat_p50_us,
                               lat_p99_us, lost, total.dup, corrupt,
                               out_of_order, total.sem_ops, lat_avg_us) == -1) {
        perror("csv");
        rc = 1;
    }

    free(scan.latency.values);
    if (violations)
        rc = 1;
    return rc;
}
