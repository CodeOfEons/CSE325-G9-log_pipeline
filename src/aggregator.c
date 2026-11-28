#include "chan.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    summary_t *records;
    unsigned char *used;
    uint32_t next;
    int end_seen;
    int done;
} reorder_state_t;

static void free_reorder(reorder_state_t *states, int sensors)
{
    int i;

    if (!states)
        return;
    for (i = 0; i < sensors; i++) {
        free(states[i].records);
        free(states[i].used);
    }
    free(states);
}

static reorder_state_t *alloc_reorder(int sensors)
{
    reorder_state_t *states = calloc((size_t)sensors, sizeof(*states));
    int i;

    if (!states)
        return NULL;
    for (i = 0; i < sensors; i++) {
        states[i].records = calloc(REORDER_WINDOW, sizeof(*states[i].records));
        states[i].used = calloc(REORDER_WINDOW, 1);
        if (!states[i].records || !states[i].used) {
            free_reorder(states, sensors);
            return NULL;
        }
    }
    return states;
}

static int parse_record(const cfg_t *cfg, const unsigned char *buf, ssize_t len, summary_t *out)
{
    msg_hdr_t hdr;
    const unsigned char *payload;

    if (len < (ssize_t)sizeof(hdr))
        return -1;
    memcpy(&hdr, buf, sizeof(hdr));
    if ((ssize_t)(sizeof(hdr) + hdr.payload_len) != len)
        return -1;
    if (hdr.sensor >= cfg->sensors)
        return -1;

    memset(out, 0, sizeof(*out));
    out->type = hdr.type;
    out->sensor = hdr.sensor;
    out->seq = hdr.seq;
    out->send_ns = hdr.send_ns;

    if (hdr.type == MSG_DATA) {
        if (hdr.payload_len < 16)
            return -1;
        payload = buf + sizeof(hdr);
        memcpy(out->signal, payload, sizeof(out->signal));
        return 0;
    }
    if (hdr.type == MSG_END)
        return 0;
    return -1;
}

static int update_stats_and_forward(const cfg_t *cfg, shared_t *sh, chan_t *t3,
                                    const summary_t *record)
{
    station_t *st = &sh->table[record->sensor];
    int32_t value = record->signal[0];
    int rc;

    stats_begin_write(cfg, sh);
    if (st->count == 0) {
        st->min = value;
        st->max = value;
    } else {
        if (value < st->min)
            st->min = value;
        if (value > st->max)
            st->max = value;
    }
    st->count++;
    st->sum += value;
    st->guard = station_guard(st);
    stats_end_write(cfg, sh);

    rc = chan_send(t3, record, sizeof(*record));
    if (rc == 0 && g_res)
        g_res->items++;
    return rc;
}

static int drain_reorder(const cfg_t *cfg, shared_t *sh, chan_t *t3,
                         reorder_state_t *st)
{
    while (st->next < cfg->items && st->used[st->next % REORDER_WINDOW]) {
        uint32_t idx = st->next % REORDER_WINDOW;
        summary_t record = st->records[idx];

        st->used[idx] = 0;
        if (update_stats_and_forward(cfg, sh, t3, &record) == -1)
            return -1;
        st->next++;
    }
    return 0;
}

static int store_record(const cfg_t *cfg, reorder_state_t *st, const summary_t *record)
{
    uint32_t idx;

    if (record->seq >= cfg->items) {
        if (g_res)
            g_res->corrupt++;
        return 0;
    }
    if (record->seq < st->next) {
        if (g_res)
            g_res->dup++;
        return 0;
    }
    if (record->seq - st->next >= REORDER_WINDOW) {
        if (g_res)
            g_res->out_of_order++;
        return 0;
    }

    idx = record->seq % REORDER_WINDOW;
    if (st->used[idx]) {
        if (g_res)
            g_res->dup++;
        return 0;
    }
    st->records[idx] = *record;
    st->used[idx] = 1;
    return 0;
}

static int finish_stream(const cfg_t *cfg, shared_t *sh, chan_t *t3)
{
    summary_t end;

    memset(&end, 0, sizeof(end));
    end.type = MSG_END;
    end.seq = cfg->items;
    if (chan_send(t3, &end, sizeof(end)) == -1)
        return -1;
    if (chan_flush(t3) == -1)
        return -1;

    stats_begin_write(cfg, sh);
    sh->finished = 1;
    stats_end_write(cfg, sh);
    return 0;
}

int aggregator_run(const cfg_t *cfg, shared_t *sh, chan_t *t2, chan_t *t3)
{
    size_t cap = sizeof(msg_hdr_t) + cfg->msg_bytes;
    unsigned char *buf = malloc(cap);
    reorder_state_t *states;
    int finished = 0;
    int bad = 0;

    if (!buf)
        return 1;
    states = alloc_reorder(cfg->sensors);
    if (!states) {
        free(buf);
        return 1;
    }

    while (finished < cfg->sensors) {
        ssize_t n = chan_recv(t2, buf, cap);
        summary_t record;
        reorder_state_t *st;

        if (n == -1) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }
        if (parse_record(cfg, buf, n, &record) == -1) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }
        st = &states[record.sensor];

        if (record.type == MSG_END) {
            if (record.seq != cfg->items) {
                if (g_res)
                    g_res->corrupt++;
                continue;
            }
            if (st->end_seen) {
                if (g_res)
                    g_res->dup++;
            }
            st->end_seen = 1;
        } else {
            if (store_record(cfg, st, &record) == -1) {
                bad = 1;
                break;
            }
            if (drain_reorder(cfg, sh, t3, st) == -1) {
                bad = 1;
                break;
            }
        }

        if (!st->done && st->end_seen && st->next == cfg->items) {
            st->done = 1;
            finished++;
        }
    }

    if (!bad && finish_stream(cfg, sh, t3) == -1)
        bad = 1;
    if (bad) {
        stats_begin_write(cfg, sh);
        sh->finished = 1;
        stats_end_write(cfg, sh);
    }

    if (cfg->verbose && !bad)
        printf("aggregator: forwarded %llu records\n",
               g_res ? (unsigned long long)g_res->items : 0ull);

    free_reorder(states, cfg->sensors);
    free(buf);
    return bad ? 1 : 0;
}
