#include "chan.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* rate=100 sends as fast as possible; lower values pace against this reference */
#define RATE_REF_PER_SEC 50000ull

static uint64_t xorshift64(uint64_t *s)
{
    uint64_t x = *s;

    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *s = x;
    return x;
}

static void fill_payload(unsigned char *p, size_t len, unsigned seed, int sensor, uint32_t seq)
{
    uint64_t st = ((uint64_t)seed << 32) ^ ((uint64_t)(unsigned)sensor << 24) ^ seq;
    size_t i = 16;
    int k;

    st = st * 0x9e3779b97f4a7c15ull + 0x1234567ull;
    if (st == 0)
        st = 1;
    for (k = 0; k < 4; k++) {
        int32_t v = (int32_t)(xorshift64(&st) % 2000001ull) - 1000000;
        memcpy(p + k * sizeof(v), &v, sizeof(v));
    }
    while (i + 8 <= len) {
        uint64_t r = xorshift64(&st);
        memcpy(p + i, &r, 8);
        i += 8;
    }
    if (i < len) {
        uint64_t r = xorshift64(&st);
        memcpy(p + i, &r, len - i);
    }
}

static void add_ns(struct timespec *t, uint64_t ns)
{
    t->tv_nsec += (long)(ns % 1000000000ull);
    t->tv_sec += (time_t)(ns / 1000000000ull);
    if (t->tv_nsec >= 1000000000L) {
        t->tv_nsec -= 1000000000L;
        t->tv_sec++;
    }
}

static void sleep_until(const struct timespec *t)
{
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, t, NULL) == EINTR)
        ;
}

int sensor_run(const cfg_t *cfg, shared_t *sh, chan_t *t1, int id)
{
    size_t wire = sizeof(msg_hdr_t) + cfg->msg_bytes;
    unsigned char *buf = malloc(wire);
    unsigned char *payload;
    msg_hdr_t hdr;
    struct timespec next;
    uint64_t period_ns = 0;
    uint32_t seq;

    (void)sh;
    if (!buf)
        return 1;
    payload = buf + sizeof(hdr);

    if (cfg->rate > 0 && cfg->rate < 100) {
        period_ns = 1000000000ull * 100ull / (RATE_REF_PER_SEC * (uint64_t)cfg->rate);
        clock_gettime(CLOCK_MONOTONIC, &next);
    }

    for (seq = 0; seq < cfg->items; seq++) {
        if (period_ns) {
            add_ns(&next, period_ns);
            sleep_until(&next);
        }
        fill_payload(payload, cfg->msg_bytes, cfg->seed, id, seq);
        hdr.type = MSG_DATA;
        hdr.sensor = (uint16_t)id;
        hdr.seq = seq;
        hdr.payload_len = cfg->msg_bytes;
        hdr.checksum = msg_checksum(hdr.sensor, seq, payload, cfg->msg_bytes);
        hdr.send_ns = now_ns();
        memcpy(buf, &hdr, sizeof(hdr));
        if (chan_send(t1, buf, wire) == -1) {
            free(buf);
            return 1;
        }
        if (g_res)
            g_res->items++;
    }

    hdr.type = MSG_END;
    hdr.sensor = (uint16_t)id;
    hdr.seq = cfg->items;
    hdr.payload_len = 0;
    hdr.checksum = msg_checksum(hdr.sensor, hdr.seq, NULL, 0);
    hdr.send_ns = now_ns();
    memcpy(buf, &hdr, sizeof(hdr));
    if (chan_send(t1, buf, sizeof(hdr)) == -1 || chan_flush(t1) == -1) {
        free(buf);
        return 1;
    }

    if (cfg->verbose)
        printf("sensor %d: sent %u messages\n", id, cfg->items);
    free(buf);
    return 0;
}
