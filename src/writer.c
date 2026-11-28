#include "chan.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LOG_BUF_BYTES (1u << 20)
#define MAX_RECV_ERRORS 1000

int writer_run(const cfg_t *cfg, shared_t *sh, chan_t *t3)
{
    unsigned char *seen[MAX_SENSORS] = {0};
    uint32_t last[MAX_SENSORS];
    int has_last[MAX_SENSORS] = {0};
    size_t map_bytes = ((size_t)cfg->items + 7) / 8;
    char *logbuf = malloc(LOG_BUF_BYTES);
    FILE *log = fopen("out.log", "w");
    uint64_t delivered = 0;
    int errors = 0;
    int rc = 0;
    int i;

    (void)sh;
    for (i = 0; i < cfg->sensors; i++) {
        seen[i] = calloc(map_bytes ? map_bytes : 1, 1);
        if (!seen[i])
            rc = 1;
    }
    if (!log || !logbuf || rc) {
        rc = 1;
        goto out;
    }
    setvbuf(log, logbuf, _IOFBF, LOG_BUF_BYTES);

    for (;;) {
        summary_t rec;
        ssize_t n = chan_recv(t3, &rec, sizeof(rec));
        uint64_t now, lat;
        unsigned char *byte;
        unsigned char bit;

        if (n == -1) {
            if (g_res)
                g_res->corrupt++;
            if (++errors >= MAX_RECV_ERRORS) {
                rc = 1;
                break;
            }
            continue;
        }
        errors = 0;
        if (n != (ssize_t)sizeof(rec)) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }
        if (rec.type == MSG_END)
            break;
        if (rec.type != MSG_DATA || rec.sensor >= cfg->sensors || rec.seq >= cfg->items) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }

        now = now_ns();
        lat = now > rec.send_ns ? now - rec.send_ns : 0;
        fprintf(log, "%u %u %d %d %d %d %llu\n", rec.sensor, rec.seq,
                rec.signal[0], rec.signal[1], rec.signal[2], rec.signal[3],
                (unsigned long long)lat);
        delivered++;
        if (g_res)
            g_res->items++;

        byte = &seen[rec.sensor][rec.seq / 8];
        bit = (unsigned char)(1u << (rec.seq % 8));
        if (*byte & bit) {
            if (g_res)
                g_res->dup++;
        } else {
            *byte |= bit;
            if (has_last[rec.sensor] && rec.seq < last[rec.sensor]) {
                if (g_res)
                    g_res->out_of_order++;
            }
        }
        if (!has_last[rec.sensor] || rec.seq > last[rec.sensor])
            last[rec.sensor] = rec.seq;
        has_last[rec.sensor] = 1;
    }

    if (g_res) {
        g_res->items = delivered;
        for (i = 0; i < cfg->sensors; i++) {
            uint32_t s;
            for (s = 0; s < cfg->items; s++) {
                if (!(seen[i][s / 8] & (1u << (s % 8))))
                    g_res->missing++;
            }
        }
    }
    if (cfg->verbose && rc == 0)
        printf("writer: logged %llu records\n", (unsigned long long)delivered);

out:
    if (log && fclose(log) != 0)
        rc = 1;
    free(logbuf);
    for (i = 0; i < cfg->sensors; i++)
        free(seen[i]);
    return rc;
}
