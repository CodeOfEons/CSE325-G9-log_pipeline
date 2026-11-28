#include "chan.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_RECV_ERRORS 1000
#define SIGNAL_OFFSET   1000000

static int valid_data(const cfg_t *cfg, const msg_hdr_t *hdr, const unsigned char *buf, ssize_t n)
{
    const unsigned char *payload = buf + sizeof(*hdr);

    if (hdr->sensor >= cfg->sensors || hdr->payload_len < 16)
        return 0;
    if ((size_t)n != sizeof(*hdr) + hdr->payload_len)
        return 0;
    return hdr->checksum == msg_checksum(hdr->sensor, hdr->seq, payload, hdr->payload_len);
}

/* raw signals are signed offsets around zero; stored values are shifted to 0..2000000 */
static void convert_signals(unsigned char *payload)
{
    int k;

    for (k = 0; k < 4; k++) {
        int32_t v;

        memcpy(&v, payload + k * sizeof(v), sizeof(v));
        v += SIGNAL_OFFSET;
        memcpy(payload + k * sizeof(v), &v, sizeof(v));
    }
}

static int send_stops(const cfg_t *cfg, chan_t *t1)
{
    msg_hdr_t stop;
    int i;

    memset(&stop, 0, sizeof(stop));
    stop.type = MSG_STOP;
    stop.checksum = msg_checksum(0, 0, NULL, 0);
    for (i = 0; i < cfg->parsers - 1; i++) {
        stop.send_ns = now_ns();
        if (chan_send(t1, &stop, sizeof(stop)) == -1 || chan_flush(t1) == -1)
            return -1;
    }
    return 0;
}

int parser_run(const cfg_t *cfg, shared_t *sh, chan_t *t1, chan_t *t2, int id)
{
    size_t cap = sizeof(msg_hdr_t) + cfg->msg_bytes;
    unsigned char *buf = malloc(cap);
    int errors = 0;
    int rc = 0;

    if (!buf)
        return 1;

    for (;;) {
        msg_hdr_t hdr;
        ssize_t n = chan_recv(t1, buf, cap);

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
        if ((size_t)n < sizeof(hdr)) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }
        memcpy(&hdr, buf, sizeof(hdr));

        if (hdr.type == MSG_STOP)
            break;

        if (hdr.type == MSG_END) {
            uint32_t seen;

            if (hdr.sensor >= cfg->sensors || n != (ssize_t)sizeof(hdr)) {
                if (g_res)
                    g_res->corrupt++;
                continue;
            }
            if (chan_send(t2, buf, (size_t)n) == -1) {
                rc = 1;
                break;
            }
            sync_wait(&sh->ends_lock);
            seen = ++sh->ends_seen;
            sync_post(&sh->ends_lock);
            if (seen == (uint32_t)cfg->sensors) {
                if (send_stops(cfg, t1) == -1)
                    rc = 1;
                break;
            }
            continue;
        }

        if (hdr.type != MSG_DATA || !valid_data(cfg, &hdr, buf, n)) {
            if (g_res)
                g_res->corrupt++;
            continue;
        }
        convert_signals(buf + sizeof(hdr));
        if (chan_send(t2, buf, (size_t)n) == -1) {
            rc = 1;
            break;
        }
        if (g_res)
            g_res->items++;
    }

    if (chan_flush(t2) == -1)
        rc = 1;
    if (cfg->verbose && rc == 0)
        printf("parser %d: forwarded %llu messages\n", id,
               g_res ? (unsigned long long)g_res->items : 0ull);
    free(buf);
    return rc;
}
