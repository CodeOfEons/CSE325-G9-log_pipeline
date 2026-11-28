#include "chan.h"

#include <stdio.h>
#include <string.h>

static void fill(unsigned char *buf, size_t len, unsigned seed)
{
    size_t i;

    for (i = 0; i < len; i++)
        buf[i] = (unsigned char)(seed * 31u + i);
}

static int one_mode(run_mode_t mode)
{
    static const size_t lens[] = {0, 1, 5, 32, 17, 88};
    unsigned char out[128];
    unsigned char in[128];
    unsigned char want[128];
    cfg_t cfg;
    shared_t *sh;
    chan_t ch;
    size_t i;
    int bad = 0;

    memset(&cfg, 0, sizeof(cfg));
    cfg.mode = mode;
    cfg.sensors = 1;
    cfg.parsers = 1;
    cfg.items = 1;
    cfg.msg_bytes = 64;
    cfg.slots = 8;
    cfg.batch = 4;
    cfg.rate = 100;
    cfg.seed = 325;

    sh = ipc_create(&cfg);
    if (!sh)
        return 1;
    memset(&ch, 0, sizeof(ch));
    if (chan_setup(&ch, &cfg, sh, CH_T1) == -1) {
        ipc_destroy(sh);
        return 1;
    }

    for (i = 0; i < sizeof(lens) / sizeof(lens[0]); i++) {
        fill(out, lens[i], (unsigned)i + 1u);
        if (chan_send(&ch, out, lens[i]) == -1)
            bad = 1;
    }
    if (chan_flush(&ch) == -1)
        bad = 1;
    for (i = 0; i < sizeof(lens) / sizeof(lens[0]) && !bad; i++) {
        ssize_t got = chan_recv(&ch, in, sizeof(in));
        fill(want, lens[i], (unsigned)i + 1u);
        if (got != (ssize_t)lens[i] || (lens[i] && memcmp(in, want, lens[i]) != 0))
            bad = 1;
    }

    chan_destroy(&ch);
    ipc_destroy(sh);
    if (bad) {
        fprintf(stderr, "ring_packing_test FAIL mode=%s\n", mode_name(mode));
        return 1;
    }
    printf("ring_packing_test PASS mode=%s\n", mode_name(mode));
    return 0;
}

int main(void)
{
    if (one_mode(MODE_SHM_SEM) || one_mode(MODE_SHM_MONITOR) || one_mode(MODE_NOSYNC))
        return 1;
    return 0;
}
