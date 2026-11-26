#include "chan.h"

proc_result_t *g_res = NULL;

const char *mode_name(run_mode_t m)
{
    (void)m;
    return "";
}

int mode_parse(const char *s, run_mode_t *out)
{
    (void)s; (void)out;
    return -1;
}

shared_t *ipc_create(const cfg_t *cfg)
{
    (void)cfg;
    return NULL;
}

void ipc_name(char *buf, size_t n, const char *tag)
{
    (void)buf; (void)n; (void)tag;
}

void ipc_destroy(shared_t *sh)
{
    (void)sh;
}

int chan_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    (void)ch; (void)cfg; (void)sh; (void)id;
    return 0;
}

void chan_destroy(chan_t *ch)
{
    (void)ch;
}

int chan_send(chan_t *ch, const void *msg, size_t len)
{
    (void)ch; (void)msg; (void)len;
    return -1;
}

ssize_t chan_recv(chan_t *ch, void *buf, size_t cap)
{
    (void)ch; (void)buf; (void)cap;
    return -1;
}

int chan_flush(chan_t *ch)
{
    (void)ch;
    return 0;
}
