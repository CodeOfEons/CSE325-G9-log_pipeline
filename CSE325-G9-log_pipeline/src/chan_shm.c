#include "chan.h"

int chan_shm_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    (void)ch; (void)cfg; (void)sh; (void)id;
    return 0;
}

void chan_shm_destroy(chan_t *ch) { (void)ch; }

int chan_shm_send(chan_t *ch, const void *msg, size_t len)
{
    (void)ch; (void)msg; (void)len;
    return -1;
}

ssize_t chan_shm_recv(chan_t *ch, void *buf, size_t cap)
{
    (void)ch; (void)buf; (void)cap;
    return -1;
}

int chan_shm_flush(chan_t *ch)
{
    (void)ch;
    return 0;
}
