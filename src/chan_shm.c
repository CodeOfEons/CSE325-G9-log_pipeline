#include "chan.h"

#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

int chan_shm_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    (void)cfg;
    ch->ring = &sh->ring[id];
    ch->ring_data = sh->data + sh->ring[id].data_off;
    ch->stage = malloc(ch->ring->slot_bytes);
    if (!ch->stage)
        return -1;
    ch->stage_n = 0;
    ch->stage_len = 0;
    return 0;
}

void chan_shm_destroy(chan_t *ch)
{
    free(ch->stage);
    ch->stage = NULL;
    ch->stage_n = 0;
    ch->stage_len = 0;
}

static unsigned char *slot_at(chan_t *ch, uint32_t index)
{
    return ch->ring_data + (size_t)index * ch->ring->slot_bytes;
}

static int ring_put_sem(chan_t *ch, const void *data, size_t len)
{
    ring_t *r = ch->ring;

    if (sync_wait(&r->empty) == -1)
        return -1;
    if (sync_wait(&r->mutex_in) == -1)
        return -1;
    memcpy(slot_at(ch, r->in), data, len);
    r->in = (r->in + 1) % r->slots;
    if (sync_post(&r->mutex_in) == -1)
        return -1;
    return sync_post(&r->full);
}

static int ring_get_sem(chan_t *ch, void *data)
{
    ring_t *r = ch->ring;

    if (sync_wait(&r->full) == -1)
        return -1;
    if (sync_wait(&r->mutex_out) == -1)
        return -1;
    memcpy(data, slot_at(ch, r->out), r->slot_bytes);
    r->out = (r->out + 1) % r->slots;
    if (sync_post(&r->mutex_out) == -1)
        return -1;
    return sync_post(&r->empty);
}

static int ring_put_nosync(chan_t *ch, const void *data, size_t len)
{
    ring_t *r = ch->ring;

    if (sync_wait(&r->empty) == -1)
        return -1;
    memcpy(slot_at(ch, r->in), data, len);
    r->in = (r->in + 1) % r->slots;
    return sync_post(&r->full);
}

static int ring_get_nosync(chan_t *ch, void *data)
{
    ring_t *r = ch->ring;

    if (sync_wait(&r->full) == -1)
        return -1;
    memcpy(data, slot_at(ch, r->out), r->slot_bytes);
    r->out = (r->out + 1) % r->slots;
    return sync_post(&r->empty);
}

static int ring_put_monitor(chan_t *ch, const void *data, size_t len)
{
    ring_t *r = ch->ring;

    mon_enter(&r->mon);
    if (r->count == r->slots)
        cond_wait(&r->mon, &r->not_full);
    memcpy(slot_at(ch, r->in), data, len);
    r->in = (r->in + 1) % r->slots;
    r->count++;
    cond_signal(&r->mon, &r->not_empty);
    mon_leave(&r->mon);
    return 0;
}

static int ring_get_monitor(chan_t *ch, void *data)
{
    ring_t *r = ch->ring;

    mon_enter(&r->mon);
    if (r->count == 0)
        cond_wait(&r->mon, &r->not_empty);
    memcpy(data, slot_at(ch, r->out), r->slot_bytes);
    r->out = (r->out + 1) % r->slots;
    r->count--;
    cond_signal(&r->mon, &r->not_full);
    mon_leave(&r->mon);
    return 0;
}

static int ring_put(chan_t *ch, const void *data, size_t len)
{
    if (len > ch->ring->slot_bytes) {
        errno = EMSGSIZE;
        return -1;
    }
    if (ch->mode == MODE_SHM_MONITOR)
        return ring_put_monitor(ch, data, len);
    if (ch->mode == MODE_NOSYNC)
        return ring_put_nosync(ch, data, len);
    return ring_put_sem(ch, data, len);
}

static int ring_get(chan_t *ch, void *data)
{
    if (ch->mode == MODE_SHM_MONITOR)
        return ring_get_monitor(ch, data);
    if (ch->mode == MODE_NOSYNC)
        return ring_get_nosync(ch, data);
    return ring_get_sem(ch, data);
}

int chan_shm_flush(chan_t *ch)
{
    int rc;

    if (ch->stage_n == 0)
        return 0;
    memcpy(ch->stage, &ch->stage_n, sizeof(ch->stage_n));
    rc = ring_put(ch, ch->stage, ch->stage_len);
    ch->stage_n = 0;
    return rc;
}

int chan_shm_send(chan_t *ch, const void *msg, size_t len)
{
    uint32_t len32 = (uint32_t)len;

    if (ch->stage_n == 0)
        ch->stage_len = sizeof(uint32_t);
    if (ch->stage_len + sizeof(len32) + len > ch->ring->slot_bytes) {
        errno = EMSGSIZE;
        return -1;
    }
    memcpy(ch->stage + ch->stage_len, &len32, sizeof(len32));
    memcpy(ch->stage + ch->stage_len + sizeof(len32), msg, len);
    ch->stage_len += sizeof(len32) + len;
    ch->stage_n++;
    if (ch->stage_n == ch->batch)
        return chan_shm_flush(ch);
    return 0;
}

ssize_t chan_shm_recv(chan_t *ch, void *buf, size_t cap)
{
    uint32_t len;

    if (ch->stage_n == 0) {
        if (ring_get(ch, ch->stage) == -1)
            return -1;
        memcpy(&ch->stage_n, ch->stage, sizeof(ch->stage_n));
        ch->stage_len = sizeof(uint32_t);
        if (ch->stage_n == 0 || ch->stage_n > ch->batch) {
            ch->stage_n = 0;
            errno = EBADMSG;
            return -1;
        }
    }
    memcpy(&len, ch->stage + ch->stage_len, sizeof(len));
    if (len > cap || ch->stage_len + sizeof(len) + len > ch->ring->slot_bytes) {
        errno = EBADMSG;
        return -1;
    }
    memcpy(buf, ch->stage + ch->stage_len + sizeof(len), len);
    ch->stage_len += sizeof(len) + len;
    ch->stage_n--;
    return (ssize_t)len;
}
