#ifndef CHAN_H
#define CHAN_H

#include <mqueue.h>
#include <sys/types.h>

#include "common.h"

struct chan {
    run_mode_t mode;
    int id;
    int fd[2];
    mqd_t mq;
    char mq_name[64];
    size_t mq_wire;
    ring_t *ring;
    unsigned char *ring_data;
    frame_lock_t *flock;
    uint32_t batch;
    unsigned char *stage;
    uint32_t stage_n;
    size_t stage_len;
};

int chan_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id);
void chan_destroy(chan_t *ch);

int chan_send(chan_t *ch, const void *msg, size_t len);
ssize_t chan_recv(chan_t *ch, void *buf, size_t cap);
int chan_flush(chan_t *ch);

int chan_pipe_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id);
void chan_pipe_destroy(chan_t *ch);
int chan_pipe_send(chan_t *ch, const void *msg, size_t len);
ssize_t chan_pipe_recv(chan_t *ch, void *buf, size_t cap);

int chan_mq_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id);
void chan_mq_destroy(chan_t *ch);
int chan_mq_send(chan_t *ch, const void *msg, size_t len);
ssize_t chan_mq_recv(chan_t *ch, void *buf, size_t cap);

int chan_shm_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id);
void chan_shm_destroy(chan_t *ch);
int chan_shm_send(chan_t *ch, const void *msg, size_t len);
ssize_t chan_shm_recv(chan_t *ch, void *buf, size_t cap);
int chan_shm_flush(chan_t *ch);

#endif
