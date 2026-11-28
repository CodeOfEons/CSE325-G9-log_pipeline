#include "chan.h"

#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

proc_result_t *g_res = NULL;

const char *mode_name(run_mode_t m)
{
    switch (m) {
    case MODE_NOSYNC:      return "nosync";
    case MODE_PIPE:        return "pipe";
    case MODE_MQ:          return "mq";
    case MODE_SHM_SEM:     return "shm_sem";
    case MODE_SHM_MONITOR: return "shm_monitor";
    }
    return "unknown";
}

int mode_parse(const char *s, run_mode_t *out)
{
    if (strcmp(s, "nosync") == 0)
        *out = MODE_NOSYNC;
    else if (strcmp(s, "pipe") == 0)
        *out = MODE_PIPE;
    else if (strcmp(s, "mq") == 0)
        *out = MODE_MQ;
    else if (strcmp(s, "shm_sem") == 0)
        *out = MODE_SHM_SEM;
    else if (strcmp(s, "shm_monitor") == 0)
        *out = MODE_SHM_MONITOR;
    else
        return -1;
    return 0;
}

void ipc_name(char *buf, size_t n, const char *tag)
{
    snprintf(buf, n, "%s%ld_%s", IPC_PREFIX, (long)getpid(), tag);
}

static size_t align64(size_t x)
{
    return (x + 63u) & ~(size_t)63u;
}

static int uses_ring(run_mode_t mode)
{
    return mode == MODE_NOSYNC || mode == MODE_SHM_SEM || mode == MODE_SHM_MONITOR;
}

static void ring_init(ring_t *r, const cfg_t *cfg, size_t data_off)
{
    sem_init(&r->empty, 1, (int)cfg->slots);
    sem_init(&r->full, 1, 0);
    sem_init(&r->mutex_in, 1, 1);
    sem_init(&r->mutex_out, 1, 1);
    mon_init(&r->mon);
    cond_init(&r->not_full);
    cond_init(&r->not_empty);
    r->slots = cfg->slots;
    r->in = 0;
    r->out = 0;
    r->count = 0;
    r->slot_bytes = 4u + cfg->batch * (4u + (uint32_t)sizeof(msg_hdr_t) + cfg->msg_bytes);
    r->data_off = data_off;
}

shared_t *ipc_create(const cfg_t *cfg)
{
    char name[64];
    int fd;
    shared_t *sh;
    size_t data_len = 0;
    size_t off = 0;
    size_t total;
    int i;

    if (uses_ring(cfg->mode)) {
        uint32_t slot_bytes = 4u + cfg->batch * (4u + (uint32_t)sizeof(msg_hdr_t) + cfg->msg_bytes);
        size_t one = align64((size_t)cfg->slots * slot_bytes);
        data_len = one * N_CHANNELS;
    }
    total = sizeof(shared_t) + data_len;

    ipc_name(name, sizeof(name), "shared");
    shm_unlink(name);
    fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd == -1) {
        perror("shm_open");
        return NULL;
    }
    if (ftruncate(fd, (off_t)total) == -1) {
        perror("ftruncate");
        close(fd);
        shm_unlink(name);
        return NULL;
    }
    sh = mmap(NULL, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (sh == MAP_FAILED) {
        perror("mmap");
        shm_unlink(name);
        return NULL;
    }
    memset(sh, 0, total);
    sh->total_bytes = total;

    sem_init(&sh->ends_lock, 1, 1);
    for (i = 0; i < N_CHANNELS; i++) {
        size_t roff = 0;
        if (uses_ring(cfg->mode)) {
            uint32_t slot_bytes = 4u + cfg->batch * (4u + (uint32_t)sizeof(msg_hdr_t) + cfg->msg_bytes);
            roff = off;
            off += align64((size_t)cfg->slots * slot_bytes);
        }
        ring_init(&sh->ring[i], cfg, roff);
        sem_init(&sh->flock[i].wr_lock, 1, 1);
        sem_init(&sh->flock[i].rd_lock, 1, 1);
    }

    sem_init(&sh->rw.mutex, 1, 1);
    sem_init(&sh->rw.wrt, 1, 1);
    sh->rw.read_count = 0;
    mon_init(&sh->rw.mon);
    cond_init(&sh->rw.ok_to_read);
    cond_init(&sh->rw.ok_to_write);
    sh->rw.readers = 0;
    sh->rw.writing = 0;

    return sh;
}

static void mon_destroy(monitor_t *m)
{
    sem_destroy(&m->mutex);
    sem_destroy(&m->next);
}

static void cond_destroy(cond_t *c)
{
    sem_destroy(&c->sem);
}

void ipc_destroy(shared_t *sh)
{
    char name[64];
    size_t total;
    int i;

    if (!sh)
        return;
    total = sh->total_bytes;

    sem_destroy(&sh->ends_lock);
    for (i = 0; i < N_CHANNELS; i++) {
        sem_destroy(&sh->ring[i].empty);
        sem_destroy(&sh->ring[i].full);
        sem_destroy(&sh->ring[i].mutex_in);
        sem_destroy(&sh->ring[i].mutex_out);
        mon_destroy(&sh->ring[i].mon);
        cond_destroy(&sh->ring[i].not_full);
        cond_destroy(&sh->ring[i].not_empty);
        sem_destroy(&sh->flock[i].wr_lock);
        sem_destroy(&sh->flock[i].rd_lock);
    }
    sem_destroy(&sh->rw.mutex);
    sem_destroy(&sh->rw.wrt);
    mon_destroy(&sh->rw.mon);
    cond_destroy(&sh->rw.ok_to_read);
    cond_destroy(&sh->rw.ok_to_write);

    munmap(sh, total);
    ipc_name(name, sizeof(name), "shared");
    shm_unlink(name);
}

int chan_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    memset(ch, 0, sizeof(*ch));
    ch->mode = cfg->mode;
    ch->id = id;
    ch->fd[0] = -1;
    ch->fd[1] = -1;
    ch->mq = (mqd_t)-1;
    ch->batch = cfg->batch;

    switch (cfg->mode) {
    case MODE_PIPE:
        return chan_pipe_setup(ch, cfg, sh, id);
    case MODE_MQ:
        return chan_mq_setup(ch, cfg, sh, id);
    case MODE_NOSYNC:
    case MODE_SHM_SEM:
    case MODE_SHM_MONITOR:
        return chan_shm_setup(ch, cfg, sh, id);
    }
    errno = EINVAL;
    return -1;
}

void chan_destroy(chan_t *ch)
{
    switch (ch->mode) {
    case MODE_PIPE:
        chan_pipe_destroy(ch);
        break;
    case MODE_MQ:
        chan_mq_destroy(ch);
        break;
    case MODE_NOSYNC:
    case MODE_SHM_SEM:
    case MODE_SHM_MONITOR:
        chan_shm_destroy(ch);
        break;
    }
}

int chan_send(chan_t *ch, const void *msg, size_t len)
{
    switch (ch->mode) {
    case MODE_PIPE:
        return chan_pipe_send(ch, msg, len);
    case MODE_MQ:
        return chan_mq_send(ch, msg, len);
    case MODE_NOSYNC:
    case MODE_SHM_SEM:
    case MODE_SHM_MONITOR:
        return chan_shm_send(ch, msg, len);
    }
    errno = EINVAL;
    return -1;
}

ssize_t chan_recv(chan_t *ch, void *buf, size_t cap)
{
    switch (ch->mode) {
    case MODE_PIPE:
        return chan_pipe_recv(ch, buf, cap);
    case MODE_MQ:
        return chan_mq_recv(ch, buf, cap);
    case MODE_NOSYNC:
    case MODE_SHM_SEM:
    case MODE_SHM_MONITOR:
        return chan_shm_recv(ch, buf, cap);
    }
    errno = EINVAL;
    return -1;
}

int chan_flush(chan_t *ch)
{
    switch (ch->mode) {
    case MODE_NOSYNC:
    case MODE_SHM_SEM:
    case MODE_SHM_MONITOR:
        return chan_shm_flush(ch);
    case MODE_PIPE:
    case MODE_MQ:
        return 0;
    }
    errno = EINVAL;
    return -1;
}
