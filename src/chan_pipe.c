#include "chan.h"

#include <errno.h>
#include <stdint.h>
#include <unistd.h>

int chan_pipe_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    (void)cfg;
    ch->flock = &sh->flock[id];
    if (pipe(ch->fd) == -1)
        return -1;
    return 0;
}

void chan_pipe_destroy(chan_t *ch)
{
    if (ch->fd[0] >= 0) {
        close(ch->fd[0]);
        ch->fd[0] = -1;
    }
    if (ch->fd[1] >= 0) {
        close(ch->fd[1]);
        ch->fd[1] = -1;
    }
}

static int write_all(int fd, const void *buf, size_t len)
{
    const unsigned char *p = buf;
    size_t off = 0;

    while (off < len) {
        ssize_t n = write(fd, p + off, len - off);
        if (n == -1 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        off += (size_t)n;
    }
    return 0;
}

static int read_all(int fd, void *buf, size_t len)
{
    unsigned char *p = buf;
    size_t off = 0;

    while (off < len) {
        ssize_t n = read(fd, p + off, len - off);
        if (n == -1 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;
        off += (size_t)n;
    }
    return 0;
}

int chan_pipe_send(chan_t *ch, const void *msg, size_t len)
{
    uint32_t wire_len = (uint32_t)len;
    int rc = 0;

    if (sync_wait(&ch->flock->wr_lock) == -1)
        return -1;
    if (write_all(ch->fd[1], &wire_len, sizeof(wire_len)) == -1 ||
        write_all(ch->fd[1], msg, len) == -1)
        rc = -1;
    sync_post(&ch->flock->wr_lock);
    return rc;
}

ssize_t chan_pipe_recv(chan_t *ch, void *buf, size_t cap)
{
    uint32_t wire_len;
    ssize_t result = -1;
    int saved = 0;

    if (sync_wait(&ch->flock->rd_lock) == -1)
        return -1;
    if (read_all(ch->fd[0], &wire_len, sizeof(wire_len)) == -1)
        saved = errno;
    else if (wire_len > cap)
        saved = EMSGSIZE;
    else if (read_all(ch->fd[0], buf, wire_len) == -1)
        saved = errno;
    else
        result = (ssize_t)wire_len;
    sync_post(&ch->flock->rd_lock);
    if (saved)
        errno = saved;
    return result;
}
