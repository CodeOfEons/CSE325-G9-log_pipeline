#include "chan.h"

#include <errno.h>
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

int chan_pipe_send(chan_t *ch, const void *msg, size_t len)
{
    (void)ch; (void)msg; (void)len;
    errno = ENOSYS;
    return -1;
}

ssize_t chan_pipe_recv(chan_t *ch, void *buf, size_t cap)
{
    (void)ch; (void)buf; (void)cap;
    errno = ENOSYS;
    return -1;
}
