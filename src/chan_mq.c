#include "chan.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>

static long read_long_file(const char *path, long fallback)
{
    FILE *f = fopen(path, "r");
    long value = fallback;

    if (f) {
        if (fscanf(f, "%ld", &value) != 1)
            value = fallback;
        fclose(f);
    }
    return value;
}

int chan_mq_setup(chan_t *ch, const cfg_t *cfg, shared_t *sh, int id)
{
    struct mq_attr attr;
    char tag[16];
    long maxmsg = read_long_file("/proc/sys/fs/mqueue/msg_max", 10);
    long msgsize = read_long_file("/proc/sys/fs/mqueue/msgsize_max", 8192);

    ch->flock = &sh->flock[id];
    snprintf(tag, sizeof(tag), "t%d_mq", id + 1);
    ipc_name(ch->mq_name, sizeof(ch->mq_name), tag);
    mq_unlink(ch->mq_name);

    attr.mq_flags = 0;
    attr.mq_maxmsg = cfg->slots < (uint32_t)maxmsg ? (long)cfg->slots : maxmsg;
    attr.mq_msgsize = msgsize < 8192 ? msgsize : 8192;
    attr.mq_curmsgs = 0;
    ch->mq = mq_open(ch->mq_name, O_CREAT | O_EXCL | O_RDWR, 0600, &attr);
    if (ch->mq == (mqd_t)-1)
        return -1;
    return 0;
}

void chan_mq_destroy(chan_t *ch)
{
    if (ch->mq != (mqd_t)-1) {
        mq_close(ch->mq);
        mq_unlink(ch->mq_name);
        ch->mq = (mqd_t)-1;
    }
}

int chan_mq_send(chan_t *ch, const void *msg, size_t len)
{
    (void)ch; (void)msg; (void)len;
    errno = ENOSYS;
    return -1;
}

ssize_t chan_mq_recv(chan_t *ch, void *buf, size_t cap)
{
    (void)ch; (void)buf; (void)cap;
    errno = ENOSYS;
    return -1;
}
