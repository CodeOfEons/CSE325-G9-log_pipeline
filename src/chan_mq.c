#include "chan.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>

#define MQ_WIRE_LIMIT 8192u

typedef struct {
    uint32_t total_len;
    uint32_t offset;
} mq_frag_hdr_t;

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
    attr.mq_msgsize = msgsize < (long)MQ_WIRE_LIMIT ? msgsize : (long)MQ_WIRE_LIMIT;
    attr.mq_curmsgs = 0;
    ch->mq = mq_open(ch->mq_name, O_CREAT | O_EXCL | O_RDWR, 0600, &attr);
    if (ch->mq == (mqd_t)-1)
        return -1;
    ch->mq_wire = (size_t)attr.mq_msgsize;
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

static int send_packet(mqd_t mq, const unsigned char *packet, size_t n)
{
    while (mq_send(mq, (const char *)packet, n, 0) == -1) {
        if (errno != EINTR)
            return -1;
    }
    return 0;
}

static ssize_t recv_packet(mqd_t mq, unsigned char *packet, size_t cap)
{
    ssize_t n;

    while ((n = mq_receive(mq, (char *)packet, cap, NULL)) == -1) {
        if (errno != EINTR)
            return -1;
    }
    return n;
}

int chan_mq_send(chan_t *ch, const void *msg, size_t len)
{
    unsigned char packet[MQ_WIRE_LIMIT];
    size_t chunk_max = ch->mq_wire - sizeof(mq_frag_hdr_t);
    size_t off = 0;
    int rc = 0;

    if (sync_wait(&ch->flock->wr_lock) == -1)
        return -1;
    do {
        mq_frag_hdr_t hdr;
        size_t chunk = len - off;

        if (chunk > chunk_max)
            chunk = chunk_max;
        hdr.total_len = (uint32_t)len;
        hdr.offset = (uint32_t)off;
        memcpy(packet, &hdr, sizeof(hdr));
        memcpy(packet + sizeof(hdr), (const unsigned char *)msg + off, chunk);
        if (send_packet(ch->mq, packet, sizeof(hdr) + chunk) == -1) {
            rc = -1;
            break;
        }
        off += chunk;
    } while (off < len);
    sync_post(&ch->flock->wr_lock);
    return rc;
}

ssize_t chan_mq_recv(chan_t *ch, void *buf, size_t cap)
{
    unsigned char packet[MQ_WIRE_LIMIT];
    size_t received = 0;
    ssize_t result = -1;
    int saved = 0;

    if (sync_wait(&ch->flock->rd_lock) == -1)
        return -1;
    for (;;) {
        mq_frag_hdr_t hdr;
        ssize_t n = recv_packet(ch->mq, packet, ch->mq_wire);
        size_t chunk;

        if (n < (ssize_t)sizeof(hdr)) {
            saved = n < 0 ? errno : EBADMSG;
            break;
        }
        memcpy(&hdr, packet, sizeof(hdr));
        chunk = (size_t)n - sizeof(hdr);
        if (hdr.total_len > cap || hdr.offset != received ||
            received + chunk > hdr.total_len) {
            saved = EBADMSG;
            break;
        }
        memcpy((unsigned char *)buf + received, packet + sizeof(hdr), chunk);
        received += chunk;
        if (received == hdr.total_len) {
            result = (ssize_t)received;
            break;
        }
    }
    sync_post(&ch->flock->rd_lock);
    if (saved)
        errno = saved;
    return result;
}
