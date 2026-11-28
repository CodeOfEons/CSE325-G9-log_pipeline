#include "common.h"

void mon_init(monitor_t *m)
{
    sem_init(&m->mutex, 1, 1);
    sem_init(&m->next, 1, 0);
    m->next_count = 0;
}

void mon_enter(monitor_t *m)
{
    sync_wait(&m->mutex);
}

void mon_leave(monitor_t *m)
{
    if (m->next_count > 0)
        sync_post(&m->next);
    else
        sync_post(&m->mutex);
}

void cond_init(cond_t *c)
{
    sem_init(&c->sem, 1, 0);
    c->count = 0;
}

void cond_wait(monitor_t *m, cond_t *c)
{
    c->count++;
    if (m->next_count > 0)
        sync_post(&m->next);
    else
        sync_post(&m->mutex);
    sync_wait(&c->sem);
    c->count--;
}

void cond_signal(monitor_t *m, cond_t *c)
{
    if (c->count > 0) {
        m->next_count++;
        sync_post(&c->sem);
        sync_wait(&m->next);
        m->next_count--;
    }
}
