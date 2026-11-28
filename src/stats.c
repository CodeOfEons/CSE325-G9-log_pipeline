#include "common.h"

static int use_monitor_stats(run_mode_t mode)
{
    return mode == MODE_SHM_MONITOR;
}

static void sem_begin_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    sync_wait(&rw->mutex);
    rw->read_count++;
    if (rw->read_count == 1)
        sync_wait(&rw->wrt);
    sync_post(&rw->mutex);
}

static void sem_end_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    sync_wait(&rw->mutex);
    rw->read_count--;
    if (rw->read_count == 0)
        sync_post(&rw->wrt);
    sync_post(&rw->mutex);
}

static void mon_begin_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    while (rw->writing)
        cond_wait(&rw->mon, &rw->ok_to_read);
    rw->readers++;
    cond_signal(&rw->mon, &rw->ok_to_read);
    mon_leave(&rw->mon);
}

static void mon_end_read(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    rw->readers--;
    if (rw->readers == 0)
        cond_signal(&rw->mon, &rw->ok_to_write);
    mon_leave(&rw->mon);
}

static void mon_begin_write(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    while (rw->writing || rw->readers > 0)
        cond_wait(&rw->mon, &rw->ok_to_write);
    rw->writing = 1;
    mon_leave(&rw->mon);
}

static void mon_end_write(shared_t *sh)
{
    rw_sync_t *rw = &sh->rw;

    mon_enter(&rw->mon);
    rw->writing = 0;
    cond_signal(&rw->mon, &rw->ok_to_write);
    cond_signal(&rw->mon, &rw->ok_to_read);
    mon_leave(&rw->mon);
}

void stats_begin_read(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_begin_read(sh);
    else
        sem_begin_read(sh);
}

void stats_end_read(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_end_read(sh);
    else
        sem_end_read(sh);
}

void stats_begin_write(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_begin_write(sh);
    else
        sync_wait(&sh->rw.wrt);
}

void stats_end_write(const cfg_t *cfg, shared_t *sh)
{
    if (use_monitor_stats(cfg->mode))
        mon_end_write(sh);
    else
        sync_post(&sh->rw.wrt);
}

uint32_t station_guard(const station_t *st)
{
    return st->count * GUARD_MUL ^ (uint32_t)st->sum;
}

int report_run(const cfg_t *cfg, shared_t *sh, double elapsed_s)
{
    (void)cfg; (void)sh; (void)elapsed_s;
    return 0;
}
