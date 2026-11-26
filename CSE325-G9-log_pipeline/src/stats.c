#include "common.h"

void stats_begin_read(const cfg_t *cfg, shared_t *sh) { (void)cfg; (void)sh; }
void stats_end_read(const cfg_t *cfg, shared_t *sh) { (void)cfg; (void)sh; }
void stats_begin_write(const cfg_t *cfg, shared_t *sh) { (void)cfg; (void)sh; }
void stats_end_write(const cfg_t *cfg, shared_t *sh) { (void)cfg; (void)sh; }

uint32_t station_guard(const station_t *st)
{
    (void)st;
    return 0;
}

int report_run(const cfg_t *cfg, shared_t *sh, double elapsed_s)
{
    (void)cfg; (void)sh; (void)elapsed_s;
    return 0;
}
