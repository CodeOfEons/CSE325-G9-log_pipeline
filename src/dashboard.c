#include "common.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>

int dashboard_run(const cfg_t *cfg, shared_t *sh)
{
    station_t snapshot[MAX_SENSORS];
    uint32_t finished = 0;

    while (!finished) {
        struct timespec req = {0, 10 * 1000 * 1000};
        struct timespec rem;
        int torn = 0;
        int i;

        for (;;) {
            if (nanosleep(&req, &rem) == 0 || errno != EINTR)
                break;
            req = rem;
        }

        stats_begin_read(cfg, sh);
        memcpy(snapshot, sh->table, sizeof(snapshot));
        finished = sh->finished;
        stats_end_read(cfg, sh);

        sh->snapshots++;
        for (i = 0; i < cfg->sensors; i++) {
            if (snapshot[i].guard != station_guard(&snapshot[i]))
                torn = 1;
        }
        if (torn)
            sh->torn_snapshots++;
    }

    if (cfg->verbose)
        printf("dashboard: snapshots=%llu torn=%llu\n",
               (unsigned long long)sh->snapshots,
               (unsigned long long)sh->torn_snapshots);
    return 0;
}
