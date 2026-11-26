#include "monitor.h"

void mon_init(monitor_t *m) { (void)m; }
void mon_enter(monitor_t *m) { (void)m; }
void mon_leave(monitor_t *m) { (void)m; }
void cond_init(cond_t *c) { (void)c; }
void cond_wait(monitor_t *m, cond_t *c) { (void)m; (void)c; }
void cond_signal(monitor_t *m, cond_t *c) { (void)m; (void)c; }

int cond_timedwait(monitor_t *m, cond_t *c, long ms)
{
    (void)m; (void)c; (void)ms;
    return 0;
}
