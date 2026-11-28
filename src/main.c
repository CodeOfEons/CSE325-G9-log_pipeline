#include "chan.h"

#include <errno.h>
#include <getopt.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#define MAX_CHILDREN (MAX_SENSORS + MAX_PARSERS + 3)

typedef struct {
    pid_t pid;
    int alive;
} child_t;

static volatile sig_atomic_t sigint_seen;
static volatile sig_atomic_t watchdog_seen;

static void signal_handler(int sig)
{
    if (sig == SIGINT)
        sigint_seen = 1;
    else if (sig == SIGALRM)
        watchdog_seen = 1;
}

static void usage(FILE *f, const char *prog)
{
    fprintf(f,
        "usage: %s [options]\n"
        "  --mode=NAME          nosync, pipe, mq, shm_sem, or shm_monitor\n"
        "  --items=N            messages per sensor (default %u)\n"
        "  --seed=S             deterministic seed (default %u)\n"
        "  --csv=FILE           append one CSV result row\n"
        "  --verbose            print per-event diagnostics\n"
        "  --sensors=P          sensor processes, 1..%d (default %d)\n"
        "  --parsers=Q          parser processes, 1..%d (default %d)\n"
        "  --msg-bytes=B        payload bytes, 16..%u (default %u)\n"
        "  --slots=N            ring slots, 1..4096 (default %u)\n"
        "  --batch=N            messages per ring slot, 1..1024 (default %u)\n"
        "  --rate=PCT           sensor rate, 1..100 percent of 50000 msg/s per sensor (100 = unlimited)\n"
        "  --experiment=NAME    experiment label for CSV output\n"
        "  --param-name=NAME    parameter label for CSV output\n"
        "  --param-value=VALUE  parameter value for CSV output\n"
        "  --run=N              repetition number for CSV output\n",
        prog, DEF_ITEMS, DEF_SEED, MAX_SENSORS, DEF_SENSORS,
        MAX_PARSERS, DEF_PARSERS, MAX_PAYLOAD, DEF_MSG_BYTES,
        DEF_SLOTS, DEF_BATCH);
}

static int parse_num(const char *s, unsigned long min, unsigned long max, unsigned long *out)
{
    char *end = NULL;
    unsigned long value;

    errno = 0;
    value = strtoul(s, &end, 10);
    if (errno || !s[0] || !end || *end != '\0' || value < min || value > max)
        return -1;
    *out = value;
    return 0;
}

static int parse_options(int argc, char **argv, cfg_t *cfg)
{
    enum {
        OPT_MODE = 1000,
        OPT_ITEMS,
        OPT_SEED,
        OPT_CSV,
        OPT_VERBOSE,
        OPT_SENSORS,
        OPT_PARSERS,
        OPT_MSG_BYTES,
        OPT_SLOTS,
        OPT_BATCH,
        OPT_RATE,
        OPT_EXPERIMENT,
        OPT_PARAM_NAME,
        OPT_PARAM_VALUE,
        OPT_RUN
    };
    static const struct option options[] = {
        {"mode", required_argument, NULL, OPT_MODE},
        {"items", required_argument, NULL, OPT_ITEMS},
        {"seed", required_argument, NULL, OPT_SEED},
        {"csv", required_argument, NULL, OPT_CSV},
        {"verbose", no_argument, NULL, OPT_VERBOSE},
        {"sensors", required_argument, NULL, OPT_SENSORS},
        {"parsers", required_argument, NULL, OPT_PARSERS},
        {"msg-bytes", required_argument, NULL, OPT_MSG_BYTES},
        {"slots", required_argument, NULL, OPT_SLOTS},
        {"batch", required_argument, NULL, OPT_BATCH},
        {"rate", required_argument, NULL, OPT_RATE},
        {"experiment", required_argument, NULL, OPT_EXPERIMENT},
        {"param-name", required_argument, NULL, OPT_PARAM_NAME},
        {"param-value", required_argument, NULL, OPT_PARAM_VALUE},
        {"run", required_argument, NULL, OPT_RUN},
        {NULL, 0, NULL, 0}
    };
    int c;
    unsigned long n;

    memset(cfg, 0, sizeof(*cfg));
    cfg->mode = MODE_SHM_SEM;
    cfg->sensors = DEF_SENSORS;
    cfg->parsers = DEF_PARSERS;
    cfg->items = DEF_ITEMS;
    cfg->msg_bytes = DEF_MSG_BYTES;
    cfg->slots = DEF_SLOTS;
    cfg->batch = DEF_BATCH;
    cfg->rate = DEF_RATE;
    cfg->seed = DEF_SEED;
    cfg->experiment = "manual";
    cfg->param_name = "none";
    cfg->param_value = "0";
    cfg->run = 1;

    while ((c = getopt_long(argc, argv, "h", options, NULL)) != -1) {
        switch (c) {
        case OPT_MODE:
            if (mode_parse(optarg, &cfg->mode) == -1)
                return -1;
            break;
        case OPT_ITEMS:
            if (parse_num(optarg, 1, 1000000000ul, &n) == -1) return -1;
            cfg->items = (uint32_t)n;
            break;
        case OPT_SEED:
            if (parse_num(optarg, 0, 4294967295ul, &n) == -1) return -1;
            cfg->seed = (unsigned)n;
            break;
        case OPT_CSV:
            cfg->csv = optarg;
            break;
        case OPT_VERBOSE:
            cfg->verbose = 1;
            break;
        case OPT_SENSORS:
            if (parse_num(optarg, 1, MAX_SENSORS, &n) == -1) return -1;
            cfg->sensors = (int)n;
            break;
        case OPT_PARSERS:
            if (parse_num(optarg, 1, MAX_PARSERS, &n) == -1) return -1;
            cfg->parsers = (int)n;
            break;
        case OPT_MSG_BYTES:
            if (parse_num(optarg, 16, MAX_PAYLOAD, &n) == -1) return -1;
            cfg->msg_bytes = (uint32_t)n;
            break;
        case OPT_SLOTS:
            if (parse_num(optarg, 1, 4096, &n) == -1) return -1;
            cfg->slots = (uint32_t)n;
            break;
        case OPT_BATCH:
            if (parse_num(optarg, 1, 1024, &n) == -1) return -1;
            cfg->batch = (uint32_t)n;
            break;
        case OPT_RATE:
            if (parse_num(optarg, 1, 100, &n) == -1) return -1;
            cfg->rate = (int)n;
            break;
        case OPT_EXPERIMENT:
            cfg->experiment = optarg;
            break;
        case OPT_PARAM_NAME:
            cfg->param_name = optarg;
            break;
        case OPT_PARAM_VALUE:
            cfg->param_value = optarg;
            break;
        case OPT_RUN:
            if (parse_num(optarg, 1, 1000000, &n) == -1) return -1;
            cfg->run = (int)n;
            break;
        case 'h':
            usage(stdout, argv[0]);
            exit(0);
        default:
            return -1;
        }
    }
    if (optind != argc)
        return -1;
    return 0;
}

static pid_t spawn_role(const cfg_t *cfg, shared_t *sh, chan_t chans[N_CHANNELS], role_t role, int idx)
{
    pid_t pid = fork();

    if (pid != 0)
        return pid;

    g_res = &sh->res[res_slot(cfg, role, idx)];
    switch (role) {
    case ROLE_SENSOR:
        _exit(sensor_run(cfg, sh, &chans[CH_T1], idx) == 0 ? 0 : 1);
    case ROLE_PARSER:
        _exit(parser_run(cfg, sh, &chans[CH_T1], &chans[CH_T2], idx) == 0 ? 0 : 1);
    case ROLE_AGGREGATOR:
        _exit(aggregator_run(cfg, sh, &chans[CH_T2], &chans[CH_T3]) == 0 ? 0 : 1);
    case ROLE_WRITER:
        _exit(writer_run(cfg, sh, &chans[CH_T3]) == 0 ? 0 : 1);
    case ROLE_DASHBOARD:
        _exit(dashboard_run(cfg, sh) == 0 ? 0 : 1);
    }
    _exit(1);
}

static void kill_remaining(child_t *children, int n)
{
    int i;

    for (i = 0; i < n; i++) {
        if (children[i].alive)
            kill(children[i].pid, SIGKILL);
    }
}

static int wait_children(child_t *children, int n)
{
    int remaining = n;
    int bad = 0;
    int killing = 0;
    int i;

    while (remaining > 0) {
        int status = 0;
        pid_t pid;

        if ((sigint_seen || watchdog_seen) && !killing) {
            kill_remaining(children, n);
            killing = 1;
            bad = 1;
        }

        pid = waitpid(-1, &status, 0);
        if (pid == -1) {
            if (errno == EINTR)
                continue;
            if (errno != ECHILD)
                bad = 1;
            break;
        }
        for (i = 0; i < n; i++) {
            if (children[i].alive && children[i].pid == pid) {
                children[i].alive = 0;
                remaining--;
                break;
            }
        }
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
            bad = 1;
    }
    return bad;
}

static void install_signal_handlers(void)
{
    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGALRM, &sa, NULL);
}

int main(int argc, char **argv)
{
    cfg_t cfg;
    shared_t *sh = NULL;
    chan_t chans[N_CHANNELS];
    child_t children[MAX_CHILDREN];
    int nchildren = 0;
    int i;
    int bad = 0;
    int watchdog_secs = WATCHDOG_SECS;
    uint64_t start_ns, end_ns;
    double elapsed_s;

    setvbuf(stdout, NULL, _IONBF, 0);
    install_signal_handlers();

    if (parse_options(argc, argv, &cfg) == -1) {
        usage(stderr, argv[0]);
        return 2;
    }

    memset(chans, 0, sizeof(chans));
    memset(children, 0, sizeof(children));
    if (cfg.mode == MODE_NOSYNC)
        watchdog_secs = NOSYNC_WATCHDOG_SECS;

    sh = ipc_create(&cfg);
    if (!sh)
        return 1;
    for (i = 0; i < N_CHANNELS; i++) {
        if (chan_setup(&chans[i], &cfg, sh, i) == -1) {
            perror("chan_setup");
            bad = 1;
            goto out;
        }
    }
    if (sigint_seen) {
        bad = 1;
        goto out;
    }

    start_ns = now_ns();

    for (i = 0; i < cfg.sensors; i++) {
        pid_t pid = spawn_role(&cfg, sh, chans, ROLE_SENSOR, i);
        if (pid == -1) { bad = 1; goto fork_failed; }
        children[nchildren].pid = pid;
        children[nchildren].alive = 1;
        nchildren++;
    }
    for (i = 0; i < cfg.parsers; i++) {
        pid_t pid = spawn_role(&cfg, sh, chans, ROLE_PARSER, i);
        if (pid == -1) { bad = 1; goto fork_failed; }
        children[nchildren].pid = pid;
        children[nchildren].alive = 1;
        nchildren++;
    }
    for (i = 0; i < 3; i++) {
        role_t role = i == 0 ? ROLE_AGGREGATOR : i == 1 ? ROLE_WRITER : ROLE_DASHBOARD;
        pid_t pid = spawn_role(&cfg, sh, chans, role, 0);
        if (pid == -1) { bad = 1; goto fork_failed; }
        children[nchildren].pid = pid;
        children[nchildren].alive = 1;
        nchildren++;
    }

    alarm((unsigned)watchdog_secs);
    if (wait_children(children, nchildren))
        bad = 1;
    alarm(0);

fork_failed:
    if (bad && nchildren > 0) {
        kill_remaining(children, nchildren);
        while (waitpid(-1, NULL, 0) != -1 || errno == EINTR)
            ;
    }
    end_ns = now_ns();
    elapsed_s = (double)(end_ns - start_ns) / 1000000000.0;

    if (watchdog_seen) {
        printf("CHECK watchdog: FAIL (timeout after %d seconds)\n", watchdog_secs);
        bad = 1;
    }
    if (sigint_seen) {
        printf("CHECK run: FAIL (interrupted by SIGINT)\n");
        bad = 1;
    }
    if (!sigint_seen) {
        if (report_run(&cfg, sh, elapsed_s) != 0)
            bad = 1;
    }

out:
    for (i = 0; i < N_CHANNELS; i++)
        chan_destroy(&chans[i]);
    ipc_destroy(sh);
    return bad ? 1 : 0;
}
