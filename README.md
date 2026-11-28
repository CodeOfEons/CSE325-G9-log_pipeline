# CSE325 Group 9: Telemetry Log Aggregation Pipeline

East West University, CSE325 Operating Systems, Fall 2026.

A multi-process pipeline written in C. Sensor processes produce telemetry messages, parser
processes validate and convert them, one aggregator keeps per-station statistics in a
shared table, one writer stores the results in `out.log`, and a dashboard process reads the
table while it is being updated. The same pipeline runs over three transports (pipes, POSIX
message queues, a shared-memory ring buffer) and in five modes, so that correctness and
performance can be compared.

    sensors (P) --T1--> parsers (Q) --T2--> aggregator --T3--> writer --> out.log
                                                |
                                          stats table (shm) <-- dashboard (every 10 ms)

T1, T2 and T3 are the channels between the stages. Each process is created with `fork()`.
No threads are used. Synchronisation uses POSIX semaphores and a monitor built from
semaphores (`src/monitor.c`).

## Requirements

Linux or WSL2 (Ubuntu 22.04 or newer). On WSL2 keep the project inside the Linux home
folder, not under /mnt/c.

    sudo apt update
    sudo apt install build-essential git

`build-essential` provides gcc and make. POSIX semaphores, shared memory and message queues
come with glibc, so nothing else is needed. Check with:

    gcc --version
    make --version

On WSL2, if `mq_open` fails with a permission or "function not implemented" error, check
that `ls /dev/mqueue` works and mount it if needed:

    sudo mkdir -p /dev/mqueue && sudo mount -t mqueue none /dev/mqueue

## Build and test

    make                   build ./log_pipeline (gcc -std=c11 -Wall -Wextra -O0 -g, no warnings)
    make run               one demo run (shm_sem, 1000 messages per sensor, verbose)
    make test              every correct mode once; prints only PASS lines, exits 0 on success
    make test-monitor      monitor library test (forked bounded buffer), 100 runs
    make test-channels     pipe and mq channel test (4 senders, 2 receivers, 16 B to 64 KB)
    make test-rings        ring buffer test (packing, batching, nosync failure)
    make test-aggregator   reorder buffer, stats table and dashboard test
    make clean             remove binaries, out.log and leftover IPC objects

## Running

    ./log_pipeline --mode=MODE [options]

### Modes

| Mode | Transport between stages | Stats table |
| --- | --- | --- |
| `nosync` | shared-memory ring buffer without index mutexes (baseline that shows the races) | semaphores |
| `pipe` | pipes with a frame lock per channel | semaphores |
| `mq` | POSIX message queues (large messages are split into fragments) | semaphores |
| `shm_sem` | ring buffer with semaphores (empty, full, mutex) | semaphores (readers-writers) |
| `shm_monitor` | ring buffer as a monitor (put/get, not_full/not_empty) | monitor (readers-writers) |

The default mode is `shm_sem`.

### Options

| Option | Meaning | Default | Range |
| --- | --- | --- | --- |
| `--mode=NAME` | nosync, pipe, mq, shm_sem or shm_monitor | shm_sem | |
| `--items=N` | messages per sensor | 50000 | 1 to 1000000000 |
| `--sensors=P` | sensor processes | 4 | 1 to 16 |
| `--parsers=Q` | parser processes | 2 | 1 to 8 |
| `--msg-bytes=B` | payload bytes per message | 256 | 16 to 65536 |
| `--slots=N` | ring buffer slots | 64 | 1 to 4096 |
| `--batch=N` | messages per ring slot (one synchronisation operation per batch) | 1 | 1 to 1024 |
| `--rate=PCT` | sensor rate in percent of 50,000 messages per second per sensor; 100 means as fast as possible | 100 | 1 to 100 |
| `--seed=S` | seed for the random signal values | 325 | 0 to 4294967295 |
| `--csv=FILE` | append one result row to FILE (header written when the file is new) | none | |
| `--verbose` | print per-process messages; keep off for measurements | off | |
| `--experiment=NAME` | experiment label written to the CSV row | manual | |
| `--param-name=NAME` | parameter label written to the CSV row | none | |
| `--param-value=VALUE` | parameter value written to the CSV row | 0 | |
| `--run=N` | repetition number written to the CSV row | 1 | |
| `-h` | print the usage text | | |

Unknown options or out-of-range values print the usage text and exit with status 2.
Ring buffer options (`--slots`, `--batch`) only change the ring buffer modes.

### Output

Every run prints these lines (the order of the per-process lines with `--verbose` can vary):

| Line | Passes when |
| --- | --- |
| `CHECK delivered` | the writer received sensors x items messages |
| `CHECK unique` | no message is missing and none is duplicated |
| `CHECK checksum` | no message is corrupt or unparsable |
| `CHECK order` | per-sensor sequence numbers reach the writer in increasing order |
| `CHECK stats` | the shared stats table equals a recount (count, sum, min, max per sensor) from `out.log` |
| `CHECK dashboard` | the dashboard never saw a half-updated station record |

A run that does not finish within 60 seconds (15 seconds for `nosync`) is stopped and prints
`CHECK watchdog: FAIL`; the other CHECK lines are still printed. A `SUMMARY` line follows
with elapsed time, throughput (messages/s and MB/s), latency (average, p50, p99), wait
times, semaphore operations and the number of violations.

Exit status: 0 when every CHECK passes, 1 when any check fails or the run is interrupted,
2 for bad options.

`out.log` holds one line per delivered message:
`sensor seq signal0 signal1 signal2 signal3 latency_ns`.

With `--csv` one row per run is appended. Columns: `group, experiment, mode, param_name,
param_value, run, elapsed_s, ops, throughput_ops_s, avg_wait_ms, max_wait_ms, violations,
msg_bytes, mb_per_s, lat_p50_us, lat_p99_us, lost, duplicated, corrupt, out_of_order,
sem_ops, lat_avg_us`.

### Sample output

    $ ./log_pipeline --mode=shm_sem --verbose --items=1000
    sensor 0: sent 1000 messages
    sensor 3: sent 1000 messages
    sensor 2: sent 1000 messages
    sensor 1: sent 1000 messages
    parser 1: forwarded 2207 messages
    parser 0: forwarded 1793 messages
    aggregator: forwarded 4000 records
    writer: logged 4000 records
    dashboard: snapshots=12 torn=0
    CHECK delivered: PASS (ops=4000 expected=4000)
    CHECK unique: PASS (missing=0 duplicates=0)
    CHECK checksum: PASS (corrupt=0)
    CHECK order: PASS (out_of_order=0)
    CHECK stats: PASS (mismatched_stations=0 log_records=4000)
    CHECK dashboard: PASS (snapshots=12 torn=0)
    SUMMARY elapsed_s=0.136077 ops=4000 throughput_ops_s=29395.157 mb_per_s=7.525 lat_avg_us=4070.835 lat_p50_us=3190.158 lat_p99_us=12016.131 avg_wait_ms=0.007581 max_wait_ms=11.550082 sem_ops=104162 violations=0 snapshots=12 torn=0

The same program without synchronisation loses, duplicates and corrupts messages:

    $ ./log_pipeline --mode=nosync --sensors=4
    CHECK watchdog: FAIL (timeout after 15 seconds)
    CHECK delivered: FAIL (ops=26138 expected=200000)
    CHECK unique: FAIL (missing=173862 duplicates=34334)
    CHECK checksum: FAIL (corrupt=13)
    CHECK order: PASS (out_of_order=0)
    CHECK stats: FAIL (mismatched_stations=2 log_records=23445)
    CHECK dashboard: PASS (snapshots=1450 torn=0)

## Experiments

    scripts/run_experiments.sh           full run of E1 to E5, 5 repeats per configuration
    scripts/run_experiments.sh --quick   one repeat with small sizes, for a fast check

Run `make` first. The script writes `results/E1.csv` to `results/E5.csv`,
`results/machine_info.txt` (CPU, cores, memory, kernel, gcc, WSL2 or not) and
`results/E5_sync_loc.txt` (lines of code of the synchronisation parts), and per-run output
to `results/logs/`. A full run takes a while; do not use the machine for other work
meanwhile.

| Experiment | What varies |
| --- | --- |
| E1 | nosync against shm_sem, 1, 2 and 4 sensors |
| E2 | message size 16 B, 256 B, 4 KB, 64 KB, all four transports |
| E3 | sensor rate 10, 50 and 100 percent |
| E4 | ring slots 1 to 256, batch 1 and 16, shm_sem and shm_monitor |
| E5 | semaphores against monitor at the default and the heaviest load (taken from the E2 runs) |

## Clean-up

The program removes every IPC object it creates (shared memory, semaphores, message
queues), also on Ctrl+C, and waits for all child processes. After a run `ls /dev/shm` and
`ipcs` show none of its objects. `make clean` also removes leftovers from a crashed run.

## Layout

    include/common.h      shared structs, constants, checksum, wait/post wrappers
    include/chan.h        channel interface (send, receive, flush)
    include/monitor.h     monitor library interface
    src/main.c            coordinator: options, IPC setup, fork, watchdog, report
    src/ipc.c             create and destroy shared memory, semaphores, channels
    src/monitor.c         monitor built from semaphores (signal-and-wait)
    src/chan_pipe.c       pipe channel with frame locks
    src/chan_mq.c         message queue channel with fragmentation
    src/chan_shm.c        ring buffer: nosync, semaphores, monitor, batching
    src/sensor.c          message generator
    src/parser.c          checksum check, conversion, END/STOP handling
    src/aggregator.c      reordering and per-station statistics
    src/writer.c          out.log and duplicate, order and missing checks
    src/dashboard.c       reads a consistent copy of the stats table every 10 ms
    src/stats.c           readers-writers locking, CHECK lines, CSV output
    scripts/              experiment runner and the test programs behind make test-*
    results/              CSV files from the experiment runs
