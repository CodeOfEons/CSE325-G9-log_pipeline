# CSE325 Group 9: Telemetry Log Aggregation Pipeline

Multi-process pipeline (sensors, parsers, aggregator, writer, dashboard) that moves
telemetry messages over pipes, POSIX message queues or a shared-memory ring buffer.

## Requirements

Linux or WSL2 (Ubuntu 22.04 or newer). Do not build from /mnt/c; keep the project
inside the Linux home folder.

Packages:

    sudo apt update
    sudo apt install build-essential git

`build-essential` provides gcc and make. POSIX semaphores, shared memory and message
queues come with glibc, so nothing else is needed. Check with:

    gcc --version
    make --version

Optional: the WSL and C/C++ extensions in VS Code (open the folder with
"WSL: Open Folder in WSL").

On WSL2, if mq_open fails with a permission or "function not implemented" error,
check that `ls /dev/mqueue` works and mount it if needed:

    sudo mkdir -p /dev/mqueue && sudo mount -t mqueue none /dev/mqueue

## Build

    make            build ./log_pipeline
    make run        one demo run
    make test       every correct mode once, PASS lines only
    make test-monitor   monitor library test (forked bounded buffer), 100 runs
    make test-channels  pipe and mq channel test (4 senders, 2 receivers, 16 B to 64 KB)
    make test-rings     shared-memory ring test (packing, batching, nosync failure)
    make test-aggregator  reorder, stats table and dashboard test (semaphore and monitor)
    make clean      remove binaries and leftover IPC objects

Requires Linux or WSL2, gcc, and POSIX semaphores and message queues.

## Experiments

    scripts/run_experiments.sh           full run of E1 to E5, 5 repeats, writes results/E1.csv to E5.csv,
                                         results/machine_info.txt and results/E5_sync_loc.txt
    scripts/run_experiments.sh --quick   one repeat with small sizes, for a fast check

Run make first. A full run takes a while; do not use the machine for other work meanwhile.

## Options

To be filled in when the program is complete.

## Sample output

To be filled in when the program is complete.
