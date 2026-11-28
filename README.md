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
    make clean      remove binaries and leftover IPC objects

Requires Linux or WSL2, gcc, and POSIX semaphores and message queues.

## Options

To be filled in when the program is complete.

## Sample output

To be filled in when the program is complete.
