# CSE325 Group 9: Telemetry Log Aggregation Pipeline

Multi-process pipeline (sensors, parsers, aggregator, writer, dashboard) that moves
telemetry messages over pipes, POSIX message queues or a shared-memory ring buffer.

## Build

    make            build ./log_pipeline
    make run        one demo run
    make test       every correct mode once, PASS lines only
    make clean      remove binaries and leftover IPC objects

Requires Linux or WSL2, gcc, and POSIX semaphores and message queues.

## Options

To be filled in when the program is complete.

## Sample output

To be filled in when the program is complete.
