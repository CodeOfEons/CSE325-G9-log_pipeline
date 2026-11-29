# CSE325 Group 9 — Bonus: Zero-Copy Shared-Memory Pipeline

This directory is a self-contained demonstration of the Section 5 bonus idea. It does not modify or replace the main project's existing `shm_sem` implementation.

## Design

The program creates one shared-memory mapping before `fork()` and runs three processes:

1. The parent acts as the sensor/producer. It obtains a free slot, writes a 64 KB message into that shared slot, and publishes the slot index.
2. The parser process receives only the slot index. In `zero-copy` mode it validates the slot length and transforms the payload directly in the shared slot. It then publishes the same slot index to the aggregator.
3. The aggregator receives the slot index, validates the transformed payload directly in the same slot, and returns the index to the free-slot queue.

The free, ready, and processed queues contain only `uint32_t` slot indices. Each queue is bounded and protected by process-shared POSIX semaphores (`sem_init(..., 1, ...)`). A slot cannot be reused until the aggregator returns its index to the free queue.

## Copy baseline vs zero-copy

- `copy`: parser copies the complete payload to a private buffer, transforms it, copies it back; aggregator also copies the payload to a private buffer before validation.
- `zero-copy`: parser and aggregator operate directly on the shared-memory slot. Only slot indices move between stages.

The sensor still writes the original message into the slot. The zero-copy optimization removes the additional parser/aggregator full-payload copies; it does not claim that the entire pipeline performs no memory copies whatsoever.

## Build and run (Linux / WSL2)

```bash
cd bonus
make
./zero_copy_bonus --mode zero-copy --items 2000 --bytes 65536 --slots 16
./zero_copy_bonus --mode copy --items 2000 --bytes 65536 --slots 16
```

Options:

- `--mode copy|zero-copy`
- `--items N` (default 2000)
- `--bytes N` (1–65536; default 65536)
- `--slots N` (2–64; default 16)

## Run five benchmark repetitions

```bash
./run_benchmark.sh
```

This runs each mode five times at 64 KB and writes `bonus/results/bonus_64k.csv`. It reports median MB/s and percentage throughput gain. Use the actual output from your machine in the report; do not copy example numbers.

## Correctness checks

Each run prints `CHECK delivered` and `CHECK integrity`. Both must PASS. The benchmark is a focused three-process bonus demonstration with one parser and one aggregator; it is not a replacement for the main project's full P-sensor/Q-parser end-to-end test suite. The main project should continue to be tested independently with `make test`.
