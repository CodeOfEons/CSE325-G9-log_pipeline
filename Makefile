CC     = gcc
CFLAGS = -std=c11 -D_GNU_SOURCE -Wall -Wextra -O0 -g -Iinclude -MMD -MP
LDLIBS = -pthread -lrt
BIN    = log_pipeline
SRCS   = $(wildcard src/*.c)
OBJS   = $(patsubst src/%.c,build/%.o,$(SRCS))
MODES  = pipe mq shm_sem shm_monitor

.PHONY: all run test test-monitor test-channels test-rings test-aggregator clean

all: $(BIN)

$(BIN): $(OBJS)
	$(CC) $(OBJS) -o $@ $(LDLIBS)

build/%.o: src/%.c
	@mkdir -p build
	$(CC) $(CFLAGS) -c $< -o $@

build/monitor_test: scripts/monitor_test.c build/monitor.o
	$(CC) $(CFLAGS) $^ -o $@ $(LDLIBS)

build/channel_test: scripts/channel_test.c build/ipc.o build/chan_pipe.o build/chan_mq.o build/chan_shm.o build/monitor.o
	$(CC) $(CFLAGS) $^ -o $@ $(LDLIBS)

build/ring_packing_test: scripts/ring_packing_test.c build/ipc.o build/chan_pipe.o build/chan_mq.o build/chan_shm.o build/monitor.o
	$(CC) $(CFLAGS) $^ -o $@ $(LDLIBS)

build/aggregator_test: scripts/aggregator_test.c build/ipc.o build/chan_pipe.o build/chan_mq.o build/chan_shm.o build/monitor.o build/aggregator.o build/dashboard.o build/stats.o
	$(CC) $(CFLAGS) $^ -o $@ $(LDLIBS)

-include $(OBJS:.o=.d)

run: $(BIN)
	./$(BIN) --mode=shm_sem --items=1000 --verbose

test-monitor: build/monitor_test
	@set -e; i=0; while [ $$i -lt 100 ]; do \
	  out=$$(./build/monitor_test) || { echo "$$out"; exit 1; }; \
	  i=$$((i + 1)); \
	done; echo "monitor_test PASS: 100 consecutive runs"

test-channels: build/channel_test
	@set -e; for m in pipe mq; do \
	  for b in 16 256 4096 65536; do \
	    timeout 20 ./build/channel_test $$m $$b 8; \
	  done; \
	done

test-aggregator: build/aggregator_test
	@set -e; timeout 20 ./build/aggregator_test shm_sem; \
	timeout 20 ./build/aggregator_test shm_monitor

test-rings: build/channel_test build/ring_packing_test
	@set -e; ./build/ring_packing_test; for m in shm_sem shm_monitor; do \
	  for batch in 1 16; do \
	    timeout 20 ./build/channel_test $$m 256 17 4 2 $$batch 4; \
	  done; \
	done; \
	timeout 20 ./build/channel_test nosync 256 16 1 1 1 4; \
	failed=0; for i in $$(seq 1 30); do \
	  if ! timeout 20 ./build/channel_test nosync 65536 16 4 2 1 4 >/dev/null 2>&1; then failed=1; break; fi; \
	done; \
	if [ $$failed -eq 1 ]; then echo "nosync P=4 failed as expected (attempt $$i)"; \
	else echo "nosync P=4 never failed in 30 attempts"; exit 1; fi

test: $(BIN)
	@fail=0; for m in $(MODES); do \
	  out=$$(./$(BIN) --mode=$$m --items=2000 2>&1) || fail=1; \
	  echo "$$out" | grep '^CHECK .*PASS'; \
	  passes=$$(printf '%s\n' "$$out" | grep -c '^CHECK .*PASS' || true); \
	  if [ "$$passes" -ne 6 ]; then fail=1; fi; \
	  if echo "$$out" | grep -q 'FAIL'; then fail=1; fi; \
	done; exit $$fail

clean:
	rm -rf build $(BIN) out.log
	rm -f /dev/shm/g9_* /dev/mqueue/g9_*
