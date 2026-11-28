CC     = gcc
CFLAGS = -std=c11 -D_GNU_SOURCE -Wall -Wextra -O0 -g -Iinclude -MMD -MP
LDLIBS = -pthread -lrt
BIN    = log_pipeline
SRCS   = $(wildcard src/*.c)
OBJS   = $(patsubst src/%.c,build/%.o,$(SRCS))
MODES  = pipe mq shm_sem shm_monitor

.PHONY: all run test test-monitor clean

all: $(BIN)

$(BIN): $(OBJS)
	$(CC) $(OBJS) -o $@ $(LDLIBS)

build/%.o: src/%.c
	@mkdir -p build
	$(CC) $(CFLAGS) -c $< -o $@

build/monitor_test: tests/monitor_test.c build/monitor.o
	$(CC) $(CFLAGS) $^ -o $@ $(LDLIBS)

-include $(OBJS:.o=.d)

run: $(BIN)
	./$(BIN) --mode=shm_sem --items=1000 --verbose

test-monitor: build/monitor_test
	@set -e; i=0; while [ $$i -lt 100 ]; do \
	  out=$$(./build/monitor_test) || { echo "$$out"; exit 1; }; \
	  i=$$((i + 1)); \
	done; echo "monitor_test PASS: 100 consecutive runs"

test: $(BIN)
	@fail=0; for m in $(MODES); do \
	  out=$$(./$(BIN) --mode=$$m --items=2000 2>&1) || fail=1; \
	  echo "$$out" | grep '^CHECK .*PASS'; \
	  if echo "$$out" | grep -q 'FAIL'; then fail=1; fi; \
	done; exit $$fail

clean:
	rm -rf build $(BIN) out.log
	rm -f /dev/shm/g9_* /dev/mqueue/g9_*
