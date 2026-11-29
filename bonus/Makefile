CC ?= gcc
CFLAGS ?= -std=c11 -Wall -Wextra -O0 -g
LDFLAGS ?= -pthread

.PHONY: all clean test benchmark
all: zero_copy_bonus

zero_copy_bonus: zero_copy_bonus.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

test: zero_copy_bonus
	./zero_copy_bonus --mode zero-copy --items 1000 --bytes 256 --slots 8
	./zero_copy_bonus --mode copy --items 1000 --bytes 256 --slots 8

benchmark: zero_copy_bonus
	./run_benchmark.sh

clean:
	rm -f zero_copy_bonus
