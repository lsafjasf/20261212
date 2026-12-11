CC      ?= cc
CFLAGS  ?= -O2 -std=c99 -Wall -Wextra -Werror -pedantic -msse4.2
SRC      = src/rldc.c
HDR      = src/rldc.h

TEST_BIN  = build/test_rldc
BENCH_BIN = build/bench_rldc

.PHONY: all test bench clean

all: $(TEST_BIN) $(BENCH_BIN)

build:
	mkdir -p build

$(TEST_BIN): tests/test_rldc.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ tests/test_rldc.c $(SRC)

$(BENCH_BIN): bench/bench_rldc.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ bench/bench_rldc.c $(SRC)

test: $(TEST_BIN)
	./$(TEST_BIN)

bench: $(BENCH_BIN)
	./$(BENCH_BIN)

clean:
	rm -rf build
