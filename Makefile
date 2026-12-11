CC      ?= cc
CFLAGS  ?= -O2 -std=c99 -Wall -Wextra -Werror -pedantic
SRC      = src/plb.c
HDR      = src/plb.h

TEST_BIN  = build/test_plb
BENCH_BIN = build/bench_plb

.PHONY: all test bench clean

all: $(TEST_BIN) $(BENCH_BIN)

build:
	mkdir -p build

$(TEST_BIN): tests/test_plb.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ tests/test_plb.c $(SRC)

$(BENCH_BIN): bench/bench_plb.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ bench/bench_plb.c $(SRC)

test: $(TEST_BIN)
	./$(TEST_BIN)

bench: $(BENCH_BIN)
	./$(BENCH_BIN)

clean:
	rm -rf build
