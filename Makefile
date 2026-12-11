CC      ?= cc
CFLAGS  ?= -O2 -std=c99 -Wall -Wextra -Werror -pedantic
SRC      = src/fpd.c
HDR      = src/fpd.h

TEST_BIN  = build/test_fpd
BENCH_BIN = build/bench_fpd
TEST_BIN_SOFT = build/test_fpd_soft

.PHONY: all test test-soft bench clean

all: $(TEST_BIN) $(BENCH_BIN)

build:
	mkdir -p build

$(TEST_BIN): tests/test_fpd.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ tests/test_fpd.c $(SRC)

$(BENCH_BIN): bench/bench_fpd.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -o $@ bench/bench_fpd.c $(SRC)

$(TEST_BIN_SOFT): tests/test_fpd.c $(SRC) $(HDR) | build
	$(CC) $(CFLAGS) -DFPD_NO_HW_CRC -o $@ tests/test_fpd.c $(SRC)

test: $(TEST_BIN)
	./$(TEST_BIN)

test-soft: $(TEST_BIN_SOFT)
	./$(TEST_BIN_SOFT)

bench: $(BENCH_BIN)
	./$(BENCH_BIN)

clean:
	rm -rf build
