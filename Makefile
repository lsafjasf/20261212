CC ?= gcc
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic -O2
SANFLAGS = -g -fsanitize=address,undefined
CPPFLAGS = -I src

BUILD = build
LIB_SRC = src/escframe.c

.PHONY: all test test-san mem bench cli clean

all: $(BUILD)/test_escframe $(BUILD)/test_boundary $(BUILD)/test_memory $(BUILD)/bench $(BUILD)/escframe

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/escframe.o: $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $(LIB_SRC) -o $@

$(BUILD)/test_escframe: tests/test_escframe.c $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LIB_SRC) tests/test_escframe.c -o $@

$(BUILD)/test_boundary: tests/test_boundary.c $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LIB_SRC) tests/test_boundary.c -o $@

$(BUILD)/test_memory: tests/test_memory.c $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LIB_SRC) tests/test_memory.c -o $@

$(BUILD)/bench: bench/bench.c $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LIB_SRC) bench/bench.c -o $@

$(BUILD)/escframe: src/cli.c $(LIB_SRC) src/escframe.h | $(BUILD)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(LIB_SRC) src/cli.c -o $@

test: $(BUILD)/test_escframe $(BUILD)/test_boundary
	$(BUILD)/test_escframe
	$(BUILD)/test_boundary

test-san: | $(BUILD)
	$(CC) $(CFLAGS) $(SANFLAGS) $(CPPFLAGS) $(LIB_SRC) \
		tests/test_escframe.c -o $(BUILD)/test_escframe_san
	$(BUILD)/test_escframe_san

mem: $(BUILD)/test_memory
	$(BUILD)/test_memory

bench: $(BUILD)/bench
	$(BUILD)/bench

cli: $(BUILD)/escframe

clean:
	rm -rf $(BUILD)
