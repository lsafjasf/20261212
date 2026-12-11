CC ?= cc
AR ?= ar
CFLAGS ?= -O3 -g -DNDEBUG
CPPFLAGS ?=
LDFLAGS ?=
WARNINGS := -std=c11 -Wall -Wextra -Werror -pedantic
INCLUDES := -Iinclude
BUILD := build

.PHONY: all test check bench acceptance asan clean

all: $(BUILD)/libprc.a $(BUILD)/test_prc $(BUILD)/prc-bench

$(BUILD):
	mkdir -p $(BUILD)

$(BUILD)/prc.o: src/prc.c include/prc.h | $(BUILD)
	$(CC) $(WARNINGS) $(CFLAGS) $(CPPFLAGS) $(INCLUDES) -c $< -o $@

$(BUILD)/libprc.a: $(BUILD)/prc.o
	$(AR) rcs $@ $<

$(BUILD)/test_prc: src/prc.c tests/test_prc.c include/prc.h | $(BUILD)
	$(CC) $(WARNINGS) $(CFLAGS) $(CPPFLAGS) $(INCLUDES) $^ \
		$(LDFLAGS) -o $@

$(BUILD)/prc-bench: src/prc.c bench/bench_prc.c include/prc.h | $(BUILD)
	$(CC) $(WARNINGS) $(CFLAGS) $(CPPFLAGS) $(INCLUDES) $^ \
		$(LDFLAGS) -o $@

test: $(BUILD)/test_prc
	$(BUILD)/test_prc

bench: $(BUILD)/prc-bench
	$(BUILD)/prc-bench

acceptance: all
	$(BUILD)/test_prc
	mkdir -p artifacts
	$(BUILD)/prc-bench --json artifacts/acceptance-report.json

check: test
	$(CC) $(WARNINGS) -O1 -g -fsanitize=address,undefined \
		-fno-omit-frame-pointer $(INCLUDES) src/prc.c tests/test_prc.c \
		$(LDFLAGS) -o $(BUILD)/test_prc_asan
	ASAN_OPTIONS=detect_leaks=1 $(BUILD)/test_prc_asan

clean:
	rm -rf $(BUILD)
