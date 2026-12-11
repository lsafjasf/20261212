CC      ?= cc
CFLAGS  ?= -O2 -march=native -Wall -Wextra -Werror -std=c11
CPPFLAGS += -Iinclude -Isrc -D_FILE_OFFSET_BITS=64 -D_POSIX_C_SOURCE=200809L

LIB_OBJS = build/rbpt.o build/rbptgen.o

all: rbpt rbpt_test

build:
	mkdir -p build

build/%.o: src/%.c include/rbpt.h | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -c $< -o $@

build/rbptgen.o: src/rbptgen.c src/rbptgen.h include/rbpt.h | build
	$(CC) $(CPPFLAGS) $(CFLAGS) -c $< -o $@

rbpt: src/main.c $(LIB_OBJS)
	$(CC) $(CPPFLAGS) $(CFLAGS) src/main.c $(LIB_OBJS) -o $@

rbpt_test: tests/rbpt_test.c $(LIB_OBJS)
	$(CC) $(CPPFLAGS) $(CFLAGS) tests/rbpt_test.c $(LIB_OBJS) -o $@

test: rbpt_test
	./rbpt_test

clean:
	rm -rf build rbpt rbpt_test

.PHONY: all test clean
