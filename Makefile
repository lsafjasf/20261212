GO ?= go

.PHONY: build test race bench run

build:
	mkdir -p bin
	$(GO) build -o bin/arena-service ./cmd/arena-service
	$(GO) build -o bin/arena-bench ./cmd/arena-bench

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

bench:
	$(GO) run ./cmd/arena-bench

run:
	$(GO) run ./cmd/arena-service
