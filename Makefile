GO ?= go

.PHONY: build test race bench run

build:
	mkdir -p bin
	$(GO) build -o bin/fallback-service ./cmd/fallback-service
	$(GO) build -o bin/fallback-bench ./cmd/fallback-bench

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

bench:
	$(GO) run ./cmd/fallback-bench

run:
	$(GO) run ./cmd/fallback-service
