.PHONY: build test bench

build:
	mkdir -p bin
	go build -o bin/stacksrv ./cmd/stacksrv
	go build -o bin/stackload ./cmd/stackload

test:
	go test -race ./...

bench: build
	./scripts/bench.sh
