.PHONY: build test bench verify clean

build:
	go build ./...

test:
	go test -race -count=1 ./...

bench:
	go run ./cmd/walbench

verify:
	./scripts/verify.sh

clean:
	go clean -testcache
