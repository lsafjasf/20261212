.PHONY: build test race vet bench verify clean

build:
	go build ./...

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

bench:
	go run ./cmd/counterbench --strict --json artifacts/benchmark.json

verify:
	./scripts/verify.sh

clean:
	go clean -testcache
