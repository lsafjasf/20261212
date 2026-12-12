.PHONY: test race vet build verify clean

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

vet:
	go vet ./...

build:
	go build ./...

verify:
	mkdir -p docs
	go run ./cmd/lsmbench -json-out docs/benchmark.json

clean:
	rm -f lsmbench
	rm -rf docs/benchmark.json
