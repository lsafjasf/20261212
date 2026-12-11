.PHONY: build test race vet run smoke clean

build:
	mkdir -p bin
	go build -o bin/patchgate ./cmd/patchgate
	go build -o bin/loadgen ./cmd/loadgen

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

vet:
	go vet ./...

run: build
	./bin/patchgate

smoke: build
	./scripts/smoke.sh

clean:
	rm -rf bin
