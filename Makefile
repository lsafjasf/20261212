.PHONY: build test race vet smoke clean

build:
	go build -trimpath -o bin/tierguard ./cmd/tierguard

test:
	go test ./...

race:
	go test -race ./internal/...

vet:
	go vet ./...

smoke: build
	go test ./...
	./scripts/verify.sh

clean:
	rm -rf bin
