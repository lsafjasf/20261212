.PHONY: build test race vet verify scale

build:
	go build -o bin/layerhandover ./cmd/layerhandover

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

verify:
	./scripts/verify.sh

scale: build
	./bin/layerhandover bench -layers 100000 -layer-size 4096 -workers 4 \
		-json artifacts/benchmark.json
