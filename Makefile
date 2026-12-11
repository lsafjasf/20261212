GO ?= go
BIN_DIR := bin
BENCH_BIN := $(BIN_DIR)/rfbench
ARTIFACT_DIR := artifacts
BENCH_FLAGS ?= -keys=2000000 -segments=16 -target=0.02 -seed=82745 -absent=300000 -latency=200000 -scan-rounds=30 -concurrent-adjust=true -json-out=$(ARTIFACT_DIR)/benchmark.json

.PHONY: all fmt test race vet build bench verify clean

all: fmt vet test build

fmt:
	@gofmt -w cmd internal

test:
	$(GO) test ./... -count=1

race:
	$(GO) test -race ./... -count=1

vet:
	$(GO) vet ./...

build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -o $(BENCH_BIN) ./cmd/rfbench

bench: build
	@mkdir -p $(ARTIFACT_DIR)
	$(BENCH_BIN) $(BENCH_FLAGS) > $(ARTIFACT_DIR)/benchmark-output.txt
	@cat $(ARTIFACT_DIR)/benchmark-output.txt

verify: fmt vet test race bench
	@python3 scripts/check_benchmark.py artifacts/benchmark.json

clean:
	rm -rf $(BIN_DIR)
