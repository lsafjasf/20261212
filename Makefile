.PHONY: build fmt-check vet test race bench verify clean

build:
	go build ./...

fmt-check:
	@files="$$(gofmt -l $$(find . -name '*.go' -type f))"; \
	if [ -n "$$files" ]; then echo "gofmt required:"; echo "$$files"; exit 1; fi

vet:
	go vet ./...

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

bench:
	mkdir -p artifacts
	go run ./cmd/backupbench -json artifacts/verification.json

verify: fmt-check vet test race bench
	@echo "verify: all checks passed"

clean:
	rm -rf bin .gocache .gotmp
