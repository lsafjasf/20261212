.PHONY: fmt vet test race bench verify

fmt:
	gofmt -w cmd internal

vet:
	go vet ./...

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

bench:
	go run ./cmd/migbench -json artifacts/demo-result.json

verify: fmt vet race test bench
	@test -z "$$(gofmt -l cmd internal)"
	@echo "verification passed"
