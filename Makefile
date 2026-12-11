.PHONY: fmt test race vet bench verify

fmt:
	gofmt -w cmd internal

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

vet:
	go vet ./...

bench:
	go run ./cmd/quota-bench -output artifacts/quota-report.json

verify: fmt vet race test bench
	@test -z "$$(gofmt -l cmd internal)"
	@echo "verification passed"
