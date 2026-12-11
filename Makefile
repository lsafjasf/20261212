.PHONY: test race vet fmt-check acceptance verify clean

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

vet:
	go vet ./...

fmt-check:
	@files="$$(gofmt -l $$(find . -name '*.go' -type f))"; \
	if [ -n "$$files" ]; then echo "gofmt required:"; echo "$$files"; exit 1; fi

acceptance:
	go run ./cmd/snapreclaim -json artifacts/verification.json

verify: fmt-check vet test race acceptance
	@echo "verify: all checks passed"

clean:
	rm -rf .benchmark-work bin
