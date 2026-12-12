.PHONY: build test vet acceptance

build:
	go build -o bin/tailreplica ./cmd/tailreplica

test:
	go test ./... -count=1

vet:
	go vet ./...

acceptance: build
	./bin/tailreplica acceptance --quick \
		--workdir .acceptance-quick \
		--output artifacts/acceptance-quick.json
