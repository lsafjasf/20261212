.PHONY: build test race bench run

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

bench:
	go run ./cmd/clockbench -n 100000 -rounds 5 -enforce

run:
	go run ./cmd/clockd -addr :8080
