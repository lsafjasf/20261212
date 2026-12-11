.PHONY: test race bench

test:
	go test ./...

race:
	go test -race ./counter

bench:
	go run ./cmd/bench -concurrent 200000
