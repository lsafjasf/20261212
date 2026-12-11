.PHONY: test race verify bench

test:
	go test ./...

race:
	go test -race ./...

verify:
	go run ./cmd/vindex --vectors=200000 --queries=500

bench:
	go test -run '^$$' -bench . -benchmem ./...
