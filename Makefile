.PHONY: all fmt test race vet accept bench clean

all: test vet

fmt:
	gofmt -w wal cmd

test:
	go test ./... -count=1

race:
	go test -race ./... -count=1

vet:
	go vet ./...

accept:
	go run ./cmd/walcheck -json artifacts/acceptance.json

bench:
	go test ./wal -run '^$$' -bench 'Benchmark(ScanBytes|RecoverReplay|CRC)' -benchmem
	go test ./cmd/walcheck -run '^$$' -bench 'BenchmarkReplay' -benchmem

clean:
	rm -rf .tmp walcheck wal.test
