.RECIPEPREFIX := >

.PHONY: all test race vet build bench bench-1m bench-10m bench-1b clean

all: test build

test:
> go test ./... -count=1

race:
> go test -race ./... -count=1

vet:
> go vet ./...

build:
> mkdir -p bin
> go build -o bin/lsmbench ./cmd/lsmbench

bench: build
> ./bin/lsmbench -json artifacts/bench.json

bench-1m: build
> ./bin/lsmbench -keys=1000000 -point-writes=1000000 -writers=8 \
>   -compact-keys=1000000 -compact-chunks=16 -value-bytes=64 \
>   -json artifacts/bench-1m.json

bench-10m: build
> ./bin/lsmbench -dir artifacts/bench-root -sync-wal=false \
>   -keys=10000000 -point-writes=500000 -writers=8 \
>   -compact-keys=2000000 -compact-chunks=32 -contention-keys=1000000 \
>   -value-bytes=64 -json artifacts/bench-10m.json

bench-1b: build
> ./bin/lsmbench -dir artifacts/bench-full -sync-wal=false \
>   -keys=1000000000 -point-writes=100000 -writers=8 \
>   -compact-keys=1000000 -compact-chunks=16 -contention-keys=1000000 \
>   -value-bytes=64 -json artifacts/bench-1b.json
> rm -r artifacts/bench-full

clean:
> rm -r -f bin artifacts/bench-root artifacts/bench-full
