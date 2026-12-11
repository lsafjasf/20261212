.RECIPEPREFIX := >

.PHONY: all test race vet build verify clean

all: test build

test:
> go test ./... -count=1

race:
> go test -race ./... -count=1

vet:
> go vet ./...

build:
> mkdir -p bin
> go build -o bin/lsm-takeover ./cmd/lsm-takeover
> go build -o bin/lsmverify ./cmd/lsmverify

verify: build
> ./bin/lsmverify -kills=100 -baseline-tasks=600 -chaos-tasks=3000 \
>   -kill-tasks=24 \
>   -json-out=artifacts/verification.json \
>   -markdown-out=artifacts/verification.md

clean:
> rm -rf bin artifacts/run artifacts/verification.json artifacts/verification.md
