.PHONY: build test race vet check run

build:
	mkdir -p bin
	go build -trimpath -o bin/fdguard ./cmd/fdguard
	go build -trimpath -o bin/fdbench ./cmd/fdbench

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: test vet

run:
	go run ./cmd/fdguard -listen 127.0.0.1:8080 -file-root ./data
