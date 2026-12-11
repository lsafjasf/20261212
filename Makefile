.PHONY: build test race validate accuracy bench clean

build:
	go build -o bin/tmib ./cmd/tmib

test:
	go test ./...

race:
	go test -race ./...

validate: build
	./bin/tmib validate --in artifacts/sample.tmib --out artifacts/cli-validate.json

accuracy: build
	./bin/tmib accuracy --out artifacts/accuracy-report.json

bench: build
	./bin/tmib bench --elements 67108864 --width 4 --repeats 7 --out artifacts/benchmark.json

clean:
	rm -rf bin
