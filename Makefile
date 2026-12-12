.PHONY: test race vet demo verify clean

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

vet:
	go vet ./...

demo:
	go run ./cmd/lsmdemo -mode bench -dir ./tmp/bench-final

verify:
	./scripts/verify.sh

clean:
	rm -rf ./tmp ./bin
