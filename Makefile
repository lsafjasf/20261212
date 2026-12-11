.PHONY: test race sim verify

test:
	go test ./... -count=1

race:
	go test -race ./gateway -count=1

sim:
	go run ./cmd/gateway-sim

verify: test race sim
