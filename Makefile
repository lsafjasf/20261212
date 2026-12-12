.PHONY: fmt lint test build verify accuracy bench restore-generated

fmt:
	cargo fmt --all

lint:
	cargo fmt --all -- --check
	cargo clippy --all-targets -- -D warnings

test:
	cargo test --all-targets

build:
	cargo build --release

verify:
	./scripts/verify.sh

accuracy: build
	./target/release/tucl accuracy --out artifacts/accuracy.json

bench: build
	./target/release/tucl bench --records 1000000 --repeats 5 --out artifacts/benchmark.json

restore-generated: build
	./target/release/tucl gen --out artifacts/generated-sample.tuc --records 20000
	./target/release/tucl restore --in artifacts/generated-sample.tuc --out artifacts/restored.jsonl
