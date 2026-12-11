.PHONY: test lint bench

test:
	cargo test

lint:
	cargo fmt -- --check
	cargo clippy --all-targets -- -D warnings

bench:
	cargo run --release --bin muxbench
