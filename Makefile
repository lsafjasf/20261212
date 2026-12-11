.PHONY: test bench check

test:
	cargo test

bench:
	cargo run --release --bin bench -- 2000000

check:
	cargo check
