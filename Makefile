.PHONY: test lint format format-check typecheck

test:
	cargo test --workspace

lint: format-check
	cargo clippy --workspace --all-targets -- -D warnings

format:
	cargo fmt --all

format-check:
	cargo fmt --all --check

typecheck:
	cargo check --workspace --all-targets
