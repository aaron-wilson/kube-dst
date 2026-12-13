.PHONY: check test lint format format-check typecheck conformance-docker conformance-ec2

# Everything a fresh clone can run with nothing but Rust installed.
check: lint test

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

# Opt-in: the conformance spec against a real cluster. Each target starts a
# throwaway cluster, runs the checks, and removes the cluster again.
conformance-docker:
	scripts/conformance-docker.sh all

conformance-ec2:
	scripts/conformance-ec2.sh all
