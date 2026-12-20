#!/usr/bin/env bash
# The "Unit tests" job of CI (.github/workflows/test.yml), locally. Healthy output
# ends with VERIFY OK. The conformance job (Docker broker + fixture simulators +
# `fieldworks test-adapter`) runs in CI only; see CLAUDE.md, Testing.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== cargo fmt"
cargo fmt --all -- --check
echo "== cargo clippy"
cargo clippy --workspace -q -- -D warnings
echo "== cargo test"
cargo test --workspace -q
echo "== cargo audit"
if command -v cargo-audit >/dev/null; then
  cargo audit -q
else
  echo "cargo-audit not installed (cargo install cargo-audit); CI runs it" >&2
  exit 1
fi

echo "VERIFY OK"
