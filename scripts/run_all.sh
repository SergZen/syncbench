#!/usr/bin/env bash
# Run the correctness tests and the full benchmark suite.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== tests (release) =="
cargo test --release

echo "== sweep =="
cargo run --release --bin sweep -- --repeats 15

echo "== criterion =="
cargo bench --bench compare

echo "done"
