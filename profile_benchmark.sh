#!/usr/bin/env sh
set -e
# cargo bench will run all benchmarks that contain any of these identifiers in their names:
BENCHMARKS="$1"

./scripts/install_sccache.sh || exit 1
export RUSTC_WRAPPER=sccache

cargo install --version 0.13.1 --locked samply || exit 1

# Compile first so that compilation is not profiled.
cargo bench --profile samply --no-run -- "$BENCHMARKS" || exit 1
samply record cargo bench --profile samply -- "$BENCHMARKS" || exit 1
