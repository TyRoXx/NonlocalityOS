#!/usr/bin/env sh
set -e
# cargo test will run all tests that contain any of these identifiers in their names:
TEST="$1"

./scripts/install_sccache.sh || exit 1
export RUSTC_WRAPPER=sccache

cargo install --version 0.13.1 --locked samply || exit 1

# Compile first so that compilation is not profiled.
cargo test --profile samply --no-run -- "$TEST" || exit 1
samply record cargo test --profile samply -- "$TEST" || exit 1
