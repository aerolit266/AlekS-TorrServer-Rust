#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
cp -R "$root/vendor/librqbit" "$tmp/librqbit"
cp "$root/Cargo.lock" "$tmp/librqbit/Cargo.lock"
cargo test --manifest-path "$tmp/librqbit/Cargo.toml" --no-default-features --features rust-tls --lib read_buf::tests "$@"
