# AlekS RustStream

**AlekS RustStream** is the name of our native Rust torrent streaming server for LG webOS, Linux and other supported targets. It supports a partial TorrServer HTTP API for Lampa and other media clients.

Use **RustStream** when referring to this project. The separate MatriX/TorrServer service is maintained independently.

## Build

Rust 1.88 or later and a C toolchain are required.

```sh
cargo build --release --locked
cargo test --locked --lib
```

The project uses a locally patched copy of librqbit in `vendor/librqbit`. Its upstream license is Apache-2.0. The project is distributed under GPL-3.0-only.

## Run

```sh
TORRSERVER_RS_DATA=./data cargo run --release --locked
```

The default listener is `127.0.0.1:8090`. The server has no built-in authentication. Keep it on loopback or behind an authenticated reverse proxy. Use only content you have permission to access and share.

## Experimental RAM streaming

The rolling RAM mode limits payload storage and retires pieces outside the active window. It supports backward seeks by re-fetching retired pieces. It is experimental and currently permits one active stream per torrent.

The engine separates idle connection timeouts from partial-message timeouts and paces reconnect attempts for previously connected peers when a stream reopens.

Loopback and LAN tests passed for rolling transfers, seeking and reopening after 45 seconds. Sustained 4K playback over real networks remains dependent on peers and is not yet verified.

## Diagnostics

Use `GET /health/live`, `GET /health/playback` and `GET /health/resources` for service, read and memory diagnostics. Playback diagnostics measure server-side reads and do not measure display buffering.

Run the opt-in loopback idle regression with:

```sh
cargo test --locked --test ram_reopen_idle -- --ignored --nocapture
```

Run the patched peer frame tests in a temporary copy of the vendored crate.
The temporary lockfile may be adjusted by Cargo for the standalone crate.

```sh
sh tools/test-peer-frames.sh
```

Run the variable-bandwidth recovery and seek test with:

```sh
cargo test --locked --test ram_variable_bandwidth -- --ignored --nocapture
```

This test uses synthetic loopback traffic, a bandwidth-limited proxy and a forced disconnect. It checks byte integrity and samples RAM usage.
