# AlekS TorrServer Rust

Experimental Rust torrent streaming server with a partial TorrServer HTTP API for media players. Uses librqbit 9.1.0. The project is independent of YouROK/TorrServer and is not a drop-in replacement for every feature.

## Platforms

See [PLATFORMS.md](PLATFORMS.md) for build targets, OpenWrt packaging, the webOS
launcher, Docker and compatibility limits. Download successful prerelease
assets from the repository Releases page.

## Build and run

Requires Rust 1.88 or later and a C toolchain for dependencies.

```sh
cargo build --release --locked
TORRSERVER_RS_DATA=./data cargo run --release --locked
```

The default address is `127.0.0.1:8090`. Set `TORRSERVER_RS_BIND` to change it. The server has no built-in authentication. Keep it on loopback or behind an authenticated reverse proxy. Do not expose it directly to the Internet. Use only content you have permission to access and share.

## Features

- Magnet and v1 infohash input, multipart torrent upload.
- HTTP byte ranges and HEAD for playback, partial Lampa/TorrServer compatibility.
- Persistent session and compatibility metadata, pause and resume.
- Configurable DHT, bind interface and transfer rate limits.
- Storage reserve monitoring and bounded metadata resolution.
- Process RSS history on Linux and a standalone multi-stream planning API.
- Bounded playback read diagnostics and concurrent stream admission.
- Subtitle discovery and UTF-8 SRT/WebVTT delivery as WebVTT.

## Operations

`GET /health/live` reports liveness. `GET /health/storage` reports available space and the reserve, returning 507 when writes are blocked. The default reserve is 1 GiB. Set `TORRSERVER_RS_MIN_FREE_BYTES` to change it. Every five seconds the monitor checks space and attempts to pause live torrents under pressure. Resume is manual. This is a best-effort safeguard and cannot guarantee that in-flight writes or other programs will not fill a filesystem. Use filesystem quotas for hard limits.

`GET /health/playback` reports up to 128 tracked active readers and 64 recent readers. It measures server-side read waits, bytes and time to first read after opening and seeking. It does not measure TV buffering or network delivery. Additional readers continue untracked. The server allows 64 simultaneous response streams and returns 429 when full. Slots are released when the response reader is dropped. HEAD requests do not reserve slots.

`GET /health/resources` returns up to 120 samples taken every 30 seconds. RSS growth alone does not establish a leak. RSS is unavailable on non-Linux platforms.

`TORRSERVER_RS_DHT=off` disables DHT. `TORRSERVER_RS_FASTRESUME=off` disables fast resume. Optional settings include `TORRSERVER_RS_DHT_PORT`, `TORRSERVER_RS_BIND_DEVICE`, `TORRSERVER_RS_DOWNLOAD_BPS`, `TORRSERVER_RS_UPLOAD_BPS` and `TORRSERVER_RS_CORS_ORIGINS`. Configure CORS only for trusted origins. CORS is not authentication.

The TV interface is available at `/tv`. It lists torrents, accepts magnet links,
and opens media in the browser's video player. Codec support depends on the
device.

## Subtitles

`GET /v1/torrents/{id}/subtitles` lists SRT, WebVTT, ASS and SSA tracks.
`GET /v1/torrents/{id}/subtitles/{file_id}/vtt` converts UTF-8 SRT or
validates WebVTT up to 2 MiB. ASS/SSA are listed for external renderers.
Image subtitles and character-set conversion are not supported.

## Development

```sh
cargo test --locked
```

The integration tests use synthetic torrents and loopback peers. Some transfer tests may take time. The `/v1/plan` endpoint calculates a proposed schedule. The stock backend does not automatically apply that schedule to live downloads.

## Limitations

Compatibility is partial. Native DLNA, transcoding, full subtitle support, authentication, hard memory and disk quotas, and full cross-platform verification remain open. See [ROADMAP.md](ROADMAP.md). No guarantee of leak-free operation is made.

Licensed under GPL-3.0-only. See [LICENSE](LICENSE). Dependencies retain their respective licenses.
