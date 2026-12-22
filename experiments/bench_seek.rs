//! Loopback-only integration test using a synthetic private torrent.
use std::{num::NonZeroU32, net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};

use aleks_torrserver_rs::api;
use librqbit::{api::Api, AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TORRENT: &[u8] = include_bytes!("../tests/fixtures/private.torrent");
const HASH: &str = "d1c47e9587dda898e46f438094edae3294bcee8a";

struct TestDir(PathBuf);
impl TestDir {
    fn new() -> Self {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let path = std::env::temp_dir().join(format!("aleks-peer-test-{}-{stamp}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn options(addr: SocketAddr) -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        disable_trackers: true,
        listen: Some(ListenerOptions { listen_addr: addr, ..Default::default() }),
        ..Default::default()
    }
}

async fn get_range(addr: SocketAddr, start: usize, end: usize) -> Vec<u8> {
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /play/{HASH}/0 HTTP/1.1\r\nHost: localhost\r\nRange: bytes={start}-{end}\r\nConnection: close\r\n\r\n"
    );
    let started = std::time::Instant::now();
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    loop {
        response.push(socket.read_u8().await.unwrap());
        assert!(response.len() < 16_384, "oversized HTTP headers");
        if response.ends_with(b"\r\n\r\n") { break; }
    }
    response.push(socket.read_u8().await.unwrap());
    let first_byte = started.elapsed();
    socket.read_to_end(&mut response).await.unwrap();
    eprintln!("range={start}-{end} first_payload_byte_us={} complete_us={}",
        first_byte.as_micros(), started.elapsed().as_micros());
    let split = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    assert!(headers.starts_with("HTTP/1.1 206"), "{headers}");
    assert!(headers.to_ascii_lowercase().contains(&format!("content-range: bytes {start}-{end}/2097152")));
    response[split + 4..].to_vec()
}

async fn run_transfer(upload_limit: Option<NonZeroU32>) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2_097_152).map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        }).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &data).unwrap();
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let mut seed_options = options(seed_addr);
        seed_options.ratelimits.upload_bps = upload_limit;
        let seed = Session::new_with_opts(seed_dir, seed_options).await.unwrap();
        let seed_handle = seed.add_torrent(
            AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }),
        ).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();

        let client = Session::new_with_opts(
            root.0.join("client"), options((Ipv4Addr::LOCALHOST, 0).into()),
        ).await.unwrap();
        client.add_torrent(
            AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }),
        ).await.unwrap();

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, api::router(Api::new(client, None))).await.unwrap();
        });
        let started = std::time::Instant::now();
        let (first, last) = tokio::join!(
            get_range(addr, 123, 65535),
            get_range(addr, 1_900_000, 1_965_535),
        );
        assert_eq!(first, data[123..=65535]);
        assert_eq!(last, data[1_900_000..=1_965_535]);
        eprintln!("two HTTP ranges verified, upload limit {:?} B/s, elapsed {:?}", upload_limit, started.elapsed());
        server.abort();
        drop(seed);
    }).await.expect("loopback transfer timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer and HTTP sockets"]
async fn benchmark_seek() {
    aleks_torrserver_rs::planner_hook::install();
    for _ in 0..3 {
        run_transfer(None).await;
        run_transfer(NonZeroU32::new(65_536)).await;
    }
    let (calls, pieces) = aleks_torrserver_rs::planner_hook::counters();
    let (prep_calls, prep_ns, max_ns) = librqbit::stream_planner_preparation_stats();
    eprintln!("planner_calls={calls} planned_pieces={pieces} prep_calls={prep_calls} prep_ns={prep_ns} max_ns={max_ns}");
    eprintln!("planning_time_us={}", aleks_torrserver_rs::planner_hook::planning_time_us());
    let (lock_ns, lock_max_ns) = librqbit::engine_lock_wait_stats();
    eprintln!("engine_lock_wait_ns={lock_ns} engine_lock_max_ns={lock_max_ns}");
    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { assert!(calls > 0 && pieces > 0 && prep_calls >= calls); }
}
