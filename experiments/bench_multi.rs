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

fn options(addr: SocketAddr, blocking_threads: Option<usize>) -> SessionOptions {
    SessionOptions {
        runtime_worker_threads: blocking_threads,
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

async fn run_multi(readers: usize, upload_limit: Option<NonZeroU32>, blocking_threads: Option<usize>) {
    tokio::time::timeout(Duration::from_secs(8), async {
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
        let mut seed_options = options(seed_addr, blocking_threads);
        seed_options.ratelimits.upload_bps = upload_limit;
        let seed = Session::new_with_opts(seed_dir, seed_options).await.unwrap();
        let seed_handle = seed.add_torrent(
            AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }),
        ).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();

        // In the default-permit regression, delay the local peer until HTTP
        // readers have opened their streams. This makes starvation repeatable.
        let mut gate = None;
        let peer_addr = if blocking_threads.is_none() && readers >= 8 {
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            gate = Some(tokio::spawn(async move {
                let (mut client_socket, _) = listener.accept().await.unwrap();
                tokio::time::sleep(Duration::from_millis(250)).await;
                let mut seed_socket = tokio::net::TcpStream::connect(seed_addr).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client_socket, &mut seed_socket).await;
            }));
            address
        } else { seed_addr };
        let client = Session::new_with_opts(
            root.0.join("client"), options((Ipv4Addr::LOCALHOST, 0).into(), blocking_threads),
        ).await.unwrap();
        client.add_torrent(
            AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![peer_addr]), ..Default::default() }),
        ).await.unwrap();

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, api::router(Api::new(client, None))).await.unwrap();
        });
        let started = std::time::Instant::now();
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..readers {
            let start = i * 240_000;
            tasks.spawn(async move { (start, get_range(addr, start, start + 8191).await) });
        }
        while let Some(result) = tasks.join_next().await {
            let (start, bytes) = result.unwrap();
            assert_eq!(bytes, data[start..start + 8192]);
        }
        eprintln!("multi_summary readers={readers} limit={:?} elapsed_us={}",
            upload_limit, started.elapsed().as_micros());
        server.abort();
        if let Some(gate) = gate { gate.abort(); }
        drop(seed);
    }).await.expect("multi-reader transfer timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer and HTTP sockets"]
async fn benchmark_multi_reader() {
    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { aleks_torrserver_rs::planner_hook::install(); }
    for _ in 0..2 {
        for readers in [1, 4, 8] {
            run_multi(readers, None, Some(16)).await;
            run_multi(readers, NonZeroU32::new(262_144), Some(16)).await;
        }
    }
    let (calls, pieces) = aleks_torrserver_rs::planner_hook::counters();
    let (prep_calls, prep_ns, max_ns) = librqbit::stream_planner_preparation_stats();
    eprintln!("planner_calls={calls} planned_pieces={pieces} prep_calls={prep_calls} prep_ns={prep_ns} max_ns={max_ns}");
    eprintln!("planning_time_us={}", aleks_torrserver_rs::planner_hook::planning_time_us());
    let (lock_ns, lock_max_ns) = librqbit::engine_lock_wait_stats();
    eprintln!("engine_lock_wait_ns={lock_ns} engine_lock_max_ns={lock_max_ns}");
    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { assert!(calls > 0 && pieces > 0 && prep_calls >= calls); }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer and HTTP sockets"]
async fn verify_default_permits() {
    run_multi(8, None, None).await;
}
