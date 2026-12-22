//! Loopback-only integration test using a synthetic private torrent.
use std::{num::NonZeroU32, net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};

use aleks_torrserver_rs::api;
use librqbit::{api::Api, AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TORRENT: &[u8] = include_bytes!("fixtures/large-private.torrent");
const HASH: &str = "ff03dd66c9bfc2fa5d663353ae2faf2ac52ccb1d";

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
    assert!(headers.to_ascii_lowercase().contains(&format!("content-range: bytes {start}-{end}/134217728")));
    response[split + 4..].to_vec()
}

async fn run_transfer(upload_limit: Option<NonZeroU32>) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let data: Vec<u8> = (0..134_217_728).map(|i| i as u8).collect();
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

        let seed2_dir = root.0.join("seed2");
        std::fs::create_dir(&seed2_dir).unwrap();
        std::fs::hard_link(root.0.join("seed/fixture.bin"),seed2_dir.join("fixture.bin")).unwrap();
        let reserved2 = TcpListener::bind((Ipv4Addr::LOCALHOST,0)).unwrap();
        let addr2=reserved2.local_addr().unwrap(); drop(reserved2);
        let mut opts2=options(addr2); opts2.ratelimits.upload_bps=upload_limit;
        let seed2=Session::new_with_opts(seed2_dir,opts2).await.unwrap();
        seed2.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),Some(AddTorrentOptions{overwrite:true,..Default::default()})).await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();
        let client = Session::new_with_opts(
            root.0.join("client"), options((Ipv4Addr::LOCALHOST, 0).into()),
        ).await.unwrap();
        client.add_torrent(
            AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr,addr2]), ..Default::default() }),
        ).await.unwrap();

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, api::router(Api::new(client, None))).await.unwrap();
        });
        let started = std::time::Instant::now();
        let (first, last) = tokio::join!(
            get_range(addr, 0, 33_554_431),
            get_range(addr, 67_108_864, 100_663_295),
        );
        assert_eq!(first, data[0..33_554_432]);
        assert_eq!(last, data[67_108_864..100_663_296]);
        eprintln!("two HTTP ranges verified, upload limit {:?} B/s, elapsed {:?}", upload_limit, started.elapsed());
        server.abort();
        drop(seed2); drop(seed);
    }).await.expect("loopback transfer timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer and HTTP sockets"]
async fn benchmark_seek() {
    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { aleks_torrserver_rs::planner_hook::install(); }
    for _ in 0..1 {
        run_transfer(None).await;
        run_transfer(NonZeroU32::new(8_388_608)).await;
    }
    eprintln!("hybrid_bypasses={}",librqbit::hybrid_bypasses());
    let (calls, pieces) = aleks_torrserver_rs::planner_hook::counters();
    let (prep_calls, prep_ns, max_ns) = librqbit::stream_planner_preparation_stats();
    eprintln!("planner_calls={calls} planned_pieces={pieces} prep_calls={prep_calls} prep_ns={prep_ns} max_ns={max_ns}");
    eprintln!("planning_time_us={}", aleks_torrserver_rs::planner_hook::planning_time_us());
    let (lock_ns, lock_max_ns) = librqbit::engine_lock_wait_stats();
    eprintln!("engine_lock_wait_ns={lock_ns} engine_lock_max_ns={lock_max_ns}");
    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { assert!(calls > 0 && pieces > 0 && prep_calls >= calls); }
}
