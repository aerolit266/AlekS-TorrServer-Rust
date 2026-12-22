//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const TORRENT: &[u8] = include_bytes!("fixtures/private.torrent");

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




async fn run_contention(fair: bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2097152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &data).unwrap();
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let mut opts = options(seed_addr);
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(2097152);
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        let seeded = seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seeded.wait_until_completed().await.unwrap();
        let cap = 1024 * 1024;
        let ram = if fair {
            aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(cap, 3, 256 * 1024).unwrap()
        } else {
            aleks_torrserver_rs::ram_storage::Factory::rolling_elastic(cap, 3, 256 * 1024).unwrap()
        };
        let started = std::time::Instant::now();
        let mut sessions = Vec::new();
        let mut tasks = tokio::task::JoinSet::new();
        let peak = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for i in 0..3 {
            let client = Session::new_with_opts(root.0.join(format!("client{i}")), SessionOptions {
                default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
                ..options((Ipv4Addr::LOCALHOST, 0).into())
            }).await.unwrap();
            let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
                Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
                .await.unwrap().into_handle().unwrap();
            let mut stream = handle.stream(0).await.unwrap();
            let ram = ram.clone();
            let peak = peak.clone();
            tasks.spawn(async move {
                let started = std::time::Instant::now();
                let mut out = vec![0; 1024];
                stream.read_exact(&mut out).await.unwrap();
                let first_ms = started.elapsed().as_millis();
                tokio::time::sleep(Duration::from_millis(300)).await;
                peak.fetch_max(ram.used_bytes(), std::sync::atomic::Ordering::Relaxed);
                if i == 0 {
                    stream.seek(std::io::SeekFrom::Start(1048576)).await.unwrap();
                    let mut probe = vec![0; 1024];
                    stream.read_exact(&mut probe).await.unwrap();
                    stream.seek(std::io::SeekFrom::Start(0)).await.unwrap();
                    out.clear();
                }
                let mut chunk = vec![0; 16384];
                let mut read_times = Vec::new();
                loop {
                    let read_at = std::time::Instant::now();
                    let n = stream.read(&mut chunk).await.unwrap();
                    if n == 0 { break; }
                    read_times.push(read_at.elapsed().as_micros());
                    out.extend_from_slice(&chunk[..n]);
                    peak.fetch_max(ram.used_bytes(), std::sync::atomic::Ordering::Relaxed);
                    if i == 2 { tokio::time::sleep(Duration::from_millis(2)).await; }
                }
                read_times.sort_unstable();
                let p95 = read_times[(read_times.len() * 95).div_ceil(100) - 1];
                let max = *read_times.last().unwrap();
                (i, first_ms, p95, max, out)
            });
            sessions.push(client);
        }
        while let Some(result) = tasks.join_next().await {
            let (i, first_ms, p95, max, out) = result.unwrap();
            assert_eq!(out, data);
            eprintln!("stream={i} first_ms={first_ms} read_p95_us={p95} read_max_us={max} bytes={}", out.len());
        }
        let max = peak.load(std::sync::atomic::Ordering::Relaxed);
        assert!(max <= cap);
        let deferrals = ram.fair_deferrals().unwrap_or_else(|| ram.elastic_budget().unwrap().deferrals());
        eprintln!("mode={} peak={max} cap={cap} deferrals={deferrals} elapsed_ms={}",
            if fair { "fair" } else { "elastic" }, started.elapsed().as_millis());
        if fair { assert!(deferrals > 0, "contention not exercised"); }
        drop(sessions); drop(seed);
    }).await.expect("fair contention timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "opens loopback peer sockets"]
async fn three_streams_share_fair_budget() { run_contention(true).await; }

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "opens loopback peer sockets"]
async fn three_streams_share_elastic_budget() { run_contention(false).await; }
