//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};

use aleks_torrserver_rs::api;
use librqbit::{api::Api, AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt, AsyncSeekExt};

const TORRENT: &[u8] = include_bytes!("fixtures/private.torrent");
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
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.unwrap();
    let split = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    assert!(headers.starts_with("HTTP/1.1 206"), "{headers}");
    assert!(headers.to_ascii_lowercase().contains(&format!("content-range: bytes {start}-{end}/2097152")));
    response[split + 4..].to_vec()
}


async fn run_rolling(upload_limit: Option<std::num::NonZeroU32>) {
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
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        let cap = 512 * 1024;
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(cap, 1, 256 * 1024).unwrap();
        let peak = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let monitor = tokio::spawn({
            let ram = ram.clone();
            let peak = peak.clone();
            async move {
                loop {
                    peak.fetch_max(ram.used_bytes(), std::sync::atomic::Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        });
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() })).await.unwrap().into_handle().unwrap();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, api::router(Api::new(client, None))).await.unwrap();
        });
        let started = std::time::Instant::now();
        let full = get_range(addr, 0, data.len()-1).await;
        assert_eq!(full, data);
        let back = get_range(addr, 0, 65535).await;
        assert_eq!(back, data[..65536]);
        let mut stream = handle.clone().stream(0).await.unwrap();
        let second = handle.clone().stream(0).await.unwrap(); assert!(handle.clone().stream(0).await.is_err(), "third rolling reader must be rejected"); drop(second);
        for offset in [1_500_000usize, 17, 900_000, 65_530] {
            stream.seek(std::io::SeekFrom::Start(offset as u64)).await.unwrap();
            let mut out = vec![0; 4096];
            stream.read_exact(&mut out).await.unwrap();
            assert_eq!(out, data[offset..offset+4096]);
            assert!(ram.used_bytes() <= cap);
        }
        if upload_limit.is_some() {
            for i in 0..32usize {
                let offset = (i * 7919 * 37 + 12345) % (data.len() - 1);
                stream.seek(std::io::SeekFrom::Start(offset as u64)).await.unwrap();
                let mut out = [0; 1];
                stream.read_exact(&mut out).await.unwrap();
                assert_eq!(out[0], data[offset]);
                assert!(ram.used_bytes() <= cap);
            }
        }
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("rolling payload not released after stream drop");
        assert!(!root.0.join("client").join("fixture.bin").exists());
        if upload_limit.is_some() {
            let cancel_ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(cap, 1, 256 * 1024).unwrap();
            let cancel_client = Session::new_with_opts(root.0.join("cancel-client"), SessionOptions {
                default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(cancel_ram.clone())),
                ..options((Ipv4Addr::LOCALHOST, 0).into())
            }).await.unwrap();
            let cancel_handle = cancel_client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
                Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
                .await.unwrap().into_handle().unwrap();
            let cancel_stream = cancel_handle.stream(0).await.unwrap();
            let reader = tokio::spawn(async move {
                let mut stream = cancel_stream;
                let mut byte = [0];
                stream.read_exact(&mut byte).await
            });
            tokio::time::timeout(Duration::from_secs(10), async {
                while cancel_ram.used_bytes() == 0 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }).await.expect("no partial write before cancellation");
            reader.abort();
            let _ = reader.await;
            tokio::time::timeout(Duration::from_secs(10), async {
                while cancel_ram.used_bytes() != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("cancelled stream retained payload");
            drop(cancel_client);
            eprintln!("in-flight cancellation cleanup PASS");
        }
        monitor.abort();
        let peak = peak.load(std::sync::atomic::Ordering::Relaxed);
        assert!(peak <= cap);
        eprintln!("rolling full + seek + cleanup PASS, limit {:?}, sampled peak {} / {} bytes, elapsed {:?}",
            upload_limit, peak, cap, started.elapsed());
        server.abort();
        drop(seed);
    }).await.expect("rolling transfer timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer and HTTP sockets"]
async fn rolling_transfer_and_backward_seek() {
    run_rolling(None).await;
    run_rolling(std::num::NonZeroU32::new(524288)).await;
}
