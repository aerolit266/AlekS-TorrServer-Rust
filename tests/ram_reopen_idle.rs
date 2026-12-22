//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};

use aleks_torrserver_rs::api;
use librqbit::{api::Api, AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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



#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback sockets and waits 57 seconds"]
async fn rolling_reopen_after_idle() {
    if std::env::var_os("ALEKS_IDLE_TRACE").is_some() {
        let _ = tracing_subscriber::fmt().with_env_filter("librqbit::torrent_state::live=debug").with_test_writer().try_init();
    }
    tokio::time::timeout(Duration::from_secs(180), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2_097_152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &data).unwrap();
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let seed = Session::new_with_opts(seed_dir, options(seed_addr)).await.unwrap();
        seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
            .await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic(512*1024, 1, 256*1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, api::router(Api::new(client, None))).await.unwrap();
        });
        assert_eq!(get_range(addr, 0, data.len()-1).await, data);
        for idle in if std::env::var_os("ALEKS_IDLE_TRACE").is_some() { vec![0u64, 10] } else { vec![0u64, 2, 10, 45] } {
            tokio::time::sleep(Duration::from_secs(idle)).await;
            let start = std::time::Instant::now();
            let out = tokio::time::timeout(Duration::from_secs(55), get_range(addr, 0, 65535))
                .await.expect("reopen exceeded 55s");
            assert_eq!(out, data[..65536]);
            eprintln!("idle_s={} reopen_ms={} ram_bytes={}", idle, start.elapsed().as_millis(), ram.used_bytes());
        }
        server.abort();
        drop(seed);
    }).await.expect("idle test timed out");
}
