//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::AsyncReadExt;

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


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer socket"]
async fn corrupt_peer_piece_is_released() {
    tokio::time::timeout(Duration::from_secs(30), async {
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
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(65536);
        let seed = Session::new_with_opts(seed_dir.clone(), opts).await.unwrap();
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        // Keep the seed's verified state but corrupt its test file before serving.
        let mut corrupt = data.clone();
        for byte in &mut corrupt[..65536] { *byte ^= 0xff; }
        std::fs::write(seed_dir.join("fixture.bin"), corrupt).unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let stream = handle.clone().stream(0).await.unwrap();
        let reader = tokio::spawn(async move {
            let mut stream = stream;
            stream.read_exact(&mut [0u8; 1]).await
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while ram.used_bytes() == 0 { tokio::time::sleep(Duration::from_millis(1)).await; }
        }).await.expect("no partial write");
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(handle.live().unwrap().stats_snapshot().fetched_bytes >= 65536, "no complete corrupt piece received");
        assert!(!reader.is_finished(), "corrupt data was delivered");
        reader.abort();
        let _ = reader.await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("corrupt piece retained after stream close");
        eprintln!("corrupt piece rejected and released PASS");
        drop(client);
        drop(seed);
    }).await.expect("peer failure test timed out");
}
