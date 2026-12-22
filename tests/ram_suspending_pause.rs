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
async fn elastic_pause_and_resume() {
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
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(524288);
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_suspending(1024 * 1024, 2, 256 * 1024).unwrap();
        let pool = ram.elastic_budget().unwrap();
        let other = pool.register().unwrap();
        let pressure = other.reserve(48).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        handle.wait_until_initialized().await.unwrap();
        client.pause(&handle).await.unwrap();
        assert_eq!(ram.used_bytes(), 0);
        let spare = pool.register().unwrap();
        drop(spare);
        client.unpause(&handle).await.unwrap();
        let mut stream = handle.clone().stream(0).await.unwrap();
        let mut first = vec![0; 1024];
        stream.read_exact(&mut first).await.unwrap();
        assert_eq!(first, data[..1024]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(stream);
        client.pause(&handle).await.unwrap();
        drop(pressure); drop(other);
        client.unpause(&handle).await.unwrap();
        let mut resumed = handle.clone().stream(0).await.unwrap();
        let mut out = Vec::new();
        resumed.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, data);
        drop(resumed);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("paused elastic payload retained");
        eprintln!("elastic pause and resume PASS");
        drop(client); drop(seed);
    }).await.expect("pressure test timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opens loopback peer socket"]
async fn elastic_pause_reclaims_borrowed_payload() {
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
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(524288);
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_suspending(1024 * 1024, 2, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut stream = handle.clone().stream(0).await.unwrap();
        let mut first = vec![0; 1024];
        stream.read_exact(&mut first).await.unwrap();
        assert_eq!(first, data[..1024]);
        tokio::time::timeout(Duration::from_secs(10), async {
            while ram.used_bytes() <= 256 * 1024 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("borrowed payload was not exercised");
        tokio::time::sleep(Duration::from_millis(150)).await;
        let before = ram.used_bytes();
        client.pause(&handle).await.unwrap();
        let after = ram.used_bytes();
        eprintln!("pause payload before={before} after={after}");
        assert!(after < before, "pause did not reclaim borrowed payload");
        assert!(after <= 256 * 1024, "pause retained excess payload");
        assert!(after > 0, "nonempty pause must retain its slot");
        let pool = ram.elastic_budget().unwrap();
        let spare = pool.register().unwrap(); // second of two slots
        assert!(pool.register().is_err()); // nonempty storage retains the first
        drop(spare);
        drop(stream);
        client.unpause(&handle).await.unwrap();
        let mut resumed = handle.clone().stream(0).await.unwrap();
        let mut out = Vec::new();
        resumed.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, data);
        drop(resumed);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("paused elastic payload retained");
        eprintln!("elastic pause and resume PASS");
        drop(client); drop(seed);
    }).await.expect("pressure test timed out");
}
