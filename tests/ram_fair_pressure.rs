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
async fn elastic_pressure_defers_and_resumes() {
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
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(1024 * 1024, 2, 256 * 1024).unwrap();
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
        let mut stream = handle.stream(0).await.unwrap();
        let mut out = vec![0; 1];
        stream.read_exact(&mut out).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while ram.fair_deferrals().unwrap() == 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("no pressure deferral observed");
        let deferred = ram.fair_deferrals().unwrap();
        drop(pressure); drop(other);
        stream.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, data);
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("elastic payload retained");
        eprintln!("pressure deferrals {}, transfer resumed and verified PASS", deferred);
        drop(client); drop(seed);
    }).await.expect("pressure test timed out");
}
