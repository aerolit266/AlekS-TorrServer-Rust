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



#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "opens loopback peer sockets"]
async fn four_sessions_share_rolling_budget() {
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
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling(512 * 1024);
        let mut clients = Vec::new();
        let mut streams = Vec::new();
        for i in 0..4 {
            let client = Session::new_with_opts(root.0.join(format!("client{i}")), SessionOptions {
                default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
                ..options((Ipv4Addr::LOCALHOST, 0).into())
            }).await.unwrap();
            let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
                Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
                .await.unwrap().into_handle().unwrap();
            streams.push(handle.stream(0).await.unwrap());
            clients.push(client);
        }
        let mut readers = Vec::new();
        for mut stream in streams {
            readers.push(tokio::spawn(async move {
                let mut out = Vec::new();
                stream.read_to_end(&mut out).await.unwrap();
                out
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), data);
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("shared payload not released");
        eprintln!("four independent sessions shared budget PASS");
        drop(clients); drop(seed);
    }).await.expect("shared budget transfer timed out");
}
