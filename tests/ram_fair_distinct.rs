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
async fn elastic_admits_two_and_rejects_third() {
    tokio::time::timeout(Duration::from_secs(90), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
        let mut x = 0x12345678u32;
        let single: Vec<u8> = (0..2097152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        let multi: Vec<u8> = (0..2097152usize).map(|i| ((i * 31 + 17) % 251) as u8).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &single).unwrap();
        let lengths = [1000usize, 1100000, 996152];
        let mut offset = 0;
        for (i, len) in lengths.iter().copied().enumerate() {
            std::fs::write(seed_dir.join("bundle").join(format!("part{i}.bin")), &multi[offset..offset+len]).unwrap();
            offset += len;
        }
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let mut opts = options(seed_addr);
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(524288);
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        let torrents = [TORRENT, include_bytes!("fixtures/rolling-multifile.torrent").as_slice()];
        for torrent in torrents {
            let handle = seed.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
                Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
            handle.wait_until_completed().await.unwrap();
        }
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(1024 * 1024, 2, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let mut handles = Vec::new();
        for torrent in torrents {
            handles.push(client.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
                Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
                .await.unwrap().into_handle().unwrap());
        }
        for handle in &handles { handle.wait_until_initialized().await.unwrap(); }
        let third = include_bytes!("fixtures/quota-third.torrent");
        let rejected = match client.add_torrent(AddTorrent::from_bytes(third.to_vec()), None).await {
            Err(_) => true,
            Ok(response) => response.into_handle().unwrap().wait_until_initialized().await.is_err(),
        };
        assert!(rejected, "third storage should be rejected when both slots are occupied");
        let mut a = handles[0].clone().stream(0).await.unwrap();
        let mut b = handles[1].clone().stream(1).await.unwrap();
        let mut first = Vec::new();
        let mut second = Vec::new();
        let (ra, rb) = tokio::join!(a.read_to_end(&mut first), b.read_to_end(&mut second));
        ra.unwrap(); rb.unwrap();
        assert_eq!(first, single);
        assert_eq!(second, multi[1000..1101000]);
        drop(a); drop(b);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("shared payload not released");
        // Delete only the synthetic torrent record, keeping files untouched.
        client.delete(handles[0].id().into(), false).await.unwrap();
        let fourth = include_bytes!("fixtures/quota-fourth.torrent");
        let replacement = client.add_torrent(AddTorrent::from_bytes(fourth.to_vec()), None)
            .await.unwrap().into_handle().unwrap();
        replacement.wait_until_initialized().await.unwrap();
        eprintln!("elastic admission, concurrent transfer and slot recovery PASS");
        drop(client); drop(seed);
    }).await.expect("distinct torrent transfer timed out");
}
