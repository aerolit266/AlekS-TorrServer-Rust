//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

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
async fn unaligned_multifile_rolling() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        let bundle = seed_dir.join("bundle");
        std::fs::create_dir_all(&bundle).unwrap();
        let data: Vec<u8> = (0..2097152usize).map(|i| ((i * 31 + 17) % 251) as u8).collect();
        let lengths = [1000usize, 1100000, 996152];
        let mut start = 0;
        for (i, len) in lengths.iter().copied().enumerate() {
            std::fs::write(bundle.join(format!("part{i}.bin")), &data[start..start+len]).unwrap();
            start += len;
        }
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let seed = Session::new_with_opts(seed_dir, options(seed_addr)).await.unwrap();
        let torrent = include_bytes!("fixtures/rolling-multifile.torrent");
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut start = 0;
        for (i, len) in lengths.iter().copied().enumerate() {
            let mut stream = handle.clone().stream(i).await.unwrap();
            if i == 1 {
                let mut prefix = vec![0; 1024];
                stream.read_exact(&mut prefix).await.unwrap();
                assert_eq!(prefix, data[start..start+1024]);
                tokio::time::sleep(Duration::from_millis(50)).await;
                client.pause(&handle).await.unwrap();
                assert!(ram.used_bytes() <= 512 * 1024);
                drop(stream);
                client.unpause(&handle).await.unwrap();
                stream = handle.clone().stream(i).await.unwrap();
            }
            let mut out = Vec::new();
            stream.read_to_end(&mut out).await.unwrap();
            assert_eq!(out, data[start..start+len]);
            stream.seek(std::io::SeekFrom::Start(0)).await.unwrap();
            let n = 1000.min(len);
            let mut back = vec![0; n];
            stream.read_exact(&mut back).await.unwrap();
            assert_eq!(back, data[start..start+n]);
            assert!(ram.used_bytes() <= 512 * 1024);
            drop(stream);
            start += len;
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("multifile payload not released");
        eprintln!("unaligned three-file transfer, seek and cleanup PASS");
        drop(client);
        drop(seed);
    }).await.expect("multifile transfer timed out");
}
