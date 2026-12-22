//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::AsyncReadExt;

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
#[ignore = "opens loopback peer socket and writes a 256 MiB seed fixture"]
async fn sustained_high_bitrate_elastic() {
    tokio::time::timeout(Duration::from_secs(90), async {
        const SIZE: usize = 256 * 1024 * 1024;
        const CAP: usize = 8 * 1024 * 1024;
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut file = std::fs::File::create(seed_dir.join("large-fixture.bin")).unwrap();
        let mut block = vec![0; 65536];
        for off in (0..SIZE).step_by(block.len()) {
            for (i, byte) in block.iter_mut().enumerate() { *byte = ((off+i)%251) as u8; }
            std::io::Write::write_all(&mut file, &block).unwrap();
        }
        drop(file);
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let seed_addr = reserved.local_addr().unwrap();
        drop(reserved);
        let mut opts = options(seed_addr);
        opts.ratelimits.upload_bps = std::num::NonZeroU32::new(12 * 1024 * 1024);
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        let torrent = include_bytes!("fixtures/rolling-large-long.torrent");
        let seed_handle = seed.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
        seed_handle.wait_until_completed().await.unwrap();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic(CAP, 2, 1024 * 1024).unwrap();
        let pool = ram.elastic_budget().unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(torrent.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![seed_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let start = std::time::Instant::now();
        let mut stream = handle.stream(0).await.unwrap();
        let mut offset = 0;
        let expected: Vec<u8> = (0..block.len() + 251).map(|i| (i % 251) as u8).collect();
        let mut peak = 0;
        let mut first = None;
        while offset < SIZE {
            let n = stream.read(&mut block).await.unwrap();
            assert!(n > 0);
            if first.is_none() { first = Some(start.elapsed()); }
            let start_in_pattern = offset % 251;
            assert_eq!(&block[..n], &expected[start_in_pattern..start_in_pattern+n]);
            offset += n;
            peak = peak.max(ram.used_bytes());
            assert!(peak <= CAP);
        }
        let elapsed = start.elapsed();
        eprintln!("elastic reservation deferrals {}", pool.deferrals());
        assert_eq!(stream.read(&mut block).await.unwrap(), 0);
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("payload not released");
        assert!(!root.0.join("client").join("large-fixture.bin").exists());
        eprintln!("synthetic 256 MiB: first {:?}, total {:?}, verified {:.2} MiB/s, sampled payload peak {} bytes",
            first.unwrap(), elapsed, 256.0 / elapsed.as_secs_f64(), peak);
        drop(client); drop(seed);
    }).await.expect("sustained transfer timed out");
}
