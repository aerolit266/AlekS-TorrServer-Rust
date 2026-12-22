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
#[ignore = "opens loopback peer sockets"]
async fn recover_open_stream_from_second_peer() {
    if std::env::var_os("ALEKS_RECOVERY_TRACE").is_some() {
        let _ = tracing_subscriber::fmt().with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "debug".into())
        ).try_init();
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        let root = TestDir::new();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2097152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        let mut seeds = Vec::new();
        for index in 0..2 {
            let dir = root.0.join(format!("seed-{index}"));
            std::fs::create_dir(&dir).unwrap();
            std::fs::write(dir.join("fixture.bin"), &data).unwrap();
            let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let addr = reserved.local_addr().unwrap();
            drop(reserved);
            let mut opts = options(addr);
            if index == 0 { opts.ratelimits.upload_bps = std::num::NonZeroU32::new(32768); }
            let session = Session::new_with_opts(dir, opts).await.unwrap();
            let handle = session.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
                Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
                .await.unwrap().into_handle().unwrap();
            handle.wait_until_completed().await.unwrap();
            if index == 1 { session.pause(&handle).await.unwrap(); }
            seeds.push((session, handle, addr));
        }
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(seeds.iter().map(|s| s.2).collect()), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut stream = handle.clone().stream(0).await.unwrap();
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(10), async {
            while handle.live().unwrap().stats_snapshot().fetched_bytes == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }).await.expect("first peer supplied no partial data");
        assert_eq!(handle.live().unwrap().get_downloaded_bytes(), 0, "first piece already verified");
        let before = ram.used_bytes();
        seeds[0].0.pause(&seeds[0].1).await.unwrap();
        seeds[1].0.unpause(&seeds[1].1).await.unwrap();
        let resumed = std::time::Instant::now();
        let mut received = vec![0; data.len()];
        tokio::time::timeout(Duration::from_secs(8), stream.read_exact(&mut received[..1]))
            .await.expect("first byte recovery exceeded local test deadline").unwrap();
        let first_byte_ms = resumed.elapsed().as_millis();
        eprintln!("recovery_first_byte_ms={first_byte_ms}");
        tokio::time::timeout(Duration::from_secs(27), stream.read_exact(&mut received[1..]))
            .await.expect("stream did not finish from second peer").unwrap();
        assert_eq!(received, data);
        let second_uploaded = seeds[1].1.live().expect("second seed not live").get_uploaded_bytes();
        assert!(second_uploaded > 0, "second seed never supplied data");
        use tokio::io::AsyncSeekExt;
        stream.seek(std::io::SeekFrom::Start(123)).await.unwrap();
        let mut back = [0; 4096];
        tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut back)).await.unwrap().unwrap();
        assert_eq!(&back, &data[123..123+4096]);
        assert!(ram.used_bytes() <= 512 * 1024);
        drop(stream);
        tokio::time::timeout(Duration::from_secs(5), async {
            while ram.used_bytes() != 0 { tokio::time::sleep(Duration::from_millis(10)).await; }
        }).await.expect("recovered stream retained payload");
        eprintln!("open stream recovery PASS, partial reservation {}, second uploaded {}, elapsed {:?}", before, second_uploaded, started.elapsed());
        drop(client);
        drop(seeds);
    }).await.expect("open stream recovery timed out");
}
