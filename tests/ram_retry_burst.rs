//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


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
#[ignore = "opens multiple loopback peer sockets"]
async fn many_failing_peers_have_bounded_retries() {
    tokio::time::timeout(Duration::from_secs(25), async {
        const COUNT: usize = 12;
        let root = TestDir::new();
        let (events, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let mut addresses = Vec::new();
        let mut peers = Vec::new();
        for index in 0..COUNT {
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            addresses.push(listener.local_addr().unwrap());
            let events = events.clone();
            peers.push(tokio::spawn(async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    if events.send((index, std::time::Instant::now())).is_err() { break; }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    drop(socket);
                }
            }));
        }
        drop(events);
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(addresses), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut stream = handle.stream(0).await.unwrap();
        let reader = tokio::spawn(async move { stream.read_exact(&mut [0u8; 1]).await });
        let mut times: Vec<Vec<std::time::Instant>> = vec![Vec::new(); COUNT];
        tokio::time::timeout(Duration::from_secs(6), async {
            while times.iter().any(|t| t.len() < 2) {
                let (index, instant) = attempts.recv().await.unwrap();
                times[index].push(instant);
                assert!(times[index].len() <= 2, "peer {index} retried too often");
            }
        }).await.expect("not all peers retried");
        assert!(tokio::time::timeout(Duration::from_secs(2), attempts.recv()).await.is_err(),
            "a third connection arrived during cooldown");
        let mut retry_times: Vec<_> = times.iter().map(|t| t[1]).collect();
        retry_times.sort();
        let spread = retry_times.last().unwrap().duration_since(retry_times[0]).as_millis();
        let peak = retry_times.iter().map(|t| retry_times.iter()
            .filter(|u| **u >= *t && u.duration_since(*t) < Duration::from_millis(100)).count())
            .max().unwrap();
        assert!(spread >= 700, "fast retries were not spaced: {spread} ms");
        assert!(!reader.is_finished());
        assert_eq!(ram.used_bytes(), 0);
        eprintln!("retry burst peers={COUNT} spread_ms={spread} peak_per_100ms={peak}");
        reader.abort();
        let _ = reader.await;
        for peer in peers { peer.abort(); }
        drop(client);
    }).await.expect("retry burst test timed out");
}
