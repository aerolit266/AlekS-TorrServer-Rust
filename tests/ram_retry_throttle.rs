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
#[ignore = "opens loopback peer sockets"]
async fn failing_peer_is_not_retried_in_a_tight_loop() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let root = TestDir::new();
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let bad_addr = listener.local_addr().unwrap();
        let (events, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let bad_peer = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                if events.send(std::time::Instant::now()).is_err() { break; }
                // Give the stream time to register before rejecting the handshake.
                tokio::time::sleep(Duration::from_millis(100)).await;
                drop(socket);
            }
        });
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![bad_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut stream = handle.stream(0).await.unwrap();
        let reader = tokio::spawn(async move { stream.read_exact(&mut [0u8; 1]).await });
        let first = tokio::time::timeout(Duration::from_secs(3), attempts.recv())
            .await.expect("no initial connection").unwrap();
        let second = tokio::time::timeout(Duration::from_secs(4), attempts.recv())
            .await.expect("no quick retry").unwrap();
        assert!(second.duration_since(first) >= Duration::from_millis(700));
        assert!(tokio::time::timeout(Duration::from_secs(3), attempts.recv()).await.is_err(),
            "a repeatedly failing peer was retried too quickly");
        assert!(!reader.is_finished(), "unavailable peer delivered data");
        assert_eq!(ram.used_bytes(), 0);
        eprintln!("retry throttle PASS: second attempt after {} ms; no third attempt for 3 s",
            second.duration_since(first).as_millis());
        reader.abort();
        let _ = reader.await;
        bad_peer.abort();
        drop(client);
    }).await.expect("retry throttle test timed out");
}
