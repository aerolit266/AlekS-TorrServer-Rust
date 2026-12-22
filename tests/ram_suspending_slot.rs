//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, ListenerOptions, Session, SessionOptions};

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





#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opens loopback listener"]
async fn empty_slot_reacquired_without_losing_paused_state() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = TestDir::new();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_suspending(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let first = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()), None)
            .await.unwrap().into_handle().unwrap();
        first.wait_until_initialized().await.unwrap();
        client.pause(&first).await.unwrap();
        assert_eq!(ram.used_bytes(), 0);
        let other = include_bytes!("fixtures/quota-third.torrent");
        let second = client.add_torrent(AddTorrent::from_bytes(other.to_vec()), None)
            .await.unwrap().into_handle().unwrap();
        second.wait_until_initialized().await.unwrap();
        assert!(client.unpause(&first).await.is_err());
        assert!(first.is_paused());
        assert!(format!("{:?}", first.stats().state).contains("Paused"));
        client.pause(&second).await.unwrap();
        client.unpause(&first).await.unwrap();
        assert!(client.unpause(&second).await.is_err());
        client.pause(&first).await.unwrap();
        client.unpause(&second).await.unwrap();
        client.pause(&second).await.unwrap();
        for _ in 0..30 {
            let (a, b) = tokio::join!(client.unpause(&first), client.unpause(&second));
            assert_ne!(a.is_ok(), b.is_ok(), "exactly one resume must win");
            if a.is_ok() {
                assert!(second.is_paused());
                client.pause(&first).await.unwrap();
            } else {
                assert!(first.is_paused());
                client.pause(&second).await.unwrap();
            }
        }
        eprintln!("slot release, failed resume and retry PASS");
    }).await.expect("slot test timed out");
}
