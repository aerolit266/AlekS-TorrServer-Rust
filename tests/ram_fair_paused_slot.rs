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
async fn empty_paused_storage_keeps_slot_until_removed() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = TestDir::new();
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()), None)
            .await.unwrap().into_handle().unwrap();
        handle.wait_until_initialized().await.unwrap();
        client.pause(&handle).await.unwrap();
        assert_eq!(ram.used_bytes(), 0);
        let other = include_bytes!("fixtures/quota-third.torrent");
        let rejected = match client.add_torrent(AddTorrent::from_bytes(other.to_vec()), None).await {
            Err(_) => true,
            Ok(response) => response.into_handle().unwrap().wait_until_initialized().await.is_err(),
        };
        assert!(rejected, "paused storage should still own its slot");
        client.unpause(&handle).await.unwrap();
        client.pause(&handle).await.unwrap();
        client.delete(handle.id().into(), false).await.unwrap();
        let replacement = include_bytes!("fixtures/quota-fourth.torrent");
        let next = client.add_torrent(AddTorrent::from_bytes(replacement.to_vec()), None)
            .await.unwrap().into_handle().unwrap();
        next.wait_until_initialized().await.unwrap();
        eprintln!("empty paused slot retained; deletion of synthetic record releases slot PASS");
    }).await.expect("paused slot test timed out");
}
