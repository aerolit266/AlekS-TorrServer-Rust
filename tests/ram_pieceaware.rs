//! Loopback-only integration test using a synthetic private torrent.
use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

struct TestDir(PathBuf);
impl TestDir {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("aleks-peer-test-{}-{stamp}", std::process::id()));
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
        listen: Some(ListenerOptions {
            listen_addr: addr,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "large piece loopback"]
async fn pieceaware_multireader() {
    for m in [4usize, 8, 16] {
        tokio::time::timeout(Duration::from_secs(180), async { const CAP: usize = 64*1024*1024; let root=TestDir::new(); let seed_dir=root.0.join("seed"); std::fs::create_dir(&seed_dir).unwrap(); let data=std::fs::read(std::env::var("ALEKS_PIECE_FIXTURE").unwrap()).unwrap(); assert_eq!(data.len(),128*1024*1024); std::fs::write(seed_dir.join("fixture.bin"),&data).unwrap(); let reserved=TcpListener::bind((Ipv4Addr::LOCALHOST,0)).unwrap(); let addr=reserved.local_addr().unwrap(); drop(reserved); let seed=Session::new_with_opts(seed_dir,options(addr)).await.unwrap(); let torrent=std::fs::read(format!("tests/fixtures/piece-{m}MiB.torrent")).unwrap(); let sh=seed.add_torrent(AddTorrent::from_bytes(torrent.clone()),Some(AddTorrentOptions{overwrite:true,..Default::default()})).await.unwrap().into_handle().unwrap(); sh.wait_until_completed().await.unwrap(); let ram=aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_suspending(CAP,1,8*1024*1024).unwrap(); let client=Session::new_with_opts(root.0.join("client"),SessionOptions{default_storage_factory:Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),..options((Ipv4Addr::LOCALHOST,0).into())}).await.unwrap(); let handle=client.add_torrent(AddTorrent::from_bytes(torrent),Some(AddTorrentOptions{initial_peers:Some(vec![addr]),..Default::default()})).await.unwrap().into_handle().unwrap(); let sampled=ram.clone(); let monitor=tokio::spawn(async move { let mut peak=0; loop { peak=peak.max(sampled.used_bytes()); assert!(peak<=CAP); tokio::time::sleep(Duration::from_millis(1)).await; } }); let started=std::time::Instant::now(); let mut a=handle.clone().stream(0).await.unwrap(); let mut b=handle.clone().stream(0).await.unwrap(); b.seek(std::io::SeekFrom::Start(64*1024*1024)).await.unwrap(); let mut x=vec![0;65536]; let mut y=vec![0;65536]; for i in 0..1024 { tokio::try_join!(a.read_exact(&mut x),b.read_exact(&mut y)).unwrap(); let p=i*65536; let q=64*1024*1024+p; assert_eq!(x,data[p..p+65536]); assert_eq!(y,data[q..q+65536]); assert!(ram.used_bytes()<=CAP); } for i in 0..8usize { let p=(i*7919*997+12345)%(data.len()-4096); let q=(i*3571*1999+54321)%(data.len()-4096); tokio::try_join!(a.seek(std::io::SeekFrom::Start(p as u64)),b.seek(std::io::SeekFrom::Start(q as u64))).unwrap(); tokio::try_join!(a.read_exact(&mut x[..4096]),b.read_exact(&mut y[..4096])).unwrap(); assert_eq!(x[..4096],data[p..p+4096]); assert_eq!(y[..4096],data[q..q+4096]); } drop(a); drop(b); tokio::time::timeout(Duration::from_secs(5),async { while ram.used_bytes()!=0 { tokio::time::sleep(Duration::from_millis(10)).await; } }).await.expect("payload not released"); monitor.abort(); assert!(monitor.await.unwrap_err().is_cancelled()); assert!(!root.0.join("client").join("fixture.bin").exists()); eprintln!("PieceAware {m} MiB: 128 MiB verified, dual readers, seek and cleanup PASS, elapsed {:?}",started.elapsed()); drop(client); drop(seed); }).await.expect("large piece transfer timed out");
    }
}
