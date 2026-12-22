//! Synthetic loopback test for variable throughput and interrupted peers.
use std::{
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::{Arc, atomic::{AtomicU64, AtomicUsize, Ordering}},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::watch;

const TORRENT: &[u8] = include_bytes!("fixtures/private.torrent");

struct TestDir(PathBuf);
impl Drop for TestDir {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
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
#[ignore = "opens loopback sockets and throttles a synthetic peer"]
async fn recover_and_seek_with_variable_bandwidth() {
    tokio::time::timeout(Duration::from_secs(110), async {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let root = TestDir(std::env::temp_dir().join(format!("aleks-variable-{}-{stamp}", std::process::id())));
        std::fs::create_dir(&root.0).unwrap();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2_097_152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &data).unwrap();
        let seed = Session::new_with_opts(seed_dir, options((Ipv4Addr::LOCALHOST, 0).into())).await.unwrap();
        seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
            .await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();
        let seed_addr = seed.listen_addr().unwrap();
        let proxy = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let proxy_addr = proxy.local_addr().unwrap();
        let rate = Arc::new(AtomicU64::new(128 * 1024));
        let connections = Arc::new(AtomicUsize::new(0));
        let (cut, _) = watch::channel(0u64);
        let proxy_task = {
            let rate = rate.clone();
            let connections = connections.clone();
            let cut = cut.clone();
            tokio::spawn(async move {
                loop {
                    let (client, _) = proxy.accept().await.unwrap();
                    let Ok(upstream) = tokio::net::TcpStream::connect(seed_addr).await else { continue; };
                    connections.fetch_add(1, Ordering::SeqCst);
                    let mut cut = cut.subscribe();
                    let rate = rate.clone();
                    tokio::spawn(async move {
                        let (mut cr, mut cw) = client.into_split();
                        let (mut sr, mut sw) = upstream.into_split();
                        let download = async {
                            let mut buf = [0u8; 4096];
                            loop {
                                let n = sr.read(&mut buf).await?;
                                if n == 0 { break; }
                                let bps = rate.load(Ordering::Relaxed).max(1);
                                tokio::time::sleep(Duration::from_secs_f64(n as f64 / bps as f64)).await;
                                cw.write_all(&buf[..n]).await?;
                            }
                            Ok::<(), std::io::Error>(())
                        };
                        tokio::select! {
                            _ = tokio::io::copy(&mut cr, &mut sw) => {},
                            _ = download => {},
                            _ = cut.changed() => {},
                        }
                    });
                }
            })
        };
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_fair(512 * 1024, 1, 256 * 1024).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { initial_peers: Some(vec![proxy_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let mut stream = handle.clone().stream(0).await.unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            while handle.live().unwrap().stats_snapshot().fetched_bytes < 16384 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("proxy supplied no data");
        rate.store(512 * 1024, Ordering::Relaxed);
        cut.send(1).unwrap();
        drop(stream);
        let start = std::time::Instant::now();
        stream = handle.clone().stream(0).await.unwrap();
        let peak = Arc::new(AtomicUsize::new(0));
        let sampler = {
            let peak = peak.clone();
            let ram = ram.clone();
            tokio::spawn(async move {
                loop {
                    peak.fetch_max(ram.used_bytes(), Ordering::Relaxed);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
        };
        let mut received = vec![0; data.len()];
        tokio::time::timeout(Duration::from_secs(65), async {
            stream.read_exact(&mut received[..1]).await.unwrap();
            eprintln!("first_byte_ms={}", start.elapsed().as_millis());
            stream.read_exact(&mut received[1..262144]).await.unwrap();
            rate.store(256 * 1024, Ordering::Relaxed);
            stream.read_exact(&mut received[262144..]).await.unwrap();
        }).await.expect("reopened transfer stalled");
        assert_eq!(received, data);
        stream.seek(std::io::SeekFrom::Start(123)).await.unwrap();
        let mut back = [0; 4096];
        tokio::time::timeout(Duration::from_secs(20), stream.read_exact(&mut back)).await.unwrap().unwrap();
        assert_eq!(&back, &data[123..123 + 4096]);
        assert!(connections.load(Ordering::SeqCst) >= 2, "peer never reconnected");
        assert!(ram.used_bytes() <= 512 * 1024);
        sampler.abort();
        let peak_bytes = peak.load(Ordering::Relaxed);
        assert!(peak_bytes <= 512 * 1024);
        eprintln!("transfer_and_seek_ms={} connections={} sampled_peak_ram_bytes={}", start.elapsed().as_millis(), connections.load(Ordering::SeqCst), peak_bytes);
        drop(stream);
        proxy_task.abort();
        drop(client);
        drop(seed);
    }).await.expect("variable bandwidth test timed out");
}
