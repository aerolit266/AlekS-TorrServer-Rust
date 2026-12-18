//! End-to-end recovery using only loopback sockets and synthetic data.
use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TORRENT: &[u8] = include_bytes!("fixtures/public.torrent");
const HASH: &str = "f2109fae05a09a5aa665ccbb74d5459e0d22a1e4";

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
}

fn free_addr() -> SocketAddr {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap()
}

fn launch(root: &std::path::Path, addr: SocketAddr) -> Process {
    std::fs::create_dir_all(root).unwrap();
    let log = std::fs::OpenOptions::new().create(true).append(true)
        .open(root.join("test-server.log")).unwrap();
    let err = log.try_clone().unwrap();
    Process(Command::new(env!("CARGO_BIN_EXE_aleks-torrserver-rs"))
        .env("TORRSERVER_RS_BIND", addr.to_string())
        .env("TORRSERVER_RS_DATA", root)
        .env("TORRSERVER_RS_DHT", "off")
        .env("RUST_LOG", "info")
        .env_remove("TORRSERVER_RS_BIND_DEVICE")
        .stdout(Stdio::from(log)).stderr(Stdio::from(err)).spawn().unwrap())
}

async fn request(addr: SocketAddr, method: &str, path: &str, body: &str, range: Option<&str>) -> (u16, Vec<u8>) {
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let range = range.map(|r| format!("Range: {r}\r\n")).unwrap_or_default();
    let req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{range}\r\n{body}", body.len());
    socket.write_all(req.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.unwrap();
    let split = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let code = std::str::from_utf8(&response[..split]).unwrap()
        .split_whitespace().nth(1).unwrap().parse().unwrap();
    (code, response[split + 4..].to_vec())
}

async fn wait_ready(addr: SocketAddr) {
    for _ in 0..200 {
        if tokio::net::TcpStream::connect(addr).await.is_ok() { return; }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("HTTP server did not start");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a child server and loopback peer"]
async fn recover_pending_then_stream() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let root = std::env::temp_dir().join(format!("aleks-recovery-{}-{stamp}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        let fixture = Fixture(root);
        let seed_dir = fixture.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let mut x = 0x12345678u32;
        let data: Vec<u8> = (0..2_097_152).map(|_| {
            x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
        }).collect();
        std::fs::write(seed_dir.join("fixture.bin"), &data).unwrap();
        let seed_addr = free_addr();
        let seed = Session::new_with_opts(seed_dir, SessionOptions {
            dht: None, disable_trackers: true, disable_local_service_discovery: true,
            listen: Some(ListenerOptions { listen_addr: seed_addr, ..Default::default() }),
            ..Default::default()
        }).await.unwrap();
        seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
            .await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();

        let tracker = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_addr = tracker.local_addr().unwrap();
        let enabled = Arc::new(AtomicBool::new(false));
        let announces = Arc::new(AtomicUsize::new(0));
        let tracker_task = {
            let enabled = enabled.clone();
            let announces = announces.clone();
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = tracker.accept().await.unwrap();
                    let mut buf = [0; 8192];
                    if socket.read(&mut buf).await.unwrap_or(0) == 0 { continue; }
                    announces.fetch_add(1, Ordering::SeqCst);
                    let mut body = if enabled.load(Ordering::SeqCst) {
                        let mut b = b"d8:intervali1e5:peers6:".to_vec();
                        b.extend_from_slice(&[127, 0, 0, 1]);
                        b.extend_from_slice(&seed_addr.port().to_be_bytes());
                        b.push(b'e');
                        b
                    } else { b"d8:intervali1e5:peers0:e".to_vec() };
                    let header = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&body).await;
                    body.clear();
                }
            })
        };
        let addr = free_addr();
        let data_dir = fixture.0.join("server");
        let mut server = launch(&data_dir, addr);
        wait_ready(addr).await;
        let link = format!("magnet:?xt=urn:btih:{HASH}&tr=http%3A%2F%2F127.0.0.1%3A{}%2Fannounce", tracker_addr.port());
        let add = serde_json::json!({"action":"add", "link":link, "title":"Recovery"}).to_string();
        let (code, _) = request(addr, "POST", "/torrents", &add, None).await;
        assert_eq!(code, 200);
        for _ in 0..200 {
            if announces.load(Ordering::SeqCst) > 0 { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(announces.load(Ordering::SeqCst) > 0);
        let journal = data_dir.join("pending-additions.json");
        assert!(std::fs::read_to_string(&journal).unwrap().contains(HASH));
        for _ in 0..2 {
            let (code, body) = request(addr, "POST", &format!("/v1/torrents/{HASH}/pause"), "", None).await;
            assert_eq!(code, 200);
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["state"], "paused");
        }
        let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&journal).unwrap()).unwrap();
        assert_eq!(saved[HASH]["paused"], true);
        server.0.kill().unwrap();
        server.0.wait().unwrap();
        enabled.store(true, Ordering::SeqCst);
        let _restarted = launch(&data_dir, addr);
        wait_ready(addr).await;
        let query = serde_json::json!({"action":"get", "hash":HASH}).to_string();
        let (code, body) = request(addr, "POST", "/torrents", &query, None).await;
        assert_eq!(code, 200);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["stat"], 4);
        let before = announces.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(announces.load(Ordering::SeqCst), before, "paused addition contacted tracker");
        let (code, _) = request(addr, "POST", &format!("/v1/torrents/{HASH}/resume"), "", None).await;
        assert_eq!(code, 200);
        let mut ready = false;
        let mut last_status = String::new();
        for _ in 0..200 {
            let (code, body) = request(addr, "POST", "/torrents", &query, None).await;
            last_status = String::from_utf8_lossy(&body).into_owned();
            if code == 200 && serde_json::from_slice::<serde_json::Value>(&body).ok()
                .and_then(|v| v["stat"].as_u64()) == Some(3) {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if !ready {
            eprintln!("announces={} status={} server log={}",
                announces.load(Ordering::SeqCst), last_status,
                {
                    let log = std::fs::read_to_string(data_dir.join("test-server.log")).unwrap_or_default();
                    log.chars().rev().take(12000).collect::<String>().chars().rev().collect::<String>()
                });
        }
        assert!(ready, "torrent metadata did not resolve");
        let (code, body) = request(addr, "GET", &format!("/play/{HASH}/0"), "", Some("bytes=1900000-1965535")).await;
        assert_eq!(code, 206);
        assert_eq!(body, data[1_900_000..=1_965_535]);
        for (action, expected) in [("pause", "paused"), ("resume", "live")] {
            let (code, body) = request(addr, "POST", &format!("/v1/torrents/{HASH}/{action}"), "", None).await;
            assert_eq!(code, 200);
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["state"], expected);
        }
        let (code, body) = request(addr, "GET", &format!("/play/{HASH}/0"), "", Some("bytes=123-456")).await;
        assert_eq!(code, 206);
        assert_eq!(body, data[123..=456]);
        for _ in 0..200 {
            if std::fs::read_to_string(&journal).is_ok_and(|s| s.trim() == "{}") { break; }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(std::fs::read_to_string(journal).unwrap().trim(), "{}");
        tracker_task.abort();
        drop(seed);
    }).await.expect("recovery transfer timed out");
}
