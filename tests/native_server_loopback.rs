//! End-to-end test of the actual server executable, with an isolated local seed.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, process::{Child, Command, Stdio},
    time::{Duration, SystemTime, UNIX_EPOCH}};
use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TORRENT: &[u8] = include_bytes!("fixtures/private.torrent");

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let root = std::env::temp_dir().join(format!("aleks-native-test-{}-{stamp}", std::process::id()));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
}
struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) { let _ = self.0.kill(); let _ = self.0.wait(); }
}
fn free_addr() -> SocketAddr {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap()
}
fn phase(start: std::time::Instant, name: &str) {
    eprintln!("phase={} elapsed_ms={}", name, start.elapsed().as_millis());
}
fn hwm(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status.lines().find(|line| line.starts_with("VmHWM:"))?
        .split_whitespace().nth(1)?.parse::<u64>().ok()?.checked_mul(1024)
}
async fn request(addr: SocketAddr, request: &[u8]) -> anyhow::Result<(String, Vec<u8>)> {
    // Larger caller-supplied media may legitimately take longer to transfer.
    let deadline = if std::env::var_os("ALEKS_NATIVE_FIXTURE").is_some() {
        Duration::from_secs(120)
    } else {
        Duration::from_secs(12)
    };
    request_with_deadline(addr, request, deadline).await
}
async fn request_with_deadline(addr: SocketAddr, request: &[u8], deadline: Duration) -> anyhow::Result<(String, Vec<u8>)> {
    let started = std::time::Instant::now();
    let mut socket = tokio::net::TcpStream::connect(addr).await?;
    socket.write_all(request).await?;
    let mut bytes = Vec::new();
    tokio::time::timeout(deadline, socket.read_to_end(&mut bytes)).await
        .map_err(|_| anyhow::anyhow!("HTTP body timed out after {:?}: {}",
            deadline, String::from_utf8_lossy(request).lines().next().unwrap_or("")))??;
    if started.elapsed() > Duration::from_secs(1) {
        let line = String::from_utf8_lossy(request).lines().next().unwrap_or("").to_owned();
        let range = String::from_utf8_lossy(request).lines()
            .find(|line| line.to_ascii_lowercase().starts_with("range:"))
            .unwrap_or("").to_owned();
        eprintln!("slow_http_ms={} request={} {}", started.elapsed().as_millis(), line, range);
    }
    let split = bytes.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| anyhow::anyhow!("missing HTTP headers"))?;
    Ok((String::from_utf8_lossy(&bytes[..split]).into_owned(), bytes[split+4..].to_vec()))
}
async fn range(addr: SocketAddr, hash: &str, start: usize, end: usize) -> Vec<u8> {
    let req = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: bytes={start}-{end}\r\nConnection: close\r\n\r\n");
    let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
    assert!(headers.starts_with("HTTP/1.1 206"), "{headers}");
    body
}

fn header<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
    headers.lines().filter_map(|line| line.split_once(':'))
        .find(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim())
}

async fn check_http_ranges(addr: SocketAddr, hash: &str, data: &[u8]) {
    let len = data.len();
    assert!(len >= 65536);
    // Exercise bounded, open-ended, suffix and clamped requests.
    for (spec, start, end) in [
        ("bytes=123-65535".to_owned(), 123, 65535),
        ("BYTES=123-1146".to_owned(), 123, 1146),
        (format!("bytes={}-", len-4096), len-4096, len-1),
        ("bytes=-4096".to_owned(), len-4096, len-1),
        (format!("bytes={}-{}", len-1024, len+100), len-1024, len-1),
    ] {
        let req = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: {spec}\r\nConnection: close\r\n\r\n");
        let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
        assert!(headers.starts_with("HTTP/1.1 206"), "{spec}: {headers}");
        let expected = format!("bytes {start}-{end}/{len}");
        assert_eq!(header(&headers, "content-range"), Some(expected.as_str()));
        assert_eq!(header(&headers, "content-length"), Some((end-start+1).to_string().as_str()));
        assert_eq!(header(&headers, "accept-ranges"), Some("bytes"));
        assert_eq!(body, data[start..=end], "{spec}");
    }
    for spec in [format!("bytes={len}-"), "bytes=-0".into(), "bytes=0-1,4-5".into()] {
        let req = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: {spec}\r\nConnection: close\r\n\r\n");
        let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
        assert!(headers.starts_with("HTTP/1.1 416"), "{spec}: {headers}");
        let expected = format!("bytes */{len}");
        assert_eq!(header(&headers, "content-range"), Some(expected.as_str()));
        assert!(body.is_empty());
    }
    let req = format!("HEAD /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    assert_eq!(header(&headers, "content-length"), Some(len.to_string().as_str()));
    assert!(body.is_empty());
    let req = format!("HEAD /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: bytes=123-1146\r\nConnection: close\r\n\r\n");
    let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    assert_eq!(header(&headers, "content-length"), Some(len.to_string().as_str()));
    assert!(header(&headers, "content-range").is_none() && body.is_empty());
    for fields in ["Range: items=0-1", "Range: bytes=123-1146\r\nIf-Range: \"unknown\""] {
        let req = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\n{fields}\r\nConnection: close\r\n\r\n");
        let (headers, body) = request(addr, req.as_bytes()).await.unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
        assert!(header(&headers, "content-range").is_none());
        assert_eq!(body, data);
    }
}

async fn check_cancel_and_reopen(addr: SocketAddr, hash: &str, data: &[u8]) {
    let mut held = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-\r\nConnection: close\r\n\r\n");
    held.write_all(req.as_bytes()).await.unwrap();
    let mut prefix = Vec::new();
    let mut block = [0u8; 512];
    while !prefix.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = held.read(&mut block).await.unwrap();
        assert!(n > 0 && prefix.len() < 8192);
        prefix.extend_from_slice(&block[..n]);
    }
    assert!(prefix.starts_with(b"HTTP/1.1 206"));
    let small = format!("GET /play/{hash}/0 HTTP/1.1\r\nHost: localhost\r\nRange: bytes=123-1146\r\nConnection: close\r\n\r\n");
    let (headers, body) = tokio::time::timeout(Duration::from_secs(10), request(addr, small.as_bytes()))
        .await.expect("concurrent range hung").unwrap();
    // The first stream can finish before the second request reaches the server.
    if headers.starts_with("HTTP/1.1 206") {
        assert_eq!(body, data[123..=1146]);
    } else {
        assert!(headers.starts_with("HTTP/1.1 409"), "{headers}");
    }
    drop(held);
    for attempt in 0..50 {
        let (headers, body) = request(addr, small.as_bytes()).await.unwrap();
        if headers.starts_with("HTTP/1.1 206") {
            assert_eq!(body, data[123..=1146]);
            return;
        }
        assert!(headers.starts_with("HTTP/1.1 409"), "{headers}");
        assert!(attempt < 49, "cancelled stream did not release its slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spawns an isolated server process and loopback seed; Linux /proc required"]
async fn actual_server_ram_stream() {
    tokio::time::timeout(Duration::from_secs(180), async {
        let started = std::time::Instant::now();
        phase(started, "begin");
        let root = Fixture::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        let (data, torrent_bytes, filename) = if let Ok(dir) = std::env::var("ALEKS_NATIVE_FIXTURE") {
            let dir = PathBuf::from(dir);
            (std::fs::read(dir.join("fixture.mp4")).unwrap(),
             std::fs::read(dir.join("fixture.torrent")).unwrap(), "fixture.mp4")
        } else {
            let mut x = 0x12345678u32;
            let data: Vec<u8> = (0..2_097_152).map(|_| {
                x ^= x << 13; x ^= x >> 17; x ^= x << 5; x as u8
            }).collect();
            (data, TORRENT.to_vec(), "fixture.bin")
        };
        std::fs::write(seed_dir.join(filename), &data).unwrap();
        let seed_addr = free_addr();
        let seed = Session::new_with_opts(seed_dir, SessionOptions {
            dht: None, disable_trackers: true, disable_local_service_discovery: true,
            ratelimits: librqbit::limits::LimitsConfig {
                upload_bps: std::num::NonZeroU32::new(2 * 1024 * 1024), ..Default::default()
            },
            listen: Some(ListenerOptions { listen_addr: seed_addr, ..Default::default() }),
            ..Default::default()
        }).await.unwrap();
        seed.add_torrent(AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
            .await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();

        phase(started, "seed_ready");
        let tracker = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tracker_addr = tracker.local_addr().unwrap();
        let port = seed_addr.port().to_be_bytes();
        let mut answer = b"d8:intervali60e5:peers6:".to_vec();
        answer.extend_from_slice(&[127, 0, 0, 1, port[0], port[1]]);
        answer.push(b'e');
        let tracker_task = tokio::spawn(async move {
            let mut announces = 0u64;
            loop {
                let (mut socket, _) = tracker.accept().await.unwrap();
                let mut buf = [0; 4096];
                let _ = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut buf)).await;
                announces += 1;
                eprintln!("tracker_announce={} elapsed_ms={}", announces, started.elapsed().as_millis());
                let headers = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", answer.len());
                let _ = socket.write_all(headers.as_bytes()).await;
                let _ = socket.write_all(&answer).await;
            }
        });
        let addr = free_addr();
        let binary = std::env::var("ALEKS_NATIVE_BINARY")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_aleks-torrserver-rs").to_owned());
        let mut command = if let Ok(runner) = std::env::var("ALEKS_NATIVE_RUNNER") {
            let mut cmd = Command::new(runner);
            cmd.arg(binary); cmd
        } else { Command::new(binary) };
        let log = std::fs::File::create(root.0.join("server.log")).unwrap();
        for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("TORRSERVER_RS_")) {
            command.env_remove(key);
        }
        let cap = std::env::var("ALEKS_NATIVE_RAM_MIB").unwrap_or_else(|_| "8".into());
        let minimum = (cap.parse::<usize>().unwrap() / 2).max(1).to_string();
        let mut server = Server(command.env("TORRSERVER_RS_BIND", addr.to_string())
            .env("TORRSERVER_RS_DATA", root.0.join("client"))
            .env("TORRSERVER_RS_DHT", "off").env("TORRSERVER_RS_FASTRESUME", "off")
            .env("TORRSERVER_RS_MIN_FREE_BYTES", "0").env("TORRSERVER_RS_RAM_MODE", "elastic")
            .env("TORRSERVER_RS_RAM_MIB", cap).env("TORRSERVER_RS_RAM_MIN_MIB", minimum)
            .stdout(Stdio::from(log.try_clone().unwrap())).stderr(Stdio::from(log)).spawn().unwrap());
        for attempt in 0..300 {
            if let Some(exit) = server.0.try_wait().unwrap() {
                panic!("server exited {exit}: {}", std::fs::read_to_string(root.0.join("server.log")).unwrap());
            }
            if tokio::net::TcpStream::connect(addr).await.is_ok() { break; }
            assert!(attempt < 299, "server startup timeout");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        phase(started, "server_ready");
        let announce = format!("http://{tracker_addr}/announce");
        assert!(torrent_bytes.starts_with(b"d4:info"));
        let mut torrent = format!("d8:announce{}:{}", announce.len(), announce).into_bytes();
        torrent.extend_from_slice(&torrent_bytes[1..]);
        let boundary = "aleks-test-boundary";
        let mut body = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"fixture.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n").into_bytes();
        body.extend_from_slice(&torrent);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let mut req = format!("POST /v1/torrents/upload HTTP/1.1\r\nHost: localhost\r\nContent-Type: multipart/form-data; boundary={boundary}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).into_bytes();
        req.extend_from_slice(&body);
        let (headers, response) = request(addr, &req).await.unwrap();
        assert!(headers.starts_with("HTTP/1.1 200"), "{headers}: {}", String::from_utf8_lossy(&response));
        let added: serde_json::Value = serde_json::from_slice(&response).unwrap();
        let hash = added["details"]["info_hash"].as_str().expect("torrent info hash");
        phase(started, "torrent_added");
        let full = range(addr, hash, 0, data.len()-1).await;
        assert_eq!(full, data);
        phase(started, "full_verified");
        // Lampa uses /stream with an existing hash. DHT is disabled here,
        // so re-resolving a bare hash would fail even though it is managed.
        let req = format!("GET /stream/fixture.mp4?link={hash}&index=0&play HTTP/1.1\r\nHost: localhost\r\nRange: bytes=123-65535\r\nConnection: close\r\n\r\n");
        let (headers, stream_body) = request(addr, req.as_bytes()).await.unwrap();
        assert!(headers.starts_with("HTTP/1.1 206"), "{headers}");
        assert_eq!(stream_body, data[123..=65535]);
        phase(started, "lampa_stream_verified");
        let back = range(addr, hash, 123, 65535).await;
        assert_eq!(back, data[123..=65535]);
        phase(started, "back_verified");
        check_http_ranges(addr, hash, &data).await;
        phase(started, "ranges_verified");
        check_cancel_and_reopen(addr, hash, &data).await;
        phase(started, "cancel_reopen_verified");
        assert!(!root.0.join("client/downloads").join(filename).exists(), "unexpected disk payload");
        eprintln!("native server bytes={} process_peak_bytes={:?} runner={}", data.len(), hwm(server.0.id()),
            std::env::var("ALEKS_NATIVE_RUNNER").unwrap_or_else(|_| "native".into()));
        if started.elapsed() > Duration::from_secs(10) {
            let path = std::env::temp_dir().join(format!("aleks-slow-server-{}.log", std::process::id()));
            std::fs::copy(root.0.join("server.log"), &path).unwrap();
            eprintln!("slow_server_log={}", path.display());
        }
        drop(server);
        tracker_task.abort();
        drop(seed);
    }).await.expect("native server test timed out");
}

#[tokio::test]
async fn stalled_response_hits_deadline() {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    let result = request_with_deadline(addr, b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
        Duration::from_millis(50)).await;
    peer.abort();
    assert!(result.unwrap_err().to_string().contains("HTTP body timed out"));
}
