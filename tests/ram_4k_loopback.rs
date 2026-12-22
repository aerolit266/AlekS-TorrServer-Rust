//! Loopback-only integration test using a synthetic private torrent.
use std::{net::{Ipv4Addr, SocketAddr, TcpListener}, path::PathBuf, time::{Duration, SystemTime, UNIX_EPOCH}};


use librqbit::{ AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt};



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





// A loopback TCP relay for controlled rate changes. Only the seed-to-client
// direction is shaped. The reverse direction carries normal peer requests.
struct ShapedRelay {
    task: tokio::task::JoinHandle<()>,
    phases: std::sync::Arc<std::sync::atomic::AtomicU8>,
    forwarded: std::sync::Arc<std::sync::atomic::AtomicU64>,
    addr: SocketAddr,
}

impl Drop for ShapedRelay {
    fn drop(&mut self) { self.task.abort(); }
}

impl ShapedRelay {
    async fn start(seed: SocketAddr) -> Self {
        use std::sync::{Arc, atomic::{AtomicU8, AtomicU64, Ordering}};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let phases = Arc::new(AtomicU8::new(0));
        let forwarded = Arc::new(AtomicU64::new(0));
        let flags = phases.clone();
        let count = forwarded.clone();
        let start = tokio::time::Instant::now();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((client, _)) = accepted else { break; };
                        let flags = flags.clone();
                        let count = count.clone();
                        connections.spawn(async move {
                            let Ok(server) = tokio::net::TcpStream::connect(seed).await else { return; };
                            let (mut client_read, mut client_write) = client.into_split();
                            let (mut seed_read, mut seed_write) = server.into_split();
                            let upstream = async {
                                let _ = tokio::io::copy(&mut client_read, &mut seed_write).await;
                            };
                            let downstream = async {
                                let mut buf = [0u8; 4096];
                                let mut next = tokio::time::Instant::now();
                                loop {
                                    let Ok(n) = seed_read.read(&mut buf).await else { break; };
                                    if n == 0 { break; }
                                    loop {
                                        let elapsed = start.elapsed().as_secs();
                                        let (rate, flag) = match elapsed {
                                            0..=4 => (3 * 1024 * 1024u64, 1),
                                            5..=11 => (512 * 1024, 2),
                                            12..=14 => (0, 4),
                                            _ => (3 * 1024 * 1024, 8),
                                        };
                                        flags.fetch_or(flag, Ordering::Relaxed);
                                        if rate == 0 {
                                            tokio::time::sleep_until(start + Duration::from_secs(15)).await;
                                            next = tokio::time::Instant::now();
                                            continue;
                                        }
                                        let now = tokio::time::Instant::now();
                                        if next + Duration::from_millis(100) < now { next = now; }
                                        next += Duration::from_secs_f64(n as f64 / rate as f64);
                                        tokio::time::sleep_until(next).await;
                                        break;
                                    }
                                    if client_write.write_all(&buf[..n]).await.is_err() { break; }
                                    count.fetch_add(n as u64, Ordering::Relaxed);
                                }
                            };
                            tokio::select! { _ = upstream => {}, _ = downstream => {} }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Self { task, phases, forwarded, addr }
    }
}

struct PaceClock {
    start: std::time::Instant,
    seconds: f64,
    startup_seconds: f64,
    prebuffer_ready: bool,
    prebuffer_started: std::time::Instant,
    prebuffer_elapsed: Option<Duration>,
    packets: Vec<(usize, f64)>,
    next_packet: usize,
}

async fn pace_read(clock: &mut Option<PaceClock>, bytes: usize, total: usize) -> Duration {
    let Some(clock) = clock else { return Duration::ZERO; };
    let mut deadline_seconds = None;
    let mut late = Duration::ZERO;
    if clock.packets.is_empty() {
        deadline_seconds = Some(clock.seconds * bytes as f64 / total as f64);
    } else {
        while let Some(&(end, seconds)) = clock.packets.get(clock.next_packet) {
            if end > bytes { break; }
            clock.next_packet += 1;
            if !clock.prebuffer_ready {
                if seconds < clock.startup_seconds { continue; }
                clock.start = std::time::Instant::now();
                clock.prebuffer_elapsed = Some(clock.start.duration_since(clock.prebuffer_started));
                clock.prebuffer_ready = true;
            }
            let deadline = clock.start + Duration::from_secs_f64(seconds);
            late = late.max(std::time::Instant::now().saturating_duration_since(deadline));
            deadline_seconds = Some((seconds - clock.startup_seconds).max(0.0));
        }
    }
    if let Some(seconds) = deadline_seconds {
        let deadline = clock.start + Duration::from_secs_f64(seconds);
        if clock.packets.is_empty() {
            late = late.max(std::time::Instant::now().saturating_duration_since(deadline));
        }
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
    }
    late
}

fn packet_clock(fixture: &std::path::Path, total: usize) -> Vec<(usize, f64)> {
    let output = std::process::Command::new("ffprobe")
        .args(["-v", "error", "-select_streams", "v:0", "-show_entries",
            "packet=dts_time,pos,size", "-of", "json"])
        .arg(fixture.join("fixture.mp4")).output().unwrap();
    assert!(output.status.success());
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut packets = Vec::new();
    for packet in json["packets"].as_array().expect("video packets") {
        let number = |key: &str| packet[key].as_str().expect(key).parse::<usize>().unwrap();
        let end = number("pos").checked_add(number("size")).unwrap();
        let seconds = packet["dts_time"].as_str().unwrap().parse::<f64>().unwrap().max(0.0);
        assert!(end <= total && seconds.is_finite() && seconds <= 120.0);
        if let Some(&(previous_end, previous_seconds)) = packets.last() {
            assert!(end >= previous_end && seconds >= previous_seconds,
                "packet clock requires ordered video packets");
        }
        packets.push((end, seconds));
    }
    assert!(!packets.is_empty());
    packets
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires ALEKS_4K_FIXTURE directory and ffmpeg"]
async fn synthetic_4k_pause_seek_decode() {
    tokio::time::timeout(Duration::from_secs(600), async {
        let fixture = PathBuf::from(std::env::var("ALEKS_4K_FIXTURE").expect("fixture directory"));
        let probe = std::process::Command::new("ffprobe")
            .args(["-v", "error", "-select_streams", "v:0", "-show_entries", "stream=width,height",
                "-of", "csv=p=0"]).arg(fixture.join("fixture.mp4")).output().unwrap();
        assert!(probe.status.success());
        assert_eq!(String::from_utf8_lossy(&probe.stdout).trim(), "3840,2160");
        let data = std::fs::read(fixture.join("fixture.mp4")).unwrap();
        let torrent = std::fs::read(fixture.join("fixture.torrent")).unwrap();
        let root = TestDir::new();
        let seed_dir = root.0.join("seed");
        std::fs::create_dir(&seed_dir).unwrap();
        std::fs::write(seed_dir.join("fixture.mp4"), &data).unwrap();
        let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = reserved.local_addr().unwrap();
        drop(reserved);
        let mut opts = options(addr);
        let shaped = std::env::var_os("ALEKS_4K_SHAPE").is_some();
        let upload_bps = std::env::var("ALEKS_4K_UPLOAD_BPS").ok()
            .map(|v| v.parse::<u32>().expect("valid upload limit")).unwrap_or(if shaped { 8 * 1024 * 1024 } else { 2097152 });
        opts.ratelimits.upload_bps = Some(std::num::NonZeroU32::new(upload_bps).expect("positive upload limit"));
        let seed = Session::new_with_opts(seed_dir, opts).await.unwrap();
        seed.add_torrent(AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
            .await.unwrap().into_handle().unwrap().wait_until_completed().await.unwrap();
        let relay = if shaped { Some(ShapedRelay::start(addr).await) } else { None };
        let peer_addr = relay.as_ref().map_or(addr, |relay| relay.addr);
        let cap_mib = std::env::var("ALEKS_4K_RAM_MIB").ok()
            .map(|v| v.parse::<usize>().expect("valid RAM limit")).unwrap_or(1);
        assert!((1..=64).contains(&cap_mib));
        let cap = cap_mib * 1024 * 1024;
        let ram = aleks_torrserver_rs::ram_storage::Factory::rolling_elastic_suspending(
            cap, 1, cap / 4).unwrap();
        let client = Session::new_with_opts(root.0.join("client"), SessionOptions {
            default_storage_factory: Some(librqbit::storage::StorageFactoryExt::boxed(ram.clone())),
            ..options((Ipv4Addr::LOCALHOST, 0).into())
        }).await.unwrap();
        let handle = client.add_torrent(AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions { initial_peers: Some(vec![peer_addr]), ..Default::default() }))
            .await.unwrap().into_handle().unwrap();
        let started = std::time::Instant::now();
        let mut stream = handle.clone().stream(0).await.unwrap();
        let mut out = vec![0; 1024];
        stream.read_exact(&mut out).await.unwrap();
        let first = started.elapsed();
        let mut clock = if std::env::var_os("ALEKS_4K_PACED").is_some() {
            let duration = std::process::Command::new("ffprobe")
                .args(["-v", "error", "-show_entries", "format=duration", "-of", "default=nw=1:nk=1"])
                .arg(fixture.join("fixture.mp4")).output().unwrap();
            assert!(duration.status.success());
            let seconds: f64 = String::from_utf8_lossy(&duration.stdout).trim().parse().unwrap();
            assert!(seconds.is_finite() && seconds > 0.0 && seconds <= 120.0);
            let packets = if std::env::var_os("ALEKS_4K_PACKET_CLOCK").is_some() {
                packet_clock(&fixture, data.len())
            } else { Vec::new() };
            let startup_seconds = std::env::var("ALEKS_4K_STARTUP_SECONDS").ok()
                .map(|v| v.parse::<f64>().expect("valid startup buffer")).unwrap_or(1.0);
            assert!(startup_seconds.is_finite() && startup_seconds >= 0.0 && startup_seconds < seconds && startup_seconds <= 30.0);
            let now = std::time::Instant::now();
            Some(PaceClock { start: now, seconds, startup_seconds, prebuffer_ready: false,
                prebuffer_started: now, prebuffer_elapsed: None, packets, next_packet: 0 })
        } else { None };
        let mut max_late = Duration::ZERO;
        let mut late_chunks = 0usize;
        let mut max_read = Duration::ZERO;
        let mut slow_reads = 0usize;
        let mut chunk = vec![0; 16384];
        while out.len() < 1048576 {
            let read_start = std::time::Instant::now();
            let n = stream.read(&mut chunk).await.unwrap();
            let elapsed = read_start.elapsed();
            max_read = max_read.max(elapsed);
            if elapsed >= Duration::from_millis(100) { slow_reads += 1; }
            assert!(n > 0);
            out.extend_from_slice(&chunk[..n]);
            assert!(ram.used_bytes() <= cap);
            let late = pace_read(&mut clock, out.len(), data.len()).await;
            max_late = max_late.max(late);
            if late >= Duration::from_millis(100) { late_chunks += 1; }
        }
        let position = out.len();
        client.pause(&handle).await.unwrap();
        drop(stream);
        client.unpause(&handle).await.unwrap();
        let mut stream = handle.clone().stream(0).await.unwrap();
        stream.seek(std::io::SeekFrom::Start(position as u64)).await.unwrap();
        loop {
            let read_start = std::time::Instant::now();
            let n = stream.read(&mut chunk).await.unwrap();
            let elapsed = read_start.elapsed();
            max_read = max_read.max(elapsed);
            if elapsed >= Duration::from_millis(100) { slow_reads += 1; }
            if n == 0 { break; }
            out.extend_from_slice(&chunk[..n]);
            assert!(ram.used_bytes() <= cap);
            let late = pace_read(&mut clock, out.len(), data.len()).await;
            max_late = max_late.max(late);
            if late >= Duration::from_millis(100) { late_chunks += 1; }
        }
        assert_eq!(out, data);
        for offset in [0, data.len()/2, data.len()-4096, 65530] {
            stream.seek(std::io::SeekFrom::Start(offset as u64)).await.unwrap();
            let mut probe = vec![0; 4096];
            stream.read_exact(&mut probe).await.unwrap();
            assert_eq!(probe, data[offset..offset+4096]);
        }
        drop(stream);
        if let Some(clock) = &clock {
            if !clock.packets.is_empty() {
                assert!(clock.prebuffer_ready, "fixture did not reach startup timestamp");
                eprintln!("packet prebuffer_ms={} max_late_ms={} late_batches={}",
                    clock.prebuffer_elapsed.unwrap().as_millis(), max_late.as_millis(), late_chunks);
            }
        }
        if let Ok(limit) = std::env::var("ALEKS_4K_MAX_LATE_MS") {
            assert!(clock.is_some(), "lateness limit requires paced mode");
            let limit: u64 = limit.parse().expect("valid lateness limit");
            assert!(max_late <= Duration::from_millis(limit),
                "paced deadline exceeded: {:?} > {} ms", max_late, limit);
        }
        let playback_ms = started.elapsed().as_millis();
        let output = root.0.join("decoded.mp4");
        std::fs::write(&output, out).unwrap();
        let status = std::process::Command::new("ffmpeg")
            .args(["-v", "error", "-threads", "2", "-i"])
            .arg(output).args(["-f", "null", "-"]).status().unwrap();
        assert!(status.success(), "video decode failed");
        eprintln!("4K synthetic bytes={} first_ms={} transfer_seek_ms={} paced={} max_read_ms={} reads_ge_100ms={} max_late_ms={} late_chunks_ge_100ms={} upload_bps={} decode=PASS",
            data.len(), first.as_millis(), playback_ms, clock.is_some(), max_read.as_millis(), slow_reads, max_late.as_millis(), late_chunks, upload_bps);
        if let Some(relay) = &relay {
            use std::sync::atomic::Ordering;
            let phases = relay.phases.load(Ordering::Relaxed);
            let bytes = relay.forwarded.load(Ordering::Relaxed);
            eprintln!("shaped relay phases={} forwarded_bytes={}", phases, bytes);
            if clock.is_some() && clock.as_ref().unwrap().seconds >= 20.0 {
                assert_eq!(phases & 15, 15, "all rate phases must be exercised");
            }
        }
        drop(relay);
        drop(client); drop(seed);
    }).await.expect("4K loopback timed out");
}
