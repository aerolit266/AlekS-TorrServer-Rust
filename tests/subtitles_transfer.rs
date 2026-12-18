//! Synthetic local subtitle conversion over HTTP.
use std::{net::Ipv4Addr, time::{SystemTime, UNIX_EPOCH}};
use librqbit::{api::Api, AddTorrent, AddTorrentOptions, Session, SessionOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DATA: &[u8] = &[49,10,48,48,58,48,48,58,48,49,44,48,48,48,32,45,45,62,32,48,48,58,48,48,58,48,50,44,53,48,48,10,72,101,108,108,111,44,32,119,111,114,108,100,10];
const TORRENT: &[u8] = &[100,52,58,105,110,102,111,100,54,58,108,101,110,103,116,104,105,52,53,101,52,58,110,97,109,101,56,58,116,101,115,116,46,115,114,116,49,50,58,112,105,101,99,101,32,108,101,110,103,116,104,105,49,54,51,56,52,101,54,58,112,105,101,99,101,115,50,48,58,170,168,179,224,52,50,8,118,184,56,56,150,131,212,224,114,64,137,4,230,101,101];

async fn request(addr: std::net::SocketAddr, path: &str) -> String {
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    socket.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opens a loopback HTTP listener"]
async fn converts_local_subtitle() {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("aleks-subtitle-test-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("test.srt"), DATA).unwrap();
    let session = Session::new_with_opts(dir.clone(), SessionOptions {
        dht: None, disable_trackers: true, disable_local_service_discovery: true,
        ..Default::default()
    }).await.unwrap();
    let handle = session.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
        Some(AddTorrentOptions { overwrite: true, ..Default::default() })).await.unwrap().into_handle().unwrap();
    handle.wait_until_completed().await.unwrap();
    let hash = handle.info_hash().as_string();
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, aleks_torrserver_rs::api::router(Api::new(session, None))).await.unwrap();
    });
    let list = request(addr, &format!("/v1/torrents/{hash}/subtitles")).await;
    assert!(list.starts_with("HTTP/1.1 200") && list.contains("srt"));
    let vtt = request(addr, &format!("/v1/torrents/{hash}/subtitles/0/vtt")).await;
    assert!(vtt.starts_with("HTTP/1.1 200") && vtt.contains("text/vtt"));
    assert!(vtt.contains("WEBVTT") && vtt.contains("00:00:01.000 --> 00:00:02.500"));
    server.abort();
    let _ = server.await;
    let _ = std::fs::remove_dir_all(dir);
}
