//! Temporary TV-only test seed. Requires ALEKS_SEED_FIXTURE_DIR at build time.
use std::{net::{Ipv4Addr, SocketAddr}, path::PathBuf};
use librqbit::{AddTorrent, AddTorrentOptions, ListenerOptions, Session, SessionOptions};
const VIDEO: &[u8] = include_bytes!(concat!(env!("ALEKS_SEED_FIXTURE_DIR"), "/fixture.mp4"));
const TORRENT: &[u8] = include_bytes!(concat!(env!("ALEKS_SEED_FIXTURE_DIR"), "/fixture.torrent"));

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> anyhow::Result<()> {
    let root = PathBuf::from(std::env::args().nth(1).ok_or_else(|| anyhow::anyhow!("test directory required"))?);
    let seed_dir = root.join("seed");
    std::fs::create_dir_all(&seed_dir)?;
    std::fs::write(seed_dir.join("fixture.mp4"), VIDEO)?;
    let announce = "http://127.0.0.1:38472/announce";
    let mut torrent = format!("d8:announce{}:{}", announce.len(), announce).into_bytes();
    anyhow::ensure!(TORRENT.starts_with(b"d4:info"), "unexpected torrent layout");
    torrent.extend_from_slice(&TORRENT[1..]);
    std::fs::write(root.join("announce.torrent"), torrent)?;
    let seed_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 38473));
    let seed = Session::new_with_opts(seed_dir, SessionOptions {
        dht: None, disable_trackers: true, disable_local_service_discovery: true,
        listen: Some(ListenerOptions { listen_addr: seed_addr, ..Default::default() }),
        ..Default::default()
    }).await?;
    seed.add_torrent(AddTorrent::from_bytes(TORRENT.to_vec()),
        Some(AddTorrentOptions { overwrite: true, ..Default::default() }))
        .await?.into_handle().ok_or_else(|| anyhow::anyhow!("missing seed handle"))?
        .wait_until_completed().await?;
    let tracker = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 38472)).await?;
    let app = axum::Router::new().route("/announce", axum::routing::get(|| async {
        let port = 38473u16.to_be_bytes();
        let mut reply = b"d8:intervali60e5:peers6:".to_vec();
        reply.extend_from_slice(&[127, 0, 0, 1, port[0], port[1]]);
        reply.push(b'e');
        reply
    }));
    println!("seed ready");
    axum::serve(tracker, app).await?;
    drop(seed);
    Ok(())
}
