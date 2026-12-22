use std::{env, error::Error, net::SocketAddr, path::PathBuf};

use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    aleks_torrserver_rs::planner_hook::install();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let bind: SocketAddr = env::var("TORRSERVER_RS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8090".to_owned())
        .parse()?;
    let data_dir = env::var_os("TORRSERVER_RS_DATA")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./data"));

    tokio::fs::create_dir_all(data_dir.join("downloads")).await?;
    let policy = aleks_torrserver_rs::storage::Policy::from_env(data_dir.join("downloads"))?;
    tracing::info!(space = ?policy.status()?, "storage policy");
    aleks_torrserver_rs::storage::install(policy)?;

    let network = aleks_torrserver_rs::engine::NetworkOptions::from_env()?;
    let store = aleks_torrserver_rs::compat::Store::open(data_dir.join("compat-metadata.json")).await?;
    let api = aleks_torrserver_rs::engine::open_api(data_dir, network).await?;
    aleks_torrserver_rs::storage::monitor(api.clone());
    aleks_torrserver_rs::resources::start();
    let listener = TcpListener::bind(bind).await?;
    tracing::info!(address = %listener.local_addr()?, "AlekS TorrServer Rust prototype listening");
    axum::serve(listener, aleks_torrserver_rs::api::router_with_store(api, store)).await?;
    Ok(())
}
