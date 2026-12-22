use std::{env, num::NonZeroU32, path::PathBuf};

use anyhow::Context;
use librqbit::{DhtSessionConfig, Session, SessionOptions, SessionPersistenceConfig, api::Api, dht::DhtPersistenceConfig};

pub struct NetworkOptions {
    pub dht_enabled: bool,
    pub fastresume: bool,
    pub dht_port: Option<u16>,
    pub bind_device: Option<String>,
    pub download_bps: Option<NonZeroU32>,
    pub upload_bps: Option<NonZeroU32>,
}

impl NetworkOptions {
    pub fn from_env() -> anyhow::Result<Self> {
        let dht_enabled = match env::var("TORRSERVER_RS_DHT").as_deref() {
            Ok("on") | Err(env::VarError::NotPresent) => true,
            Ok("off") => false,
            _ => anyhow::bail!("TORRSERVER_RS_DHT must be on or off"),
        };
        let fastresume = match env::var("TORRSERVER_RS_FASTRESUME").as_deref() {
            Ok("on") | Err(env::VarError::NotPresent) => true,
            Ok("off") => false,
            _ => anyhow::bail!("TORRSERVER_RS_FASTRESUME must be on or off"),
        };
        let dht_port = env::var("TORRSERVER_RS_DHT_PORT").ok()
            .map(|v| v.parse::<u16>().context("invalid TORRSERVER_RS_DHT_PORT"))
            .transpose()?;
        let bind_device = env::var("TORRSERVER_RS_BIND_DEVICE").ok().filter(|v| !v.is_empty());
        let download_bps = rate_limit_from_env("TORRSERVER_RS_DOWNLOAD_BPS")?;
        let upload_bps = rate_limit_from_env("TORRSERVER_RS_UPLOAD_BPS")?;
        Ok(Self { dht_enabled, fastresume, dht_port, bind_device, download_bps, upload_bps })
    }
}

fn rate_limit_from_env(name: &str) -> anyhow::Result<Option<NonZeroU32>> {
    match env::var(name) {
        Ok(value) => value.parse::<NonZeroU32>()
            .map(Some)
            .with_context(|| format!("{name} must be a positive 32-bit byte rate")),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(error).with_context(|| format!("reading {name}")),
    }
}

/// Start the embedded BitTorrent session and place torrent data and session state
/// under the caller-selected data directory.
pub async fn open_api(data_dir: PathBuf, network: NetworkOptions) -> anyhow::Result<Api> {
    let download_dir = data_dir.join("downloads");
    let session_dir = data_dir.join("session");
    tokio::fs::create_dir_all(&download_dir)
        .await
        .context("creating torrent download directory")?;
    tokio::fs::create_dir_all(&session_dir)
        .await
        .context("creating torrent session directory")?;

    let dht = if network.dht_enabled {
        let dht_dir = data_dir.join("dht");
        tokio::fs::create_dir_all(&dht_dir).await.context("creating DHT directory")?;
        Some(DhtSessionConfig {
            port: network.dht_port,
            persistence: Some(DhtPersistenceConfig {
                config_filename: Some(dht_dir.join("dht.json")),
                ..Default::default()
            }),
            ..Default::default()
        })
    } else { None };

    let smartbuffer = match env::var("TORRSERVER_RS_SMARTBUFFER_MIB") {
        Ok(v) => { let mib:usize=v.parse().context("invalid smartbuffer size")?;
            anyhow::ensure!(mib<=1024,"smartbuffer maximum is 1024 MiB");
            if mib==0 {None} else {Some(librqbit::storage::StorageFactoryExt::boxed(crate::smartbuffer::Factory::new(mib*1024*1024)))} },
        Err(env::VarError::NotPresent)=>None,
        Err(e)=>return Err(e.into()),
    };
    let ram_config = crate::ram_config::RamConfig::from_env()?;
    anyhow::ensure!(ram_config.is_none() || smartbuffer.is_none(),
        "RAM mode and SMARTBUFFER cannot be enabled together");
    let ram_enabled = ram_config.is_some();
    let storage_factory = match ram_config {
        Some(config) => {
            tracing::info!(cap_mib = config.cap_mib, slots = config.slots,
                minimum_mib = config.minimum_mib, "experimental rolling RAM enabled");
            Some(librqbit::storage::StorageFactoryExt::boxed(config.factory()?))
        }
        None => smartbuffer,
    };
    let session = Session::new_with_opts(
        download_dir,
        SessionOptions {
            default_storage_factory: storage_factory,
            dht,
            bind_device_name: network.bind_device,
            disable_local_service_discovery: true,
            fastresume: network.fastresume && !ram_enabled,
            ratelimits: librqbit::limits::LimitsConfig {
                download_bps: network.download_bps,
                upload_bps: network.upload_bps,
            },
            // The upstream JSON persistence implementation only accepts filesystem storage.
            // RAM payloads cannot be restored from its bitfield after a process restart.
            persistence: if ram_enabled { None } else { Some(SessionPersistenceConfig::Json {
                folder: Some(session_dir),
            }) },
            ..Default::default()
        },
    )
    .await
    .context("starting librqbit session")?;

    Ok(Api::new(session, None))
}
