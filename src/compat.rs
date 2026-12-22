//! Partial TorrServer /torrents compatibility. Destructive actions are disabled.
use std::{collections::BTreeMap, path::PathBuf, sync::{Arc, Mutex as JobMutex}, time::{SystemTime, UNIX_EPOCH}};

use axum::{Json, Router, body::Bytes, extract::{Path, State}, http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response}, routing::post};
use librqbit::{AddTorrent, AddTorrentOptions, api::{Api, TorrentIdOrHash}};
use serde::{Deserialize, Serialize};
use tokio::{io::AsyncWriteExt, sync::Mutex};

use crate::api::supported_source;

#[derive(Clone, Default, Serialize, Deserialize)]
struct Metadata {
    title: String,
    category: String,
    poster: String,
    data: String,
    timestamp: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Pending {
    link: String,
    failed: bool,
    #[serde(default)]
    paused: bool,
}

type PendingMap = BTreeMap<String, Pending>;
const MAX_METADATA_ENTRIES: usize = 2048;
const MAX_METADATA_FILE_BYTES: u64 = 72 * 1024 * 1024;

async fn read_snapshot(path: &std::path::Path) -> anyhow::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let file = tokio::fs::File::open(path).await?;
    let mut bytes = Vec::new();
    file.take(MAX_METADATA_FILE_BYTES + 1).read_to_end(&mut bytes).await?;
    anyhow::ensure!(bytes.len() as u64 <= MAX_METADATA_FILE_BYTES, "metadata file too large");
    Ok(bytes)
}

/// Write a private file and atomically replace the previous snapshot.
async fn write_snapshot<T: Serialize>(path: &std::path::Path, value: &T) -> anyhow::Result<()> {
    let bytes = serde_json::to_vec(value)?;
    anyhow::ensure!(bytes.len() as u64 <= MAX_METADATA_FILE_BYTES, "snapshot exceeds size limit");
    let parent = path.parent().ok_or_else(|| anyhow::anyhow!("missing snapshot directory"))?;
    tokio::fs::create_dir_all(parent).await?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let tmp = parent.join(format!(".snapshot-{}-{stamp}.tmp", std::process::id()));
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(&tmp).await?;
    file.write_all(&bytes).await?;
    file.sync_all().await?;
    drop(file);
    tokio::fs::rename(&tmp, path).await?;
    #[cfg(unix)]
    tokio::fs::File::open(parent).await?.sync_all().await?;
    Ok(())
}

#[derive(Clone)]
pub struct Store {
    entries: Arc<Mutex<BTreeMap<String, Metadata>>>,
    path: Option<PathBuf>,
    pending: Arc<Mutex<PendingMap>>,
    pending_path: Option<PathBuf>,
}

impl Store {
    pub fn memory() -> Self {
        Self { entries: Arc::default(), path: None, pending: Arc::default(), pending_path: None }
    }

    pub async fn open(path: PathBuf) -> anyhow::Result<Self> {
        let entries = match read_snapshot(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => BTreeMap::new(),
            Err(error) => return Err(error.into()),
        };
        anyhow::ensure!(entries.len() <= MAX_METADATA_ENTRIES, "metadata exceeds entry limit");
        let pending_path = path.with_file_name("pending-additions.json");
        let pending: PendingMap = match read_snapshot(&pending_path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => BTreeMap::new(),
            Err(error) => return Err(error.into()),
        };
        anyhow::ensure!(pending.len() <= 64, "pending journal exceeds 64 entries");
        for (hash, item) in &pending {
            anyhow::ensure!(item.link.len() <= 16_384 && supported_source(&item.link)
                && source_hash(&item.link).as_ref() == Some(hash), "invalid pending journal entry");
        }
        Ok(Self {
            entries: Arc::new(Mutex::new(entries)), path: Some(path),
            pending: Arc::new(Mutex::new(pending)), pending_path: Some(pending_path),
        })
    }

    async fn update(&self, hash: String, request: &Request, replace: bool) -> anyhow::Result<()> {
        let mut entries = self.entries.lock().await;
        anyhow::ensure!(entries.contains_key(&hash) || entries.len() < MAX_METADATA_ENTRIES, "metadata entry limit reached");
        let mut next = entries.clone();
        let meta = next.entry(hash).or_insert_with(|| Metadata {
            timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
            ..Default::default()
        });
        if replace || !request.title.is_empty() { meta.title = request.title.clone(); }
        if replace || !request.category.is_empty() { meta.category = request.category.clone(); }
        if replace || !request.poster.is_empty() { meta.poster = request.poster.clone(); }
        if !request.data.is_empty() {
            meta.data = request.data.clone();
        }
        if let Some(path) = &self.path {
            write_snapshot(path, &next).await?;
        }
        *entries = next;
        Ok(())
    }
}

#[derive(Clone)]
struct CompatState {
    api: Api,
    store: Store,
    jobs: Arc<JobMutex<BTreeMap<String, tokio::task::JoinHandle<()>>>>,
}

impl CompatState {
    async fn save_pending(&self, pending: &PendingMap) -> anyhow::Result<()> {
        if let Some(path) = &self.store.pending_path {
            write_snapshot(path, pending).await?;
        }
        Ok(())
    }

    fn resolve(&self, hash: String, link: String) {
        let worker = self.clone();
        let job_hash = hash.clone();
        // Register the handle before the task can finish and remove itself.
        let (start, ready) = tokio::sync::oneshot::channel::<()>();
        let job = tokio::spawn(async move {
            if ready.await.is_err() { return; }
            // A previous attempt may have completed before its journal entry was removed.
            let exists = hash_id(&hash).ok()
                .is_some_and(|id| worker.api.api_torrent_details(id).is_ok());
            let success = if exists {
                true
            } else if !crate::storage::write_allowed() {
                false
            } else {
                match tokio::time::timeout(std::time::Duration::from_secs(120), async {
                    let _permit = crate::admission::resolvers().acquire().await?;
                    Ok::<_, anyhow::Error>(worker.api.api_add_torrent(
                        AddTorrent::from_url(link.as_str()), Some(AddTorrentOptions::default())
                    ).await?)
                }).await {
                    Ok(Ok(_)) => true,
                    Ok(Err(error)) => {
                        let detail = format!("{error:#}").replace(&link, "[redacted]");
                        tracing::warn!(hash = %hash, error = %detail, "torrent metadata resolution failed");
                        false
                    }
                    Err(_) => {
                        tracing::warn!(hash = %hash, "torrent metadata resolution timed out");
                        false
                    }
                }
            };
            let mut pending = worker.store.pending.lock().await;
            let mut next = pending.clone();
            if next.get(&hash).is_some_and(|item| item.paused) {
                worker.jobs.lock().unwrap().remove(&hash);
                return;
            }
            if success {
                next.remove(&hash);
            } else if let Some(item) = next.get_mut(&hash) {
                item.failed = true;
            }
            if worker.save_pending(&next).await.is_ok() {
                *pending = next;
            } else {
                // Keep the journal for recovery and allow an explicit retry in memory.
                if let Some(item) = pending.get_mut(&hash) { item.failed = true; }
                tracing::error!("could not update pending additions journal");
            }
            worker.jobs.lock().unwrap().remove(&hash);
        });
        self.jobs.lock().unwrap().insert(job_hash, job);
        let _ = start.send(());
    }
}

fn nullable_string<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Deserialize)]
struct Request {
    action: String,
    #[serde(default, deserialize_with = "nullable_string")] link: String,
    #[serde(default, deserialize_with = "nullable_string")] hash: String,
    #[serde(default, deserialize_with = "nullable_string")] title: String,
    #[serde(default, deserialize_with = "nullable_string")] category: String,
    #[serde(default, deserialize_with = "nullable_string")] poster: String,
    #[serde(default, deserialize_with = "nullable_string")] data: String,
}

#[derive(Serialize)]
struct FileStat {
    id: usize,
    path: String,
    length: u64,
}

#[derive(Default, Serialize)]
struct PeerMetrics {
    total_peers: u32,
    pending_peers: u32,
    active_peers: u32,
    connected_seeders: u32,
    half_open_peers: u32,
    bytes_written_data: u64,
    chunks_written: u64,
}

#[derive(Serialize)]
struct Status {
    #[serde(flatten)]
    peers: PeerMetrics,
    title: String,
    category: String,
    poster: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    data: String,
    timestamp: u64,
    name: String,
    hash: String,
    stat: u8,
    stat_string: &'static str,
    loaded_size: u64,
    torrent_size: u64,
    download_speed: u64,
    upload_speed: u64,
    file_stats: Vec<FileStat>,
}

pub fn router(api: Api, store: Store) -> Router {
    let state = CompatState { api, store, jobs: Arc::default() };
    // Build the router during startup, before accepting requests.
    let pending: Vec<_> = state.store.pending.try_lock().expect("store is not in use at startup")
        .iter().filter(|(_, item)| !item.failed && !item.paused)
        .map(|(hash, item)| (hash.clone(), item.link.clone())).collect();
    for (hash, link) in pending { state.resolve(hash, link); }
    // A crash can occur after the engine added a torrent but before the journal
    // was cleared. Reapply a persisted pause before allowing it to run.
    let recovery = state.clone();
    tokio::spawn(async move {
        let pending = recovery.store.pending.lock().await;
        for (hash, _) in pending.iter().filter(|(_, item)| item.paused) {
            if hash_id(hash).ok().is_some_and(|id| recovery.api.api_torrent_details(id).is_ok()) {
                let response = crate::api::set_torrent_running(&recovery.api, hash, false).await;
                if !response.status().is_success() {
                    tracing::error!("could not restore paused torrent");
                }
            }
        }
    });
    Router::new()
        .route("/torrents", post(handle))
        .route("/cache", post(cache_state))
        .route("/v1/torrents/{torrent_id}/pause", post(pause))
        .route("/v1/torrents/{torrent_id}/resume", post(resume))
        .with_state(state)
}

#[derive(Deserialize)]
struct CacheRequest {
    action: String,
    #[serde(default)]
    hash: String,
}

// The engine stores verified pieces on disk. Capacity and Filled describe
// logical disk-backed data, not a separate RAM cache.
async fn cache_state(State(state): State<CompatState>, payload: Bytes) -> Response {
    if payload.len() > 4096 {
        return failure(StatusCode::PAYLOAD_TOO_LARGE, "cache request too large");
    }
    let req: CacheRequest = match serde_json::from_slice(&payload) {
        Ok(v) => v,
        Err(_) => return failure(StatusCode::BAD_REQUEST, "invalid cache request"),
    };
    if req.action != "get" {
        return failure(StatusCode::BAD_REQUEST, "unknown cache action");
    }
    let hash = req.hash.to_ascii_lowercase();
    let id = match hash_id(&hash) { Ok(id) => id, Err(response) => return response };
    let torrent = match status(&state, &hash).await {
        Ok(s) => s,
        Err(response) => return response,
    };
    let total = torrent.torrent_size;
    let filled = torrent.loaded_size;
    let handle = match state.api.mgr_handle(id) {
        Ok(h) => h,
        Err(_) => return Json(serde_json::json!({})).into_response(),
    };
    let Some(metadata) = handle.metadata.load_full() else {
        return Json(serde_json::json!({})).into_response();
    };
    let piece_length = u64::from(metadata.info.lengths().default_piece_length());
    let (have, count) = match state.api.api_dump_haves(id) {
        Ok(v) => v,
        Err(_) => return Json(serde_json::json!({})).into_response(),
    };
    let mut pieces = serde_json::Map::new();
    let mut truncated = false;
    for (n, index) in have.iter_ones().enumerate() {
        if n >= 4096 { truncated = true; break; }
        let offset = (index as u64).saturating_mul(piece_length);
        let length = total.saturating_sub(offset).min(piece_length);
        pieces.insert(index.to_string(), serde_json::json!({
            "Id": index, "Length": length, "Size": length,
            "Completed": true, "Priority": 0
        }));
    }
    Json(serde_json::json!({
        "Hash": hash, "Capacity": total, "Filled": filled,
        "PiecesLength": piece_length, "PiecesCount": count,
        "Torrent": torrent, "Pieces": pieces, "Readers": [],
        "PiecesTruncated": truncated
    })).into_response()
}

// Lampa treats any truthy file_stats, including an empty array, as
// completed metadata. Omit it while the torrent is still being resolved.
fn polling_value(status: Status) -> serde_json::Result<serde_json::Value> {
    let pending = status.stat == 1 && status.file_stats.is_empty();
    let mut value = serde_json::to_value(status)?;
    if pending {
        if let Some(object) = value.as_object_mut() { object.remove("file_stats"); }
    }
    Ok(value)
}

fn failure(status: StatusCode, message: impl ToString) -> Response {
    (status, Json(serde_json::json!({"error": message.to_string()}))).into_response()
}

fn hash_id(hash: &str) -> Result<TorrentIdOrHash, Response> {
    if hash.len() != 40 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(failure(StatusCode::BAD_REQUEST, "expected a 40-character infohash"));
    }
    TorrentIdOrHash::parse(hash).map_err(|e| failure(StatusCode::BAD_REQUEST, e))
}

async fn status(state: &CompatState, hash: &str) -> Result<Status, Response> {
    let id = hash_id(hash)?;
    let paused = state.store.pending.lock().await.get(hash).is_some_and(|item| item.paused);
    if paused {
        let meta = state.store.entries.lock().await.get(hash).cloned().unwrap_or_default();
        return Ok(Status {
            peers: PeerMetrics::default(),
            title: meta.title, category: meta.category, poster: meta.poster, data: meta.data,
            timestamp: meta.timestamp, name: String::new(), hash: hash.to_owned(),
            stat: 4, stat_string: "Torrent closed", loaded_size: 0, torrent_size: 0,
            download_speed: 0, upload_speed: 0,
            file_stats: Vec::new(),
        });
    }
    let details = match state.api.api_torrent_details(id) {
        Ok(details) => details,
        Err(_) => {
            let failed = state.store.pending.lock().await.get(hash).map(|item| item.failed);
            let Some(failed) = failed else {
                return Err(failure(StatusCode::NOT_FOUND, "torrent not found"));
            };
            let meta = state.store.entries.lock().await.get(hash).cloned().unwrap_or_default();
            return Ok(Status {
                peers: PeerMetrics::default(),
                title: meta.title, category: meta.category, poster: meta.poster, data: meta.data,
                timestamp: meta.timestamp, name: String::new(), hash: hash.to_owned(),
                stat: if failed { 4 } else { 1 },
                stat_string: if failed { "Torrent closed" } else { "Torrent getting info" },
                loaded_size: 0, torrent_size: 0, file_stats: Vec::new(),
                download_speed: 0, upload_speed: 0,
            });
        }
    };
    let stats = state.api.mgr_handle(id).map_err(|_| failure(StatusCode::NOT_FOUND, "torrent not found"))?.stats();
    let meta = state.store.entries.lock().await.get(&details.info_hash).cloned().unwrap_or_default();
    let name = details.name.unwrap_or_default();
    let ready = details.files.as_ref().is_some_and(|files| !files.is_empty());
    let files: Vec<_> = details.files.unwrap_or_default().into_iter().enumerate()
        .map(|(id, f)| FileStat { id, path: f.name, length: f.length }).collect();
    let (stat, stat_string) = match stats.state.to_string().as_str() {
        "paused" | "error" => (4, "Torrent closed"),
        "live" if ready => (3, "Torrent working"),
        _ => (1, "Torrent getting info"),
    };
    let peers = stats.live.as_ref().map_or_else(PeerMetrics::default, |live| {
        let p = &live.snapshot.peer_stats;
        PeerMetrics {
            total_peers: p.live.saturating_add(p.queued).saturating_add(p.connecting),
            pending_peers: p.queued,
            active_peers: p.live,
            connected_seeders: p.live_seeders,
            half_open_peers: p.connecting,
            bytes_written_data: live.snapshot.downloaded_and_checked_bytes,
            chunks_written: live.snapshot.downloaded_and_checked_pieces,
        }
    });
    Ok(Status {
        peers,
        title: if meta.title.is_empty() { name.clone() } else { meta.title },
        category: meta.category, poster: meta.poster, data: meta.data, timestamp: meta.timestamp,
        name, hash: details.info_hash,
        stat, stat_string,
        loaded_size: stats.progress_bytes, torrent_size: stats.total_bytes, file_stats: files,
        download_speed: stats.live.as_ref().map_or(0, |s| s.download_speed.as_bytes()),
        upload_speed: stats.live.as_ref().map_or(0, |s| s.upload_speed.as_bytes()),
    })
}

// /stream?link=...&stat returns the same flat status shape as TorrServer.
pub(crate) async fn stream_status(api: &Api, hash: &str) -> Response {
    let state = CompatState {
        api: api.clone(),
        store: Store::memory(),
        jobs: Arc::default(),
    };
    match status(&state, hash).await {
        Ok(value) => Json(value).into_response(),
        Err(response) => response,
    }
}

pub(crate) fn source_hash(source: &str) -> Option<String> {
    let candidate = if let Some(query) = source.strip_prefix("magnet:?") {
        query.split('&').filter_map(|part| part.strip_prefix("xt=urn:btih:")).next()?
    } else {
        source
    };
    (candidate.len() == 40 && candidate.bytes().all(|b| b.is_ascii_hexdigit()))
        .then(|| candidate.to_ascii_lowercase())
}

async fn pause(State(state): State<CompatState>, Path(hash): Path<String>) -> Response {
    control_pending(state, hash, false).await
}

async fn resume(State(state): State<CompatState>, Path(hash): Path<String>) -> Response {
    control_pending(state, hash, true).await
}

async fn control_pending(state: CompatState, value: String, running: bool) -> Response {
    if running && !crate::storage::write_allowed() {
        return failure(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable");
    }
    // Managed torrents may also be addressed by numeric ID.
    let hash = value.to_ascii_lowercase();
    let mut pending = state.store.pending.lock().await;
    let Some(item) = pending.get(&hash).cloned() else {
        drop(pending);
        return crate::api::set_torrent_running(&state.api, &value, running).await;
    };
    if item.paused == !running && !(running && item.failed) {
        if !running && hash_id(&hash).ok().is_some_and(|id| state.api.api_torrent_details(id).is_ok()) {
            return crate::api::set_torrent_running(&state.api, &hash, false).await;
        }
        return Json(serde_json::json!({"hash": hash, "state": if running { "initializing" } else { "paused" }})).into_response();
    }
    if running && hash_id(&hash).ok().is_some_and(|id| state.api.api_torrent_details(id).is_ok()) {
        let response = crate::api::set_torrent_running(&state.api, &hash, true).await;
        if !response.status().is_success() {
            return response;
        }
        let mut cleaned = pending.clone();
        cleaned.remove(&hash);
        if let Err(error) = state.save_pending(&cleaned).await {
            let _ = crate::api::set_torrent_running(&state.api, &hash, false).await;
            return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
        }
        *pending = cleaned;
        return response;
    }
    let mut next = pending.clone();
    let entry = next.get_mut(&hash).unwrap();
    entry.paused = !running;
    entry.failed = false;
    if let Err(error) = state.save_pending(&next).await {
        return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
    }
    *pending = next;

    if !running {
        let job = state.jobs.lock().unwrap().remove(&hash);
        if let Some(job) = job {
            job.abort();
            let _ = job.await;
        }
        // The add may have reached the engine just before cancellation.
        if hash_id(&hash).ok().is_some_and(|id| state.api.api_torrent_details(id).is_ok()) {
            return crate::api::set_torrent_running(&state.api, &hash, false).await;
        }
        return Json(serde_json::json!({"hash": hash, "state": "paused"})).into_response();
    }

    state.resolve(hash.clone(), item.link);
    Json(serde_json::json!({"hash": hash, "state": "initializing"})).into_response()
}

async fn handle(State(state): State<CompatState>, headers: HeaderMap, payload: Bytes) -> Response {
    if payload.len() > 32 * 1024 {
        return failure(StatusCode::PAYLOAD_TOO_LARGE, "request exceeds 32 KiB");
    }
    // Trusted browser origins are checked by the CORS middleware. Require JSON
    // for other browser requests, as in the previous release.
    if headers.contains_key(header::ORIGIN) {
        let json = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(';').next().is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json")));
        let trusted = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok())
            .is_some_and(crate::cors::allowed);
        if !json && !trusted {
            tracing::warn!("torrents request rejected: browser content type");
            return failure(StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected application/json");
        }
    }
    let request: Request = match serde_json::from_slice(&payload) {
        Ok(request) => request,
        Err(error) => {
            tracing::warn!(category = ?error.classify(), line = error.line(), column = error.column(),
                "torrents request rejected: invalid JSON or field type");
            return failure(StatusCode::BAD_REQUEST, "invalid torrent request JSON");
        }
    };
    match request.action.as_str() {
        "list" => {
            let mut list = Vec::new();
            for item in state.api.api_torrent_list().torrents {
                match status(&state, &item.info_hash).await {
                    Ok(s) => list.push(s),
                    Err(response) if response.status() == StatusCode::NOT_FOUND => continue,
                    Err(response) => return response,
                }
            }
            let pending: Vec<_> = state.store.pending.lock().await.keys().cloned().collect();
            for hash in pending {
                if !list.iter().any(|entry| entry.hash == hash) {
                    if let Ok(s) = status(&state, &hash).await { list.push(s); }
                }
            }
            list.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then_with(|| b.title.cmp(&a.title)));
            Json(list).into_response()
        }
        "get" => match status(&state, &request.hash.to_ascii_lowercase()).await {
            Ok(s) => match polling_value(s) {
                Ok(value) => Json(value).into_response(),
                Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error),
            },
            Err(response) => response,
        },
        "add" => {
            let link = request.link.replace("&amp;", "&");
            if !supported_source(&link) {
                tracing::warn!("torrents add rejected: unsupported source");
                return failure(StatusCode::BAD_REQUEST, "expected magnet URI or v1 infohash");
            }
            let Some(hash) = source_hash(&link) else {
                tracing::warn!("torrents add rejected: invalid v1 hash");
                return failure(StatusCode::BAD_REQUEST, "expected a hexadecimal v1 infohash");
            };
            if let Ok(id) = hash_id(&hash) {
                if state.api.api_torrent_details(id).is_ok() {
                    if let Err(error) = state.store.update(hash.clone(), &request, false).await {
                        return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
                    }
                    return match status(&state, &hash).await {
                        Ok(s) => Json(s).into_response(),
                        Err(response) => response,
                    };
                }
            }
            if !crate::storage::write_allowed() {
                return failure(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable");
            }
            // Magnet resolution may take minutes. Keep HTTP requests responsive while
            // the backend resolves metadata, and expose pending status to clients.
            if link.len() > 16_384 {
                return failure(StatusCode::BAD_REQUEST, "magnet link exceeds 16 KiB");
            }
            let mut pending = state.store.pending.lock().await;
            if pending.get(&hash).is_some_and(|item| !item.failed || item.paused) {
                if let Err(error) = state.store.update(hash.clone(), &request, false).await {
                    return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
                }
                drop(pending);
                return match status(&state, &hash).await {
                    Ok(s) => Json(s).into_response(),
                    Err(response) => response,
                };
            }
            let mut next = pending.clone();
            if next.len() >= 64 && !next.contains_key(&hash) {
                if let Some(old) = next.iter().find(|(_, item)| item.failed).map(|(key, _)| key.clone()) {
                    next.remove(&old);
                } else {
                    return failure(StatusCode::TOO_MANY_REQUESTS, "too many pending torrents");
                }
            }
            if let Err(error) = state.store.update(hash.clone(), &request, false).await {
                return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
            }
            next.insert(hash.clone(), Pending { link: link.clone(), failed: false, paused: false });
            if let Err(error) = state.save_pending(&next).await {
                return failure(StatusCode::INTERNAL_SERVER_ERROR, error);
            }
            *pending = next;
            state.resolve(hash.clone(), link);
            drop(pending);
            match status(&state, &hash).await {
                Ok(s) => Json(s).into_response(),
                Err(response) => response,
            }
        }
        "set" => {
            let hash = request.hash.to_ascii_lowercase();
            if let Err(response) = status(&state, &hash).await { return response; }
            match state.store.update(hash, &request, true).await {
                Ok(()) => StatusCode::OK.into_response(),
                Err(error) => failure(StatusCode::INTERNAL_SERVER_ERROR, error),
            }
        }
        "rem" | "drop" | "wipe" => failure(StatusCode::NOT_IMPLEMENTED, "removal actions are disabled in this prototype"),
        _ => {
            tracing::warn!("torrents request rejected: unknown action");
            failure(StatusCode::BAD_REQUEST, "unknown action")
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{source_hash, Pending};

    #[test]
    fn polling_does_not_report_pending_files_as_ready() {
        let make = |stat| super::Status {
            peers: Default::default(), title: String::new(), category: String::new(),
            poster: String::new(), data: String::new(), timestamp: 0,
            name: String::new(), hash: String::new(), stat, stat_string: "test",
            loaded_size: 0, torrent_size: 0, download_speed: 0, upload_speed: 0,
            file_stats: Vec::new(),
        };
        let pending = super::polling_value(make(1)).unwrap();
        assert!(pending.get("file_stats").is_none());
        let paused = super::polling_value(make(4)).unwrap();
        assert_eq!(paused["file_stats"], serde_json::json!([]));
    }

    #[test]
    fn old_pending_journal_defaults_to_running() {
        let item: Pending = serde_json::from_str(r#"{"link":"example","failed":false}"#).unwrap();
        assert!(!item.paused);
    }

    #[test]
    fn extracts_only_v1_hashes() {
        let hash = "0123456789abcdef0123456789abcdef01234567";
        assert_eq!(source_hash(hash).as_deref(), Some(hash));
        assert_eq!(source_hash(&format!("magnet:?dn=test&xt=urn:btih:{hash}")).as_deref(), Some(hash));
        assert!(source_hash("magnet:?xt=urn:btih:invalid").is_none());
        assert!(source_hash("/tmp/file").is_none());
    }
}
