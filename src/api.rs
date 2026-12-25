use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Multipart, Path, Query, State, rejection::JsonRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    extract::Request,
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use librqbit::{
    AddTorrent, AddTorrentOptions,
    api::{Api, TorrentIdOrHash},
};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    time::{Duration, timeout},
};
use tokio_util::io::ReaderStream;

use crate::planner::{self, PlanRequest};

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    phase: &'static str,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AddTorrentRequest {
    source: String,
    #[serde(default)]
    paused: bool,
}

#[derive(Deserialize)]
struct TorrServerStreamQuery {
    link: String,
    index: Option<usize>,
    play: Option<String>,
    stat: Option<String>,
}

pub fn router(api: Api) -> Router {
    router_with_store(api, crate::compat::Store::memory())
}

pub fn router_with_store(api: Api, store: crate::compat::Store) -> Router {
    let compat = crate::compat::router(api.clone(), store);
    Router::new()
        .route("/", get(home))
        .route("/tv", get(tv_page))
        .route("/echo", get(echo))
        .route("/download/{size}", get(speed_test))
        .route("/speed-test", get(speed_test_page))
        .route("/settings", post(settings_compat))
        .route("/gst/settings", get(gstreamer_settings))
        .route("/health/live", get(health_live))
        .route("/health/storage", get(storage_health))
        .route("/health/resources", get(resource_health))
        .route("/health/playback", get(playback_health))
        .route("/v1/plan", post(plan))
        .route("/v1/torrents", get(list_torrents).post(add_torrent))
        .route("/v1/torrents/upload", post(upload_torrent).layer(DefaultBodyLimit::max(9 * 1024 * 1024)))
        .route("/v1/torrents/{torrent_id}", get(torrent_details))
        .route("/v1/torrents/{torrent_id}/subtitles", get(list_subtitles))
        .route("/v1/torrents/{torrent_id}/subtitles/{file_id}/vtt", get(subtitle_vtt))
        .route(
            "/v1/torrents/{torrent_id}/stream/{file_id}",
            get(stream_get).head(stream_head),
        )
        .route("/stream", get(torrserver_stream).head(torrserver_stream_head))
        .route("/stream/{*name}", get(torrserver_stream).head(torrserver_stream_head))
        .route("/play/{hash}/{id}", get(stream_get).head(stream_head))
        .with_state(api)
        .merge(compat)
        .layer(middleware::from_fn(crate::cors::middleware))
        .layer(middleware::from_fn(http_diagnostics))
}

// Opt-in diagnostics never record query strings, torrent hashes or file names.
async fn http_diagnostics(request: Request, next: Next) -> Response {
    if std::env::var_os("TORRSERVER_RS_HTTP_DIAGNOSTICS").is_none() {
        return next.run(request).await;
    }
    let path = request.uri().path();
    let first = path.trim_start_matches('/').split('/').next().unwrap_or("");
    let route = if first.is_empty() {
        "/".to_owned()
    } else if first.len() <= 24 && first.bytes().all(|b| b.is_ascii_alphabetic()) {
        format!("/{first}")
    } else {
        "/<redacted>".to_owned()
    };
    let size = path.strip_prefix("/download/").and_then(|s| s.parse::<u64>().ok());
    let method = request.method().clone();
    let origin = request.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok())
        .filter(|v| v.len() <= 200 && v.bytes().all(|b| b.is_ascii_alphanumeric() || b":/.-_".contains(&b)))
        .unwrap_or("-");
    let origin = origin.to_owned();
    let response = next.run(request).await;
    tracing::info!(%method, route, ?size, origin, status = response.status().as_u16(), "http diagnostic");
    response
}

async fn tv_page() -> Html<&'static str> {
    Html(include_str!("tv.html"))
}

async fn home() -> Html<&'static str> {
    Html("<!doctype html><html lang=\"ru\"><meta charset=\"utf-8\"><title>AlekS TorrServer Rust</title><h1>AlekS TorrServer Rust</h1><p>Тестовый сервер работает.</p><p><a href=\"/health/live\">Состояние сервера</a></p><p><a href=\"/tv\">Интерфейс для телевизора</a></p><p>В Lampa укажите адрес этого сервера в настройках TorrServer.</p></html>")
}

// Read-only compatibility until settings can be safely applied to a live session.
async fn settings_compat(payload: axum::body::Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&payload) {
        Ok(v) => v,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid settings JSON"),
    };
    match value.get("action").and_then(|v| v.as_str()) {
        Some("get") => {
            let dht_off = std::env::var("TORRSERVER_RS_DHT").as_deref() == Ok("off");
            let rate = |name| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) / 1024;
            Json(serde_json::json!({
                "CacheSize": 0, "ReaderReadAHead": 0, "PreloadCache": 0,
                "DisableDHT": dht_off, "DisableTCP": false, "DisableUTP": false,
                "DisableUpload": false, "EnableDLNA": false, "EnableBonjour": false,
                "DownloadRateLimit": rate("TORRSERVER_RS_DOWNLOAD_BPS"),
                "UploadRateLimit": rate("TORRSERVER_RS_UPLOAD_BPS"),
                "UseDisk": true, "ResponsiveMode": false
            })).into_response()
        }
        Some("set" | "def") => error_response(StatusCode::NOT_IMPLEMENTED, "settings are read-only"),
        _ => error_response(StatusCode::BAD_REQUEST, "unknown settings action"),
    }
}

async fn gstreamer_settings() -> Json<serde_json::Value> {
    Json(serde_json::json!({"built_in": false}))
}

async fn speed_test_page() -> Html<&'static str> {
    Html(include_str!("speed_test.html"))
}

async fn echo() -> String {
    format!("AlekS TorrServer Rust {}", env!("CARGO_PKG_VERSION"))
}

// Stream a bounded test response without allocating the requested file in RAM.
async fn speed_test(Path(size_mib): Path<u64>) -> Response {
    if !(1..=512).contains(&size_mib) {
        return error_response(StatusCode::BAD_REQUEST, "size must be between 1 and 512 MiB");
    }
    let bytes = size_mib * 1024 * 1024;
    tracing::info!(size_mib, bytes, "speed test requested");
    let reader = tokio::io::repeat(0).take(bytes);
    (
        [
            (header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream")),
            (header::CONTENT_LENGTH, HeaderValue::from_str(&bytes.to_string()).unwrap()),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*")),
            (axum::http::HeaderName::from_static("timing-allow-origin"), HeaderValue::from_static("*")),
        ],
        Body::from_stream(ReaderStream::with_capacity(reader, 64 * 1024)),
    ).into_response()
}

async fn health_live() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        phase: "torrent-mvp",
    })
}

async fn plan(
    payload: Result<Json<PlanRequest>, JsonRejection>,
) -> Result<Json<planner::PlanResponse>, (StatusCode, Json<ErrorResponse>)> {
    let Json(request) = payload.map_err(|error| bad_request(error.to_string()))?;

    planner::plan(&request)
        .map(Json)
        .map_err(|error| api_error(StatusCode::UNPROCESSABLE_ENTITY, error.to_string()))
}

async fn list_torrents(State(api): State<Api>) -> Json<librqbit::api::TorrentListResponse> {
    Json(api.api_torrent_list())
}

async fn playback_health() -> Json<crate::playback::Report> {
    Json(crate::playback::report())
}

async fn resource_health() -> Json<crate::resources::Report> {
    Json(crate::resources::report())
}

async fn storage_health() -> Response {
    match crate::storage::status() {
        Ok(status) => {
            let code = if status.writes_allowed { StatusCode::OK } else { StatusCode::INSUFFICIENT_STORAGE };
            (code, Json(status)).into_response()
        }
        Err(_) => error_response(StatusCode::SERVICE_UNAVAILABLE, "storage status unavailable"),
    }
}

async fn add_torrent(
    State(api): State<Api>,
    payload: Result<Json<AddTorrentRequest>, JsonRejection>,
) -> Result<Json<librqbit::api::ApiAddTorrentResponse>, (StatusCode, Json<ErrorResponse>)> {
    if !crate::storage::write_allowed() {
        return Err(api_error(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable".to_owned()));
    }
    let Json(request) = payload.map_err(|error| bad_request(error.to_string()))?;
    if !supported_source(&request.source) {
        return Err(bad_request(
            "source must be a magnet URI or a 40-character BitTorrent v1 infohash".to_owned(),
        ));
    }

    let _permit = crate::admission::resolvers().try_acquire()
        .map_err(|_| api_error(StatusCode::TOO_MANY_REQUESTS, "metadata resolution capacity reached".to_owned()))?;
    api.api_add_torrent(
        AddTorrent::from_url(request.source.as_str()),
        Some(AddTorrentOptions {
            paused: request.paused,
            ..Default::default()
        }),
    )
    .await
    .map(Json)
    .map_err(|error| api_error(StatusCode::BAD_REQUEST, error.to_string()))
}

/// Accept one multipart field named "file". Never use the supplied filename as a path.
async fn upload_torrent(
    State(api): State<Api>,
    mut multipart: Multipart,
) -> Result<Json<librqbit::api::ApiAddTorrentResponse>, (StatusCode, Json<ErrorResponse>)> {
    if !crate::storage::write_allowed() {
        return Err(api_error(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable".to_owned()));
    }
    const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
    let mut file = None;
    while let Some(mut field) = multipart.next_field().await
        .map_err(|error| bad_request(error.to_string()))?
    {
        if field.name() != Some("file") || file.is_some() {
            return Err(bad_request("expected exactly one file field".to_owned()));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = field.chunk().await
            .map_err(|error| bad_request(error.to_string()))?
        {
            if chunk.len() > MAX_FILE_BYTES.saturating_sub(bytes.len()) {
                return Err(api_error(StatusCode::PAYLOAD_TOO_LARGE, "torrent file exceeds 8 MiB".to_owned()));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Err(bad_request("empty torrent file".to_owned()));
        }
        file = Some(bytes);
    }
    let bytes = file.ok_or_else(|| bad_request("missing file field".to_owned()))?;
    let _permit = crate::admission::resolvers().try_acquire()
        .map_err(|_| api_error(StatusCode::TOO_MANY_REQUESTS, "metadata resolution capacity reached".to_owned()))?;
    api.api_add_torrent(AddTorrent::from_bytes(bytes), Some(AddTorrentOptions::default()))
        .await
        .map(Json)
        .map_err(|error| api_error(StatusCode::BAD_REQUEST, error.to_string()))
}

async fn torrent_details(
    State(api): State<Api>,
    Path(torrent_id): Path<String>,
) -> Result<Json<librqbit::api::TorrentDetailsResponse>, (StatusCode, Json<ErrorResponse>)> {
    let id = parse_torrent_id(&torrent_id)?;
    api.api_torrent_details(id)
        .map(Json)
        .map_err(|error| api_error(StatusCode::NOT_FOUND, error.to_string()))
}

async fn list_subtitles(State(api): State<Api>, Path(value): Path<String>) -> Response {
    let id = match parse_torrent_id(&value) {
        Ok(id) => id,
        Err(response) => return response.into_response(),
    };
    let details = match api.api_torrent_details(id) {
        Ok(details) => details,
        Err(_) => return error_response(StatusCode::NOT_FOUND, "torrent not found"),
    };
    let Some(files) = details.files else {
        return error_response(StatusCode::TOO_EARLY, "torrent metadata is not ready");
    };
    let tracks: Vec<_> = files.iter().enumerate().filter_map(|(index, file)| {
        let format = crate::subtitles::format(&file.name)?;
        if !file.included { return None; }
        Some(serde_json::json!({
            "index": index, "name": file.name, "length": file.length, "format": format,
            "vtt_available": matches!(format, "srt" | "vtt") && crate::subtitles::within_limit(file.length)
        }))
    }).collect();
    Json(tracks).into_response()
}

async fn subtitle_vtt(State(api): State<Api>, Path((value, index)): Path<(String, usize)>) -> Response {
    let id = match parse_torrent_id(&value) {
        Ok(id) => id,
        Err(response) => return response.into_response(),
    };
    let details = match api.api_torrent_details(id) {
        Ok(details) => details,
        Err(_) => return error_response(StatusCode::NOT_FOUND, "torrent not found"),
    };
    let Some(file) = details.files.as_ref().and_then(|files| files.get(index)) else {
        return error_response(StatusCode::NOT_FOUND, "subtitle file not found");
    };
    let Some(kind @ ("srt" | "vtt")) = crate::subtitles::format(&file.name) else {
        return error_response(StatusCode::UNSUPPORTED_MEDIA_TYPE, "only UTF-8 SRT and WebVTT are supported");
    };
    if !file.included || !crate::subtitles::within_limit(file.length) {
        return error_response(StatusCode::PAYLOAD_TOO_LARGE, "subtitle unavailable or exceeds 2 MiB");
    }
    let _permit = match crate::admission::streams().try_acquire() {
        Ok(permit) => permit,
        Err(_) => return error_response(StatusCode::TOO_MANY_REQUESTS, "stream capacity reached"),
    };
    let stream = match api.api_stream(id, index).await {
        Ok(stream) => stream,
        Err(_) => return error_response(StatusCode::CONFLICT, "subtitle stream unavailable"),
    };
    let mut bytes = Vec::new();
    let result = timeout(Duration::from_secs(30), stream.take(2 * 1024 * 1024 + 1).read_to_end(&mut bytes)).await;
    match result {
        Err(_) => return error_response(StatusCode::GATEWAY_TIMEOUT, "subtitle read timed out"),
        Ok(Err(_)) => return error_response(StatusCode::BAD_GATEWAY, "subtitle read failed"),
        Ok(Ok(_)) => (),
    }
    match crate::subtitles::to_vtt(kind, &bytes) {
        Ok(text) => ([(header::CONTENT_TYPE, "text/vtt; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store")], text).into_response(),
        Err(error) => error_response(StatusCode::UNPROCESSABLE_ENTITY, error),
    }
}

pub(crate) async fn set_torrent_running(api: &Api, value: &str, running: bool) -> Response {
    if running && !crate::storage::write_allowed() {
        return error_response(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable");
    }
    let id = match parse_torrent_id(value) {
        Ok(id) => id,
        Err(response) => return response.into_response(),
    };
    let details = match api.api_torrent_details(id) {
        Ok(details) => details,
        Err(_) => return error_response(StatusCode::NOT_FOUND, "torrent not found"),
    };
    let handle = match api.mgr_handle(id) {
        Ok(handle) => handle,
        Err(_) => return error_response(StatusCode::NOT_FOUND, "torrent not found"),
    };
    let current = handle.stats().state.to_string();
    let already_set = if running { current == "live" } else { current == "paused" };
    if !already_set {
        let result = if running {
            api.api_torrent_action_start(id).await
        } else {
            api.api_torrent_action_pause(id).await
        };
        if let Err(error) = result {
            // Another request may have completed the same transition.
            let now = handle.stats().state.to_string();
            let reached = if running { now == "live" } else { now == "paused" };
            if !reached {
                return error_response(StatusCode::CONFLICT, &error.to_string());
            }
        }
    }
    Json(serde_json::json!({
        "hash": details.info_hash,
        "state": handle.stats().state.to_string()
    })).into_response()
}

async fn stream_get(
    State(api): State<Api>,
    Path((torrent_id, file_id)): Path<(String, usize)>,
    headers: HeaderMap,
) -> Response {
    stream_file(&api, &torrent_id, file_id, &headers, false).await
}

async fn stream_head(
    State(api): State<Api>,
    Path((torrent_id, file_id)): Path<(String, usize)>,
    headers: HeaderMap,
) -> Response {
    stream_file(&api, &torrent_id, file_id, &headers, true).await
}

/// TorrServer-compatible playback entry point for `link`, `index`, and `play`.
async fn torrserver_stream(
    State(api): State<Api>,
    Query(query): Query<TorrServerStreamQuery>,
    headers: HeaderMap,
) -> Response {
    torrserver_stream_impl(api, query, headers, false).await
}

async fn torrserver_stream_head(
    State(api): State<Api>,
    Query(query): Query<TorrServerStreamQuery>,
    headers: HeaderMap,
) -> Response {
    torrserver_stream_impl(api, query, headers, true).await
}

async fn torrserver_stream_impl(
    api: Api,
    query: TorrServerStreamQuery,
    headers: HeaderMap,
    head_only: bool,
) -> Response {
    if !supported_source(&query.link) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "link must be a magnet URI or a 40-character BitTorrent v1 infohash",
        );
    }

    // Existing torrents need no second add. In particular a bare infohash
    // cannot resolve peers when DHT is disabled.
    if query.stat.is_some() {
        if let Some(hash) = crate::compat::source_hash(&query.link) {
            if TorrentIdOrHash::parse(&hash).ok()
                .is_some_and(|id| api.api_torrent_details(id).is_ok()) {
                return crate::compat::stream_status(&api, &hash).await;
            }
        }
    }

    // A playback request for an already managed torrent must not resolve the
    // bare infohash again. In particular, DHT may be disabled or unavailable.
    let should_play_existing = query.play.as_deref()
        .is_some_and(|value| !matches!(value.to_ascii_lowercase().as_str(), "0" | "false"));
    if should_play_existing {
        if let Some(hash) = crate::compat::source_hash(&query.link) {
            if let Ok(id) = TorrentIdOrHash::parse(&hash) {
                if let Ok(details) = api.api_torrent_details(id) {
                    let file_id = match query.index {
                        Some(index) => index,
                        None => match details.files.as_deref() {
                            Some(files) => match choose_default_file(&api, id, files) {
                                Some(index) => index,
                                None => return error_response(StatusCode::NOT_FOUND, "torrent has no playable files"),
                            },
                            None => return error_response(StatusCode::TOO_EARLY, "torrent metadata is not ready"),
                        },
                    };
                    return stream_file(&api, &hash, file_id, &headers, head_only).await;
                }
            }
        }
    }

    if !crate::storage::write_allowed() {
        return error_response(StatusCode::INSUFFICIENT_STORAGE, "storage reserve reached or unavailable");
    }
    let permit = match crate::admission::resolvers().try_acquire() {
        Ok(permit) => permit,
        Err(_) => return error_response(StatusCode::TOO_MANY_REQUESTS, "metadata resolution capacity reached"),
    };
    let added = match api
        .api_add_torrent(
            AddTorrent::from_url(query.link.as_str()),
            Some(AddTorrentOptions::default()),
        )
        .await
    {
        Ok(added) => added,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, &error.to_string()),
    };

    drop(permit);

    // Lampa polls this endpoint with a bare &stat flag.
    if query.stat.is_some() {
        return crate::compat::stream_status(&api, &added.details.info_hash).await;
    }

    let should_play = query
        .play
        .as_deref()
        .is_some_and(|value| !matches!(value.to_ascii_lowercase().as_str(), "0" | "false"));
    if !should_play {
        return Json(added).into_response();
    }

    let id = match TorrentIdOrHash::parse(&added.details.info_hash) {
        Ok(id) => id,
        Err(error) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("backend returned an invalid infohash: {error}"),
            );
        }
    };
    if let Err(response) = wait_for_torrent(&api, id).await {
        return response;
    }

    let file_id = match query.index {
        Some(index) => index,
        None => match api.api_torrent_details(id) {
            Ok(details) => match details.files.as_deref() {
                Some(files) => match choose_default_file(&api, id, files) {
                    Some(index) => index,
                    None => return error_response(StatusCode::NOT_FOUND, "torrent has no playable files"),
                },
                None => return error_response(StatusCode::TOO_EARLY, "torrent metadata is not ready"),
            },
            Err(error) => return error_response(StatusCode::NOT_FOUND, &error.to_string()),
        },
    };

    stream_file(&api, &added.details.info_hash, file_id, &headers, head_only).await
}

async fn stream_file(
    api: &Api,
    torrent_id: &str,
    file_id: usize,
    request_headers: &HeaderMap,
    head_only: bool,
) -> Response {
    let id = match parse_torrent_id(torrent_id) {
        Ok(id) => id,
        Err(response) => return response.into_response(),
    };
    if let Err(response) = wait_for_torrent(api, id).await {
        return response;
    }

    let details = match api.api_torrent_details(id) {
        Ok(details) => details,
        Err(error) => return error_response(StatusCode::NOT_FOUND, &error.to_string()),
    };
    let total_length = match details
        .files
        .as_ref()
        .and_then(|files| files.get(file_id))
        .map(|file| file.length)
    {
        Some(length) => length,
        None => return error_response(StatusCode::NOT_FOUND, "file index is not present in the torrent"),
    };

    // Range is defined for GET. Without validators, If-Range cannot match.
    // Unknown range units are ignored by an origin server (RFC 9110 14.2).
    let requested_range = if head_only || request_headers.contains_key(header::IF_RANGE) {
        None
    } else {
        request_headers.get(header::RANGE).filter(|value| {
            value.to_str().ok().and_then(|v| v.trim().split_once('='))
                .is_none_or(|(unit, _)| unit.eq_ignore_ascii_case("bytes"))
        })
    };
    let range = match requested_range {
        Some(value) => match parse_byte_range(value, total_length) {
            Ok(range) => Some(range),
            Err(()) => return range_not_satisfiable(total_length),
        },
        None => None,
    };

    let (start, length) = match range {
        Some((start, end)) => (start, end - start + 1),
        None => (0, total_length),
    };
    let partial = requested_range.is_some();
    let mime = api
        .torrent_file_mime_type(id, file_id)
        .unwrap_or("application/octet-stream");

    let mut response = if head_only || length == 0 {
        Response::new(Body::empty())
    } else {
        let permit = match crate::admission::streams().try_acquire() {
            Ok(permit) => permit,
            Err(_) => return error_response(StatusCode::TOO_MANY_REQUESTS, "stream capacity reached"),
        };
        let mut stream = match api.api_stream(id, file_id).await {
            Ok(stream) => stream,
            Err(error) => {
                tracing::warn!(error = %error, range_start = start, range_length = length, "stream open failed");
                return error_response(StatusCode::CONFLICT, &error.to_string());
            }
        };
        if let Err(error) = stream.seek(std::io::SeekFrom::Start(start)).await {
            return error_response(StatusCode::RANGE_NOT_SATISFIABLE, &error.to_string());
        }
        let reader = crate::playback::MeteredReader::new(stream.take(length), length).with_permit(permit);
        let reader = ReaderStream::with_capacity(reader, 64 * 1024);
        Response::new(Body::from_stream(reader))
    };

    *response.status_mut() = if partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    response.headers_mut().insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    insert_decimal_header(&mut response, header::CONTENT_LENGTH, length);
    if let Some((range_start, range_end)) = range {
        insert_text_header(
            &mut response,
            header::CONTENT_RANGE,
            &format!("bytes {range_start}-{range_end}/{total_length}"),
        );
    }
    response
}

async fn wait_for_torrent(api: &Api, id: TorrentIdOrHash) -> Result<(), Response> {
    let handle = api
        .mgr_handle(id)
        .map_err(|error| error_response(StatusCode::NOT_FOUND, &error.to_string()))?;
    match timeout(Duration::from_secs(60), handle.wait_until_initialized()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error_response(StatusCode::BAD_GATEWAY, &error.to_string())),
        Err(_) => Err(error_response(StatusCode::GATEWAY_TIMEOUT, "timed out waiting for torrent metadata")),
    }
}

fn choose_default_file(
    api: &Api,
    id: TorrentIdOrHash,
    files: &[librqbit::api::TorrentDetailsResponseFile],
) -> Option<usize> {
    let mut best_video: Option<(usize, u64)> = None;
    let mut best_file: Option<(usize, u64)> = None;
    for (index, file) in files.iter().enumerate() {
        if !file.included || file.length == 0 {
            continue;
        }
        if best_file.is_none_or(|(_, length)| file.length > length) {
            best_file = Some((index, file.length));
        }
        let mime = api.torrent_file_mime_type(id, index).unwrap_or("application/octet-stream");
        if mime.starts_with("video/") && best_video.is_none_or(|(_, length)| file.length > length) {
            best_video = Some((index, file.length));
        }
    }
    best_video.or(best_file).map(|(index, _)| index)
}

fn parse_torrent_id(value: &str) -> Result<TorrentIdOrHash, (StatusCode, Json<ErrorResponse>)> {
    TorrentIdOrHash::parse(value).map_err(|error| bad_request(error.to_string()))
}

pub(crate) fn supported_source(value: &str) -> bool {
    value.starts_with("magnet:")
        || (value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

fn parse_byte_range(value: &HeaderValue, total_length: u64) -> Result<(u64, u64), ()> {
    let value = value.to_str().map_err(|_| ())?.trim();
    let (unit, range) = value.split_once('=').ok_or(())?;
    if !unit.eq_ignore_ascii_case("bytes") || range.contains(',') || total_length == 0 {
        return Err(());
    }
    let (start, end) = range.split_once('-').ok_or(())?;
    if start.is_empty() {
        let suffix = end.parse::<u64>().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        return Ok((total_length.saturating_sub(suffix), total_length - 1));
    }

    let start = start.parse::<u64>().map_err(|_| ())?;
    if start >= total_length {
        return Err(());
    }
    let end = if end.is_empty() {
        total_length - 1
    } else {
        end.parse::<u64>().map_err(|_| ())?.min(total_length - 1)
    };
    if end < start {
        return Err(());
    }
    Ok((start, end))
}

fn range_not_satisfiable(total_length: u64) -> Response {
    let mut response = Body::empty().into_response();
    *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
    response.headers_mut().insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    insert_text_header(&mut response, header::CONTENT_RANGE, &format!("bytes */{total_length}"));
    response
}

fn insert_decimal_header(response: &mut Response, name: header::HeaderName, value: u64) {
    insert_text_header(response, name, &value.to_string());
}

fn insert_text_header(response: &mut Response, name: header::HeaderName, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        response.headers_mut().insert(name, value);
    }
}

fn bad_request(error: String) -> (StatusCode, Json<ErrorResponse>) {
    (StatusCode::BAD_REQUEST, Json(ErrorResponse { error }))
}

fn api_error(status: StatusCode, error: String) -> (StatusCode, Json<ErrorResponse>) {
    (status, Json(ErrorResponse { error }))
}

fn error_response(status: StatusCode, error: &str) -> Response {
    (status, Json(ErrorResponse { error: error.to_owned() })).into_response()
}

#[cfg(test)]
mod tests {
    use super::{HeaderValue, parse_byte_range, supported_source};

    #[test]
    fn ranges_cover_boundaries() {
        for (input, total, expected) in [
            ("bytes=0-0", 10, Some((0, 0))),
            ("bytes=3-", 10, Some((3, 9))),
            ("bytes=-4", 10, Some((6, 9))),
            ("bytes=-100", 10, Some((0, 9))),
            ("bytes=2-100", 10, Some((2, 9))),
            ("bytes=10-", 10, None),
            ("bytes=4-2", 10, None),
            ("bytes=-0", 10, None),
            ("bytes=0-1,4-5", 10, None),
            ("bytes=0-", 0, None),
            ("items=0-1", 10, None),
            ("bytes=18446744073709551616-", 10, None),
        ] {
            let value = HeaderValue::from_static(input);
            assert_eq!(parse_byte_range(&value, total).ok(), expected, "{input}");
        }
    }

    #[test]
    fn source_rejects_local_paths_and_urls() {
        assert!(supported_source("0123456789abcdef0123456789abcdef01234567"));
        assert!(supported_source("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"));
        assert!(!supported_source("/etc/passwd"));
        assert!(!supported_source("https://example.org/file.torrent"));
        assert!(!supported_source("0123456789abcdef"));
    }
}
