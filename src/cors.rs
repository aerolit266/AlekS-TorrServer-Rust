//! Optional, explicit browser origins for the TorrServer compatibility API.
use axum::{
    extract::Request,
    http::{header, HeaderValue, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

fn valid_origin(origin: &str) -> bool {
    // Exact origin emitted by the installed Lampa webOS application.
    if origin == "file://mybylampa.tv-webos" {
        return true;
    }
    let Some(host) = origin.strip_prefix("https://").or_else(|| origin.strip_prefix("http://")) else {
        return false;
    };
    !host.is_empty() && host.len() <= 253
        && host.bytes().all(|b| b.is_ascii_alphanumeric() || b".-:".contains(&b))
}

pub(crate) fn allowed(origin: &str) -> bool {
    valid_origin(origin) && std::env::var("TORRSERVER_RS_CORS_ORIGINS").ok()
        .is_some_and(|list| list.split(',').any(|entry| entry.trim() == origin))
}

fn compat_path(path: &str) -> bool {
    matches!(path, "/settings" | "/torrents" | "/cache" | "/echo" | "/stream" | "/gst/settings")
        || path.starts_with("/stream/") || path.starts_with("/play/")
        || path.starts_with("/download/")
}

pub async fn middleware(request: Request, next: Next) -> Response {
    if !compat_path(request.uri().path()) {
        return next.run(request).await;
    }
    let Some(origin) = request.headers().get(header::ORIGIN).cloned() else {
        return next.run(request).await;
    };
    let trusted = origin.to_str().ok().is_some_and(allowed);
    if !trusted {
        // Only enforce this when an allowlist was explicitly configured.
        if std::env::var_os("TORRSERVER_RS_CORS_ORIGINS").is_some() {
            return StatusCode::FORBIDDEN.into_response();
        }
        return next.run(request).await;
    }
    let mut response = if request.method() == Method::OPTIONS {
        let method_ok = request.headers().get(header::ACCESS_CONTROL_REQUEST_METHOD)
            .and_then(|v| v.to_str().ok()).is_some_and(|v| matches!(v, "GET" | "HEAD" | "POST"));
        let headers_ok = request.headers().get(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .map_or(true, |v| v.to_str().ok().is_some_and(|s| s.split(',').all(|h|
                matches!(h.trim().to_ascii_lowercase().as_str(), "content-type" | "range" | "accept"))));
        if !method_ok || !headers_ok {
            return StatusCode::FORBIDDEN.into_response();
        }
        StatusCode::NO_CONTENT.into_response()
    } else {
        if !matches!(*request.method(), Method::GET | Method::HEAD | Method::POST) {
            return StatusCode::METHOD_NOT_ALLOWED.into_response();
        }
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.append(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, HEAD, POST, OPTIONS"));
    headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, HeaderValue::from_static("Content-Type, Range, Accept"));
    headers.insert(header::ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("Content-Length, Content-Range, Accept-Ranges"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_wildcards_and_non_origins() {
        for origin in ["*", "null", "https://lampa.mx/path", "https://user@lampa.mx", "file://lampa.mx"] {
            assert!(!valid_origin(origin));
        }
        assert!(valid_origin("https://lampa.mx"));
        assert!(valid_origin("file://mybylampa.tv-webos"));
        assert!(!valid_origin("file://other-app"));
        assert!(!compat_path("/v1/plan"));
    }
}
