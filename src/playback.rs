//! Server-side read timing. These measurements do not measure the player's buffer.
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    pin::Pin,
    sync::{Arc, LazyLock, Mutex, atomic::{AtomicU64, Ordering}},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use serde::Serialize;
use tokio::{io::{AsyncRead, ReadBuf}, sync::SemaphorePermit};

const MAX_ACTIVE: usize = 128;
const MAX_RECENT: usize = 64;
const LONG_WAIT: Duration = Duration::from_millis(250);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static REGISTRY: LazyLock<Mutex<Registry>> = LazyLock::new(|| Mutex::new(Registry::default()));

#[derive(Default)]
struct Registry {
    active: BTreeMap<u64, Arc<Mutex<Session>>>,
    recent: VecDeque<Snapshot>,
    untracked_total: u64,
}

struct Session {
    id: u64,
    started: Instant,
    pending: Option<Instant>,
    expected: u64,
    bytes: u64,
    first_byte_ms: Option<u64>,
    long_waits: u64,
    max_wait_ms: u64,
    outcome: &'static str,
}

#[derive(Clone, Serialize)]
pub struct Snapshot {
    id: u64,
    expected_bytes: u64,
    read_bytes: u64,
    first_byte_ms: Option<u64>,
    long_read_waits: u64,
    max_read_wait_ms: u64,
    current_read_wait_ms: Option<u64>,
    outcome: &'static str,
}

#[derive(Serialize)]
pub struct Report {
    stream_limit: usize,
    available_stream_slots: usize,
    active: Vec<Snapshot>,
    recent: Vec<Snapshot>,
    untracked_total: u64,
}

fn millis(d: Duration) -> u64 { d.as_millis().min(u128::from(u64::MAX)) as u64 }

impl Session {
    fn snapshot(&self) -> Snapshot {
        Snapshot {
            id: self.id, expected_bytes: self.expected, read_bytes: self.bytes,
            first_byte_ms: self.first_byte_ms, long_read_waits: self.long_waits,
            max_read_wait_ms: self.max_wait_ms,
            current_read_wait_ms: self.pending.map(|t| millis(t.elapsed())),
            outcome: self.outcome,
        }
    }

    fn finish_wait(&mut self, elapsed: Duration) {
        self.max_wait_ms = self.max_wait_ms.max(millis(elapsed));
        if elapsed >= LONG_WAIT { self.long_waits = self.long_waits.saturating_add(1); }
    }
}

/// Wrap a response reader. When the registry is full, reading continues untracked.
pub struct MeteredReader<R> {
    inner: R,
    session: Option<Arc<Mutex<Session>>>,
    _permit: Option<SemaphorePermit<'static>>,
}

impl<R> MeteredReader<R> {
    pub fn new(inner: R, expected: u64) -> Self {
        let mut registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        if registry.active.len() >= MAX_ACTIVE {
            registry.untracked_total = registry.untracked_total.saturating_add(1);
            return Self { inner, session: None, _permit: None };
        }
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let session = Arc::new(Mutex::new(Session {
            id, started: Instant::now(), pending: None, expected, bytes: 0,
            first_byte_ms: None, long_waits: 0, max_wait_ms: 0,
            outcome: if expected == 0 { "complete" } else { "active" },
        }));
        registry.active.insert(id, session.clone());
        Self { inner, session: Some(session), _permit: None }
    }

    pub fn with_permit(mut self, permit: SemaphorePermit<'static>) -> Self {
        self._permit = Some(permit);
        self
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for MeteredReader<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Some(session) = &self.session {
            let mut s = session.lock().unwrap_or_else(|e| e.into_inner());
            match &result {
                Poll::Pending => { s.pending.get_or_insert_with(Instant::now); }
                Poll::Ready(result) => {
                    if let Some(start) = s.pending.take() { s.finish_wait(start.elapsed()); }
                    if result.is_err() { s.outcome = "error"; }
                    let n = buf.filled().len().saturating_sub(before) as u64;
                    if n > 0 {
                        if s.first_byte_ms.is_none() { s.first_byte_ms = Some(millis(s.started.elapsed())); }
                        s.bytes = s.bytes.saturating_add(n);
                        if s.bytes >= s.expected { s.outcome = "complete"; }
                    } else if result.is_ok() && s.bytes < s.expected && buf.remaining() > 0 {
                        s.outcome = "early_eof";
                    }
                }
            }
        }
        result
    }
}

impl<R> Drop for MeteredReader<R> {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else { return; };
        let mut s = session.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(start) = s.pending.take() { s.finish_wait(start.elapsed()); }
        if s.outcome == "active" { s.outcome = "interrupted"; }
        let snapshot = s.snapshot();
        drop(s);
        let mut registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
        registry.active.remove(&snapshot.id);
        if registry.recent.len() == MAX_RECENT { registry.recent.pop_front(); }
        registry.recent.push_back(snapshot);
    }
}

pub fn report() -> Report {
    let registry = REGISTRY.lock().unwrap_or_else(|e| e.into_inner());
    let active = registry.active.values().cloned().collect::<Vec<_>>();
    let recent = registry.recent.iter().cloned().collect();
    let untracked_total = registry.untracked_total;
    drop(registry);
    Report {
        stream_limit: crate::admission::MAX_STREAMS,
        available_stream_slots: crate::admission::streams().available_permits(),
        active: active.iter().map(|s| s.lock().unwrap_or_else(|e| e.into_inner()).snapshot()).collect(),
        recent, untracked_total,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn completed_reader_is_retired() {
        let (reader, mut writer) = tokio::io::duplex(16);
        writer.write_all(b"abc").await.unwrap();
        drop(writer);
        let mut reader = MeteredReader::new(reader, 3);
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"abc");
        drop(reader);
        assert!(report().recent.iter().any(|s| s.read_bytes == 3 && s.outcome == "complete"));
    }

    #[tokio::test]
    async fn interrupted_reader_is_retired() {
        let (reader, _writer) = tokio::io::duplex(16);
        let reader = MeteredReader::new(reader, 987654);
        drop(reader);
        assert!(report().recent.iter().any(|s| s.expected_bytes == 987654 && s.outcome == "interrupted"));
    }

    #[test]
    fn response_drop_releases_stream_capacity() {
        let permit = crate::admission::streams().try_acquire_many(1).unwrap();
        drop(permit);
        let permit = crate::admission::streams().try_acquire().unwrap();
        let reader = MeteredReader::new(std::io::Cursor::new(Vec::<u8>::new()), 0)
            .with_permit(permit);
        drop(reader);
        assert!(crate::admission::streams().try_acquire().is_ok());
    }

    #[test]
    fn long_wait_threshold() {
        let mut s = Session { id: 0, started: Instant::now(), pending: None, expected: 1,
            bytes: 0, first_byte_ms: None, long_waits: 0, max_wait_ms: 0, outcome: "active" };
        s.finish_wait(Duration::from_millis(249));
        s.finish_wait(Duration::from_millis(250));
        assert_eq!(s.long_waits, 1);
        assert_eq!(s.max_wait_ms, 250);
    }
}
