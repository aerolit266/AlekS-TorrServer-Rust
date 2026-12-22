use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder};

#[derive(Default, Debug)]
pub(crate) struct PeerCountersAtomic {
    pub fetched_bytes: AtomicU64,
    pub uploaded_bytes: AtomicU64,
    pub total_time_connecting_ms: AtomicU64,
    pub incoming_connections: AtomicU32,
    pub outgoing_connection_attempts: AtomicU32,
    pub outgoing_connections: AtomicU32,
    pub errors: AtomicU32,
    pub fetched_chunks: AtomicU32,
    pub downloaded_and_checked_pieces: AtomicU32,
    pub downloaded_and_checked_bytes: AtomicU64,
    pub total_piece_download_ms: AtomicU64,
    pub times_stolen_from_me: AtomicU32,
    pub times_i_stole: AtomicU32,
}

impl PeerCountersAtomic {
    pub(crate) fn on_piece_completed(&self, piece_len: u64, elapsed: Duration) {
        #[allow(clippy::cast_possible_truncation)]
        let elapsed = elapsed.as_millis() as u64;
        self.total_piece_download_ms
            .fetch_add(elapsed, Ordering::Release);
        self.downloaded_and_checked_pieces
            .fetch_add(1, Ordering::Release);
        self.downloaded_and_checked_bytes
            .fetch_add(piece_len, Ordering::Relaxed);
    }

    pub(crate) fn average_piece_download_time(&self) -> Option<Duration> {
        let downloaded_pieces = self.downloaded_and_checked_pieces.load(Ordering::Acquire);
        let total_download_time = self.total_piece_download_ms.load(Ordering::Acquire);
        if total_download_time == 0 || downloaded_pieces == 0 {
            return None;
        }
        Some(Duration::from_millis(
            total_download_time / downloaded_pieces as u64,
        ))
    }
}

fn backoff() -> ExponentialBackoff {
    ExponentialBuilder::new()
        .with_min_delay(Duration::from_secs(10))
        .with_factor(6.)
        .with_jitter()
        .with_max_delay(Duration::from_secs(3600))
        .with_total_delay(Some(Duration::from_secs(86400)))
        .without_max_times()
        .build()
}

#[derive(Debug)]
pub(crate) struct PeerStats {
    pub counters: Arc<PeerCountersAtomic>,
    pub backoff: ExponentialBackoff,
    last_rolling_retry: Option<Instant>,
}

impl Default for PeerStats {
    fn default() -> Self {
        Self {
            counters: Arc::new(Default::default()),
            backoff: backoff(),
            last_rolling_retry: None,
        }
    }
}

impl PeerStats {
    pub fn reset_backoff(&mut self) {
        self.backoff = backoff();
    }

    pub fn admit_rolling_reopen(&mut self, now: Instant, admit: impl FnOnce() -> Option<Duration>) -> Option<Duration> {
        if self.last_rolling_retry.is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(30)) {
            return None;
        }
        let delay = admit()?;
        self.last_rolling_retry = Some(now);
        Some(delay)
    }

    /// Allow one quick retry per cooldown while a rolling stream is waiting.
    /// The normal exponential sequence still advances on every failure.
    pub fn next_retry(&mut self, rolling_stream: bool, now: Instant,
        admit: impl FnOnce() -> Option<Duration>) -> Option<Duration> {
        let normal = self.backoff.next()?;
        let cooled_down = self.last_rolling_retry
            .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_secs(30));
        if rolling_stream && cooled_down {
            if let Some(extra_delay) = admit() {
                self.last_rolling_retry = Some(now);
                return Some(normal.min(Duration::from_millis(750)) + extra_delay);
            }
        }
        Some(normal)
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn rolling_retry_is_limited_and_nonrolling_keeps_backoff() {
        let now = Instant::now();
        let mut stats = PeerStats::default();
        assert!(stats.next_retry(false, now, || Some(Duration::ZERO)).unwrap() >= Duration::from_secs(10));
        assert_eq!(stats.next_retry(true, now, || Some(Duration::ZERO)), Some(Duration::from_millis(750)));
        stats.reset_backoff();
        assert!(stats.next_retry(true, now + Duration::from_secs(1), || Some(Duration::ZERO)).unwrap() >= Duration::from_secs(10));
        assert_eq!(stats.next_retry(true, now + Duration::from_secs(31), || Some(Duration::ZERO)), Some(Duration::from_millis(750)));
    }
}
