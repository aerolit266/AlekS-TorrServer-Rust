use std::{
    collections::VecDeque,
    io::SeekFrom,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Poll, Waker},
    time::Instant,
};

use anyhow::Context;
use dashmap::DashMap;

use librqbit_core::lengths::{CurrentPiece, Lengths, ValidPieceIndex};
use tokio::{
    io::{AsyncRead, AsyncSeek},
    sync::OwnedSemaphorePermit,
};
use tracing::{debug, trace};

use crate::{ManagedTorrent, file_info::FileInfo, storage::TorrentStorage};

use super::{ManagedTorrentHandle, TorrentMetadata};

type StreamId = usize;

// 32 mb lookahead by default.
const PER_STREAM_BUF_DEFAULT: u64 = 32 * 1024 * 1024;

struct StreamState {
    file_id: usize,
    file_len: u64,
    file_abs_offset: u64,
    position: u64,
    waker: Option<Waker>,
}

impl StreamState {
    fn current_piece(&self, lengths: &Lengths) -> Option<CurrentPiece> {
        lengths.compute_current_piece(self.position, self.file_abs_offset)
    }

    fn queue<'a>(&self, lengths: &'a Lengths) -> impl Iterator<Item = ValidPieceIndex> + use<'a> {
        let start = self.file_abs_offset + self.position;
        let end = (start + PER_STREAM_BUF_DEFAULT).min(self.file_abs_offset + self.file_len);
        let dpl = lengths.default_piece_length();
        let start_id = (start / dpl as u64).try_into().unwrap();
        let end_id = end.div_ceil(dpl as u64).try_into().unwrap();
        (start_id..end_id).filter_map(|i| lengths.validate_piece_index(i))
    }
}

// Only measured, sufficiently sampled rates may enable the hybrid bypass.
#[derive(Default)]
struct VerifiedRate {
    previous: Option<(Instant, u64)>,
    smoothed: Option<u64>,
    samples: u8,
}

impl VerifiedRate {
    fn observe(&mut self, now: Instant, bytes: u64) -> u64 {
        let Some((then, previous_bytes)) = self.previous else {
            self.previous = Some((now, bytes));
            return 0;
        };
        if bytes < previous_bytes {
            *self = Self::default();
            self.previous = Some((now, bytes));
            return 0;
        }
        let elapsed = now.saturating_duration_since(then);
        if elapsed < std::time::Duration::from_millis(500) {
            return if self.samples >= 2 { self.smoothed.unwrap_or(0) } else { 0 };
        }
        let raw = (u128::from(bytes - previous_bytes) * 1_000_000_000
            / elapsed.as_nanos()).min(u128::from(u64::MAX)) as u64;
        let rate = self.smoothed.map_or(raw, |old|
            ((u128::from(old) * 3 + u128::from(raw)) / 4) as u64);
        self.previous = Some((now, bytes));
        self.smoothed = Some(rate);
        self.samples = self.samples.saturating_add(1);
        if self.samples >= 2 { rate } else { 0 }
    }
}

#[cfg(test)]
mod verified_rate_tests {
    use super::{Instant, VerifiedRate};
    use std::time::Duration;

    #[test]
    fn bypass_requires_measured_samples_and_tracks_slowdown() {
        let t = Instant::now();
        let mut rate = VerifiedRate::default();
        assert_eq!(rate.observe(t, 0), 0);
        assert_eq!(rate.observe(t + Duration::from_millis(500), 50_000_000), 0);
        assert_eq!(rate.observe(t + Duration::from_secs(1), 100_000_000), 100_000_000);
        assert_eq!(rate.observe(t + Duration::from_millis(1500), 100_000_000), 75_000_000);
        assert_eq!(rate.observe(t + Duration::from_secs(2), 1), 0);
        assert_eq!(rate.observe(t + Duration::from_millis(2100), 100), 0);
    }

    #[test]
    fn idle_samples_never_enable_bypass() {
        let t = Instant::now();
        let mut rate = VerifiedRate::default();
        for n in 0..10 {
            assert_eq!(rate.observe(t + Duration::from_secs(n), 42), 0);
        }
    }
}

#[derive(Default)]
pub(crate) struct TorrentStreams {
    next_stream_id: AtomicUsize,
    admission: std::sync::Mutex<()>,
    streams: DashMap<StreamId, StreamState>,
    verified_rate: std::sync::Mutex<VerifiedRate>,
    planner_cache: std::sync::Mutex<Option<(std::time::Instant, Vec<(u64, u64)>, Vec<u32>)>>,
}

impl TorrentStreams {
    fn next_id(&self) -> usize {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }

    // Rolling mode currently supports one active stream per torrent.
    pub(crate) fn rolling_allows(&self, piece: ValidPieceIndex, lengths: &Lengths, window: u64) -> bool {
        if self.streams.len() != 1 { return false; }
        let Some(stream) = self.streams.iter().next() else { return false; };
        let s = stream.value();
        let size = u64::from(lengths.default_piece_length());
        let start = s.file_abs_offset.saturating_add(s.position);
        let end = s.file_abs_offset.saturating_add(s.file_len).min(start.saturating_add(window));
        let offset = lengths.piece_offset(piece);
        start < end && offset < end && offset.saturating_add(u64::from(lengths.piece_length(piece))) > start
            && size > 0
    }

    fn register_waker(&self, stream_id: StreamId, waker: Waker) {
        if let Some(mut s) = self.streams.get_mut(&stream_id) {
            let vm = s.value_mut();
            vm.waker = Some(waker);
        }
    }

    // Interleave 1st, 2nd etc pieces from each active stream in turn until they get 1/10th of the file .
    pub(crate) fn iter_next_pieces<'a>(
        &'a self,
        lengths: &'a Lengths,
        pieces: &crate::piece_tracker::PieceTracker,
        verified_bytes: u64,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a + use<'a> {
        struct Interleave<I> {
            all: VecDeque<I>,
        }

        impl<I: Iterator<Item = ValidPieceIndex>> Iterator for Interleave<I> {
            type Item = ValidPieceIndex;

            fn next(&mut self) -> Option<Self::Item> {
                while let Some(mut it) = self.all.pop_front() {
                    if let Some(piece) = it.next() {
                        self.all.push_back(it);
                        return Some(piece);
                    }
                }
                None
            }
        }

        let planned: Vec<ValidPieceIndex> = if let Some(planner) = crate::stream_priority_planner() {
            let preparation_started = std::time::Instant::now();
            let size = u64::from(lengths.default_piece_length());
            let mut windows: Vec<_> = self.streams.iter().filter_map(|s| {
                let s = s.value();
                let start = s.file_abs_offset.saturating_add(s.position);
                let end = s.file_abs_offset.saturating_add(s.file_len);
                (start < end).then_some((start / size * size, end))
            }).collect();
            windows.sort_unstable();
            windows.truncate(64);
            let mut cache = self.planner_cache.lock().unwrap();
            let refresh = cache.as_ref().is_none_or(|(time, key, _)| {
                time.elapsed() >= std::time::Duration::from_millis(100) || *key != windows
            });
            if refresh {
                let rate = self.verified_rate.lock().unwrap().observe(Instant::now(), verified_bytes);
                let bypass = std::env::var("ALEKS_HYBRID").as_deref()==Ok("1")
                    && rate >= 25_000_000u64.saturating_mul(windows.len() as u64);
                if bypass {
                    crate::record_hybrid_bypass();
                    *cache = Some((std::time::Instant::now(), windows, Vec::new()));
                } else {
                let mut seen = std::collections::BTreeSet::new();
                let mut have = Vec::new();
                let mut inflight = Vec::new();
                'scan: for &(start, end) in &windows {
                    let first = start / size;
                    // Match the adapter's 4 MiB playback horizon.
                    let last = end.min(start.saturating_add(256 * 1024 * 1024)).div_ceil(size);
                    for p in first..last {
                        let Ok(p) = u32::try_from(p) else { break; };
                        if seen.len() >= 8192 { break 'scan; }
                        if !seen.insert(p) { continue; }
                        let Some(id) = lengths.validate_piece_index(p) else { continue; };
                        if pieces.chunks().is_piece_have(id) { have.push(p); }
                        else if pieces.is_inflight(id) { inflight.push(p); }
                    }
                }
                let ranked = planner(lengths.total_length(), size, &windows, &have, &inflight, rate);
                *cache = Some((std::time::Instant::now(), windows, ranked));
                }
            }
            let result = cache.as_ref().unwrap().2.iter().filter_map(|&p| lengths.validate_piece_index(p)).collect();
            crate::record_planner_preparation(preparation_started.elapsed());
            result
        } else { Vec::new() };
        let mut all: Vec<_> = self.streams.iter().map(|s| s.queue(lengths)).collect();

        // Shuffle to decrease determinism and make queueing fairer.
        use rand::seq::SliceRandom;
        all.shuffle(&mut rand::rng());

        planned.into_iter().chain(Interleave { all: all.into() })
    }

    pub(crate) fn wake_streams_on_piece_completed(
        &self,
        piece_id: ValidPieceIndex,
        lengths: &Lengths,
    ) {
        for mut w in self.streams.iter_mut() {
            if w.value().current_piece(lengths).map(|p| p.id) == Some(piece_id)
                && let Some(waker) = w.value_mut().waker.take()
            {
                debug!(
                    stream_id = *w.key(),
                    piece_id = piece_id.get(),
                    "waking stream"
                );
                waker.wake();
            }
        }
    }

    fn drop_stream(&self, stream_id: StreamId) -> Option<StreamState> {
        debug!(stream_id, "dropping stream");
        self.streams.remove(&stream_id).map(|s| s.1)
    }

    pub(crate) fn streamed_file_ids(&self) -> impl Iterator<Item = usize> + '_ {
        self.streams.iter().map(|s| s.value().file_id)
    }
}

pub struct FileStream {
    torrent: ManagedTorrentHandle,
    metadata: Arc<TorrentMetadata>,
    streams: Arc<TorrentStreams>,
    stream_id: usize,
    file_id: usize,
    position: u64,

    // file params
    file_len: u64,
    file_torrent_abs_offset: u64,

    pending_permit: Option<std::pin::Pin<Box<dyn std::future::Future<
        Output = Result<OwnedSemaphorePermit, tokio::sync::AcquireError>> + Send>>>,
}

macro_rules! map_io_err {
    ($e:expr) => {
        $e.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
    };
}

macro_rules! poll_try_io {
    ($e:expr) => {{
        let e = map_io_err!($e);
        match e {
            Ok(r) => r,
            Err(e) => {
                debug!("stream error {e:#}");
                return Poll::Ready(Err(e));
            }
        }
    }};
}

impl AsyncRead for FileStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        tbuf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // if the file is over, return 0
        if self.position == self.file_len {
            debug!(
                stream_id = self.stream_id,
                file_id = self.file_id,
                "stream completed, EOF"
            );
            return Poll::Ready(Ok(()));
        }

        let current = poll_try_io!(
            self.metadata
                .lengths()
                .compute_current_piece(self.position, self.file_torrent_abs_offset)
                .context("invalid position")
        );

        // if the piece is not there, register to wake when it is
        // check if we have the piece for real
        let have = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                self.streams
                    .register_waker(self.stream_id, cx.waker().clone());
            }
            have
        }));
        if !have {
            self.pending_permit = None;
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");
            return Poll::Pending;
        }

        // Do not hold a disk permit while waiting for network pieces.
        if self.pending_permit.is_none() {
            self.pending_permit = Some(Box::pin(self.torrent.shared.spawner.semaphore().acquire_owned()));
        }
        let _permit = match std::future::Future::poll(self.pending_permit.as_mut().unwrap().as_mut(), cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Ok(permit)) => permit,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(std::io::Error::other(error))),
        };
        self.pending_permit = None;

        // Revalidate after waiting for the IO permit. This is not a lease:
        // physical retirement must still coordinate with the storage read.
        let have = poll_try_io!(self.torrent.with_chunk_tracker(|ct| {
            let have = ct.get_have_pieces().as_slice()[current.id.get() as usize];
            if !have {
                self.streams.register_waker(self.stream_id, cx.waker().clone());
            }
            have
        }));
        if !have {
            return Poll::Pending;
        }

        // actually stream the piece
        let buf = tbuf.initialize_unfilled();
        let file_remaining = self.file_len - self.position;
        let bytes_to_read: usize = poll_try_io!(
            (buf.len() as u64)
                .min(current.piece_remaining as u64)
                .min(file_remaining)
                .try_into()
        );

        let buf = &mut buf[..bytes_to_read];

        let start = Instant::now();
        // Keep the tracker read guard across the verified storage read.
        let read = poll_try_io!(self.torrent.shared.spawner.block_in_place(
            || self.torrent.with_state(|state| {
                let mut read_if_available = |ct: &crate::chunk_tracker::ChunkTracker,
                                         files: &dyn TorrentStorage| -> anyhow::Result<bool> {
                    if !ct.get_have_pieces().as_slice()[current.id.get() as usize] {
                        self.streams.register_waker(self.stream_id, cx.waker().clone());
                        return Ok(false);
                    }
                    files.pread_exact(self.file_id, self.position, buf)?;
                    Ok(true)
                };
                match state {
                    crate::ManagedTorrentState::Live(live) => {
                        let guard = live.lock_read("stream verified read");
                        read_if_available(guard.get_chunks()?, &*live.files)
                    }
                    crate::ManagedTorrentState::Paused(paused) =>
                        read_if_available(&paused.chunk_tracker, &*paused.files),
                    other => anyhow::bail!("invalid stream state: {}", other.name()),
                }
            })
        ));
        if !read {
            return Poll::Pending;
        }

        trace!(
            buflen = buf.len(),
            stream_id = self.stream_id,
            file_id = self.file_id,
            read_time = ?start.elapsed(),
            "will write bytes"
        );

        self.as_mut().advance(bytes_to_read as u64);
        tbuf.advance(bytes_to_read);

        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for FileStream {
    fn start_seek(
        mut self: std::pin::Pin<&mut Self>,
        position: std::io::SeekFrom,
    ) -> std::io::Result<()> {
        let end_i64 = map_io_err!(TryInto::<i64>::try_into(self.file_len))?;
        let new_pos: i64 = match position {
            SeekFrom::Start(s) => map_io_err!(s.try_into())?,
            SeekFrom::End(e) => map_io_err!(TryInto::<i64>::try_into(self.file_len))? + e,
            SeekFrom::Current(o) => map_io_err!(TryInto::<i64>::try_into(self.position))? + o,
        };

        if new_pos < 0 || new_pos > end_i64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                anyhow::anyhow!("invalid seek"),
            ));
        }

        self.pending_permit = None;
        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);
        if let Some(live) = self.torrent.live() {
            if live.rolling_window_bytes().is_some() { live.cancel_pending_reservations(); }
        }
        debug!(stream_id = self.stream_id, position = self.position, "seek");
        Ok(())
    }

    fn poll_complete(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl Drop for FileStream {
    fn drop(&mut self) {
        let removed = self.streams.drop_stream(self.stream_id);
        if removed.is_some() {
            if let Some(live) = self.torrent.live() {
                if live.rolling_window_bytes().is_some() {
                    live.cancel_pending_reservations();
                    live.retire_outside_rolling_window();
                    live.notify_stream_window_changed();
                }
            }
        }
    }
}

impl ManagedTorrent {
    fn with_storage_and_file<F, R>(
        &self,
        file_id: usize,
        f: F,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<R>
    where
        F: FnOnce(&dyn TorrentStorage, &FileInfo) -> R,
    {
        self.with_state(|s| {
            let files = match s {
                crate::ManagedTorrentState::Paused(p) => &*p.files,
                crate::ManagedTorrentState::Live(l) => &*l.files,
                s => anyhow::bail!("with_storage_and_file: invalid state: {}", s.name()),
            };
            let fi = metadata.file_infos.get(file_id).context("invalid file")?;
            Ok(f(files, fi))
        })
    }

    fn streams(&self) -> anyhow::Result<Arc<TorrentStreams>> {
        self.with_state(|s| match s {
            crate::ManagedTorrentState::Paused(p) => Ok(p.streams.clone()),
            crate::ManagedTorrentState::Live(l) => Ok(l.streams.clone()),
            s => anyhow::bail!("streams: invalid state {}", s.name()),
        })
    }

    fn maybe_reconnect_needed_peers_for_file(&self, file_id: usize) -> bool {
        // If we have the full file, don't bother.
        if self.is_file_finished(file_id) {
            return false;
        }
        self.with_state(|state| {
            if let crate::ManagedTorrentState::Live(l) = &state {
                l.reconnect_all_not_needed_peers();
            }
        });
        true
    }

    fn is_file_finished(&self, file_id: usize) -> bool {
        let metadata = self.metadata.load();
        let metadata = match metadata.as_ref() {
            Some(r) => r,
            None => return false,
        };
        // TODO: would be nice to remove locking
        self.with_chunk_tracker(|ct| ct.is_file_finished(&metadata.file_infos[file_id]))
            .unwrap_or(false)
    }

    pub async fn stream(self: Arc<Self>, file_id: usize) -> anyhow::Result<FileStream> {
        // Streams need live or paused state, so wait out the initial check
        // of existing data instead of failing while it runs.
        self.wait_until_initialized().await?;
        let metadata = self
            .metadata
            .load_full()
            .context("torrent metadata is not resolved")?;
        let (fd_len, fd_offset) = self.with_storage_and_file(
            file_id,
            |_fd, fi| (fi.len, fi.offset_in_torrent),
            &metadata,
        )?;
        let streams = self.streams()?;
        // Disk permits are acquired only for an actual read.
        let s = FileStream {
            stream_id: streams.next_id(),
            streams: streams.clone(),
            file_id,
            position: 0,

            file_len: fd_len,
            file_torrent_abs_offset: fd_offset,
            pending_permit: None,
            torrent: self,
            metadata,
        };
        s.torrent.maybe_reconnect_needed_peers_for_file(file_id);
        let admission = streams.admission.lock().unwrap();
        if s.torrent.live().and_then(|l| l.rolling_window_bytes()).is_some() && !streams.streams.is_empty() {
            anyhow::bail!("experimental rolling mode permits one active stream per torrent");
        }
        streams.streams.insert(
            s.stream_id,
            StreamState {
                file_id,
                position: 0,
                waker: None,
                file_len: fd_len,
                file_abs_offset: fd_offset,
            },
        );

        drop(admission);
        if let Some(live) = s.torrent.live() {
            live.reconnect_rolling_dead_peers();
            live.notify_stream_window_changed();
        }
        debug!(stream_id = s.stream_id, file_id, "started stream");

        Ok(s)
    }
}

impl FileStream {
    pub fn position(&self) -> u64 {
        self.position
    }

    fn advance(&mut self, diff: u64) {
        self.set_position(self.position + diff)
    }

    fn set_position(&mut self, new_pos: u64) {
        let old_pos = self.position;
        self.position = new_pos;
        self.streams
            .streams
            .get_mut(&self.stream_id)
            .unwrap()
            .value_mut()
            .position = new_pos;
        let lengths = self.metadata.lengths();
        let size = u64::from(lengths.default_piece_length());
        let old_start = self.file_torrent_abs_offset.saturating_add(old_pos) / size;
        let new_start = self.file_torrent_abs_offset.saturating_add(new_pos) / size;
        if old_start != new_start {
            if let Some(live) = self.torrent.live() {
                if let Some(window) = live.rolling_window_bytes() {
                    let _ = window;
                    live.retire_outside_rolling_window();
                    live.prune_pending_reservations();
                    live.notify_stream_window_changed();
                }
            }
        }
    }

    pub fn len(&self) -> u64 {
        self.file_len
    }
}
