#!/usr/bin/env python3
"""Build a separate experimental workspace from the pinned registry crate."""
import argparse
import os
from pathlib import Path
import re
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument("--offline", action="store_true")
args = parser.parse_args()
cargo = os.environ.get("CARGO", "cargo")
home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))

def find_crate():
    return next(iter(sorted((home / "registry" / "src").glob("*/librqbit-9.1.0"))), None)

crate = find_crate()
if crate is None:
    subprocess.run([cargo, "fetch", "--locked", "--manifest-path", str(ROOT / "Cargo.toml")]
                   + (["--offline"] if args.offline else []), check=True)
    crate = find_crate()
if crate is None:
    raise SystemExit("Pinned librqbit 9.1.0 is not in the Cargo registry cache")

stage = ROOT / ".planner-build"
if stage.exists():
    raise SystemExit(f"{stage} already exists. Choose a fresh project copy or move it first.")
shutil.copytree(ROOT, stage, ignore=shutil.ignore_patterns(
    ".planner-build", "target", ".git", "__pycache__", "*.zip"))
vendor = stage / "vendor" / "librqbit"
shutil.copytree(crate, vendor, ignore=shutil.ignore_patterns(".cargo-ok", ".cargo-checksum.json"))

def replace(path, old, new):
    contents = path.read_text()
    if contents.count(old) != 1:
        raise SystemExit(f"Unexpected upstream anchor in {path}: {old[:80]!r}")
    path.write_text(contents.replace(old, new, 1))

lib = vendor / "src/lib.rs"
with lib.open("a") as f:
    f.write("""
/// Optional experimental ordering of streaming pieces. Install before starting sessions.
pub type StreamPriorityPlanner = fn(u64, u64, &[(u64, u64)], &[u32], &[u32]) -> Vec<u32>;
static STREAM_PRIORITY_PLANNER: std::sync::OnceLock<StreamPriorityPlanner> = std::sync::OnceLock::new();
pub fn set_stream_priority_planner(planner: StreamPriorityPlanner) -> bool {
    STREAM_PRIORITY_PLANNER.set(planner).is_ok()
}
pub(crate) fn stream_priority_planner() -> Option<StreamPriorityPlanner> {
    STREAM_PRIORITY_PLANNER.get().copied()
}
static PLANNER_PREP_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PLANNER_PREP_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PLANNER_PREP_MAX_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) fn record_planner_preparation(elapsed: std::time::Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
    PLANNER_PREP_CALLS.fetch_add(1, Relaxed);
    PLANNER_PREP_NS.fetch_add(ns, Relaxed);
    PLANNER_PREP_MAX_NS.fetch_max(ns, Relaxed);
}
pub fn stream_planner_preparation_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (PLANNER_PREP_CALLS.load(Relaxed), PLANNER_PREP_NS.load(Relaxed), PLANNER_PREP_MAX_NS.load(Relaxed))
}
static ENGINE_LOCK_WAIT_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static ENGINE_LOCK_WAIT_MAX_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub(crate) fn record_engine_lock_wait(elapsed: std::time::Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
    ENGINE_LOCK_WAIT_NS.fetch_add(ns, Relaxed);
    ENGINE_LOCK_WAIT_MAX_NS.fetch_max(ns, Relaxed);
}
pub fn engine_lock_wait_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (ENGINE_LOCK_WAIT_NS.load(Relaxed), ENGINE_LOCK_WAIT_MAX_NS.load(Relaxed))
}
""")

stream = vendor / "src/torrent_state/streaming.rs"
replace(stream, "    _blocking_permit: OwnedSemaphorePermit,",
        """    pending_permit: Option<std::pin::Pin<Box<dyn std::future::Future<
        Output = Result<OwnedSemaphorePermit, tokio::sync::AcquireError>> + Send>>>,""")
replace(stream, """        let blocking_permit = self.shared().spawner.semaphore().acquire_owned().await?;""",
        "        // Disk permits are acquired only for an actual read.")
replace(stream, "            _blocking_permit: blocking_permit,", "            pending_permit: None,")
replace(stream, "        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);",
        "        self.pending_permit = None;\n        self.as_mut().set_position(map_io_err!(new_pos.try_into())?);")
replace(stream, """        if !have {
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");""",
        """        if !have {
            self.pending_permit = None;
            debug!(stream_id = self.stream_id, file_id = self.file_id, piece_id = %current.id, "poll pending, not have");""")
replace(stream, "        // actually stream the piece\n",
        """        // Do not hold a disk permit while waiting for network pieces.
        if self.pending_permit.is_none() {
            self.pending_permit = Some(Box::pin(self.torrent.shared.spawner.semaphore().acquire_owned()));
        }
        let _permit = match std::future::Future::poll(self.pending_permit.as_mut().unwrap().as_mut(), cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Ok(permit)) => permit,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(std::io::Error::other(error))),
        };
        self.pending_permit = None;

        // actually stream the piece
""")
replace(stream, "    streams: DashMap<StreamId, StreamState>,\n",
        """    streams: DashMap<StreamId, StreamState>,
    planner_cache: std::sync::Mutex<Option<(std::time::Instant, Vec<(u64, u64)>, Vec<u32>)>>,
""")
replace(stream, """        lengths: &'a Lengths,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a {""",
        """        lengths: &'a Lengths,
        pieces: &crate::piece_tracker::PieceTracker,
    ) -> impl Iterator<Item = ValidPieceIndex> + 'a + use<'a> {""")
replace(stream, "        let mut all: Vec<_> = self.streams.iter().map(|s| s.queue(lengths)).collect();",
        """        let planned: Vec<ValidPieceIndex> = if let Some(planner) = crate::stream_priority_planner() {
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
                let mut seen = std::collections::BTreeSet::new();
                let mut have = Vec::new();
                let mut inflight = Vec::new();
                'scan: for &(start, end) in &windows {
                    let first = start / size;
                    // Match the adapter's 4 MiB playback horizon.
                    let last = end.min(start.saturating_add(4 * 1024 * 1024)).div_ceil(size);
                    for p in first..last {
                        let Ok(p) = u32::try_from(p) else { break; };
                        if seen.len() >= 8192 { break 'scan; }
                        if !seen.insert(p) { continue; }
                        let Some(id) = lengths.validate_piece_index(p) else { continue; };
                        if pieces.chunks().is_piece_have(id) { have.push(p); }
                        else if pieces.is_inflight(id) { inflight.push(p); }
                    }
                }
                let ranked = planner(lengths.total_length(), size, &windows, &have, &inflight);
                *cache = Some((std::time::Instant::now(), windows, ranked));
            }
            let result = cache.as_ref().unwrap().2.iter().filter_map(|&p| lengths.validate_piece_index(p)).collect();
            crate::record_planner_preparation(preparation_started.elapsed());
            result
        } else { Vec::new() };
        let mut all: Vec<_> = self.streams.iter().map(|s| s.queue(lengths)).collect();""")
replace(stream, "        Interleave { all: all.into() }\n",
        "        planned.into_iter().chain(Interleave { all: all.into() })\n")
live = vendor / "src/torrent_state/live/mod.rs"
replace(live, '                let mut g = self.state.lock_write("acquire_next_piece");',
        """                let lock_started = crate::stream_priority_planner().map(|_| std::time::Instant::now());
                let mut g = self.state.lock_write("acquire_next_piece");
                if let Some(started) = lock_started { crate::record_engine_lock_wait(started.elapsed()); }""")
replace(live, """                let result = pieces.acquire_piece(AcquireRequest {""",
        """                let priority_pieces = self.state.streams.iter_next_pieces(&self.state.lengths, pieces);
                let result = pieces.acquire_piece(AcquireRequest {""")
replace(live, "priority_pieces: self.state.streams.iter_next_pieces(&self.state.lengths),",
        "priority_pieces,")

manifest = stage / "Cargo.toml"
with manifest.open("a") as f:
    f.write('\n[patch.crates-io]\nlibrqbit = { path = "vendor/librqbit" }\n')
lock = stage / "Cargo.lock"
old = ('name = "librqbit"\nversion = "9.1.0"\n'
       'source = "registry+https://github.com/rust-lang/crates.io-index"\n'
       'checksum = "4e35a06e481e854f69141928d067406397b3ad7a47bfdc095bc31325f44f5d13"')
replace(lock, old, 'name = "librqbit"\nversion = "9.1.0"')
shutil.copy2(stage / "experiments/planner_hook.rs", stage / "src/planner_hook.rs")
with (stage / "src/lib.rs").open("a") as f:
    f.write("\npub mod planner_hook;\n")
replace(stage / "src/main.rs", "    let filter = EnvFilter",
        "    aleks_torrserver_rs::planner_hook::install();\n    let filter = EnvFilter")
for name in ("bench_seek.rs", "bench_multi.rs"):
    bench = stage / "experiments" / name
    install = "    aleks_torrserver_rs::planner_hook::install();"
    if name == "bench_multi.rs":
        install = '    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { aleks_torrserver_rs::planner_hook::install(); }'
    replace(bench, "    // INSTALL_PLANNER", install)
    replace(bench, "    // CHECK_PLANNER",
            '    let (calls, pieces) = aleks_torrserver_rs::planner_hook::counters();\n'
            '    let (prep_calls, prep_ns, max_ns) = librqbit::stream_planner_preparation_stats();\n'
            '    eprintln!("planner_calls={calls} planned_pieces={pieces} prep_calls={prep_calls} prep_ns={prep_ns} max_ns={max_ns}");\n'
            '    eprintln!("planning_time_us={}", aleks_torrserver_rs::planner_hook::planning_time_us());\n'
            '    let (lock_ns, lock_max_ns) = librqbit::engine_lock_wait_stats();\n'
            '    eprintln!("engine_lock_wait_ns={lock_ns} engine_lock_max_ns={lock_max_ns}");\n'
            '    if std::env::var("ALEKS_BENCH_PLANNER").as_deref() != Ok("0") { assert!(calls > 0 && pieces > 0 && prep_calls >= calls); }')
print(f"Experimental workspace prepared at {stage}")
