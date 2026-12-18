//! Experimental adapter for the locally patched librqbit stream queue.
use std::sync::atomic::{AtomicU64, Ordering};
use crate::planner::{plan, PlanRequest, StreamDemand};

static CALLS: AtomicU64 = AtomicU64::new(0);
static PIECES: AtomicU64 = AtomicU64::new(0);
static PLAN_NS: AtomicU64 = AtomicU64::new(0);

pub fn install() {
    librqbit::set_stream_priority_planner(rank);
}

pub fn counters() -> (u64, u64) {
    (CALLS.load(Ordering::Relaxed), PIECES.load(Ordering::Relaxed))
}

pub fn planning_time_us() -> u64 {
    PLAN_NS.load(Ordering::Relaxed) / 1_000
}

fn rank(total: u64, piece: u64, windows: &[(u64, u64)], have: &[u32], inflight: &[u32]) -> Vec<u32> {
    let started = std::time::Instant::now();
    CALLS.fetch_add(1, Ordering::Relaxed);
    // Nominal rates until live per-reader bitrate and throughput are available.
    let streams = windows.iter().take(64).enumerate()
        .filter(|(_, (start, end))| start < end && *end <= total)
        .map(|(i, &(start, end))| StreamDemand {
            stream_id: i.to_string(), file_offset_bytes: 0, file_length_bytes: end,
            playhead_bytes: start, buffered_bytes: 0,
            bitrate_bytes_per_sec: 1_048_576, target_buffer_ms: 4_000,
        }).collect();
    let request = PlanRequest {
        total_length_bytes: total, piece_length_bytes: piece,
        download_rate_bytes_per_sec: 4_194_304, max_queue_pieces: 16,
        already_queued_bytes: (inflight.len() as u64).saturating_mul(piece),
        completed_pieces: have.to_vec(), in_flight_pieces: inflight.to_vec(), streams,
    };
    let pieces: Vec<u32> = plan(&request).map(|p| p.pieces.into_iter().map(|p| p.index).collect())
        .unwrap_or_default();
    PIECES.fetch_add(pieces.len() as u64, Ordering::Relaxed);
    PLAN_NS.fetch_add(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
    pieces
}

#[cfg(test)]
mod tests {
    use super::rank;

    #[test]
    fn skips_completed_and_inflight_pieces() {
        let pieces = rank(16 << 20, 256 << 10, &[(0, 16 << 20)], &[0, 1], &[2, 3]);
        assert_eq!(pieces.first(), Some(&4));
        assert!(pieces.iter().all(|p| *p >= 4 && *p < 16));
    }

    #[test]
    fn empty_windows_produce_no_work() {
        assert!(rank(16 << 20, 256 << 10, &[], &[], &[]).is_empty());
    }
}
