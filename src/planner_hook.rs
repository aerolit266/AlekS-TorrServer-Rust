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

fn hybrid_bypass(rate:u64, streams:usize, bitrate:u64)->bool {
    streams == 0 || rate >= bitrate.saturating_mul(streams as u64).saturating_mul(2)
}
fn rank(total: u64, piece: u64, windows: &[(u64, u64)], have: &[u32], inflight: &[u32], rate: u64) -> Vec<u32> {
    if std::env::var("ALEKS_HYBRID").as_deref()==Ok("1") && hybrid_bypass(rate,windows.len(),12_500_000) {
        return Vec::new();
    }
    let started = std::time::Instant::now();
    CALLS.fetch_add(1, Ordering::Relaxed);
    // Nominal rates until live per-reader bitrate and throughput are available.
    let bitrate = 12_500_000u64; let rate = rate.max(1); let horizon = crate::planner::adaptive_horizon(bitrate,rate,256*1024*1024,piece); let streams = windows.iter().take(64).enumerate()
        .filter(|(_, (start, end))| start < end && *end <= total)
        .map(|(i, &(start, end))| StreamDemand {
            stream_id: i.to_string(), file_offset_bytes: 0, file_length_bytes: end,
            playhead_bytes: start, buffered_bytes: 0,
            bitrate_bytes_per_sec: bitrate, target_buffer_ms: ((horizon as u128 * 1000 / bitrate as u128).clamp(1,120000)) as u32,
        }).collect();
    let request = PlanRequest {
        total_length_bytes: total, piece_length_bytes: piece,
        download_rate_bytes_per_sec: rate, max_queue_pieces: 16,
        already_queued_bytes: (inflight.len() as u64).saturating_mul(piece),
        completed_pieces: have.to_vec(), in_flight_pieces: inflight.to_vec(), streams,
    };
    let mut urgent = Vec::new();
    for &(start,end) in windows.iter().take(64) {
        if piece == 0 || start >= end { continue; }
        for n in (start/piece)..end.div_ceil(piece).min((start/piece).saturating_add(2048)) {
            let Ok(n)=u32::try_from(n) else { break; };
            if have.contains(&n) || inflight.contains(&n) { continue; }
            if !urgent.contains(&n) { urgent.push(n); }
            break;
        }
    }
    let pieces: Vec<u32> = plan(&request).map(|p| p.pieces.into_iter().map(|p| p.index).collect())
        .unwrap_or_default();
    for n in pieces {
        if !urgent.contains(&n) { urgent.push(n); }
    }
    urgent.truncate(64);
    let pieces = urgent;
    PIECES.fetch_add(pieces.len() as u64, Ordering::Relaxed);
    PLAN_NS.fetch_add(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
    pieces
}

#[cfg(test)]
mod tests {
    use super::{rank,hybrid_bypass};
    #[test] fn hybrid_thresholds(){
        assert!(hybrid_bypass(50_000_000,2,12_500_000));
        assert!(!hybrid_bypass(49_999_999,2,12_500_000));
        assert!(hybrid_bypass(0,0,12_500_000));
        assert!(!hybrid_bypass(1,64,u64::MAX));
    }

    #[test]
    fn skips_completed_and_inflight_pieces() {
        let pieces = rank(16 << 20, 256 << 10, &[(0, 16 << 20)], &[0, 1], &[2, 3], 25_000_000);
        assert_eq!(pieces.first(), Some(&4));
        assert!(pieces.iter().all(|p| *p >= 4 && *p < 64));
    }

    #[test]
    fn empty_windows_produce_no_work() {
        assert!(rank(16 << 20, 256 << 10, &[], &[], &[], 25_000_000).is_empty());
    }
}
