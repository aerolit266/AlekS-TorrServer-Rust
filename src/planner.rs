use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    error::Error,
    fmt,
    time::Duration,
};

use serde::{Deserialize, Serialize};

const MAX_QUEUE_PIECES: usize = 512;
const MAX_STREAMS: usize = 64;
const MAX_CANDIDATES: usize = 8_192;
const MAX_CANDIDATES_PER_STREAM: u64 = 2_048;
const MAX_TARGET_BUFFER_MS: u32 = 120_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlanRequest {
    pub total_length_bytes: u64,
    pub piece_length_bytes: u64,
    pub download_rate_bytes_per_sec: u64,
    #[serde(default = "default_queue_limit")]
    pub max_queue_pieces: usize,
    #[serde(default)]
    pub already_queued_bytes: u64,
    #[serde(default)]
    pub completed_pieces: Vec<u32>,
    #[serde(default)]
    pub in_flight_pieces: Vec<u32>,
    #[serde(default)]
    pub streams: Vec<StreamDemand>,
}

fn default_queue_limit() -> usize {
    64
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StreamDemand {
    pub stream_id: String,
    pub file_offset_bytes: u64,
    pub file_length_bytes: u64,
    pub playhead_bytes: u64,
    #[serde(default)]
    pub buffered_bytes: u64,
    pub bitrate_bytes_per_sec: u64,
    #[serde(default = "default_target_buffer_ms")]
    pub target_buffer_ms: u32,
}

fn default_target_buffer_ms() -> u32 {
    12_000
}

#[derive(Clone, Debug, Serialize)]
pub struct PlanResponse {
    pub planning_rate_bytes_per_sec: u64,
    pub scheduled_bytes_before_plan: u64,
    pub considered_pieces: usize,
    pub candidate_scan_truncated: bool,
    pub pieces: Vec<PlannedPiece>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlannedPiece {
    pub index: u32,
    pub length_bytes: u64,
    pub deadline_ms: u64,
    pub estimated_finish_ms: u64,
    pub slack_ms: i64,
    pub consumers: Vec<String>,
    pub urgency: &'static str,
}

#[derive(Debug)]
pub struct PlanError(String);

impl fmt::Display for PlanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for PlanError {}

#[derive(Clone, Debug)]
struct Candidate {
    deadline_ms: u64,
    consumers: Vec<String>,
}

/// Rank missing torrent pieces by predicted deadline slack across all active streams.
///
/// A piece's deadline is the earliest playback time at which any reader needs it. Its
/// estimated finish time includes bytes already queued and pieces selected earlier in
/// this plan. A negative slack means the simple throughput model predicts a late piece.
pub fn plan(request: &PlanRequest) -> Result<PlanResponse, PlanError> {
    validate(request)?;

    let piece_count = request.total_length_bytes.div_ceil(request.piece_length_bytes);
    let completed: HashSet<u32> = request.completed_pieces.iter().copied().collect();
    let in_flight: HashSet<u32> = request.in_flight_pieces.iter().copied().collect();
    let mut candidates: BTreeMap<u32, Candidate> = BTreeMap::new();
    let mut stream_ids = HashSet::new();
    let mut candidate_scan_truncated = false;

    for stream in &request.streams {
        if !stream_ids.insert(stream.stream_id.as_str()) {
            return Err(PlanError(format!("duplicate stream_id: {}", stream.stream_id)));
        }

        let file_end = stream
            .file_offset_bytes
            .checked_add(stream.file_length_bytes)
            .ok_or_else(|| PlanError("file offset and length overflow".to_owned()))?;
        let cursor = stream.file_offset_bytes + stream.playhead_bytes;
        let horizon_bytes = (u128::from(stream.bitrate_bytes_per_sec)
            * u128::from(stream.target_buffer_ms)
            / 1_000)
        .min(u128::from(u64::MAX)) as u64;
        let horizon_end = cursor.saturating_add(horizon_bytes).min(file_end);
        let buffered_end = cursor
            .saturating_add(stream.buffered_bytes)
            .min(horizon_end);

        if horizon_end <= buffered_end {
            continue;
        }

        let first_piece = buffered_end / request.piece_length_bytes;
        let last_piece = (horizon_end - 1) / request.piece_length_bytes;
        let capped_last = last_piece.min(
            first_piece.saturating_add(MAX_CANDIDATES_PER_STREAM.saturating_sub(1)),
        );
        candidate_scan_truncated |= capped_last < last_piece;

        for piece_index in first_piece..=capped_last {
            if piece_index >= piece_count || piece_index > u64::from(u32::MAX) {
                break;
            }
            let index = piece_index as u32;
            if completed.contains(&index) || in_flight.contains(&index) {
                continue;
            }

            if !candidates.contains_key(&index) && candidates.len() >= MAX_CANDIDATES {
                candidate_scan_truncated = true;
                break;
            }

            let piece_start = piece_index.saturating_mul(request.piece_length_bytes);
            let distance = piece_start.saturating_sub(cursor);
            let deadline_ms = ceil_div(
                u128::from(distance) * 1_000,
                u128::from(stream.bitrate_bytes_per_sec),
            )
            .min(u128::from(u64::MAX)) as u64;

            match candidates.get_mut(&index) {
                Some(candidate) => {
                    candidate.deadline_ms = candidate.deadline_ms.min(deadline_ms);
                    candidate.consumers.push(stream.stream_id.clone());
                }
                None => {
                    candidates.insert(
                        index,
                        Candidate {
                            deadline_ms,
                            consumers: vec![stream.stream_id.clone()],
                        },
                    );
                }
            }
        }
    }

    let considered_pieces = candidates.len();
    let mut scheduled = Vec::with_capacity(request.max_queue_pieces.min(considered_pieces));
    let mut selected = HashSet::new();
    let mut queued_bytes = request.already_queued_bytes;

    while scheduled.len() < request.max_queue_pieces {
        let mut best: Option<(u32, i128, usize, u64, u64)> = None;

        for (&index, candidate) in &candidates {
            if selected.contains(&index) {
                continue;
            }
            let piece_start = u64::from(index).saturating_mul(request.piece_length_bytes);
            let length_bytes = request
                .total_length_bytes
                .saturating_sub(piece_start)
                .min(request.piece_length_bytes);
            let finish_ms = ceil_div(
                u128::from(queued_bytes.saturating_add(length_bytes)) * 1_000,
                u128::from(request.download_rate_bytes_per_sec),
            )
            .min(u128::from(u64::MAX)) as u64;
            let slack_ms = i128::from(candidate.deadline_ms) - i128::from(finish_ms);
            let key = (
                index,
                slack_ms,
                candidate.consumers.len(),
                finish_ms,
                length_bytes,
            );

            let replace = match best {
                None => true,
                Some((best_index, best_slack, best_consumers, _, _)) => {
                    slack_ms < best_slack
                        || (slack_ms == best_slack
                            && (candidate.consumers.len() > best_consumers
                                || (candidate.consumers.len() == best_consumers
                                    && index < best_index)))
                }
            };
            if replace {
                best = Some(key);
            }
        }

        let Some((index, slack, _, finish_ms, length_bytes)) = best else {
            break;
        };
        let candidate = &candidates[&index];
        let slack_ms = slack.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        let urgency = if slack_ms < 0 {
            "critical"
        } else if slack_ms < 2_000 {
            "soon"
        } else {
            "ahead"
        };

        scheduled.push(PlannedPiece {
            index,
            length_bytes,
            deadline_ms: candidate.deadline_ms,
            estimated_finish_ms: finish_ms,
            slack_ms,
            consumers: candidate.consumers.clone(),
            urgency,
        });
        selected.insert(index);
        queued_bytes = queued_bytes.saturating_add(length_bytes);
    }

    Ok(PlanResponse {
        planning_rate_bytes_per_sec: request.download_rate_bytes_per_sec,
        scheduled_bytes_before_plan: request.already_queued_bytes,
        considered_pieces,
        candidate_scan_truncated,
        pieces: scheduled,
    })
}

fn validate(request: &PlanRequest) -> Result<(), PlanError> {
    if request.total_length_bytes == 0 {
        return Err(PlanError("total_length_bytes must be greater than zero".to_owned()));
    }
    if request.piece_length_bytes == 0 {
        return Err(PlanError("piece_length_bytes must be greater than zero".to_owned()));
    }
    if request.download_rate_bytes_per_sec == 0 {
        return Err(PlanError("download_rate_bytes_per_sec must be greater than zero".to_owned()));
    }
    if request.max_queue_pieces == 0 || request.max_queue_pieces > MAX_QUEUE_PIECES {
        return Err(PlanError(format!(
            "max_queue_pieces must be between 1 and {MAX_QUEUE_PIECES}"
        )));
    }
    if request.streams.len() > MAX_STREAMS {
        return Err(PlanError(format!("at most {MAX_STREAMS} streams are supported")));
    }

    let piece_count = request.total_length_bytes.div_ceil(request.piece_length_bytes);
    if piece_count > u64::from(u32::MAX) + 1 {
        return Err(PlanError("torrent has more pieces than the planner index supports".to_owned()));
    }

    let mut ids = HashSet::new();
    for stream in &request.streams {
        if stream.stream_id.is_empty() || stream.stream_id.len() > 128 {
            return Err(PlanError("stream_id must contain 1 to 128 bytes".to_owned()));
        }
        if !ids.insert(stream.stream_id.as_str()) {
            return Err(PlanError(format!("duplicate stream_id: {}", stream.stream_id)));
        }
        let file_end = stream
            .file_offset_bytes
            .checked_add(stream.file_length_bytes)
            .ok_or_else(|| PlanError("file offset and length overflow".to_owned()))?;
        if stream.file_length_bytes == 0 || file_end > request.total_length_bytes {
            return Err(PlanError(format!(
                "stream {} points outside the torrent layout",
                stream.stream_id
            )));
        }
        if stream.playhead_bytes > stream.file_length_bytes {
            return Err(PlanError(format!(
                "playhead for stream {} exceeds its file length",
                stream.stream_id
            )));
        }
        if stream.bitrate_bytes_per_sec == 0 {
            return Err(PlanError(format!(
                "bitrate_bytes_per_sec for stream {} must be greater than zero",
                stream.stream_id
            )));
        }
        if stream.target_buffer_ms == 0 || stream.target_buffer_ms > MAX_TARGET_BUFFER_MS {
            return Err(PlanError(format!(
                "target_buffer_ms for stream {} must be between 1 and {MAX_TARGET_BUFFER_MS}",
                stream.stream_id
            )));
        }
    }
    Ok(())
}

fn ceil_div(numerator: u128, denominator: u128) -> u128 {
    if denominator == 0 {
        return u128::MAX;
    }
    numerator / denominator + u128::from(numerator % denominator != 0)
}

/// Conservative download-rate estimate for the scheduler.
///
/// The estimate uses the rolling 20th-percentile rate with a 1/4 smoothing step.
/// It remains unavailable until three elapsed-time samples have arrived; idle samples are zero.
#[derive(Clone, Debug)]
pub struct RateEstimator {
    capacity: usize,
    samples: VecDeque<u64>,
    smoothed_bps: Option<u64>,
}

impl Default for RateEstimator {
    fn default() -> Self {
        Self::new(32)
    }
}

impl RateEstimator {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.clamp(3, 256),
            samples: VecDeque::new(),
            smoothed_bps: None,
        }
    }

    pub fn record(&mut self, bytes: u64, elapsed: Duration) -> Option<u64> {
        let nanos = elapsed.as_nanos();
        if nanos == 0 {
            return self.estimate_bytes_per_sec();
        }

        let rate = (u128::from(bytes) * 1_000_000_000 / nanos).min(u128::from(u64::MAX)) as u64;
        self.samples.push_back(rate);
        while self.samples.len() > self.capacity {
            self.samples.pop_front();
        }

        if self.samples.len() >= 3 {
            let mut ordered: Vec<u64> = self.samples.iter().copied().collect();
            ordered.sort_unstable();
            let conservative = ordered[(ordered.len() - 1) / 5];
            self.smoothed_bps = Some(match self.smoothed_bps {
                Some(previous) => ((u128::from(previous) * 3 + u128::from(conservative)) / 4) as u64,
                None => conservative,
            });
        }
        self.estimate_bytes_per_sec()
    }

    pub fn estimate_bytes_per_sec(&self) -> Option<u64> {
        self.smoothed_bps
    }
}

#[cfg(test)]
mod rate_tests {
    use super::*;

    #[test]
    fn idle_samples_reduce_estimate() {
        let mut rate = RateEstimator::new(3);
        for _ in 0..3 { rate.record(1000, Duration::from_secs(1)); }
        for _ in 0..8 { rate.record(0, Duration::from_secs(1)); }
        assert!(rate.estimate_bytes_per_sec().unwrap() < 200);
    }

    #[test]
    fn smoothing_preserves_large_values() {
        let mut rate = RateEstimator::new(3);
        for _ in 0..8 { rate.record(u64::MAX, Duration::from_secs(1)); }
        assert_eq!(rate.estimate_bytes_per_sec(), Some(u64::MAX));
    }
}
pub fn adaptive_horizon(bitrate:u64,goodput:u64,budget:u64,piece:u64)->u64 {
 if piece==0 || budget<piece || bitrate==0{return 0}
 let seconds=if goodput<bitrate{45}else if goodput/2<bitrate{30}else{18};
 let ahead=budget.saturating_sub((budget/4).min(piece.saturating_mul(2)));
 let target=bitrate.saturating_mul(seconds).min(ahead);
 (target/piece)*piece
}
#[cfg(test)]
mod horizon_tests {
 use super::*;
 #[test]fn four_k(){assert_eq!(adaptive_horizon(12_500_000,25_000_000,256<<20,1<<20),214<<20);}
 #[test]fn pressure(){assert!(adaptive_horizon(12_500_000,5_000_000,256<<20,1<<20)>adaptive_horizon(12_500_000,30_000_000,256<<20,1<<20));}
 #[test]fn bounds(){for b in 0..10000{assert!(adaptive_horizon(u64::MAX,0,b,1024)<=b);}assert_eq!(adaptive_horizon(1,1,100,0),0);}
}
