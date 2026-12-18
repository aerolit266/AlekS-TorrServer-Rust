//! Bounded process telemetry. RSS growth is a signal, not proof of a leak.
use std::{collections::VecDeque, sync::{LazyLock, Mutex}, time::{Duration, SystemTime, UNIX_EPOCH}};
use serde::Serialize;

const CAPACITY: usize = 120;
static SAMPLES: LazyLock<Mutex<VecDeque<Sample>>> = LazyLock::new(|| Mutex::new(VecDeque::with_capacity(CAPACITY)));

#[derive(Clone, Serialize)]
pub struct Sample {
    pub unix_seconds: u64,
    pub resident_bytes: Option<u64>,
}

#[derive(Serialize)]
pub struct Report {
    pub samples: Vec<Sample>,
    pub resident_change_bytes: Option<i64>,
}

fn push_sample(samples: &mut VecDeque<Sample>, sample: Sample) {
    if samples.len() == CAPACITY { samples.pop_front(); }
    samples.push_back(sample);
}

#[cfg(target_os = "linux")]
fn resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    line.split_whitespace().nth(1)?.parse::<u64>().ok()?.checked_mul(1024)
}

#[cfg(not(target_os = "linux"))]
fn resident_bytes() -> Option<u64> { None }

fn sample() {
    let value = Sample {
        unix_seconds: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
        resident_bytes: resident_bytes(),
    };
    if let Ok(mut samples) = SAMPLES.lock() { push_sample(&mut samples, value); }
}

pub fn start() {
    tokio::spawn(async {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop { tick.tick().await; sample(); }
    });
}

pub fn report() -> Report {
    let samples: Vec<_> = SAMPLES.lock().map(|s| s.iter().cloned().collect()).unwrap_or_default();
    let change = samples.first().and_then(|s| s.resident_bytes)
        .zip(samples.last().and_then(|s| s.resident_bytes))
        .map(|(a, b)| (i128::from(b) - i128::from(a)).clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64);
    Report { samples, resident_change_bytes: change }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn history_stays_bounded() {
        let mut samples = VecDeque::new();
        for n in 0..(CAPACITY + 10) {
            push_sample(&mut samples, Sample { unix_seconds: n as u64, resident_bytes: Some(n as u64) });
        }
        assert_eq!(samples.len(), CAPACITY);
        assert_eq!(samples.front().unwrap().unix_seconds, 10);
    }
}
