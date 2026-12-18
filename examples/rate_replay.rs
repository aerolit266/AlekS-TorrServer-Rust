//! Replay deterministic throughput traces, predicting the next one-second interval.
use aleks_torrserver_rs::planner::RateEstimator;
use std::time::Duration;

const MIB: u64 = 1 << 20;
fn main() {
    let traces: Vec<(&str, Vec<u64>)> = vec![
        ("steady", vec![4 * MIB; 40]),
        ("step_down", (0..40).map(|i| if i < 16 { 4 * MIB } else { MIB / 2 }).collect()),
        ("recovery", (0..40).map(|i| if i < 16 { MIB / 2 } else { 4 * MIB }).collect()),
        ("outage", (0..40).map(|i| if (16..22).contains(&i) { 0 } else { 4 * MIB }).collect()),
        ("bursty", (0..40).map(|i| [MIB, 7 * MIB, 2 * MIB, 6 * MIB][i % 4]).collect()),
    ];
    println!("trace,samples,static_mae_bps,adaptive_mae_bps,static_over_bps,adaptive_over_bps");
    for (name, rates) in traces {
        let mut estimator = RateEstimator::default();
        let (mut count, mut fixed_err, mut adaptive_err, mut fixed_over, mut adaptive_over) =
            (0u64, 0u128, 0u128, 0u128, 0u128);
        for actual in rates {
            if let Some(prediction) = estimator.estimate_bytes_per_sec() {
                count += 1;
                fixed_err += u128::from((4 * MIB).abs_diff(actual));
                adaptive_err += u128::from(prediction.abs_diff(actual));
                fixed_over += u128::from((4 * MIB).saturating_sub(actual));
                adaptive_over += u128::from(prediction.saturating_sub(actual));
            }
            estimator.record(actual, Duration::from_secs(1));
        }
        println!("{name},{count},{},{},{},{}", fixed_err / u128::from(count),
            adaptive_err / u128::from(count), fixed_over / u128::from(count),
            adaptive_over / u128::from(count));
    }
}
