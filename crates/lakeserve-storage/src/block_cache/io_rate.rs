//! What the object store's reads take: the latency to the first byte of a GET and the rate at
//! which the cache's fetches deliver bytes. Scans keep in flight what the two make: as many bytes
//! as the store delivers in the time a request waits for its first, twice over, as TCP's BBR keeps
//! twice its bottleneck bandwidth times its minimum round trip in flight. The rate a scan measures
//! is what its depth allowed, so the gain lets the depth grow until the store, not the depth,
//! bounds the rate.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long a measurement stands: the least latency and the greatest rate of this window.
const WINDOW: Duration = Duration::from_secs(10);
/// The interval over which completed fetches make a rate.
const RATE_INTERVAL: Duration = Duration::from_millis(200);
/// The bytes in flight over the bandwidth-delay product.
const GAIN: f64 = 2.0;
/// The latest first-byte latencies kept for their distribution, within the window.
const SAMPLES: usize = 256;

/// The latency and rate of the reads of one process's block cache.
#[derive(Debug, Default)]
pub struct IoRate {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The least latency to a first byte of the window, and when it was measured.
    latency: Option<(Duration, Instant)>,
    /// The fetches that completed in the last interval: when, and their bytes.
    completed: VecDeque<(Instant, u64)>,
    completed_bytes: u64,
    /// The greatest rate of the window, in bytes per second, and when it was measured.
    rate: Option<(f64, Instant)>,
    /// The latest latencies to a first byte, and when each was measured.
    samples: VecDeque<(Duration, Instant)>,
}

impl IoRate {
    /// Records that a request waited `latency` for its first byte.
    pub fn latency(&self, latency: Duration, now: Instant) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let stale =
            |(least, at): (Duration, Instant)| latency <= least || now.duration_since(at) > WINDOW;
        if state.latency.is_none_or(stale) {
            state.latency = Some((latency, now));
        }
        if state.samples.len() == SAMPLES {
            state.samples.pop_front();
        }
        state.samples.push_back((latency, now));
    }

    /// The `q` quantile of the latencies to a first byte measured lately: of the latest
    /// [`SAMPLES`] within the window, if any.
    pub fn first_byte_quantile(&self, q: f64) -> Option<Duration> {
        self.quantile_after(q, 1)
    }

    pub(super) fn quantile_after(&self, q: f64, samples: usize) -> Option<Duration> {
        let state = self.state.lock().ok()?;
        let now = Instant::now();
        let mut recent: Vec<Duration> = (state.samples.iter())
            .filter(|&&(_, at)| now.saturating_duration_since(at) <= WINDOW)
            .map(|&(latency, _)| latency)
            .collect();
        if recent.len() < samples.max(1) {
            return None;
        }
        let rank = ((recent.len() - 1) as f64 * q.clamp(0.0, 1.0)).round() as usize;
        Some(*recent.select_nth_unstable(rank).1)
    }

    /// Records that a fetch delivered `bytes` at `now`.
    pub fn delivered(&self, bytes: u64, now: Instant) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let state = &mut *state;
        state.completed.push_back((now, bytes));
        state.completed_bytes += bytes;
        let first = loop {
            let Some(&(at, bytes)) = state.completed.front() else {
                return;
            };
            if now.duration_since(at) <= RATE_INTERVAL {
                break at;
            }
            state.completed.pop_front();
            state.completed_bytes -= bytes;
        };
        // A rate over less than the interval would count a burst as a sustained rate.
        let span = now.duration_since(first).max(RATE_INTERVAL);
        let rate = state.completed_bytes as f64 / span.as_secs_f64();
        let stale =
            |(greatest, at): (f64, Instant)| rate >= greatest || now.duration_since(at) > WINDOW;
        if state.rate.is_none_or(stale) {
            state.rate = Some((rate, now));
        }
    }

    /// The bytes that scans keep in flight: twice the greatest rate times the least latency,
    /// at least `floor`, which also stands before anything was measured, and at most `cap`.
    pub fn bytes_in_flight(&self, floor: u64, cap: u64) -> u64 {
        let Ok(state) = self.state.lock() else {
            return floor.min(cap);
        };
        let product = match (state.rate, state.latency) {
            (Some((rate, _)), Some((latency, _))) => GAIN * rate * latency.as_secs_f64(),
            _ => 0.0,
        };
        (product as u64).max(floor).min(cap.max(floor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_target_starts_at_the_floor_and_follows_rate_times_latency() {
        let io = IoRate::default();
        let start = Instant::now();
        assert_eq!(io.bytes_in_flight(32 << 20, 128 << 20), 32 << 20);
        // 60 ms to a first byte, and 2 MiB delivered every 10 ms: 200 MiB/s.
        io.latency(Duration::from_millis(80), start);
        io.latency(Duration::from_millis(60), start);
        for i in 1..=40 {
            io.delivered(2 << 20, start + Duration::from_millis(10 * i));
        }
        // Twice about 200 MiB/s times 60 ms: about 24 MiB, under the floor.
        let measured = io.bytes_in_flight(16 << 20, 128 << 20);
        assert!((24 << 20..27 << 20).contains(&measured), "{measured}");
        assert_eq!(io.bytes_in_flight(32 << 20, 128 << 20), 32 << 20);
        // At most the cap.
        assert_eq!(io.bytes_in_flight(1 << 20, 8 << 20), 8 << 20);
    }

    #[test]
    fn quantiles_of_first_byte_latency_come_from_the_latest_samples() {
        let io = IoRate::default();
        assert_eq!(io.first_byte_quantile(0.5), None);
        assert_eq!(io.quantile_after(0.5, 8), None);
        let now = Instant::now();
        for ms in 1..=100 {
            io.latency(Duration::from_millis(ms), now);
        }
        assert_eq!(io.first_byte_quantile(0.5), Some(Duration::from_millis(51)));
        assert_eq!(io.quantile_after(0.5, 8), Some(Duration::from_millis(51)));
        assert_eq!(
            io.first_byte_quantile(0.95),
            Some(Duration::from_millis(95))
        );
        assert_eq!(io.first_byte_quantile(0.0), Some(Duration::from_millis(1)));
        // Only the latest are kept.
        for _ in 0..SAMPLES {
            io.latency(Duration::from_millis(7), now);
        }
        assert_eq!(io.first_byte_quantile(0.95), Some(Duration::from_millis(7)));
    }

    #[test]
    fn measurements_expire_with_the_window() {
        let io = IoRate::default();
        let start = Instant::now();
        io.latency(Duration::from_millis(5), start);
        for i in 1..=40 {
            io.delivered(8 << 20, start + Duration::from_millis(10 * i));
        }
        let fast = io.bytes_in_flight(0, u64::MAX);
        // Later, slower: the window's measurements replace the old ones once they expire.
        let later = start + WINDOW + Duration::from_secs(1);
        io.latency(Duration::from_millis(50), later);
        io.delivered(1 << 20, later);
        io.delivered(1 << 20, later + RATE_INTERVAL);
        let slow = io.bytes_in_flight(0, u64::MAX);
        assert!(slow != fast, "{slow} {fast}");
    }
}
