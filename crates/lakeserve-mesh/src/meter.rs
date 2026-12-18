//! How much a producer has queued on connections and not yet written, and how fast those
//! connections drain it while it waits: what a producer needs to tell when bytes it would send now
//! would reach their reader.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The least time over which a rate is measured: written bytes come in batches, and a shorter
/// window would measure the batches rather than the link.
const WINDOW: Duration = Duration::from_millis(20);

/// How long a measured rate stands without a new one: a link not backlogged since may have changed.
const STALE: Duration = Duration::from_secs(5);

/// The weight of a new measurement in the rate.
const NEW_WEIGHT: f64 = 0.3;

/// The bytes that streams metered by it ([`crate::StreamSender::meter`]) queued on their
/// connections and that the connections have not written yet, and the rate at which the
/// connections wrote them while some waited. With a socket that keeps few unsent bytes, as a
/// metered connection's does, written is close to sent, and the rate is what the path to the
/// reader gives these streams. Shared by the connections to one peer, it measures the path to it.
#[derive(Debug, Default)]
pub struct SendMeter {
    queued: AtomicU64,
    rate: Mutex<Rate>,
}

#[derive(Debug, Default)]
struct Rate {
    /// Since when bytes have waited without a break, and what was written since.
    window: Option<(Instant, u64)>,
    /// Bytes a second, and when last measured.
    measured: Option<(f64, Instant)>,
}

impl SendMeter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bytes queued and not yet written.
    pub fn backlog(&self) -> u64 {
        self.queued.load(Ordering::Relaxed)
    }

    /// The bytes a second that the connections wrote while bytes waited, if measured lately.
    pub fn drain_rate(&self, now: Instant) -> Option<f64> {
        let rate = self.rate();
        rate.measured
            .filter(|&(_, at)| now.saturating_duration_since(at) <= STALE)
            .map(|(rate, _)| rate)
    }

    pub(crate) fn queue(&self, bytes: u64) {
        self.queued.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Bytes dropped unwritten, as when their connection closed.
    pub(crate) fn drop_queued(&self, bytes: u64) {
        self.queued.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// Bytes a connection wrote at `now`.
    pub(crate) fn written(&self, bytes: u64, now: Instant) {
        let left = self.queued.fetch_sub(bytes, Ordering::Relaxed) - bytes;
        let mut rate = self.rate();
        match &mut rate.window {
            // A wait begins: its rate counts the bytes written after this write.
            None => rate.window = Some((now, 0)),
            Some((since, written)) => {
                *written += bytes;
                let elapsed = now.saturating_duration_since(*since);
                if elapsed >= WINDOW {
                    let sample = *written as f64 / elapsed.as_secs_f64();
                    rate.window = Some((now, 0));
                    rate.measured = Some(match rate.measured {
                        Some((old, at)) if now.saturating_duration_since(at) <= STALE => {
                            (old + NEW_WEIGHT * (sample - old), now)
                        }
                        _ => (sample, now),
                    });
                }
            }
        }
        // Nothing waits: the connections were not held back until more is queued.
        if left == 0 {
            rate.window = None;
        }
    }

    fn rate(&self) -> std::sync::MutexGuard<'_, Rate> {
        self.rate.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The bytes of a queued frame that a meter counts until the frame is written, or dropped unwritten.
/// A copy of the frame is not counted.
#[derive(Debug, Default)]
pub(crate) struct Charge(Option<(Arc<SendMeter>, u64)>);

impl Charge {
    pub(crate) fn new(meter: &Arc<SendMeter>, bytes: u64) -> Self {
        meter.queue(bytes);
        Self(Some((Arc::clone(meter), bytes)))
    }

    pub(crate) fn is_some(&self) -> bool {
        self.0.is_some()
    }

    /// The frame was written at `now`.
    pub(crate) fn written(&mut self, now: Instant) {
        if let Some((meter, bytes)) = self.0.take() {
            meter.written(bytes, now);
        }
    }
}

impl Clone for Charge {
    fn clone(&self) -> Self {
        Self(None)
    }
}

impl PartialEq for Charge {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Charge {}

impl Drop for Charge {
    fn drop(&mut self) {
        if let Some((meter, bytes)) = self.0.take() {
            meter.drop_queued(bytes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rate_is_measured_only_while_bytes_wait() {
        let meter = SendMeter::new();
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);
        // A write that empties the queue measures nothing.
        meter.queue(1000);
        meter.written(1000, at(0));
        assert_eq!(meter.backlog(), 0);
        assert_eq!(meter.drain_rate(at(0)), None);
        // 10 MB queued, 1 MB written each 10 ms: 100 MB/s.
        meter.queue(10_000_000);
        for ms in 0..5 {
            meter.written(1_000_000, at(100 + 10 * ms));
        }
        let rate = meter.drain_rate(at(140)).unwrap_or_default();
        assert!((rate - 100e6).abs() < 1e3, "{rate}");
        assert_eq!(meter.backlog(), 5_000_000);
        // An idle gap between waits is not measured.
        meter.written(5_000_000, at(150));
        meter.queue(2_000_000);
        meter.written(1_000_000, at(1_000));
        meter.written(1_000_000, at(1_010));
        let rate = meter.drain_rate(at(1_010)).unwrap_or_default();
        assert!((rate - 100e6).abs() < 1e3, "{rate}");
        // A rate not measured for a while is forgotten.
        assert_eq!(meter.drain_rate(at(1_010) + STALE * 2), None);
    }

    #[test]
    fn a_frame_counts_until_written_or_dropped_and_a_copy_not_at_all() {
        let meter = Arc::new(SendMeter::new());
        let mut written = Charge::new(&meter, 100);
        let dropped = Charge::new(&meter, 200);
        let copy = dropped.clone();
        assert_eq!(meter.backlog(), 300);
        written.written(Instant::now());
        drop(written);
        assert_eq!(meter.backlog(), 200);
        drop(copy);
        assert_eq!(meter.backlog(), 200);
        drop(dropped);
        assert_eq!(meter.backlog(), 0);
    }
}
