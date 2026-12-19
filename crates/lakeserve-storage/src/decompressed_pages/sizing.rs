//! How large the decompressed pages should be: the memory they save the most time with, against
//! the compressed blocks the OS page cache would hold in it instead.
//!
//! The target is the knee of the curve of the decompression time each size would save, as
//! miniature simulations of the cache measure it (see [`super::curve`]). It stays below a ceiling
//! that halves while rereading files the OS page cache dropped (file refaults) costs more than
//! the pages save, and recovers step by step otherwise. The compressed data remains available
//! in the local file or disk block cache. Like InnoDB, trade decompression CPU against I/O.
//! New entries can temporarily raise the target within the same ceiling.
//!
//! Below the target, the knee only says that no reuse has been seen yet: a scan longer than an
//! interval reads each page once before anything reads it again. So the target holds while new
//! pages arrive, then falls towards a lower knee by a share of itself per second rather than at
//! once, and the pages a scan filled are still there when it runs again. Memory that queries need
//! is taken back by the governor and the refault ceiling, not by this decay.

use std::time::Duration;

/// A refaulted byte costs about as long to read again from NVMe as to decompress (~1 GB/s).
const REREAD_NANOS_PER_BYTE: f64 = 1.0;
/// Less than this share of a core lost per interval is noise.
const MIN_SHARE_OF_CORE: f64 = 0.002;
/// How long the target takes to fall to a lower knee, at most: it gives up this share of
/// itself per second.
const DECAY_PER_SECOND: f64 = 1.0 / 32.0;

/// What happened in one interval.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Signals {
    pub(super) interval: Duration,
    /// Decompression time the pages save per interval at their current capacity.
    pub(super) saved: f64,
    /// The smallest capacity that saves most of what the best would; zero if none saves.
    pub(super) knee: u64,
    /// Bytes of files the OS page cache dropped and read again.
    pub(super) refault_bytes: u64,
    /// The most the pages may hold now.
    pub(super) capacity: u64,
    /// Bytes of new pages budgeted during the interval.
    pub(super) filled: u64,
}

/// The target size of the cache, between a floor that keeps small hot sets and its limit.
#[derive(Debug)]
pub(super) struct Sizer {
    floor: u64,
    limit: u64,
    /// The most the target may be: halved by refaults, recovering step by step.
    ceiling: u64,
    target: u64,
}

impl Sizer {
    /// Starts at the floor, `floor` or the limit if lower.
    pub(super) fn new(floor: u64, limit: u64) -> Self {
        let floor = floor.min(limit);
        Self {
            floor,
            limit,
            ceiling: limit,
            target: floor,
        }
    }

    pub(super) fn target(&self) -> u64 {
        self.target
    }

    /// Let newly reused pages fill up to half the target. This leaves room for uneven
    /// shard occupancy and pages already hot. A refault ceiling still takes precedence.
    pub(super) fn allow_reuse(&mut self, bytes: u64) {
        self.target = self.target.max(bytes.saturating_mul(2).min(self.ceiling));
    }

    /// The target after an interval with `signals`.
    pub(super) fn update(&mut self, signals: &Signals) -> u64 {
        let noise = signals.interval.as_nanos() as f64 * MIN_SHARE_OF_CORE;
        let lost = signals.refault_bytes as f64 * REREAD_NANOS_PER_BYTE;
        self.ceiling = if lost > noise && lost > signals.saved {
            (self.ceiling.min(signals.capacity) / 2).max(self.floor)
        } else {
            (self.ceiling + self.step(self.ceiling)).min(self.limit)
        };
        // A scan still filling has not read its pages a second time yet.
        let kept = if signals.filled > 0 {
            self.target
        } else {
            (self.target as f64 * (1.0 - DECAY_PER_SECOND).powf(signals.interval.as_secs_f64()))
                as u64
        };
        self.target = signals.knee.max(kept).clamp(self.floor, self.ceiling);
        self.target
    }

    /// What the ceiling recovers by from `capacity`: a quarter of it, and at least the floor.
    fn step(&self, capacity: u64) -> u64 {
        (capacity / 4).max(self.floor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    fn second(saved: f64, knee: u64, refault_bytes: u64, capacity: u64) -> Signals {
        Signals {
            interval: Duration::from_secs(1),
            saved,
            knee,
            refault_bytes,
            capacity,
            filled: 0,
        }
    }

    #[test]
    fn local_growth_respects_the_refault_ceiling() {
        let mut sizer = Sizer::new(64 * MIB, 1024 * MIB);
        sizer.allow_reuse(u64::MAX);
        assert_eq!(sizer.target(), 1024 * MIB);
        sizer.update(&second(0.0, 0, 100 * MIB, 512 * MIB));
        sizer.allow_reuse(512 * MIB);
        assert_eq!(sizer.target(), 256 * MIB);
    }

    #[test]
    fn the_target_is_the_knee_between_the_floor_and_the_limit() {
        let mut sizer = Sizer::new(64 * MIB, 1024 * MIB);
        assert_eq!(sizer.target(), 64 * MIB);
        assert_eq!(
            sizer.update(&second(0.0, 300 * MIB, 0, 64 * MIB)),
            300 * MIB
        );
        // Without reuse the target falls towards the knee step by step, to the floor at most.
        let held = sizer.update(&second(0.0, 0, 0, 300 * MIB));
        assert!(held < 300 * MIB && held > 280 * MIB, "{held}");
        for _ in 0..600 {
            sizer.update(&second(0.0, 0, 0, held));
        }
        assert_eq!(sizer.target(), 64 * MIB);
        assert_eq!(
            sizer.update(&second(0.0, 4096 * MIB, 0, 64 * MIB)),
            1024 * MIB
        );
    }

    #[test]
    fn pages_a_long_scan_filled_outlast_the_intervals_before_it_runs_again() {
        let mut sizer = Sizer::new(64 * MIB, 16384 * MIB);
        // A thirty second scan fills a gigabyte a second and reads nothing twice.
        for _ in 0..30 {
            sizer.allow_reuse(1024 * MIB);
            sizer.update(&Signals {
                filled: 1024 * MIB,
                ..second(0.0, 0, 0, sizer.target())
            });
        }
        assert_eq!(sizer.target(), 2048 * MIB);
        // Once the scan stops, the target falls slowly.
        sizer.update(&second(0.0, 0, 0, sizer.target()));
        assert!(sizer.target() > 1900 * MIB, "{}", sizer.target());
        // Refaults still halve the ceiling at once.
        let before = sizer.target();
        sizer.update(&second(0.0, 0, 1024 * MIB, before));
        assert!(sizer.target() <= before / 2, "{}", sizer.target());
    }

    #[test]
    fn refaults_that_cost_more_than_the_pages_save_halve_the_ceiling() {
        let mut sizer = Sizer::new(64 * MIB, 1024 * MIB);
        assert_eq!(
            sizer.update(&second(1e8, 1024 * MIB, 200 * MIB, 1024 * MIB)),
            512 * MIB
        );
        for _ in 0..10 {
            sizer.update(&second(0.0, 1024 * MIB, 200 * MIB, 1024 * MIB));
        }
        assert_eq!(sizer.target(), 64 * MIB);
        // Without them the ceiling recovers by a quarter, or the floor, each interval.
        assert_eq!(
            sizer.update(&second(0.0, 1024 * MIB, 0, 64 * MIB)),
            128 * MIB
        );
        assert_eq!(
            sizer.update(&second(0.0, 1024 * MIB, 0, 128 * MIB)),
            192 * MIB
        );
        // Refaults that cost less than the pages save leave it.
        assert_eq!(
            sizer.update(&second(1e9, 1024 * MIB, 100 * MIB, 192 * MIB)),
            256 * MIB
        );
    }
}
