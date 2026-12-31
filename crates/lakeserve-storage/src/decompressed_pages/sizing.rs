//! How large the decompressed pages should be: the memory they save the most time with, against
//! the compressed blocks the OS page cache would hold in it instead.
//!
//! The target is the knee of the curve of the decompression time each size would save, as
//! miniature simulations of the cache measure it (see [`super::curve`]). It stays below a ceiling
//! that halves while rereading files the OS page cache dropped (file refaults) costs more than
//! the pages save, and recovers step by step otherwise. The compressed data remains available
//! in the local file or disk block cache. Like InnoDB, trade decompression CPU against I/O.
//! New entries can temporarily raise the target within the same ceiling.

use std::time::Duration;

/// A refaulted byte costs about as long to read again from NVMe as to decompress (~1 GB/s).
const REREAD_NANOS_PER_BYTE: f64 = 1.0;
/// Less than this share of a core lost per interval is noise.
const MIN_SHARE_OF_CORE: f64 = 0.002;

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
        self.target = signals.knee.clamp(self.floor, self.ceiling);
        self.target
    }

    /// What the ceiling recovers by from `capacity`: a quarter of it, and at least the floor.
    fn step(&self, capacity: u64) -> u64 {
        (capacity / 4).max(self.floor)
    }
}

/// A byte of a file costs about this long to read again from a cloud disk (125 MB/s). A faster one
/// costs less, and then the batches give way earlier than they need to.
const CLOUD_REREAD_NANOS_PER_BYTE: f64 = 8.0;
/// Rereads that take less than this share of a core are no reason to give way.
const TOLERATED_SHARE_OF_CORE: f64 = 0.05;
/// How long the cache stays below a size that made the OS drop files, at first and at most.
const FIRST_WAIT: Duration = Duration::from_secs(10);
const LONGEST_WAIT: Duration = Duration::from_secs(600);
/// How long the cache leaves alone what queries took back of its memory.
const LEFT_TO_QUERIES: Duration = Duration::from_secs(30);

/// How much of the memory beside the OS page cache decoded batches may take: all, until the OS
/// drops files for it that are read again and cost more than the batches save.
///
/// It then halves, and stays below the size where that began. It tries more after a while, and
/// waits twice as long after each time that fails: files that it pushed out are slow to come
/// back, and a scan between two tries should not pay for it every time.
///
/// The upper half of its limit is for memory that no query asks for. What queries take back of
/// that, it leaves to them for a while: queries that run at once would take it again and again,
/// and to fill it costs more each time than its batches save until then.
#[derive(Debug)]
pub(super) struct Ceiling {
    floor: u64,
    limit: u64,
    capacity: u64,
    /// The bytes held when rereads last began to cost too much.
    too_much: Option<u64>,
    /// How long to stay below that.
    wait: Duration,
    /// How long rereads have cost little.
    quiet: Duration,
    /// The most that queries have left it lately, and how long ago they last took memory back.
    left: Option<(u64, Duration)>,
}

impl Ceiling {
    pub(super) fn new(floor: u64, limit: u64) -> Self {
        Self {
            floor: floor.min(limit),
            limit,
            capacity: limit,
            too_much: None,
            wait: FIRST_WAIT,
            quiet: Duration::ZERO,
            left: None,
        }
    }

    pub(super) fn capacity(&self) -> u64 {
        match self.left {
            Some((left, _)) => self.capacity.min(left),
            None => self.capacity,
        }
    }

    /// Takes note of queries that took memory back and left it `left` bytes.
    pub(super) fn give(&mut self, left: u64) {
        let least = self.left.map_or(self.limit, |(least, _)| least);
        let left = left.max(self.limit / 2).min(least);
        self.left = Some((left, Duration::ZERO));
    }

    /// Takes note of an interval in which hits saved `saved` nanoseconds and `refault_bytes` of
    /// files were read again, with `held` bytes held at its end.
    pub(super) fn update(&mut self, interval: Duration, saved: f64, refault_bytes: u64, held: u64) {
        self.left = self
            .left
            .map(|(left, ago)| (left, ago + interval))
            .filter(|(_, ago)| *ago < LEFT_TO_QUERIES);
        let tolerated = interval.as_nanos() as f64 * TOLERATED_SHARE_OF_CORE;
        let lost = refault_bytes as f64 * CLOUD_REREAD_NANOS_PER_BYTE;
        if lost > tolerated && lost > saved {
            if held <= self.floor {
                // Something else takes the memory: there is nothing to give, nor to blame.
                self.quiet = Duration::ZERO;
                return;
            }
            let held = held.min(self.capacity);
            if self.too_much.is_none() {
                self.too_much = Some(held);
            } else if self.quiet >= self.wait {
                // It had tried more again.
                self.too_much = Some(held);
                self.wait = (self.wait * 2).min(LONGEST_WAIT);
            } else {
                // Still too much, or already less than thought.
                self.too_much = self.too_much.map(|size| size.min(held));
            }
            self.quiet = Duration::ZERO;
            self.capacity = (held / 2).max(self.floor);
            return;
        }
        self.quiet += interval;
        if self.quiet >= self.wait * 4 {
            // More was fine for long enough: forget the past.
            self.too_much = None;
            self.wait = FIRST_WAIT;
        }
        let most = match self.too_much {
            Some(size) if self.quiet < self.wait => (size / 4 * 3).max(self.floor),
            _ => self.limit,
        };
        let step = (self.capacity / 4).max(self.floor);
        self.capacity = self
            .capacity
            .max((self.capacity + step).min(most))
            .min(self.limit);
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
        assert_eq!(sizer.update(&second(0.0, 0, 0, 300 * MIB)), 64 * MIB);
        assert_eq!(
            sizer.update(&second(0.0, 4096 * MIB, 0, 64 * MIB)),
            1024 * MIB
        );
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

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn batches_give_way_to_files_and_do_not_come_right_back() {
        let mut ceiling = Ceiling::new(64 * MIB, 4096 * MIB);
        assert_eq!(ceiling.capacity(), 4096 * MIB);
        // Rereads that cost less than the hits save, or next to nothing, are fine.
        ceiling.update(SECOND, 2e9, 100 * MIB, 3000 * MIB);
        ceiling.update(SECOND, 0.0, MIB, 3000 * MIB);
        assert_eq!(ceiling.capacity(), 4096 * MIB);
        ceiling.update(SECOND, 1e8, 100 * MIB, 2048 * MIB);
        assert_eq!(ceiling.capacity(), 1024 * MIB);
        // It comes back to three quarters of what was too much, and no further for a while.
        let mut capacities = vec![];
        for _ in 0..9 {
            ceiling.update(SECOND, 0.0, 0, 1024 * MIB);
            capacities.push(ceiling.capacity() / MIB);
        }
        assert_eq!(capacities[..3], [1280, 1536, 1536]);
        assert_eq!(capacities[8], 1536);
        ceiling.update(SECOND, 0.0, 0, 1536 * MIB);
        assert_eq!(ceiling.capacity(), 1920 * MIB);
        // That is too much again: it now waits twice as long.
        ceiling.update(SECOND, 0.0, 100 * MIB, 1920 * MIB);
        assert_eq!(ceiling.capacity(), 960 * MIB);
        for _ in 0..19 {
            ceiling.update(SECOND, 0.0, 0, 960 * MIB);
            assert!(ceiling.capacity() <= 1440 * MIB);
        }
        // From then on it grows, and with nothing reread for long it forgets.
        for _ in 0..70 {
            ceiling.update(SECOND, 0.0, 0, 1440 * MIB);
        }
        assert_eq!(ceiling.capacity(), 4096 * MIB);
        assert_eq!(ceiling.wait, FIRST_WAIT);
        assert_eq!(ceiling.too_much, None);
    }

    #[test]
    fn memory_that_queries_took_back_is_left_to_them_for_a_while() {
        let mut ceiling = Ceiling::new(64 * MIB, 4096 * MIB);
        let quiet = |ceiling: &mut Ceiling, seconds: u32| {
            for _ in 0..seconds {
                ceiling.update(SECOND, 0.0, 0, 3000 * MIB);
            }
        };
        ceiling.give(3000 * MIB);
        assert_eq!(ceiling.capacity(), 3000 * MIB);
        quiet(&mut ceiling, 29);
        assert_eq!(ceiling.capacity(), 3000 * MIB);
        // More was left the next time, which starts the time anew.
        ceiling.give(3500 * MIB);
        quiet(&mut ceiling, 29);
        assert_eq!(ceiling.capacity(), 3000 * MIB);
        quiet(&mut ceiling, 1);
        assert_eq!(ceiling.capacity(), 4096 * MIB);
        // The lower half of the limit it fills again at once, as far as queries let it.
        ceiling.give(100 * MIB);
        assert_eq!(ceiling.capacity(), 2048 * MIB);
    }

    #[test]
    fn batches_shrink_to_the_floor_while_files_are_reread() {
        let mut ceiling = Ceiling::new(64 * MIB, 4096 * MIB);
        for _ in 0..10 {
            let held = ceiling.capacity();
            ceiling.update(SECOND, 0.0, 200 * MIB, held);
        }
        assert_eq!(ceiling.capacity(), 64 * MIB);
        // One long spell counts once.
        assert_eq!(ceiling.wait, FIRST_WAIT);
        // 128 MiB were still too much.
        for _ in 0..9 {
            ceiling.update(SECOND, 0.0, 0, 64 * MIB);
        }
        assert_eq!(ceiling.capacity(), 96 * MIB);
        ceiling.update(SECOND, 0.0, 0, 64 * MIB);
        assert_eq!(ceiling.capacity(), 160 * MIB);
    }

    #[test]
    fn rereads_that_batches_do_not_cause_do_not_limit_them() {
        let mut ceiling = Ceiling::new(64 * MIB, 4096 * MIB);
        for _ in 0..5 {
            ceiling.update(SECOND, 0.0, 200 * MIB, 10 * MIB);
        }
        assert_eq!(ceiling.capacity(), 4096 * MIB);
        assert_eq!(ceiling.too_much, None);
    }
}
