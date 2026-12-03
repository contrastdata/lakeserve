use std::sync::Mutex;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::thread::Thread;

/// A count of bytes held, with the most it reached since it was last reset.
///
/// Threads add to it in batches, so it may fall below zero for a while when one thread frees what
/// another allocated before reporting it; readers see such a count as zero.
#[derive(Debug, Default)]
pub struct MemoryTracker {
    used: AtomicIsize,
    peak: AtomicIsize,
}

impl MemoryTracker {
    pub const fn new() -> Self {
        Self {
            used: AtomicIsize::new(0),
            peak: AtomicIsize::new(0),
        }
    }

    /// Adds `delta` bytes; returns the count before.
    pub(crate) fn add(&self, delta: isize) -> isize {
        let before = self.used.fetch_add(delta, Ordering::Relaxed);
        let after = before.wrapping_add(delta);
        if delta > 0 && after > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(after, Ordering::Relaxed);
        }
        before
    }

    /// The bytes held now, as signed: below zero when frees arrived before the allocations they
    /// free.
    pub fn signed(&self) -> isize {
        self.used.load(Ordering::Relaxed)
    }

    /// The bytes held now.
    pub fn used(&self) -> usize {
        self.signed().max(0).unsigned_abs()
    }

    /// The most held since the count began or [`MemoryTracker::reset_peak`] last ran.
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::Relaxed).max(0).unsigned_abs()
    }

    /// Starts the peak again from what is held now; returns the peak before.
    pub fn reset_peak(&self) -> usize {
        self.peak
            .swap(self.signed(), Ordering::Relaxed)
            .max(0)
            .unsigned_abs()
    }
}

/// The memory of the whole process, as its allocator reports it.
///
/// It wakes the thread that watches it when its count crosses one of two levels, either way, so
/// that the watcher acts as the process passes its budget or hard limit rather than at its next
/// tick.
///
/// What threads free leaves the count at once, but the pages stay resident until the allocator
/// reuses or returns them, which for memory freed by a thread other than the one that allocated
/// it can take a while. So the bytes freed since the watcher last measured the process are kept
/// apart as uncredited, for the watcher to count until a measurement shows where they went, and
/// enough of them wake it.
#[derive(Debug)]
pub struct ServerMemory {
    tracker: MemoryTracker,
    levels: [AtomicIsize; 2],
    watcher: Mutex<Option<Thread>>,
    uncredited: AtomicUsize,
    /// The uncredited bytes that wake the watcher.
    credit_level: AtomicUsize,
}

/// The process's memory, which [`TrackingAllocator`](crate::TrackingAllocator) as the global
/// allocator reports to.
pub static SERVER: ServerMemory = ServerMemory::new();

impl ServerMemory {
    pub const fn new() -> Self {
        Self {
            tracker: MemoryTracker::new(),
            levels: [AtomicIsize::new(isize::MAX), AtomicIsize::new(isize::MAX)],
            watcher: Mutex::new(None),
            uncredited: AtomicUsize::new(0),
            credit_level: AtomicUsize::new(usize::MAX),
        }
    }

    /// The bytes freed since they were last credited: see [`ServerMemory`].
    pub fn uncredited(&self) -> usize {
        self.uncredited.load(Ordering::Relaxed)
    }

    /// Credits `bytes` of what was freed, as a measurement accounts for them now.
    pub fn credit(&self, bytes: usize) {
        let _ = self
            .uncredited
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |uncredited| {
                Some(uncredited.saturating_sub(bytes))
            });
    }

    /// Wakes the watcher once `bytes` freed are uncredited.
    pub fn set_credit_level(&self, bytes: usize) {
        self.credit_level.store(bytes, Ordering::Relaxed);
    }

    /// The bytes the process holds through its allocator.
    pub fn used(&self) -> usize {
        self.tracker.used()
    }

    pub fn tracker(&self) -> &MemoryTracker {
        &self.tracker
    }

    /// Wakes `watcher` whenever the count crosses `low` or `high`, until another thread watches.
    pub fn watch(&self, watcher: Thread, low: usize, high: usize) {
        *self.watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(watcher);
        self.set_levels(low, high);
    }

    /// Moves the levels whose crossing wakes the watcher.
    pub fn set_levels(&self, low: usize, high: usize) {
        for (level, value) in self.levels.iter().zip([low, high]) {
            level.store(
                isize::try_from(value).unwrap_or(isize::MAX),
                Ordering::Relaxed,
            );
        }
    }

    /// Stops waking `watcher`, if it is the thread that watches.
    pub fn unwatch(&self, watcher: &Thread) {
        let mut current = self.watcher.lock().unwrap_or_else(|e| e.into_inner());
        if current.as_ref().is_some_and(|t| t.id() == watcher.id()) {
            *current = None;
        }
    }

    /// Counts `delta` more bytes held: what a thread allocated, less what it freed, since it last
    /// reported, or memory held outside the allocator.
    ///
    /// The allocator calls this, so it must not allocate: the watcher is woken through a lock it
    /// only tries, and a contended lock means the watcher is being replaced.
    pub fn add(&self, delta: isize) {
        let before = self.tracker.add(delta);
        let after = before.wrapping_add(delta);
        let mut crossed = self.levels.iter().any(|level| {
            let level = level.load(Ordering::Relaxed);
            (before < level) != (after < level)
        });
        if delta < 0 {
            let freed = delta.unsigned_abs();
            let before = self.uncredited.fetch_add(freed, Ordering::Relaxed);
            let level = self.credit_level.load(Ordering::Relaxed);
            crossed |= before < level && before.saturating_add(freed) >= level;
        }
        if crossed
            && let Ok(watcher) = self.watcher.try_lock()
            && let Some(watcher) = watcher.as_ref()
        {
            watcher.unpark();
        }
    }
}

impl Default for ServerMemory {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn a_count_below_zero_reads_as_nothing_held() {
        let tracker = MemoryTracker::new();
        tracker.add(-10);
        assert_eq!(tracker.used(), 0);
        assert_eq!(tracker.signed(), -10);
        tracker.add(30);
        assert_eq!(tracker.used(), 20);
        assert_eq!(tracker.peak(), 20);
    }

    #[test]
    fn the_peak_starts_again_from_what_is_held() {
        let tracker = MemoryTracker::new();
        tracker.add(100);
        tracker.add(-60);
        assert_eq!(tracker.reset_peak(), 100);
        assert_eq!(tracker.peak(), 40);
    }

    #[test]
    fn crossing_a_level_either_way_wakes_the_watcher() {
        let server = ServerMemory::new();
        server.watch(std::thread::current(), 100, 1000);
        server.add(50);
        for delta in [100, -100] {
            server.add(delta);
            // The crossing left the thread a token, so it does not wait.
            let started = Instant::now();
            std::thread::park_timeout(Duration::from_secs(30));
            assert!(started.elapsed() < Duration::from_secs(20));
        }
        server.unwatch(&std::thread::current());
        assert_eq!(server.used(), 50);
    }

    #[test]
    fn freed_bytes_count_until_credited_and_enough_wake_the_watcher() {
        let server = ServerMemory::new();
        server.watch(std::thread::current(), usize::MAX, usize::MAX);
        server.set_credit_level(100);
        server.add(500);
        server.add(-60);
        assert_eq!((server.used(), server.uncredited()), (440, 60));
        server.add(-60);
        let started = Instant::now();
        std::thread::park_timeout(Duration::from_secs(30));
        assert!(started.elapsed() < Duration::from_secs(20));
        server.credit(100);
        assert_eq!(server.uncredited(), 20);
        server.credit(100);
        assert_eq!(server.uncredited(), 0);
        server.unwatch(&std::thread::current());
    }
}
