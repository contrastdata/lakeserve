use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::Context;

use futures::task::AtomicWaker;

use crate::slots::{self, QuerySlots};
use crate::tracker::MemoryTracker;

/// What one query holds: what its threads allocate while they work for it, and what it holds that
/// other threads allocated for it.
///
/// A query that the server cancels to stay below its hard limit keeps the verdict: its pool, its
/// fetches and its output stream fail with [`MemoryExceeded`] from then on.
#[derive(Debug)]
pub struct QueryMemory {
    allocated: MemoryTracker,
    adopted: AtomicUsize,
    /// The most the query's memory pool had reserved at once.
    reserved_peak: AtomicUsize,
    /// The fetches the [`ScanGate`](crate::ScanGate) let through and that have not finished.
    pub(crate) fetches: AtomicUsize,
    /// What the query held when it was cancelled.
    held_when_cancelled: OnceLock<usize>,
    /// What to wake once the query is cancelled: the tasks of its [`CancelWatch`]es.
    watches: Mutex<Vec<Weak<AtomicWaker>>>,
    /// Whether the query has ended, so that nothing reads what its work still computes.
    ended: AtomicBool,
    /// What the CPU slots know of the query: see [`slots`](crate::slots).
    slots: Arc<QuerySlots>,
    /// Keeps shared work registered until its last query has ended.
    work: Option<Arc<Work>>,
}

impl Default for QueryMemory {
    fn default() -> Self {
        Self::with_slots(Arc::new(QuerySlots::default()), None)
    }
}

impl QueryMemory {
    fn with_slots(slots: Arc<QuerySlots>, work: Option<Arc<Work>>) -> Self {
        Self {
            allocated: MemoryTracker::default(),
            adopted: AtomicUsize::new(0),
            reserved_peak: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            held_when_cancelled: OnceLock::new(),
            watches: Mutex::default(),
            ended: AtomicBool::new(false),
            slots,
            work,
        }
    }
}

impl Drop for QueryMemory {
    fn drop(&mut self) {
        if self.work.is_none() {
            slots::query_ended(&self.slots);
        }
    }
}

/// Long-lived work that runs as many queries, such as the commits of the rows inserted into one
/// table: the CPU slots rank its queries as one, by all the time they ran, so that the work's
/// weight reflects what it has done and steady work does not rank as new work forever. What each
/// query holds is still its own. The slots forget the work once this is dropped.
#[derive(Debug, Default)]
pub struct Work {
    slots: Arc<QuerySlots>,
}

impl Work {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    /// The memory of a new query of the work.
    pub fn query(self: &Arc<Self>) -> Arc<QueryMemory> {
        Arc::new(QueryMemory::with_slots(
            Arc::clone(&self.slots),
            Some(Arc::clone(self)),
        ))
    }

    /// The time the work's queries ran on this node.
    pub fn ran(&self) -> std::time::Duration {
        self.slots.ran()
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        slots::query_ended(&self.slots);
    }
}

impl QueryMemory {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// What the query's threads allocated and have not freed.
    pub fn allocated(&self) -> &MemoryTracker {
        &self.allocated
    }

    /// What the query holds that other threads allocated: see [`Charged`](crate::Charged).
    pub fn adopted(&self) -> usize {
        self.adopted.load(Ordering::Relaxed)
    }

    /// What the query holds.
    pub fn held(&self) -> usize {
        self.allocated.used().saturating_add(self.adopted())
    }

    /// Notes that the query's memory pool reserves `reserved` bytes in all.
    pub fn note_reserved(&self, reserved: usize) {
        self.reserved_peak.fetch_max(reserved, Ordering::Relaxed);
    }

    /// The most the query allocated, or its pool reserved, at once: what it took of the server's
    /// memory at its peak, short of the slack the allocator kept beside it.
    pub fn peak(&self) -> usize {
        self.allocated
            .peak()
            .max(self.reserved_peak.load(Ordering::Relaxed))
    }

    pub(crate) fn adopt(&self, bytes: usize) {
        self.adopted.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn release(&self, bytes: usize) {
        self.adopted.fetch_sub(bytes, Ordering::Relaxed);
    }

    /// What the CPU slots know of the query: the time its work ran and waited for a slot.
    pub fn slots(&self) -> &Arc<QuerySlots> {
        &self.slots
    }

    /// The shared work this query belongs to, if any.
    pub fn work(&self) -> Option<&Arc<Work>> {
        self.work.as_ref()
    }

    /// Cancels the query to bring the server back below its hard limit; returns whether this
    /// call did.
    pub fn cancel(&self) -> bool {
        self.cancel_with_held(self.held())
    }

    /// Records the allocation or reservation used by the server to choose this query.
    pub fn cancel_with_held(&self, held: usize) -> bool {
        if self.held_when_cancelled.set(held).is_err() {
            return false;
        }
        let watches = std::mem::take(&mut *self.watches.lock().unwrap_or_else(|e| e.into_inner()));
        for watch in watches.iter().filter_map(Weak::upgrade) {
            watch.wake();
        }
        true
    }

    /// Watches for the server to cancel the query, for a task that waits on the query's work.
    pub fn watch(self: &Arc<Self>) -> CancelWatch {
        let waker = Arc::new(AtomicWaker::new());
        let mut watches = self.watches.lock().unwrap_or_else(|e| e.into_inner());
        watches.retain(|watch| watch.strong_count() > 0);
        watches.push(Arc::downgrade(&waker));
        drop(watches);
        CancelWatch {
            query: Arc::clone(self),
            waker,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.held_when_cancelled.get().is_some()
    }

    /// Notes that the query has ended: work of it that still runs may stop where it is.
    pub fn end(&self) {
        self.ended.store(true, Ordering::Relaxed);
    }

    /// Whether nothing needs what the query's work computes from now on, as the query has ended
    /// or the server cancelled it.
    pub fn is_over(&self) -> bool {
        self.ended.load(Ordering::Relaxed) || self.is_cancelled()
    }

    /// Fails once the server cancelled the query.
    pub fn check(&self) -> Result<(), MemoryExceeded> {
        match self.held_when_cancelled.get() {
            Some(&held) => Err(MemoryExceeded { held }),
            None => Ok(()),
        }
    }
}

/// Wakes the task that last checked it once the server cancels the query: see
/// [`QueryMemory::watch`].
#[derive(Debug)]
pub struct CancelWatch {
    query: Arc<QueryMemory>,
    waker: Arc<AtomicWaker>,
}

impl CancelWatch {
    pub fn query(&self) -> &Arc<QueryMemory> {
        &self.query
    }

    /// Fails once the server cancelled the query, and has `cx`'s task woken when it does.
    pub fn check(&self, cx: &Context<'_>) -> Result<(), MemoryExceeded> {
        // Before the check, so that a cancellation after it finds the waker.
        self.waker.register(cx.waker());
        self.query.check()
    }
}

/// The server cancelled a query, the one holding the most memory, to stay below its hard limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryExceeded {
    /// What the query held when it was cancelled.
    pub held: usize,
}

impl fmt::Display for MemoryExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the server ran out of memory and cancelled this query, which held the most beyond its grant: {} MiB",
            self.held >> 20
        )
    }
}

impl std::error::Error for MemoryExceeded {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_queries_of_work_share_its_slots_and_hold_their_own_memory() {
        let work = Work::new();
        let (first, second) = (work.query(), work.query());
        assert!(Arc::ptr_eq(first.slots(), second.slots()));
        first.adopt(1 << 20);
        assert_eq!(second.held(), 0);
        assert!(first.cancel());
        assert_eq!(second.check(), Ok(()));
        drop(first);
        assert!(Arc::ptr_eq(work.query().slots(), second.slots()));
    }

    #[test]
    fn a_cancelled_query_fails_its_checks_with_what_it_held() {
        let query = QueryMemory::new();
        query.adopt(3 << 20);
        assert_eq!(query.check(), Ok(()));
        assert!(query.cancel());
        assert!(!query.cancel());
        query.release(3 << 20);
        assert_eq!(query.check(), Err(MemoryExceeded { held: 3 << 20 }));
    }

    #[test]
    fn a_cancelled_query_wakes_every_task_that_watches_it() {
        struct Woken(AtomicUsize);
        impl std::task::Wake for Woken {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let query = QueryMemory::new();
        let woken = Arc::new(Woken(AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&woken));
        let cx = Context::from_waker(&waker);
        let (first, second, gone) = (query.watch(), query.watch(), query.watch());
        for watch in [&first, &second, &gone] {
            assert_eq!(watch.check(&cx), Ok(()));
        }
        drop(gone);
        assert!(query.cancel_with_held(5));
        assert_eq!(woken.0.load(Ordering::Relaxed), 2);
        assert!(!query.cancel_with_held(6));
        assert_eq!(woken.0.load(Ordering::Relaxed), 2);
        for watch in [first, second, query.watch()] {
            assert_eq!(watch.check(&cx), Err(MemoryExceeded { held: 5 }));
        }
    }
}
