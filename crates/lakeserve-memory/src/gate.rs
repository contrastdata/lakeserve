use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::query::{MemoryExceeded, QueryMemory};
use crate::tracker::ServerMemory;

/// Holds back scans' fetches while the server holds more than its level, so that what they read
/// does not take it further.
///
/// Fetches wait in turn. A query with no fetch in flight never waits, so every query progresses,
/// one fetch at a time when memory is short; the server's hard limit and the cancellation of the
/// largest query bound what that lets through. A permit covers the fetch, not what the scan
/// keeps of it: the next fetch sees that in the server's count.
#[derive(Debug)]
pub struct ScanGate {
    server: &'static ServerMemory,
    level: AtomicUsize,
    /// The most the server may hold with what reads take beyond their room: see
    /// [`ScanGate::has_memory_for`].
    hard_level: AtomicUsize,
    /// How many fetches wait, read without the lock.
    waiting: AtomicUsize,
    queue: Mutex<Queue>,
    /// How long reads have been refused the memory to go ahead of a full read room while none
    /// moved, as the cache that keeps the room tells.
    blocked_reads: OnceLock<BlockedReads>,
}

/// What tells how long reads have been blocked: see [`ScanGate::watch_blocked_reads`].
struct BlockedReads(Box<dyn Fn() -> Option<Duration> + Send + Sync>);

impl std::fmt::Debug for BlockedReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BlockedReads").field(&(self.0)()).finish()
    }
}

#[derive(Debug, Default)]
struct Queue {
    next_ticket: u64,
    waiters: VecDeque<(u64, Waker)>,
}

impl ScanGate {
    /// A gate that is open until [`ScanGate::set_level`] closes it.
    pub fn new(server: &'static ServerMemory) -> Arc<Self> {
        Arc::new(Self {
            server,
            level: AtomicUsize::new(usize::MAX),
            hard_level: AtomicUsize::new(usize::MAX),
            waiting: AtomicUsize::new(0),
            queue: Mutex::new(Queue::default()),
            blocked_reads: OnceLock::new(),
        })
    }

    /// Lets fetches through while the server holds at most `level` bytes with them.
    pub fn set_level(&self, level: usize) {
        let before = self.level.swap(level, Ordering::Relaxed);
        if level > before {
            self.wake();
        }
    }

    /// Lets reads go beyond the room that holds what they read while the server holds at most
    /// `hard_level` bytes with them: past that the governor cancels the largest query, which
    /// frees what its reads hold, rather than have memory grow.
    pub fn set_hard_level(&self, hard_level: usize) {
        self.hard_level.store(hard_level, Ordering::Relaxed);
    }

    /// Whether the server holds at most its hard level with `bytes` more.
    pub fn has_memory_for(&self, bytes: usize) -> bool {
        self.server.used().saturating_add(bytes) <= self.hard_level.load(Ordering::Relaxed)
    }

    /// Has [`ScanGate::reads_blocked_for`] ask `probe`, the first that one gives: the cache that
    /// keeps the read room tells how long its reads have been refused memory while none moved.
    pub fn watch_blocked_reads(
        &self,
        probe: impl Fn() -> Option<Duration> + Send + Sync + 'static,
    ) {
        let _ = self.blocked_reads.set(BlockedReads(Box::new(probe)));
    }

    /// How long reads waiting for a full read room have been refused the memory to go ahead of it
    /// while no read moved; `None` while they are not. Such reads wait for memory that only the
    /// cancellation of a query frees, as allocations past the hard limit do.
    pub fn reads_blocked_for(&self) -> Option<Duration> {
        self.blocked_reads.get().and_then(|probe| (probe.0)())
    }

    /// Whether a fetch of `bytes` would pass now without waiting; prefetches that need not run
    /// ask this.
    pub fn is_open(&self, bytes: usize) -> bool {
        self.fits(bytes) && self.waiting.load(Ordering::Relaxed) == 0
    }

    /// Waits for `query`'s turn to fetch `bytes`.
    pub fn admit(self: &Arc<Self>, query: Arc<QueryMemory>, bytes: usize) -> Admit {
        Admit {
            gate: Arc::clone(self),
            query: Some(query),
            bytes,
            ticket: None,
        }
    }

    /// Has the fetches that wait look again: the server freed memory, a fetch finished or a
    /// query was cancelled.
    pub fn wake(&self) {
        if self.waiting.load(Ordering::Relaxed) == 0 {
            return;
        }
        for (_, waker) in &self.lock().waiters {
            waker.wake_by_ref();
        }
    }

    /// How many fetches wait.
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Relaxed)
    }

    fn fits(&self, bytes: usize) -> bool {
        self.server.used().saturating_add(bytes) <= self.level.load(Ordering::Relaxed)
    }

    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A fetch's turn: lets the next query's fetch through when it ends.
#[derive(Debug)]
pub struct GatePermit {
    gate: Arc<ScanGate>,
    query: Arc<QueryMemory>,
}

impl Drop for GatePermit {
    fn drop(&mut self) {
        self.query.fetches.fetch_sub(1, Ordering::Relaxed);
        self.gate.wake();
    }
}

/// Waits for a fetch's turn at the [`ScanGate`].
#[derive(Debug)]
pub struct Admit {
    gate: Arc<ScanGate>,
    /// Taken by the permit.
    query: Option<Arc<QueryMemory>>,
    bytes: usize,
    ticket: Option<u64>,
}

impl Admit {
    fn grant(&mut self, query: Arc<QueryMemory>) -> GatePermit {
        query.fetches.fetch_add(1, Ordering::Relaxed);
        GatePermit {
            gate: Arc::clone(&self.gate),
            query,
        }
    }

    /// Leaves the queue, if waiting; has the next fetch look again if this one was first.
    fn leave(&mut self, queue: &mut Queue) {
        let Some(ticket) = self.ticket.take() else {
            return;
        };
        if let Some(at) = queue.waiters.iter().position(|(t, _)| *t == ticket) {
            queue.waiters.remove(at);
            self.gate.waiting.fetch_sub(1, Ordering::Relaxed);
            if at == 0
                && let Some((_, next)) = queue.waiters.front()
            {
                next.wake_by_ref();
            }
        }
    }
}

impl Future for Admit {
    type Output = Result<GatePermit, MemoryExceeded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(query) = this.query.take() else {
            return Poll::Pending;
        };
        let gate = Arc::clone(&this.gate);
        if let Err(e) = query.check() {
            this.leave(&mut gate.lock());
            return Poll::Ready(Err(e));
        }
        let alone = query.fetches.load(Ordering::Relaxed) == 0;
        if this.ticket.is_none() && (alone || gate.is_open(this.bytes)) {
            return Poll::Ready(Ok(this.grant(query)));
        }
        let mut queue = gate.lock();
        let first = queue.waiters.front().map(|(ticket, _)| *ticket);
        let turn = match this.ticket {
            Some(ticket) => first == Some(ticket),
            None => first.is_none(),
        };
        if alone || (turn && gate.fits(this.bytes)) {
            this.leave(&mut queue);
            return Poll::Ready(Ok(this.grant(query)));
        }
        match this.ticket {
            Some(ticket) => {
                if let Some((_, waker)) = queue.waiters.iter_mut().find(|(t, _)| *t == ticket) {
                    waker.clone_from(cx.waker());
                }
            }
            None => {
                let ticket = queue.next_ticket;
                queue.next_ticket += 1;
                queue.waiters.push_back((ticket, cx.waker().clone()));
                gate.waiting.fetch_add(1, Ordering::Relaxed);
                this.ticket = Some(ticket);
            }
        }
        this.query = Some(query);
        Poll::Pending
    }
}

impl Drop for Admit {
    fn drop(&mut self) {
        if self.ticket.is_some() {
            let gate = Arc::clone(&self.gate);
            self.leave(&mut gate.lock());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Wake;

    use super::*;

    struct Flag(std::sync::atomic::AtomicBool);

    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    fn poll(admit: &mut Admit, flag: &Arc<Flag>) -> Poll<Result<GatePermit, MemoryExceeded>> {
        let waker = Waker::from(Arc::clone(flag));
        Pin::new(admit).poll(&mut Context::from_waker(&waker))
    }

    fn flag() -> Arc<Flag> {
        Arc::new(Flag(std::sync::atomic::AtomicBool::new(false)))
    }

    fn woken(flag: &Flag) -> bool {
        flag.0.swap(false, Ordering::Relaxed)
    }

    /// A server of its own for each test, holding `used` bytes.
    fn server(used: isize) -> &'static ServerMemory {
        let server = Box::leak(Box::new(ServerMemory::new()));
        server.add(used);
        server
    }

    #[test]
    fn the_gate_tells_how_long_reads_were_blocked_as_the_room_does() {
        let gate = ScanGate::new(server(0));
        assert_eq!(gate.reads_blocked_for(), None);
        gate.watch_blocked_reads(|| Some(Duration::from_secs(3)));
        gate.watch_blocked_reads(|| None);
        assert_eq!(gate.reads_blocked_for(), Some(Duration::from_secs(3)));
    }

    #[test]
    fn reads_have_memory_up_to_the_hard_level() {
        let gate = ScanGate::new(server(1000));
        assert!(gate.has_memory_for(usize::MAX - 1000));
        gate.set_hard_level(1500);
        assert!(gate.has_memory_for(500));
        assert!(!gate.has_memory_for(501));
    }

    #[test]
    fn past_its_level_a_query_fetches_one_at_a_time_and_the_next_waits_its_turn() {
        let gate = ScanGate::new(server(1000));
        gate.set_level(500);
        let (a, b) = (QueryMemory::new(), QueryMemory::new());
        let (fa, fb) = (flag(), flag());

        let Poll::Ready(Ok(first)) = poll(&mut gate.admit(Arc::clone(&a), 10), &fa) else {
            unreachable!("a query with no fetch in flight passes");
        };
        let mut second = gate.admit(Arc::clone(&a), 10);
        assert!(poll(&mut second, &fa).is_pending());
        let Poll::Ready(Ok(_other)) = poll(&mut gate.admit(Arc::clone(&b), 10), &fb) else {
            unreachable!("another query with no fetch in flight passes");
        };
        drop(first);
        assert!(woken(&fa));
        let Poll::Ready(Ok(_second)) = poll(&mut second, &fa) else {
            unreachable!("the query has no fetch in flight again");
        };
    }

    #[test]
    fn a_waiting_fetch_of_a_cancelled_query_fails() {
        let server = server(1000);
        let gate = ScanGate::new(server);
        gate.set_level(500);
        let query = QueryMemory::new();
        let f = flag();
        let Poll::Ready(Ok(_first)) = poll(&mut gate.admit(Arc::clone(&query), 10), &f) else {
            unreachable!("a query with no fetch in flight passes");
        };
        let mut waiting = gate.admit(Arc::clone(&query), 10);
        assert!(poll(&mut waiting, &f).is_pending());
        query.cancel();
        gate.wake();
        assert!(woken(&f));
        assert!(matches!(poll(&mut waiting, &f), Poll::Ready(Err(_))));
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn fetches_pass_in_turn_once_the_server_falls_below_its_level() {
        let server = server(1000);
        let gate = ScanGate::new(server);
        gate.set_level(500);
        let query = QueryMemory::new();
        let f = flag();
        let Poll::Ready(Ok(_first)) = poll(&mut gate.admit(Arc::clone(&query), 10), &f) else {
            unreachable!("a query with no fetch in flight passes");
        };
        let mut second = gate.admit(Arc::clone(&query), 10);
        let mut third = gate.admit(Arc::clone(&query), 10);
        assert!(poll(&mut second, &f).is_pending());
        assert!(poll(&mut third, &f).is_pending());
        server.add(-600);
        gate.wake();
        // The third is not first in line.
        assert!(poll(&mut third, &f).is_pending());
        let Poll::Ready(Ok(_second)) = poll(&mut second, &f) else {
            unreachable!("the first in line passes below the level");
        };
        assert!(woken(&f));
        let Poll::Ready(Ok(_third)) = poll(&mut third, &f) else {
            unreachable!("then the next");
        };
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_fetch_that_stops_waiting_leaves_its_place_to_the_next() {
        let server = server(1000);
        let gate = ScanGate::new(server);
        gate.set_level(500);
        let query = QueryMemory::new();
        let f = flag();
        let Poll::Ready(Ok(_first)) = poll(&mut gate.admit(Arc::clone(&query), 10), &f) else {
            unreachable!("a query with no fetch in flight passes");
        };
        let mut second = gate.admit(Arc::clone(&query), 10);
        let mut third = gate.admit(Arc::clone(&query), 10);
        assert!(poll(&mut second, &f).is_pending());
        assert!(poll(&mut third, &f).is_pending());
        woken(&f);
        drop(second);
        assert!(woken(&f));
        server.add(-600);
        let Poll::Ready(Ok(_third)) = poll(&mut third, &f) else {
            unreachable!("the third is first in line now");
        };
    }
}
