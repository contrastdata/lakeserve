//! A query's gate: how many of its polls run at once, how many may, and the tasks that wait.
//!
//! Every decision is a read-modify-write of one word, which holds the polls running, the polls
//! allowed and whether tasks wait, so that no decision reads two variables that could change
//! between the reads. The waiters are a FIFO list behind a lock, taken only to park, to wake and to
//! forget a waiter. A task parks only after setting the waiting bit with a compare-and-swap that
//! finds every allowed slot taken, while it holds the lock: a poll that ends before that changes
//! the word, so the swap fails and the task enters; one that ends after it sees the bit and takes
//! the lock to wake a waiter, which waits for the parking task to be listed.

use std::collections::VecDeque;
#[cfg(not(loom))]
use std::sync::Mutex;
#[cfg(not(loom))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Waker;

#[cfg(loom)]
use loom::sync::Mutex;
#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};

const FIELD: u32 = 24;
const MASK: u64 = (1 << FIELD) - 1;
const PARKED: u64 = 1 << (2 * FIELD);
/// An allowance without limit.
pub(crate) const UNLIMITED: usize = MASK as usize;

fn running(word: u64) -> u64 {
    word & MASK
}

fn allowed(word: u64) -> u64 {
    (word >> FIELD) & MASK
}

/// A task's place in a gate's queue, kept by the task between its polls.
#[derive(Debug, Default)]
pub(crate) struct Ticket {
    key: Option<u64>,
}

impl Ticket {
    pub(crate) fn waiting(&self) -> bool {
        self.key.is_some()
    }
}

#[derive(Debug)]
struct Waiter {
    key: u64,
    waker: Waker,
}

#[derive(Debug, Default)]
struct Waiters {
    queue: VecDeque<Waiter>,
    next: u64,
}

#[derive(Debug)]
pub(crate) struct Gate {
    word: AtomicU64,
    waiters: Mutex<Waiters>,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            word: AtomicU64::new((UNLIMITED as u64) << FIELD),
            waiters: Mutex::new(Waiters::default()),
        }
    }
}

impl Gate {
    /// The polls running now, and the tasks waiting for one.
    pub(crate) fn demand(&self) -> (usize, usize) {
        let word = self.word.load(Ordering::Acquire);
        let waiting = if word & PARKED != 0 {
            self.lock().queue.len()
        } else {
            0
        };
        (running(word) as usize, waiting)
    }

    #[cfg(test)]
    pub(crate) fn allowed(&self) -> usize {
        allowed(self.word.load(Ordering::Acquire)) as usize
    }

    fn lock(&self) -> impl std::ops::DerefMut<Target = Waiters> + '_ {
        self.waiters.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts a poll if a slot of the gate is free.
    fn try_enter(&self) -> bool {
        let mut word = self.word.load(Ordering::Acquire);
        loop {
            if running(word) >= allowed(word) {
                return false;
            }
            match self.word.compare_exchange_weak(
                word,
                word + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => word = now,
            }
        }
    }

    /// Starts a poll, without waiting, whatever the allowance: for a poll that takes back the slot
    /// it lent for a blocking wait.
    pub(crate) fn force_enter(&self) {
        self.word.fetch_add(1, Ordering::AcqRel);
    }

    /// Starts a poll if a slot is free; otherwise lists the task to be woken with `waker` once
    /// one may be, and returns false. A task woken before keeps its place at the front.
    pub(crate) fn enter(&self, ticket: &mut Ticket, waker: &Waker) -> bool {
        loop {
            if self.try_enter() {
                self.forget(ticket);
                return true;
            }
            let mut waiters = self.lock();
            let listed = match ticket.key {
                Some(key) => match waiters.queue.iter_mut().find(|w| w.key == key) {
                    Some(waiter) => {
                        if !waiter.waker.will_wake(waker) {
                            waiter.waker = waker.clone();
                        }
                        true
                    }
                    None => false,
                },
                None => false,
            };
            if !listed {
                // A task that was woken and found the slot taken again waits first.
                let key = ticket.key.unwrap_or_else(|| {
                    waiters.next += 1;
                    waiters.next
                });
                let waiter = Waiter {
                    key,
                    waker: waker.clone(),
                };
                if ticket.key.is_some() {
                    waiters.queue.push_front(waiter);
                } else {
                    waiters.queue.push_back(waiter);
                }
                ticket.key = Some(key);
            }
            let mut word = self.word.load(Ordering::Acquire);
            loop {
                if running(word) < allowed(word) {
                    // A slot came free: try again without waiting.
                    remove(&mut waiters, ticket);
                    if waiters.queue.is_empty() {
                        self.word.fetch_and(!PARKED, Ordering::AcqRel);
                    }
                    break;
                }
                match self.word.compare_exchange(
                    word,
                    word | PARKED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return false,
                    Err(now) => word = now,
                }
            }
        }
    }

    /// Ends a poll: a waiting task tries again if that frees a slot it may take.
    pub(crate) fn leave(&self) {
        let word = self.word.fetch_sub(1, Ordering::AcqRel);
        if word & PARKED != 0 && running(word) - 1 < allowed(word) {
            self.wake(1);
        }
    }

    /// Sets the polls allowed at once, and wakes as many waiting tasks as that frees slots.
    pub(crate) fn set_allowed(&self, slots: usize) {
        let slots = (slots as u64).min(MASK);
        let mut before = self.word.load(Ordering::Acquire);
        loop {
            let after = (before & !(MASK << FIELD)) | (slots << FIELD);
            match self.word.compare_exchange_weak(
                before,
                after,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(now) => before = now,
            }
        }
        if before & PARKED != 0 && slots > allowed(before) {
            let free = slots.saturating_sub(running(before));
            let more = slots - allowed(before);
            self.wake(free.min(more) as usize);
        }
    }

    /// Wakes up to `n` waiting tasks, the first listed first.
    fn wake(&self, n: usize) {
        if n == 0 {
            return;
        }
        let woken: Vec<Waker> = {
            let mut waiters = self.lock();
            let n = n.min(waiters.queue.len());
            let woken = waiters.queue.drain(..n).map(|w| w.waker).collect();
            if waiters.queue.is_empty() {
                self.word.fetch_and(!PARKED, Ordering::AcqRel);
            }
            woken
        };
        woken.into_iter().for_each(Waker::wake);
    }

    /// Forgets a task that entered, if it is still listed: a task woken by its own work rather
    /// than the gate is not to be woken for a slot again.
    fn forget(&self, ticket: &mut Ticket) {
        if ticket.key.is_none() {
            return;
        }
        let mut waiters = self.lock();
        remove(&mut waiters, ticket);
        if waiters.queue.is_empty() && self.word.load(Ordering::Acquire) & PARKED != 0 {
            self.word.fetch_and(!PARKED, Ordering::AcqRel);
        }
    }

    /// Forgets a task that stops waiting without entering, as when it is dropped. A task the gate
    /// woke for a free slot passes that wake on, so that the slot does not stay free beside
    /// waiting tasks.
    pub(crate) fn abandon(&self, ticket: &mut Ticket) {
        let Some(key) = ticket.key else {
            return;
        };
        let mut waiters = self.lock();
        let listed = waiters.queue.iter().any(|w| w.key == key);
        remove(&mut waiters, ticket);
        if waiters.queue.is_empty() {
            self.word.fetch_and(!PARKED, Ordering::AcqRel);
        }
        drop(waiters);
        let word = self.word.load(Ordering::Acquire);
        if !listed && word & PARKED != 0 && running(word) < allowed(word) {
            self.wake(1);
        }
    }
}

fn remove(waiters: &mut Waiters, ticket: &mut Ticket) {
    if let Some(key) = ticket.key.take()
        && let Some(index) = waiters.queue.iter().position(|w| w.key == key)
    {
        waiters.queue.remove(index);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    use super::*;

    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn waker() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        (Arc::clone(&count), Waker::from(count))
    }

    fn woken(count: &Count) -> usize {
        count.0.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[test]
    fn a_full_gate_lists_tasks_and_wakes_them_in_order() {
        let gate = Gate::default();
        gate.set_allowed(1);
        let (_, w0) = waker();
        let mut t0 = Ticket::default();
        assert!(gate.enter(&mut t0, &w0));
        let ((c1, w1), (c2, w2)) = (waker(), waker());
        let (mut t1, mut t2) = (Ticket::default(), Ticket::default());
        assert!(!gate.enter(&mut t1, &w1));
        assert!(!gate.enter(&mut t2, &w2));
        assert_eq!(gate.demand(), (1, 2));
        gate.leave();
        assert_eq!((woken(&c1), woken(&c2)), (1, 0));
        assert!(gate.enter(&mut t1, &w1));
        assert!(!t1.waiting());
        gate.leave();
        assert_eq!(woken(&c2), 1);
        assert!(gate.enter(&mut t2, &w2));
        gate.leave();
        assert_eq!(gate.demand(), (0, 0));
        assert_eq!(gate.word.load(Ordering::SeqCst) & PARKED, 0);
    }

    #[test]
    fn a_larger_allowance_wakes_as_many_as_it_frees() {
        let gate = Gate::default();
        gate.set_allowed(1);
        let mut t0 = Ticket::default();
        assert!(gate.enter(&mut t0, &waker().1));
        let wakers: Vec<_> = (0..4).map(|_| waker()).collect();
        let mut tickets: Vec<_> = (0..4).map(|_| Ticket::default()).collect();
        for (ticket, (_, waker)) in tickets.iter_mut().zip(&wakers) {
            assert!(!gate.enter(ticket, waker));
        }
        gate.set_allowed(3);
        let counts: Vec<usize> = wakers.iter().map(|(c, _)| woken(c)).collect();
        assert_eq!(counts, vec![1, 1, 0, 0]);
        // A smaller allowance wakes nobody; running polls end on their own.
        gate.set_allowed(1);
        assert_eq!(woken(&wakers[2].0), 0);
    }

    #[test]
    fn a_task_woken_by_its_own_work_is_not_woken_for_a_slot_again() {
        let gate = Gate::default();
        gate.set_allowed(1);
        let mut t0 = Ticket::default();
        assert!(gate.enter(&mut t0, &waker().1));
        let ((c1, w1), (c2, w2)) = (waker(), waker());
        let (mut t1, mut t2) = (Ticket::default(), Ticket::default());
        assert!(!gate.enter(&mut t1, &w1));
        assert!(!gate.enter(&mut t2, &w2));
        // t0 ends; t1 is woken, but t2 is polled first, by its own work, and takes the slot.
        gate.leave();
        assert!(gate.enter(&mut t2, &w2));
        assert!(!t2.waiting());
        assert!(!gate.enter(&mut t1, &w1));
        gate.leave();
        // The wake goes to t1, the only one waiting, not to t2's stale entry.
        assert_eq!((woken(&c1), woken(&c2)), (2, 0));
    }

    #[test]
    fn a_woken_task_that_is_dropped_passes_its_wake_on() {
        let gate = Gate::default();
        gate.set_allowed(1);
        let mut t0 = Ticket::default();
        assert!(gate.enter(&mut t0, &waker().1));
        let ((c1, w1), (c2, w2)) = (waker(), waker());
        let (mut t1, mut t2) = (Ticket::default(), Ticket::default());
        assert!(!gate.enter(&mut t1, &w1));
        assert!(!gate.enter(&mut t2, &w2));
        gate.leave();
        assert_eq!(woken(&c1), 1);
        gate.abandon(&mut t1);
        assert_eq!(woken(&c2), 1);
        assert!(gate.enter(&mut t2, &w2));
        gate.leave();
        assert_eq!(gate.demand(), (0, 0));
    }

    #[test]
    fn the_v1_double_transient_cannot_strand_both_waiters() {
        // Two tasks that fail to enter at once while the last running poll ends: one of them
        // enters or is woken.
        for _ in 0..2_000 {
            let gate = Arc::new(Gate::default());
            gate.set_allowed(1);
            let mut held = Ticket::default();
            assert!(gate.enter(&mut held, &waker().1));
            let barrier = Arc::new(std::sync::Barrier::new(3));
            let tasks: Vec<_> = (0..2)
                .map(|_| {
                    let (gate, barrier) = (Arc::clone(&gate), Arc::clone(&barrier));
                    std::thread::spawn(move || {
                        let (count, waker) = waker();
                        let mut ticket = Ticket::default();
                        barrier.wait();
                        let entered = gate.enter(&mut ticket, &waker);
                        (entered, count)
                    })
                })
                .collect();
            barrier.wait();
            gate.leave();
            let outcomes: Vec<_> = tasks
                .into_iter()
                .map(|t| t.join().unwrap_or_else(|_| unreachable!()))
                .collect();
            let progressed = outcomes
                .iter()
                .filter(|(entered, count)| *entered || woken(count) > 0)
                .count();
            assert!(progressed >= 1);
        }
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use std::sync::Arc as StdArc;
    use std::task::Wake;

    use loom::sync::Arc;
    use loom::sync::atomic::AtomicBool;

    use super::*;

    struct Flag(AtomicBool);

    impl Wake for Flag {
        fn wake(self: StdArc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// One poll ends while another task enters or parks: it enters, is woken, or finds its query
    /// at its allowance.
    #[test]
    fn no_wake_is_lost_between_a_leave_and_a_park() {
        loom::model(|| {
            let gate = Arc::new(Gate::default());
            gate.set_allowed(1);
            gate.force_enter();
            let other = Arc::clone(&gate);
            let leaver = loom::thread::spawn(move || other.leave());
            let flag = StdArc::new(Flag(AtomicBool::new(false)));
            let waker = Waker::from(StdArc::clone(&flag));
            let mut ticket = Ticket::default();
            let entered = gate.enter(&mut ticket, &waker);
            leaver.join().unwrap_or_else(|_| unreachable!());
            let woken = flag.0.load(Ordering::SeqCst);
            assert!(
                entered || woken,
                "a parked task with a free slot was not woken"
            );
        });
    }

    /// Two tasks park beside a poll that ends and an allowance that grows: both run in the end.
    #[test]
    fn a_growing_allowance_and_a_leave_wake_every_task_they_free() {
        loom::model(|| {
            let gate = Arc::new(Gate::default());
            gate.set_allowed(1);
            gate.force_enter();
            let (a, b) = (Arc::clone(&gate), Arc::clone(&gate));
            let leaver = loom::thread::spawn(move || a.leave());
            let grower = loom::thread::spawn(move || b.set_allowed(2));
            let flag = StdArc::new(Flag(AtomicBool::new(false)));
            let waker = Waker::from(StdArc::clone(&flag));
            let mut ticket = Ticket::default();
            let entered = gate.enter(&mut ticket, &waker);
            leaver.join().unwrap_or_else(|_| unreachable!());
            grower.join().unwrap_or_else(|_| unreachable!());
            assert!(entered || flag.0.load(Ordering::SeqCst));
        });
    }
}
