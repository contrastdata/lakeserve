use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use futures::Stream;

use crate::query::QueryMemory;
use crate::scope::{current, detached, in_scope};
use crate::slots::{self, CpuSlots, QuerySlots, Readiness, Ticket};

/// A future or stream that works for a query: what it allocates and frees while it is polled, and
/// when it is dropped, counts toward the query, whichever thread polls it.
///
/// Work-stealing runtimes move a task between threads at every poll, so the scope is set per poll
/// rather than per thread. A task spawned from a query's work inherits its query with
/// [`Tracked::inheriting`].
///
/// A task a query spawns is [gated](Self::gated): once the server installs CPU slots, each of its
/// polls holds one of the query's, and a poll that finds none waits for one without running.
#[derive(Debug)]
pub struct Tracked<T> {
    // Pinned whenever `Tracked` is: never moved out, dropped in place.
    inner: ManuallyDrop<T>,
    query: Option<Arc<QueryMemory>>,
    gated: bool,
    /// The task's place among those that wait for a slot of the query.
    ticket: Ticket,
    /// When the task began to wait for a slot.
    parked_at: Option<Instant>,
    /// The waker the gated task's work is polled with, which counts the task as ready to run.
    readiness: Option<(Arc<Readiness>, Waker)>,
    /// The time the task's work ran that its query does not count yet.
    pending: Duration,
}

impl<T> Tracked<T> {
    /// Works for `query`, or for no query when it is `None`.
    pub fn new(inner: T, query: impl Into<Option<Arc<QueryMemory>>>) -> Self {
        Self {
            inner: ManuallyDrop::new(inner),
            query: query.into(),
            gated: false,
            ticket: Ticket::default(),
            parked_at: None,
            readiness: None,
            pending: Duration::ZERO,
        }
    }

    /// Works for `query` as a task the query spawned: once the server installs CPU slots, each
    /// poll holds one of the query's, or waits for one. See [`slots`](crate::slots).
    pub fn gated(inner: T, query: Arc<QueryMemory>) -> Self {
        Self {
            inner: ManuallyDrop::new(inner),
            query: Some(query),
            gated: true,
            ticket: Ticket::default(),
            parked_at: None,
            readiness: None,
            pending: Duration::ZERO,
        }
    }

    /// Works for the query this thread works for now, if any; for no query otherwise.
    pub fn inheriting(inner: T) -> Self {
        Self::new(inner, current())
    }

    /// Works for no query, whichever query polls it: what it allocates counts only toward the
    /// server, as for work shared between queries.
    pub fn detached(inner: T) -> Self {
        Self::new(inner, None)
    }

    pub fn query(&self) -> Option<&Arc<QueryMemory>> {
        self.query.as_ref()
    }

    /// Polls `inner` with `poll` as the query's work; a gated one holds a CPU slot for the poll
    /// if the server installed them, or waits for one.
    fn poll_with<R>(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        poll: impl FnOnce(Pin<&mut T>, &mut Context<'_>) -> Poll<R>,
    ) -> Poll<R> {
        // SAFETY: `inner` is pinned structurally: it is only ever reached through this pinned
        // projection, never moved, and dropped in place in `Drop`. `Tracked` is `Unpin` only when
        // `T` is. The other fields are not pinned.
        let (inner, query, gated, ticket, parked_at, readiness, pending) = unsafe {
            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut *this.inner),
                this.query.as_ref(),
                this.gated,
                &mut this.ticket,
                &mut this.parked_at,
                &mut this.readiness,
                &mut this.pending,
            )
        };
        let Some(query) = query else {
            return detached(|| poll(inner, cx));
        };
        let Some(slots) = slots::installed() else {
            return in_scope(query, || poll(inner, cx));
        };
        let state = query.slots();
        // Work that a poll of a query runs on this thread is that poll's. A task the gate woke
        // that runs here instead passes the wake on.
        if slots::inside() {
            if ticket.waiting() {
                slots.abandon(state, ticket);
            }
            if let Some(at) = parked_at.take() {
                slots.waited(state, at.elapsed());
            }
            return in_scope(query, || poll(inner, cx));
        }
        if !gated {
            let _poll = EndUngated {
                slots,
                query: state,
                start: Instant::now(),
                previous: slots::begin_frame(std::ptr::null()),
                pending,
                flush: false,
            };
            return in_scope(query, || poll(inner, cx));
        }
        let (readiness, waker) = readiness.get_or_insert_with(|| {
            let readiness = Readiness::new(Arc::clone(state));
            let waker = Waker::from(Arc::clone(&readiness));
            (readiness, waker)
        });
        readiness.begin(cx.waker());
        if !slots.enter(state, ticket, waker) {
            // Waiting at the gate, the task counts among those waiting there.
            if parked_at.is_none() {
                *parked_at = Some(Instant::now());
                slots.parked(state);
            }
            return Poll::Pending;
        }
        if let Some(at) = parked_at.take() {
            slots.waited(state, at.elapsed());
        }
        let _slot = EndPoll {
            slots,
            query: state,
            start: Instant::now(),
            previous: slots::begin_frame(Arc::as_ptr(state)),
            pending,
        };
        let mut cx = Context::from_waker(waker);
        let out = in_scope(query, || poll(inner, &mut cx));
        readiness.end();
        out
    }
}

/// Ends a poll that holds a slot, unwinding included: counts the time it held the slot toward its
/// query and gives the slot up.
struct EndPoll<'a> {
    slots: &'static CpuSlots,
    query: &'a QuerySlots,
    start: Instant,
    previous: slots::Frame,
    pending: &'a mut Duration,
}

impl Drop for EndPoll<'_> {
    fn drop(&mut self) {
        let lent = slots::end_frame(self.previous);
        let end = Instant::now();
        let held = end
            .saturating_duration_since(self.start)
            .saturating_sub(lent);
        self.slots.end(self.query, held, end, self.pending);
    }
}

/// Ends an ungated poll, unwinding included: counts the time it ran toward its query.
struct EndUngated<'a> {
    slots: &'static CpuSlots,
    query: &'a QuerySlots,
    start: Instant,
    previous: slots::Frame,
    pending: &'a mut Duration,
    /// Whether to count all the time now, rather than once there is enough of it.
    flush: bool,
}

impl Drop for EndUngated<'_> {
    fn drop(&mut self) {
        let lent = slots::end_frame(self.previous);
        *self.pending += self.start.elapsed().saturating_sub(lent);
        if self.flush || *self.pending >= slots::FLUSH_RAN {
            self.slots
                .ran(self.query, std::mem::take(self.pending), false);
        }
    }
}

/// Runs `f` for `query` as work outside the query's tasks, as on a thread for blocking work:
/// the time it runs counts toward the query, and takes slots from those the queries divide.
pub fn run_blocking<R>(query: &Arc<QueryMemory>, f: impl FnOnce() -> R) -> R {
    let Some(slots) = slots::installed().filter(|_| !slots::inside()) else {
        return in_scope(query, f);
    };
    let mut pending = Duration::ZERO;
    let _poll = EndUngated {
        slots,
        query: query.slots(),
        start: Instant::now(),
        previous: slots::begin_frame(std::ptr::null()),
        pending: &mut pending,
        flush: true,
    };
    in_scope(query, f)
}

impl<T> Drop for Tracked<T> {
    fn drop(&mut self) {
        if let Some((readiness, _)) = &self.readiness {
            readiness.close();
        }
        if let (Some(at), Some(query), Some(slots)) =
            (self.parked_at.take(), &self.query, slots::installed())
        {
            slots.waited(query.slots(), at.elapsed());
        }
        if let (Some(query), Some(slots)) = (&self.query, slots::installed()) {
            if self.ticket.waiting() {
                slots.abandon(query.slots(), &mut self.ticket);
            }
            if !self.pending.is_zero() {
                slots.ran(query.slots(), std::mem::take(&mut self.pending), self.gated);
            }
        }
        let inner = &mut self.inner;
        // SAFETY: `inner` is dropped once, here, and not used after.
        within(self.query.as_ref(), || unsafe { ManuallyDrop::drop(inner) });
    }
}

impl<T: Future> Future for Tracked<T> {
    type Output = T::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T::Output> {
        self.poll_with(cx, |inner, cx| inner.poll(cx))
    }
}

impl<T: Stream> Stream for Tracked<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T::Item>> {
        self.poll_with(cx, |inner, cx| inner.poll_next(cx))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Runs `f` for `query`, or for no query.
fn within<R>(query: Option<&Arc<QueryMemory>>, f: impl FnOnce() -> R) -> R {
    match query {
        Some(query) => in_scope(query, f),
        None => detached(f),
    }
}
