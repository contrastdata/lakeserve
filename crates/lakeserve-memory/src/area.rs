//! What the parts of the server that are not queries hold: ingest, the commits of its
//! publications, maintenance, the caches of decoded metadata and the sessions.
//!
//! A thread that works for one of them outside any query, inside [`in_area`] or an [`InArea`]
//! future or stream, counts what it allocates and frees toward that [`Area`]. A query's own scope
//! takes precedence: the work of a query that a part runs, such as the plan of a publication's
//! commit, counts toward the query while it runs. What one part allocates and another frees moves
//! between them, so each count is what the part holds only as far as it frees what it allocated:
//! a value that outlives its part's work, such as a cache's entry, is held with [`AreaHeld`].

use std::future::Future;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::Stream;

use crate::allocator::{area_index, exchange_area};
use crate::query::QueryMemory;
use crate::scope::{detached, in_scope};
use crate::tracker::MemoryTracker;

/// A part of the server that is not a query, whose allocations are counted on their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Area {
    /// Buffered ingest: decoding requests, the journals, the buffers and the publishers.
    Ingest = 1,
    /// The rows that ingest's publications are committing to their tables. The commits run as
    /// queries, which count their own work.
    Publication = 2,
    /// Background maintenance: its scheduler, its reads of tables and the procedures it runs.
    Maintenance = 3,
    /// The caches of decoded table metadata that sessions share.
    Metadata = 4,
    /// The session manager and the state of the sessions it keeps.
    Sessions = 5,
}

/// What one area holds: what its threads allocated outside any query, and the values it adopted.
#[derive(Debug)]
struct AreaMemory {
    allocated: MemoryTracker,
    adopted: AtomicUsize,
}

static AREAS: [AreaMemory; Area::ALL.len()] = [const {
    AreaMemory {
        allocated: MemoryTracker::new(),
        adopted: AtomicUsize::new(0),
    }
}; Area::ALL.len()];

impl Area {
    pub const ALL: [Area; 5] = [
        Area::Ingest,
        Area::Publication,
        Area::Maintenance,
        Area::Metadata,
        Area::Sessions,
    ];

    /// The index of no area.
    pub(crate) const NONE: u8 = 0;

    /// The area's name, as metrics and status label it.
    pub fn name(self) -> &'static str {
        match self {
            Area::Ingest => "ingest",
            Area::Publication => "publication",
            Area::Maintenance => "maintenance",
            Area::Metadata => "metadata",
            Area::Sessions => "sessions",
        }
    }

    fn state(self) -> &'static AreaMemory {
        &AREAS[usize::from(self as u8 - 1)]
    }

    /// What the area's threads allocated outside any query and have not freed.
    pub fn allocated(self) -> &'static MemoryTracker {
        &self.state().allocated
    }

    /// What the values the area holds count toward it: see [`AreaHeld`].
    pub fn adopted(self) -> usize {
        self.state().adopted.load(Ordering::Relaxed)
    }

    /// What the area holds.
    pub fn held(self) -> usize {
        self.allocated().used().saturating_add(self.adopted())
    }

    fn adopt(self, bytes: usize) {
        self.state().adopted.fetch_add(bytes, Ordering::Relaxed);
    }

    fn release(self, bytes: usize) {
        self.state().adopted.fetch_sub(bytes, Ordering::Relaxed);
    }

    pub(crate) fn from_index(index: u8) -> Option<Self> {
        match index {
            1 => Some(Area::Ingest),
            2 => Some(Area::Publication),
            3 => Some(Area::Maintenance),
            4 => Some(Area::Metadata),
            5 => Some(Area::Sessions),
            _ => None,
        }
    }
}

/// Runs `f` on this thread for `area`, outside any query: what it allocates and frees counts
/// toward the area, and toward no query the thread works for.
pub fn in_area<R>(area: Area, f: impl FnOnce() -> R) -> R {
    detached(|| {
        let _area = AreaGuard::enter(area as u8);
        f()
    })
}

/// The area this thread works for outside any query, if any.
pub fn current_area() -> Option<Area> {
    Area::from_index(area_index())
}

/// Restores the area before, unwinding included.
struct AreaGuard {
    previous: u8,
}

impl AreaGuard {
    fn enter(index: u8) -> Self {
        Self {
            previous: exchange_area(index),
        }
    }
}

impl Drop for AreaGuard {
    fn drop(&mut self) {
        exchange_area(self.previous);
    }
}

/// A future or stream that works for an area: what it allocates and frees while it is polled,
/// and when it is dropped, counts toward the area, outside the scope of any query that polls it,
/// whichever thread polls it.
#[derive(Debug)]
pub struct InArea<T> {
    // Pinned whenever `InArea` is: never moved out, dropped in place.
    inner: ManuallyDrop<T>,
    area: Option<Area>,
}

impl<T> InArea<T> {
    pub fn new(inner: T, area: Area) -> Self {
        Self {
            inner: ManuallyDrop::new(inner),
            area: Some(area),
        }
    }

    /// Works for no area and no query, such as work an area hands to a query it plans: what the
    /// query frees of it then counts toward no area.
    pub fn outside(inner: T) -> Self {
        Self {
            inner: ManuallyDrop::new(inner),
            area: None,
        }
    }

    fn project(self: Pin<&mut Self>) -> (Pin<&mut T>, Option<Area>) {
        // SAFETY: `inner` is pinned structurally: it is only ever reached through this pinned
        // projection, never moved, and dropped in place in `Drop`. `InArea` is `Unpin` only when
        // `T` is.
        unsafe {
            let this = self.get_unchecked_mut();
            (Pin::new_unchecked(&mut *this.inner), this.area)
        }
    }
}

impl<T: Future> Future for InArea<T> {
    type Output = T::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T::Output> {
        let (inner, area) = self.project();
        within(area, || inner.poll(cx))
    }
}

impl<T: Stream> Stream for InArea<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T::Item>> {
        let (inner, area) = self.project();
        within(area, || inner.poll_next(cx))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl<T> Drop for InArea<T> {
    fn drop(&mut self) {
        let inner = &mut self.inner;
        // SAFETY: `inner` is dropped once, here, and not used after.
        within(self.area, || unsafe { ManuallyDrop::drop(inner) });
    }
}

/// Runs `f` for `area`, or for no area and no query.
fn within<R>(area: Option<Area>, f: impl FnOnce() -> R) -> R {
    match area {
        Some(area) => in_area(area, f),
        None => outside(f),
    }
}

/// A value that a part of the server holds beyond its work, such as a cache's entry.
///
/// One its area's work allocated, held with [`AreaHeld::new`], is freed in the area, by whichever
/// thread drops it. One allocated elsewhere, or measured as it is made, counts toward the area
/// as adopted while it lives, as a [`Charged`](crate::Charged) value counts toward a query, and is
/// freed outside any area or query.
#[derive(Debug)]
pub struct AreaHeld<T> {
    value: ManuallyDrop<T>,
    area: Area,
    /// The bytes the value counts toward its area as adopted: `None` for a value its area's work
    /// allocated.
    adopted: Option<usize>,
}

impl<T> AreaHeld<T> {
    /// Holds `value`, which `area`'s work allocated, for the area.
    pub fn new(value: T, area: Area) -> Self {
        Self {
            value: ManuallyDrop::new(value),
            area,
            adopted: None,
        }
    }

    /// Holds `value` for `area`, counting `bytes` of it toward the area while it lives.
    pub fn adopt(value: T, bytes: usize, area: Area) -> Self {
        area.adopt(bytes);
        Self {
            value: ManuallyDrop::new(value),
            area,
            adopted: Some(bytes),
        }
    }

    /// Makes the value with `make`, outside any query, and holds it for `area`, counting what
    /// making it left allocated on this thread toward the area while it lives.
    pub fn make(area: Area, make: impl FnOnce() -> T) -> Self {
        let (value, bytes) = measured(make);
        Self::adopt(value, bytes, area)
    }

    /// The bytes the value counts toward its area as adopted, if it was adopted.
    pub fn adopted(&self) -> Option<usize> {
        self.adopted
    }
}

impl<T> Deref for AreaHeld<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> Drop for AreaHeld<T> {
    fn drop(&mut self) {
        let value = &mut self.value;
        // SAFETY: `value` is dropped once, here, and not used after.
        let free = || unsafe { ManuallyDrop::drop(value) };
        match self.adopted {
            None => in_area(self.area, free),
            Some(bytes) => {
                outside(free);
                self.area.release(bytes);
            }
        }
    }
}

/// Runs `f` and returns what it left allocated on this thread: what it allocated less what it
/// freed, or zero if it freed more. It counts toward no query or area.
pub fn measured<R>(f: impl FnOnce() -> R) -> (R, usize) {
    let probe = QueryMemory::new();
    let out = outside(|| in_scope(&probe, f));
    (out, probe.allocated().used())
}

/// Runs `f` for no query and no area: what it allocates and frees counts only toward the server.
fn outside<R>(f: impl FnOnce() -> R) -> R {
    detached(|| {
        let _area = AreaGuard::enter(Area::NONE);
        f()
    })
}
