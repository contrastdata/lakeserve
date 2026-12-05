//! The global allocator's accounting, and the thread-local state it keeps.
//!
//! The allocator calls into this module for every allocation, so nothing here may allocate,
//! block or panic on the common path. Thread-local state is in `const` cells without destructors,
//! which compile to plain loads and stores at a fixed offset from the thread pointer; the one
//! thread-local with a destructor, which reports what a thread still holds back when it exits,
//! is touched once per thread, from the cold path.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::ptr;

use crate::area::Area;
use crate::query::QueryMemory;
use crate::tracker::ServerMemory;

/// A thread reports what it allocated and freed once the difference passes this either way.
///
/// ClickHouse batches 4 MiB per thread; a server here runs several Tokio runtimes and blocking
/// pools, a few hundred threads, so a smaller batch keeps the server's count within tens of
/// megabytes rather than a gigabyte, at an atomic add per 256 KiB allocated.
pub const FLUSH_BYTES: usize = 256 << 10;

/// Where a thread is in its life, as accounting sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ThreadState {
    /// It has not reported yet, so nothing reports for it when it exits.
    New,
    /// It is arranging to report when it exits: what it allocates meanwhile is reported at once.
    Arming,
    /// It batches what it allocates.
    Armed,
    /// It is exiting: what it allocates is reported at once.
    Exiting,
}

thread_local! {
    /// What the thread allocated, less what it freed, and has not reported to the server.
    static PENDING: Cell<isize> = const { Cell::new(0) };
    /// What the thread allocated, less what it freed, and has not reported to its scope.
    static SCOPED: Cell<isize> = const { Cell::new(0) };
    /// The query whose work the thread polls, or null.
    static SCOPE: Cell<*const QueryMemory> = const { Cell::new(ptr::null()) };
    /// The part of the server the thread works for outside any query: an [`Area`]'s index, or
    /// [`Area::NONE`].
    static AREA: Cell<u8> = const { Cell::new(Area::NONE) };
    static STATE: Cell<ThreadState> = const { Cell::new(ThreadState::New) };
    static EXIT: ReportOnExit = const { ReportOnExit(Cell::new(None)) };
}

/// Reports what its thread holds back to the server when the thread exits.
struct ReportOnExit(Cell<Option<&'static ServerMemory>>);

impl Drop for ReportOnExit {
    fn drop(&mut self) {
        STATE.set(ThreadState::Exiting);
        let pending = PENDING.replace(0);
        if let Some(server) = self.0.get() {
            server.add(pending);
        }
    }
}

/// A global allocator that reports what it allocates to the server's [`ServerMemory`], and to
/// the query whose work the thread polls.
///
/// ```ignore
/// #[global_allocator]
/// static GLOBAL: TrackingAllocator<MiMalloc> = TrackingAllocator::new(MiMalloc, &SERVER);
/// ```
#[derive(Debug)]
pub struct TrackingAllocator<A> {
    inner: A,
    server: &'static ServerMemory,
}

impl<A> TrackingAllocator<A> {
    pub const fn new(inner: A, server: &'static ServerMemory) -> Self {
        Self { inner, server }
    }
}

// SAFETY: every method forwards to the inner allocator with the caller's arguments and returns
// its result; accounting neither allocates nor touches the memory.
unsafe impl<A: GlobalAlloc> GlobalAlloc for TrackingAllocator<A> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `alloc`'s contract.
        let ptr = unsafe { self.inner.alloc(layout) };
        if !ptr.is_null() {
            record(self.server, layout.size().cast_signed());
        }
        ptr
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds `alloc_zeroed`'s contract.
        let ptr = unsafe { self.inner.alloc_zeroed(layout) };
        if !ptr.is_null() {
            record(self.server, layout.size().cast_signed());
        }
        ptr
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller upholds `dealloc`'s contract.
        unsafe { self.inner.dealloc(ptr, layout) };
        record(self.server, -layout.size().cast_signed());
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller upholds `realloc`'s contract.
        let new = unsafe { self.inner.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            // Both sizes are at most `isize::MAX`, so the difference fits.
            record(
                self.server,
                new_size.cast_signed() - layout.size().cast_signed(),
            );
        }
        new
    }
}

/// Counts `delta` bytes allocated by this thread.
#[inline(always)]
fn record(server: &'static ServerMemory, delta: isize) {
    SCOPED.set(SCOPED.get().wrapping_add(delta));
    let pending = PENDING.get().wrapping_add(delta);
    if pending.unsigned_abs() < FLUSH_BYTES && STATE.get() == ThreadState::Armed {
        PENDING.set(pending);
    } else {
        PENDING.set(0);
        flush(server, pending);
    }
}

/// Reports `pending` bytes to the server, and what the thread holds back for its scope to the
/// query, or else to its area; arranges for the thread to report when it exits, the first time.
#[cold]
#[inline(never)]
fn flush(server: &'static ServerMemory, pending: isize) {
    server.add(pending);
    let scope = SCOPE.get();
    if !scope.is_null() {
        // SAFETY: the scope is set only inside `in_scope`, which borrows the query's `Arc` on
        // this thread until it restores the scope before.
        unsafe { &*scope }.allocated().add(SCOPED.replace(0));
    } else if let Some(area) = Area::from_index(AREA.get()) {
        area.allocated().add(SCOPED.replace(0));
    }
    if STATE.get() == ThreadState::New {
        // Registering the destructor may allocate: in the meantime, the thread reports at once
        // rather than arming again.
        STATE.set(ThreadState::Arming);
        let armed = EXIT.try_with(|exit| exit.0.set(Some(server))).is_ok();
        STATE.set(if armed {
            ThreadState::Armed
        } else {
            ThreadState::Exiting
        });
    }
}

/// Makes `scope` the query this thread works for; returns the one before. What the thread
/// allocated for the query before, or for its area outside any query, goes to it first.
pub(crate) fn exchange_scope(scope: *const QueryMemory) -> *const QueryMemory {
    let previous = SCOPE.replace(scope);
    let scoped = SCOPED.replace(0);
    if scoped != 0 {
        if !previous.is_null() {
            // SAFETY: see `flush`; the caller is about to leave or enter within `previous`'s
            // scope.
            unsafe { &*previous }.allocated().add(scoped);
        } else if let Some(area) = Area::from_index(AREA.get()) {
            area.allocated().add(scoped);
        }
    }
    previous
}

/// Makes the area of `index` the one this thread works for outside any query; returns the index
/// of the one before. Outside any query, what the thread allocated for the area before goes to
/// it first.
pub(crate) fn exchange_area(index: u8) -> u8 {
    if SCOPE.get().is_null() {
        let scoped = SCOPED.replace(0);
        if scoped != 0
            && let Some(area) = Area::from_index(AREA.get())
        {
            area.allocated().add(scoped);
        }
    }
    AREA.replace(index)
}

/// The index of the area this thread works for outside any query.
pub(crate) fn area_index() -> u8 {
    AREA.get()
}

/// The query this thread works for, or null.
pub(crate) fn scope() -> *const QueryMemory {
    SCOPE.get()
}
