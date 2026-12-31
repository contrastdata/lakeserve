//! The server's global allocator, backed by mimalloc, with large allocations in mappings of their
//! own, and the controls of its purging.

use core::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, TryLockError};
use std::time::Instant;

use rustfs_mimalloc_sys::{
    mi_collect, mi_free, mi_malloc_aligned, mi_option_set, mi_option_t, mi_realloc_aligned,
    mi_zalloc_aligned,
};

use crate::Purge;

#[cfg(target_os = "linux")]
mod large;

#[cfg(target_os = "linux")]
pub use large::{large_allocation_ranges, map_large_allocations, reused_resident_bytes};

/// The resident bytes of freed memory that allocations took for reuse, ever; only on Linux.
#[cfg(not(target_os = "linux"))]
pub fn reused_resident_bytes() -> usize {
    0
}

/// Gives allocations of at least `bytes` bytes mappings of their own, which ask for transparent
/// huge pages; only on Linux.
#[cfg(not(target_os = "linux"))]
pub fn map_large_allocations(bytes: usize) {
    let _ = bytes;
}

/// The address ranges of the mappings that allocations have of their own; only on Linux.
#[cfg(not(target_os = "linux"))]
pub fn large_allocation_ranges() -> Vec<(usize, usize)> {
    Vec::new()
}

thread_local! {
    static RETURNING: Cell<bool> = const { Cell::new(false) };
}

/// The least allocation whose pages [`returning_freed`] returns to the OS as it is freed: a
/// smaller one is not worth the system call.
#[cfg(target_os = "linux")]
const RETURN_FROM: usize = 32 << 10;

/// Runs `f`, in which the larger allocations that this thread frees return their pages to the OS
/// at once, rather than leave them to the allocator for the purge delay; only on Linux.
///
/// What a cache gives back this way lowers what the process holds by as much, while the memory
/// that queries freed stays for the next allocations to reuse.
pub fn returning_freed<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            RETURNING.set(self.0);
        }
    }
    let _restore = Restore(RETURNING.replace(true));
    f()
}

/// Whether this thread is in [`returning_freed`].
#[inline]
pub fn returns_freed() -> bool {
    RETURNING.try_with(Cell::get).unwrap_or(false)
}

/// A mimalloc allocator for the server's Rust allocations, which gives large ones mappings of their
/// own once [`map_large_allocations`] asks.
pub struct MiMalloc;

// SAFETY: mimalloc supports concurrent allocation and cross-thread deallocation.
// Its aligned APIs honor Layout's alignment, return null on allocation failure,
// and preserve the original allocation when reallocation fails. Mappings of their own start on a
// huge page, which satisfies any alignment they are given for, and are told apart from mimalloc's
// on free by their table.
unsafe impl GlobalAlloc for MiMalloc {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        #[cfg(target_os = "linux")]
        if let Some(ptr) = large::alloc(layout.size(), layout.align(), false) {
            return ptr;
        }
        // SAFETY: GlobalAlloc's caller supplies a valid, nonzero allocation layout.
        let block: *mut u8 = unsafe { mi_malloc_aligned(layout.size(), layout.align()).cast() };
        if layout.size() >= size_of::<*const u8>() && !block.is_null() {
            // SAFETY: the block holds at least a pointer.
            unsafe { prefetch_next_free(block) };
        }
        block
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        #[cfg(target_os = "linux")]
        if let Some(ptr) = large::alloc(layout.size(), layout.align(), true) {
            return ptr;
        }
        // SAFETY: The aligned zeroing API accepts the same layout as alloc.
        unsafe { mi_zalloc_aligned(layout.size(), layout.align()).cast() }
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        #[cfg(target_os = "linux")]
        {
            let returns = layout.size() >= RETURN_FROM && returns_freed();
            if large::dealloc(ptr, layout.size(), returns) {
                return;
            }
            if returns {
                large::return_pages(ptr, layout.size());
            }
        }
        // SAFETY: The caller returns a live allocation from this allocator.
        unsafe { mi_free(ptr.cast()) };
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        #[cfg(target_os = "linux")]
        if let Some(new) = large::realloc(ptr, layout.size(), layout.align(), new_size) {
            return new;
        }
        #[cfg(target_os = "linux")]
        if large::owns(ptr, layout.size()) || large::wants(new_size, layout.align()) {
            // SAFETY: the caller supplies a live allocation and a valid nonzero new size.
            return unsafe { self.realloc_by_copy(ptr, layout, new_size) };
        }
        // SAFETY: The caller supplies a live allocation and a valid nonzero new size.
        unsafe { mi_realloc_aligned(ptr.cast(), new_size, layout.align()).cast() }
    }
}

/// Starts to fetch the block that the next allocation of the size of `block`, which mimalloc just
/// returned, takes.
///
/// The free blocks of a page form a list through their first words, so taking one waits until its
/// first word is loaded, for a hundred nanoseconds if the block was last used long ago or on
/// another core. That wait was 2% of the CPU time of TPC-H and TPC-DS. The first word of `block`
/// still holds the address of the free block after it. TCMalloc prefetches the next block of a
/// size on each allocation too.
///
/// # Safety
///
/// `block` must be valid for reads of a pointer, which need not be one to memory.
#[inline(always)]
unsafe fn prefetch_next_free(block: *const u8) {
    // SAFETY: valid by the contract of this function. mimalloc wrote the word, or, in a block that
    // it cut an aligned allocation out of, an earlier owner; any address may be prefetched, as
    // that neither faults nor reads anything a program can see.
    unsafe {
        let next = block.cast::<*const i8>().read_unaligned();
        #[cfg(target_arch = "x86_64")]
        core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(next);
        #[cfg(target_arch = "aarch64")]
        core::arch::asm!(
            "prfm pldl1keep, [{next}]",
            next = in(reg) next,
            options(nostack, preserves_flags, readonly),
        );
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        let _ = next;
    }
}

impl MiMalloc {
    /// Moves an allocation between a mapping of its own and mimalloc: allocates anew, copies what
    /// both sizes hold and frees the old one.
    ///
    /// # Safety
    ///
    /// As [`GlobalAlloc::realloc`].
    #[cfg(target_os = "linux")]
    #[cold]
    unsafe fn realloc_by_copy(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the new layout keeps the old alignment, and the caller guarantees the size.
        let new_layout = unsafe { Layout::from_size_align_unchecked(new_size, layout.align()) };
        // SAFETY: as alloc; the new allocation is checked before it is written.
        let new = unsafe { self.alloc(new_layout) };
        if !new.is_null() {
            // SAFETY: both allocations are live and distinct, and each holds the bytes copied.
            unsafe {
                std::ptr::copy_nonoverlapping(ptr, new, layout.size().min(new_size));
                self.dealloc(ptr, layout);
            }
        }
        new
    }
}

// A forced collection can purge every arena, but it only drains the calling
// thread's heap. A worker must process frees queued by consumers of its
// output before the governor can purge the empty pages.
static REQUESTED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static COLLECTED: Cell<usize> = const { Cell::new(0) };
}

/// Service the latest outstanding request once on this thread. A worker that
/// missed several requests while parked need only visit its heap once.
#[inline]
pub(crate) fn collect_if_requested() {
    let requested = REQUESTED.load(Ordering::Relaxed);
    if COLLECTED.get() != requested {
        COLLECTED.set(requested);
        for _ in 0..RETIRED_FOR {
            // SAFETY: mi_collect visits the calling thread's heap. It also purges arenas that are
            // due, but `set_purge_delay` leaves none due: that work takes long after a query that
            // freed gigabytes, and this thread may be about to start the next one.
            unsafe { mi_collect(false) };
        }
    }
}

/// How many collections of its heap a thread keeps an empty page for, where the page's blocks are
/// larger than 10 KiB: mimalloc's `MI_RETIRE_CYCLES / 4`. Such pages are 512 KiB or 4 MiB, one for
/// each size of block that the thread used last. A page of smaller blocks is 64 KiB, and stays.
const RETIRED_FOR: usize = 4;

/// Held by the thread that purges: see [`collect`].
static PURGING: Mutex<()> = Mutex::new(());

/// Purge shared arenas and large mappings after the purge delay, or immediately
/// with [`Purge::All`]. Whenever it purges, it also asks threads to return empty pages
/// at their next scope boundary, or before they next wait for work. The governor
/// can purge those pages on subsequent passes.
///
/// [`Purge::DueInParts`] and [`Purge::All`] return free memory down to mimalloc's 64 KiB slices
/// even inside huge pages, which [`Purge::Due`] returns only whole: a process short of memory gives
/// back what huge pages hold beyond its allocations, at the cost of splitting them. A purge of
/// whole huge pages leaves the smaller ranges of an arena where no later purge finds them, not even
/// one of all memory, until something else in that arena is freed. So a process short of memory
/// cannot leave them to the purge that follows once it is refused some.
///
/// Returns whether it purged, or left that to mimalloc, which purges what is due. While another
/// thread purges it does not: mimalloc lets one purge at a time, and what was free may still be
/// resident when this returns.
pub fn collect(purge: Purge) -> bool {
    let force = purge == Purge::All;
    let _purging = match PURGING.try_lock() {
        Ok(purging) => purging,
        Err(TryLockError::Poisoned(e)) => e.into_inner(),
        Err(TryLockError::WouldBlock) => {
            if force {
                // The purge that runs may miss what threads hand over now. The next one takes it.
                REQUESTED.fetch_add(1, Ordering::Relaxed);
                collect_if_requested();
            }
            return false;
        }
    };
    initialize_heap();
    let in_parts = purge != Purge::Due;
    let delay = PURGE_DELAY_MS.load(Ordering::Relaxed);
    let now = now_ms();
    let due = now.saturating_sub(PURGED_AT_MS.load(Ordering::Relaxed)) >= delay;
    let purges = force || (delay > 0 && due);
    if purges {
        PURGED_AT_MS.store(now, Ordering::Relaxed);
    }
    // Where mimalloc keeps its own delay, a collection purges a quarter of the arenas whose memory
    // is due: four reach them all.
    let collections = if purges || delay > 0 { 1 } else { 4 };
    if purges {
        // Only a hint. No data is published, and the governor still measures
        // the process before crediting freed memory. This thread is about to
        // collect its own heap, so it has already answered the request.
        let previous = REQUESTED.fetch_add(1, Ordering::Relaxed);
        COLLECTED.set(previous.wrapping_add(1));
    }
    if in_parts {
        set_minimal_purge_kib(SLICE_KIB);
    }
    for _ in 0..collections {
        // SAFETY: mi_collect takes no pointers and may be called from any thread.
        unsafe { mi_collect(purges) };
    }
    #[cfg(target_os = "linux")]
    large::collect(force);
    if in_parts {
        set_minimal_purge_kib(0);
    }
    purges || delay == 0
}

/// Has mimalloc set up the calling thread's heap, which it does at the thread's first allocation:
/// a collection before that does nothing.
fn initialize_heap() {
    // SAFETY: a block of any size is freed once, also a null one.
    unsafe { mi_free(mi_malloc_aligned(1, 1)) };
}

/// mimalloc's arena slice in KiB, its smallest unit of purging.
const SLICE_KIB: core::ffi::c_long = 64;

/// The least memory mimalloc returns to the OS at once, in KiB: zero for its own choice (2 MiB
/// where its arenas ask for huge pages).
fn set_minimal_purge_kib(kib: core::ffi::c_long) {
    // SAFETY: setting an option takes no pointers; mimalloc reads it on each purge.
    unsafe { mi_option_set(mi_option_t::mi_option_minimal_purge_size, kib) };
}

/// Leaves returning freed memory to the OS to `collect`: a thread collects its own heap, which
/// returns the memory of the whole process that has been free for the purge delay, every million
/// allocations that miss its free lists rather than every 10 000. After a query frees gigabytes,
/// that return takes long enough to stall the thread of a later query that happened to trigger it.
pub fn leave_purging_to_collect() {
    // SAFETY: setting an option takes no pointers; mimalloc reads it on each slow allocation.
    unsafe { mi_option_set(mi_option_t::mi_option_generic_collect, 1_000_000) };
}

/// Has mimalloc ask the kernel to back the arenas it maps from now on with transparent huge pages
/// (`madvise(MADV_HUGEPAGE)`), or not. Arenas mapped before keep what they asked for.
///
/// With them, mimalloc returns free memory to the OS only in whole 2 MiB ranges (its default on
/// Linux, `allow_thp=2`): returning less splits a huge page into small ones, which the next
/// allocation there faults back in one by one, so the process pays the faults that huge pages
/// save. Without them, it returns free memory down to the small page.
pub fn set_transparent_huge_pages(allow: bool) {
    let mode = if allow { WHOLE_HUGE_PAGES } else { 0 };
    // SAFETY: setting an option takes no pointers; mimalloc reads it when it maps and purges
    // memory.
    unsafe { mi_option_set(mi_option_t::mi_option_allow_thp, mode) };
}

/// mimalloc's `allow_thp` mode that asks for huge pages and purges only whole ones.
const WHOLE_HUGE_PAGES: core::ffi::c_long = 2;

/// How long freed memory in mimalloc's arenas stays there, in milliseconds, if [`collect`] keeps
/// the time; zero if mimalloc does.
static PURGE_DELAY_MS: AtomicU64 = AtomicU64::new(0);
/// When [`collect`] last purged the arenas, in milliseconds of [`now_ms`].
static PURGED_AT_MS: AtomicU64 = AtomicU64::new(0);

/// Milliseconds since this was first asked.
fn now_ms() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    u64::try_from(START.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Has [`collect`] return freed memory to the OS every `milliseconds`, in arenas, and once it has
/// been free that long in the mappings of large allocations.
///
/// In arenas mimalloc would return it on whichever thread collects once it is due, for the whole
/// process, and it has no collection that does not. So nothing there is ever due to mimalloc, and
/// `collect` forces the purge when it is time.
pub fn set_purge_delay(milliseconds: i32) {
    PURGE_DELAY_MS.store(u64::try_from(milliseconds).unwrap_or(0), Ordering::Relaxed);
    let delay = if milliseconds > 0 {
        NEVER_DUE
    } else {
        milliseconds
    };
    // SAFETY: setting an option takes no pointers; mimalloc reads these on each purge.
    unsafe {
        mi_option_set(mi_option_t::mi_option_purge_delay, delay.into());
        mi_option_set(mi_option_t::mi_option_arena_purge_mult, 1);
    }
    #[cfg(target_os = "linux")]
    large::set_delay(milliseconds);
}

/// A purge delay in milliseconds that no memory reaches: 24 days, and each forced purge starts it
/// again.
const NEVER_DUE: i32 = i32::MAX;

#[cfg(test)]
mod tests {
    use rustfs_mimalloc_sys::mi_option_get;

    use super::*;

    fn option(option: mi_option_t) -> core::ffi::c_long {
        // SAFETY: reading an option takes no pointers.
        unsafe { mi_option_get(option) }
    }

    #[test]
    fn a_purge_beside_another_leaves_the_memory_to_it() {
        let _purging = PURGING.lock();
        for purge in [Purge::Due, Purge::DueInParts, Purge::All] {
            assert!(!collect(purge));
        }
    }

    #[test]
    fn huge_page_arenas_return_memory_in_whole_huge_pages_unless_forced() {
        set_transparent_huge_pages(true);
        assert_eq!(option(mi_option_t::mi_option_allow_thp), WHOLE_HUGE_PAGES);
        collect(Purge::All);
        assert_eq!(option(mi_option_t::mi_option_minimal_purge_size), 0);
        set_transparent_huge_pages(false);
        assert_eq!(option(mi_option_t::mi_option_allow_thp), 0);
    }
}
