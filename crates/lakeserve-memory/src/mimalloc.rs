//! The server's global allocator, backed by mimalloc, with large allocations in mappings of their
//! own, and the controls of its purging.

use core::alloc::{GlobalAlloc, Layout};

use rustfs_mimalloc_sys::{
    mi_collect, mi_free, mi_malloc_aligned, mi_option_set, mi_option_t, mi_realloc_aligned,
    mi_zalloc_aligned,
};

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
        unsafe { mi_malloc_aligned(layout.size(), layout.align()).cast() }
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
        if large::dealloc(ptr, layout.size()) {
            return;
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

/// Returns memory that has been free for mimalloc's purge delay to the OS, for the whole process;
/// with `force`, all free memory now. mimalloc does this only when a thread collects, which a busy
/// thread does now and then and an idle one never does: a server calls this periodically.
///
/// Forcing returns free memory down to mimalloc's 64 KiB slices even inside huge pages, which it
/// otherwise returns only whole: a process above its memory limit gives back what huge pages
/// hold beyond its allocations, at the cost of splitting them.
pub fn collect(force: bool) {
    // Short of forcing, a collection purges a quarter of the arenas whose memory is due: four
    // reach them all.
    let collections = if force { 1 } else { 4 };
    if force {
        set_minimal_purge_kib(SLICE_KIB);
    }
    for _ in 0..collections {
        // SAFETY: mi_collect takes no pointers and may be called from any thread.
        unsafe { mi_collect(force) };
    }
    #[cfg(target_os = "linux")]
    large::collect(force);
    if force {
        set_minimal_purge_kib(0);
    }
}

/// mimalloc's arena slice in KiB, its smallest unit of purging.
const SLICE_KIB: core::ffi::c_long = 64;

/// The least memory mimalloc returns to the OS at once, in KiB: zero for its own choice (2 MiB
/// where its arenas ask for huge pages).
fn set_minimal_purge_kib(kib: core::ffi::c_long) {
    // SAFETY: setting an option takes no pointers; mimalloc reads it on each purge.
    unsafe { mi_option_set(mi_option_t::mi_option_minimal_purge_size, kib) };
}

/// Has each thread collect its own heap every `allocations` allocations that miss its free
/// lists: it frees the pages of its that other threads emptied, which no other thread can, then
/// returns what of the whole process has been free for the purge delay.
///
/// A thread keeps a page it allocated from until it collects, even once other threads freed every
/// block in it, and [`collect`] reaches only the calling thread's pages. Under ingest, where one
/// thread decodes or reads rows that another commits and frees, threads that seldom collect hold
/// gigabytes of such pages: a million allocations between collections left 1.8 GiB of slack on
/// average in a steady 32-client ingest run, against 1.3 GiB at mimalloc's 10 000 and 1.0 GiB at
/// 1 000.
pub fn collect_thread_heaps_every(allocations: core::ffi::c_long) {
    // SAFETY: setting an option takes no pointers; mimalloc reads it on each slow allocation.
    unsafe { mi_option_set(mi_option_t::mi_option_generic_collect, allocations) };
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

/// Returns freed memory to the OS once it has been free for `milliseconds`, in arenas and the
/// mappings of large allocations as well (mimalloc's defaults: 1 s, and 4 s in arenas).
pub fn set_purge_delay(milliseconds: i32) {
    // SAFETY: setting an option takes no pointers; mimalloc reads these on each purge.
    unsafe {
        mi_option_set(mi_option_t::mi_option_purge_delay, milliseconds.into());
        mi_option_set(mi_option_t::mi_option_arena_purge_mult, 1);
    }
    #[cfg(target_os = "linux")]
    large::set_delay(milliseconds);
}

#[cfg(test)]
mod tests {
    use rustfs_mimalloc_sys::mi_option_get;

    use super::*;

    fn option(option: mi_option_t) -> core::ffi::c_long {
        // SAFETY: reading an option takes no pointers.
        unsafe { mi_option_get(option) }
    }

    #[test]
    fn huge_page_arenas_return_memory_in_whole_huge_pages_unless_forced() {
        set_transparent_huge_pages(true);
        assert_eq!(option(mi_option_t::mi_option_allow_thp), WHOLE_HUGE_PAGES);
        collect(true);
        assert_eq!(option(mi_option_t::mi_option_minimal_purge_size), 0);
        set_transparent_huge_pages(false);
        assert_eq!(option(mi_option_t::mi_option_allow_thp), 0);
    }
}
