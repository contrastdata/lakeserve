//! Large allocations in mappings of their own.
//!
//! From [`map_large_allocations`] on, an allocation of at least the size given gets an anonymous
//! mapping of its own, which starts on a huge page and asks the kernel once for transparent huge
//! pages over it (`madvise(MADV_HUGEPAGE)`). The hash tables, accumulators and buffers of millions
//! of groups or rows that queries reach at random take one TLB entry per 2 MiB this way rather
//! than one per 4 KiB; no other allocation shares their huge pages; and mimalloc's mappings keep
//! the advice they have, since no allocation in them changes it.
//!
//! A freed mapping waits for the purge delay for an allocation that fits in it, then returns to the
//! OS at the next [`super::collect`]: a query that frees and allocates large buffers in turn reuses
//! their pages rather than faulting them in again, which [`reused_resident_bytes`] counts. Growing
//! an allocation moves its pages (`mremap`) rather than copying them.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

/// The size of a huge page on kernels with 4 KiB pages, to which mappings are aligned.
const HUGE_PAGE: usize = 2 << 20;

/// Allocations of at least this many bytes get mappings of their own: zero for none.
static FROM: AtomicUsize = AtomicUsize::new(0);

/// The least size from which allocations have had mappings of their own, which frees of smaller
/// allocations need not look up: `usize::MAX` until some have.
static FLOOR: AtomicUsize = AtomicUsize::new(usize::MAX);

/// How long a freed mapping waits for reuse, in milliseconds: mimalloc's purge delay.
static DELAY_MS: AtomicU64 = AtomicU64::new(1000);

/// See [`reused_resident_bytes`].
static REUSED: AtomicUsize = AtomicUsize::new(0);

static MAPPINGS: Mutex<Mappings> = Mutex::new(Mappings::new());

/// Gives allocations of at least `bytes` bytes, and at least a huge page, mappings of their own
/// from now on; zero turns this off. Allocations mapped before stay so until freed.
pub fn map_large_allocations(bytes: usize) {
    let from = if bytes == 0 { 0 } else { bytes.max(HUGE_PAGE) };
    if from != 0 {
        FLOOR.fetch_min(from, Ordering::Relaxed);
    }
    FROM.store(from, Ordering::Relaxed);
}

/// The address ranges of the mappings that allocations have of their own, live or waiting for
/// reuse, as `(start, end)`.
pub fn large_allocation_ranges() -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    loop {
        let wanted = lock().len();
        // Reserved before the lock is taken: allocating under it could need it again.
        ranges.reserve(wanted);
        let mappings = lock();
        if mappings.len() <= ranges.capacity() {
            ranges.extend(mappings.ranges());
            return ranges;
        }
    }
}

/// The bytes of the freed mappings that allocations have taken for reuse, as far as they were
/// resident when taken, ever, wrapping around. A freed mapping is resident memory that no
/// allocation accounts for until one takes it, which then holds it at no cost in memory: the
/// memory governor takes it out of what it counts beyond the allocations.
pub fn reused_resident_bytes() -> usize {
    REUSED.load(Ordering::Relaxed)
}

pub(super) fn set_delay(milliseconds: i32) {
    DELAY_MS.store(u64::try_from(milliseconds).unwrap_or(0), Ordering::Relaxed);
}

/// Whether an allocation of `size` bytes aligned to `align` is one for a mapping of its own.
#[inline]
pub(super) fn wants(size: usize, align: usize) -> bool {
    let from = FROM.load(Ordering::Relaxed);
    from != 0 && size >= from && align <= HUGE_PAGE
}

/// Allocates `size` bytes aligned to `align` in a mapping of its own, zeroed if asked; `None` where
/// the allocation is not one for a mapping of its own or none could be made.
#[inline]
pub(super) fn alloc(size: usize, align: usize, zeroed: bool) -> Option<*mut u8> {
    if !wants(size, align) {
        return None;
    }
    map_allocation(size, zeroed)
}

#[cold]
fn map_allocation(size: usize, zeroed: bool) -> Option<*mut u8> {
    let len = os::round_to_page(size);
    // Pages reused are not zero: a zeroed allocation takes fresh ones, which fault in as zeros.
    let reused = if zeroed { None } else { lock().take(len) };
    let (start, len) = match reused {
        Some((start, waiting)) => {
            let kept = os::shrink(start, waiting, len);
            REUSED.fetch_add(os::resident(start, kept), Ordering::Relaxed);
            (start, kept)
        }
        None => (os::map(len)?, len),
    };
    if lock().insert(start, len, Room::Within) {
        Some(start as *mut u8)
    } else {
        os::unmap(start, len);
        None
    }
}

/// Returns the whole pages within the `size` bytes at `ptr`, an allocation of mimalloc's that is
/// about to be freed, to the OS, but for the page it starts in. They stay mapped, and are zero when
/// next touched.
///
/// mimalloc links its free blocks through their first bytes. Were the first page returned as part
/// of a whole huge page, that write would fault all of the huge page back in.
#[cold]
pub(super) fn return_pages(ptr: *mut u8, size: usize) {
    os::discard(ptr as usize + 1, size.saturating_sub(1));
}

/// Frees the allocation of `size` bytes at `ptr` if it has a mapping of its own, which waits for
/// reuse, or returns to the OS `at_once`; returns whether it had.
#[inline]
pub(super) fn dealloc(ptr: *mut u8, size: usize, at_once: bool) -> bool {
    if !could_own(ptr, size) {
        return false;
    }
    let now = os::now_ms();
    let evicted = {
        let mut mappings = lock();
        let Some(len) = mappings.remove(ptr as usize) else {
            return false;
        };
        if at_once {
            Some((ptr as usize, len))
        } else {
            mappings.wait(ptr as usize, len, now)
        }
    };
    if let Some((start, len)) = evicted {
        os::unmap(start, len);
    }
    true
}

/// Resizes the allocation of `size` bytes at `ptr` to `new_size` if it has a mapping of its own and
/// is to keep one: `Some` with the new address, or null where the mapping could not grow and the
/// allocation lives on; `None` where the allocation is not one to resize so.
pub(super) fn realloc(ptr: *mut u8, size: usize, align: usize, new_size: usize) -> Option<*mut u8> {
    if !wants(new_size, align) {
        return None;
    }
    // Out of the table while it moves, so that an allocation mapped where it was meanwhile is
    // not taken for it.
    let len = remove(ptr, size)?;
    let moved = os::remap(ptr as usize, len, os::round_to_page(new_size));
    let (start, kept) = moved.unwrap_or((ptr as usize, len));
    lock().insert(start, kept, Room::Any);
    Some(moved.map_or(std::ptr::null_mut(), |(start, _)| start as *mut u8))
}

/// Whether the allocation of `size` bytes at `ptr` has a mapping of its own.
pub(super) fn owns(ptr: *mut u8, size: usize) -> bool {
    could_own(ptr, size) && lock().find(ptr as usize).is_some()
}

/// Returns the freed mappings that have waited for the purge delay to the OS; with `force`, all.
pub(super) fn collect(force: bool) {
    let delay = DELAY_MS.load(Ordering::Relaxed);
    let now = os::now_ms();
    while let Some((start, len)) = lock().take_expired(now, delay, force) {
        os::unmap(start, len);
    }
}

fn could_own(ptr: *mut u8, size: usize) -> bool {
    size >= FLOOR.load(Ordering::Relaxed) && (ptr as usize).is_multiple_of(HUGE_PAGE)
}

/// Takes the allocation of `size` bytes at `ptr` out of the table if it has a mapping of its own,
/// and returns the mapping's length.
fn remove(ptr: *mut u8, size: usize) -> Option<usize> {
    if !could_own(ptr, size) {
        return None;
    }
    lock().remove(ptr as usize)
}

fn lock() -> MutexGuard<'static, Mappings> {
    // Nothing panics while holding the lock, so a poisoned one holds a consistent table.
    MAPPINGS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The table of live mappings has `1 << SLOT_BITS` slots, and holds at most half as many mappings
/// for new allocations: 16 384, each of 2 MiB or more.
const SLOT_BITS: u32 = 15;
const SLOTS: usize = 1 << SLOT_BITS;
/// The most mappings that wait for reuse.
const WAITING: usize = 64;

/// The mappings that allocations have of their own: the live ones in an open-addressing table by
/// address, and the freed ones that wait for reuse. Fixed in size, as nothing in the allocator may
/// allocate.
struct Mappings {
    /// `(start, len)` by start, linearly probed; zero `start` for an empty slot.
    live: [(usize, usize); SLOTS],
    live_count: usize,
    waiting: [Waiting; WAITING],
    waiting_count: usize,
}

#[derive(Clone, Copy)]
struct Waiting {
    start: usize,
    len: usize,
    /// When it was freed, in milliseconds of the monotonic clock.
    since: u64,
}

/// Whether an insertion keeps to the table's limit for new allocations, or may use any slot, as a
/// mapping that moved does to come back.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Room {
    Within,
    Any,
}

impl Mappings {
    const fn new() -> Self {
        Self {
            live: [(0, 0); SLOTS],
            live_count: 0,
            waiting: [Waiting {
                start: 0,
                len: 0,
                since: 0,
            }; WAITING],
            waiting_count: 0,
        }
    }

    fn len(&self) -> usize {
        self.live_count + self.waiting_count
    }

    fn ranges(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let live = self.live.iter().filter(|&&(start, _)| start != 0).copied();
        let waiting = self.waiting[..self.waiting_count]
            .iter()
            .map(|waiting| (waiting.start, waiting.len));
        live.chain(waiting).map(|(start, len)| (start, start + len))
    }

    fn slot(start: usize) -> usize {
        ((start / HUGE_PAGE) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) as usize
            >> (usize::BITS - SLOT_BITS)
    }

    fn find(&self, start: usize) -> Option<usize> {
        let mut slot = Self::slot(start);
        loop {
            match self.live[slot] {
                (0, _) => return None,
                (found, _) if found == start => return Some(slot),
                _ => slot = (slot + 1) % SLOTS,
            }
        }
    }

    /// Adds a live mapping; returns false when `room` allows no more.
    fn insert(&mut self, start: usize, len: usize, room: Room) -> bool {
        if room == Room::Within && self.live_count >= SLOTS / 2 {
            return false;
        }
        let mut slot = Self::slot(start);
        while self.live[slot].0 != 0 {
            slot = (slot + 1) % SLOTS;
        }
        self.live[slot] = (start, len);
        self.live_count += 1;
        true
    }

    /// Removes the live mapping at `start` and returns its length, shifting back the entries that
    /// probed past its slot.
    fn remove(&mut self, start: usize) -> Option<usize> {
        let mut hole = self.find(start)?;
        let len = self.live[hole].1;
        self.live[hole] = (0, 0);
        self.live_count -= 1;
        let mut slot = hole;
        loop {
            slot = (slot + 1) % SLOTS;
            let (moved, _) = self.live[slot];
            if moved == 0 {
                return Some(len);
            }
            let home = Self::slot(moved);
            // The entry may fill the hole if its home is not between the hole and its slot.
            let reachable = if hole <= slot {
                home <= hole || home > slot
            } else {
                home <= hole && home > slot
            };
            if reachable {
                self.live[hole] = self.live[slot];
                self.live[slot] = (0, 0);
                hole = slot;
            }
        }
    }

    /// Takes the smallest waiting mapping of at least `len` bytes.
    fn take(&mut self, len: usize) -> Option<(usize, usize)> {
        let (index, _) = self.waiting[..self.waiting_count]
            .iter()
            .enumerate()
            .filter(|(_, waiting)| waiting.len >= len)
            .min_by_key(|(_, waiting)| waiting.len)?;
        Some(self.unwait(index))
    }

    /// Lets a freed mapping wait for reuse; returns the mapping that leaves to make room, if any.
    fn wait(&mut self, start: usize, len: usize, now: u64) -> Option<(usize, usize)> {
        let evicted = (self.waiting_count == WAITING).then(|| {
            let oldest = (0..WAITING)
                .min_by_key(|&index| self.waiting[index].since)
                .unwrap_or(0);
            self.unwait(oldest)
        });
        self.waiting[self.waiting_count] = Waiting {
            start,
            len,
            since: now,
        };
        self.waiting_count += 1;
        evicted
    }

    fn take_expired(&mut self, now: u64, delay: u64, force: bool) -> Option<(usize, usize)> {
        let index = self.waiting[..self.waiting_count]
            .iter()
            .position(|waiting| force || now.saturating_sub(waiting.since) >= delay)?;
        Some(self.unwait(index))
    }

    fn unwait(&mut self, index: usize) -> (usize, usize) {
        let Waiting { start, len, .. } = self.waiting[index];
        self.waiting_count -= 1;
        self.waiting[index] = self.waiting[self.waiting_count];
        (start, len)
    }
}

/// The system calls behind the mappings.
mod os {
    use super::HUGE_PAGE;

    /// The monotonic clock in milliseconds.
    pub(super) fn now_ms() -> u64 {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime writes the timespec it is given.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
        u64::try_from(now.tv_sec).unwrap_or(0) * 1000
            + u64::try_from(now.tv_nsec).unwrap_or(0) / 1_000_000
    }

    pub(super) fn page() -> usize {
        // SAFETY: sysconf takes no pointers.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(page).unwrap_or(4096)
    }

    /// The bytes of the `len` bytes at `start`, a mapping of this allocator's, that are resident.
    pub(super) fn resident(start: usize, len: usize) -> usize {
        // One byte a page, for this many pages at a time: nothing in the allocator may allocate.
        const PAGES: usize = 4096;
        let page = page();
        let mut flags = [0u8; PAGES];
        let mut resident = 0;
        let mut at = start;
        let end = start + len;
        while at < end {
            let chunk = (end - at).min(PAGES * page);
            let pages = chunk.div_ceil(page);
            // SAFETY: the range lies within a mapping of this allocator's, and `flags` holds a byte
            // for each of its pages.
            let done = unsafe { libc::mincore(at as *mut libc::c_void, chunk, flags.as_mut_ptr()) };
            if done != 0 {
                return resident;
            }
            resident += flags[..pages].iter().filter(|flag| **flag & 1 != 0).count() * page;
            at += chunk;
        }
        resident
    }

    /// Drops the contents of the whole pages within the `len` bytes at `start`, which stay mapped.
    pub(super) fn discard(start: usize, len: usize) {
        let page = page();
        let first = start.next_multiple_of(page);
        let end = (start + len) / page * page;
        if first < end {
            // SAFETY: the pages lie within an allocation that is being freed, whose contents
            // nothing reads again. Its failure only leaves them resident.
            unsafe {
                libc::madvise(first as *mut libc::c_void, end - first, libc::MADV_DONTNEED);
            }
        }
    }

    pub(super) fn round_to_page(size: usize) -> usize {
        size.next_multiple_of(page())
    }

    /// Maps `len` bytes, a multiple of the page, starting on a huge page and asking for huge pages.
    pub(super) fn map(len: usize) -> Option<usize> {
        let start = reserve(len, libc::PROT_READ | libc::PROT_WRITE)?;
        // SAFETY: the range is the mapping just made; advice changes no contents, and its failure
        // only leaves the pages small.
        unsafe { libc::madvise(start as *mut libc::c_void, len, libc::MADV_HUGEPAGE) };
        Some(start)
    }

    /// Maps `len` bytes with `protection`, starting on a huge page: maps a huge page more and
    /// unmaps what lies before and after.
    fn reserve(len: usize, protection: libc::c_int) -> Option<usize> {
        let span = len.checked_add(HUGE_PAGE)?;
        // SAFETY: an anonymous mapping at an address of the kernel's choice touches no memory of
        // the process.
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                span,
                protection,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return None;
        }
        let mapped = mapped as usize;
        let start = mapped.next_multiple_of(HUGE_PAGE);
        unmap(mapped, start - mapped);
        unmap(start + len, mapped + span - start - len);
        Some(start)
    }

    /// Shrinks the mapping of `len` bytes at `start` to hold `new_len`, at most `len`, unmapping
    /// whole huge pages only: unmapping part of one splits it. Returns the length it keeps.
    pub(super) fn shrink(start: usize, len: usize, new_len: usize) -> usize {
        let kept = new_len.next_multiple_of(HUGE_PAGE).min(len);
        unmap(start + kept, len - kept);
        kept
    }

    /// Resizes the mapping of `len` bytes at `start` to hold `new_len`, in place if it can and at a
    /// new start on a huge page if not, keeping its pages and advice. Returns its start and the
    /// length it has, or `None` if it could not grow.
    pub(super) fn remap(start: usize, len: usize, new_len: usize) -> Option<(usize, usize)> {
        if new_len <= len {
            return Some((start, shrink(start, len, new_len)));
        }
        // SAFETY: the range is a mapping of this allocator's; without MREMAP_MAYMOVE the kernel
        // only grows it into free address space after it.
        let grown = unsafe { libc::mremap(start as *mut libc::c_void, len, new_len, 0) };
        if grown != libc::MAP_FAILED {
            return Some((start, new_len));
        }
        // A new place on a huge page, so that the pages stay huge where they move to.
        let target = reserve(new_len, libc::PROT_NONE)?;
        // SAFETY: the source is a mapping of this allocator's and the target the range just
        // reserved, which the move replaces.
        let moved = unsafe {
            libc::mremap(
                start as *mut libc::c_void,
                len,
                new_len,
                libc::MREMAP_MAYMOVE | libc::MREMAP_FIXED,
                target as *mut libc::c_void,
            )
        };
        if moved == libc::MAP_FAILED {
            unmap(target, new_len);
            return None;
        }
        Some((target, new_len))
    }

    pub(super) fn unmap(start: usize, len: usize) {
        if len > 0 {
            // SAFETY: the range lies within a mapping of this allocator's that nothing uses.
            unsafe { libc::munmap(start as *mut libc::c_void, len) };
        }
    }
}
