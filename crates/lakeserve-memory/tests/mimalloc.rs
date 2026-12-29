use std::alloc::{GlobalAlloc, Layout};
use std::error::Error;
use std::slice;

use lakeserve_memory::mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Held by the tests that set which allocations ask for huge pages, a setting of the whole process.
#[cfg(target_os = "linux")]
static ADVICE: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn allocations_honor_size_and_alignment() -> Result<(), Box<dyn Error>> {
    for size in [1, 7, 8, 17, 1024, 1025, 65537, 1 << 20] {
        for alignment in [1, 8, 64, 4096, 1 << 16] {
            let layout = Layout::from_size_align(size, alignment)?;
            // SAFETY: Each pointer is checked, initialized within its layout, and freed once.
            unsafe {
                let ptr = GLOBAL.alloc(layout);
                assert!(!ptr.is_null());
                assert_eq!(ptr.addr() % alignment, 0);
                ptr.write_bytes(0xa5, size);
                assert!(slice::from_raw_parts(ptr, size).iter().all(|&x| x == 0xa5));
                GLOBAL.dealloc(ptr, layout);
            }
        }
    }
    Ok(())
}

#[test]
fn zeroed_allocations_honor_size_and_alignment() -> Result<(), Box<dyn Error>> {
    for size in [1, 17, 1024, 1025, 65537, 1 << 20] {
        for alignment in [1, 8, 64, 4096, 1 << 16] {
            let layout = Layout::from_size_align(size, alignment)?;
            // SAFETY: alloc_zeroed initializes the entire layout; each allocation is freed once.
            unsafe {
                let ptr = GLOBAL.alloc_zeroed(layout);
                assert!(!ptr.is_null());
                assert_eq!(ptr.addr() % alignment, 0);
                assert!(slice::from_raw_parts(ptr, size).iter().all(|&x| x == 0));
                ptr.write_bytes(0xa5, size);
                GLOBAL.dealloc(ptr, layout);
            }
        }
    }
    Ok(())
}

#[test]
fn reallocation_preserves_contents_and_alignment() -> Result<(), Box<dyn Error>> {
    for alignment in [1, 8, 64, 4096, 1 << 16] {
        for (size, new_size) in [(7, 1025), (1025, 7), (1 << 20, 2 << 20), (4096, 4096)] {
            let layout = Layout::from_size_align(size, alignment)?;
            let new_layout = Layout::from_size_align(new_size, alignment)?;
            // SAFETY: Only initialized bytes retained by realloc are read, and deallocation
            // uses the new layout after ownership transfers to the returned pointer.
            unsafe {
                let ptr = GLOBAL.alloc(layout);
                assert!(!ptr.is_null());
                for i in 0..size {
                    ptr.add(i).write((i % 251) as u8);
                }
                let resized = GLOBAL.realloc(ptr, layout, new_size);
                if resized.is_null() {
                    GLOBAL.dealloc(ptr, layout);
                }
                assert!(!resized.is_null());
                assert_eq!(resized.addr() % alignment, 0);
                for i in 0..size.min(new_size) {
                    assert_eq!(resized.add(i).read(), (i % 251) as u8);
                }
                GLOBAL.dealloc(resized, new_layout);
            }
        }
    }
    Ok(())
}

#[test]
fn allocations_outlive_the_allocating_thread() -> Result<(), Box<dyn Error>> {
    #[repr(align(4096))]
    struct Page([u8; 4096]);

    let threads: Vec<_> = (0..4)
        .map(|_| {
            std::thread::spawn(|| {
                let mut pages = Vec::new();
                for byte in 0..64 {
                    pages.push(Box::new(Page([byte; 4096])));
                }
                pages
            })
        })
        .collect();
    for thread in threads {
        let pages = thread.join().map_err(|_| "allocator thread panicked")?;
        for (i, page) in pages.iter().enumerate() {
            assert_eq!(page.0.as_ptr().addr() % 4096, 0);
            assert!(page.0.iter().all(|&x| x == i as u8));
        }
        drop(pages);
    }
    Ok(())
}

/// The advice flags (`hg`, `nh`) of the mapping that holds `address`, from `/proc/self/smaps`.
#[cfg(target_os = "linux")]
fn huge_page_advice(address: usize) -> Result<(bool, bool), Box<dyn Error>> {
    let smaps = std::fs::read_to_string("/proc/self/smaps")?;
    let mut inside = false;
    for line in smaps.lines() {
        if let Some((range, _)) = line.split_once(' ')
            && let Some((start, end)) = range.split_once('-')
            && let (Ok(start), Ok(end)) = (
                usize::from_str_radix(start, 16),
                usize::from_str_radix(end, 16),
            )
        {
            inside = (start..end).contains(&address);
        } else if inside && let Some(flags) = line.strip_prefix("VmFlags:") {
            let flags: Vec<&str> = flags.split_whitespace().collect();
            return Ok((flags.contains(&"hg"), flags.contains(&"nh")));
        }
    }
    Err("no mapping holds the address".into())
}

const HUGE_PAGE: usize = 2 << 20;

/// Large allocations have mappings of their own from `bytes` on while the guard lives, and none
/// after; the tests that change this hold [`ADVICE`].
#[cfg(target_os = "linux")]
struct LargeMappings {
    _guard: std::sync::MutexGuard<'static, ()>,
}

#[cfg(target_os = "linux")]
impl LargeMappings {
    fn from(bytes: usize) -> Self {
        let guard = ADVICE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        lakeserve_memory::mimalloc::map_large_allocations(bytes);
        Self { _guard: guard }
    }
}

#[cfg(target_os = "linux")]
impl Drop for LargeMappings {
    fn drop(&mut self) {
        lakeserve_memory::mimalloc::map_large_allocations(0);
        lakeserve_memory::mimalloc::collect(true);
    }
}

/// Whether a mapping of an allocation's own, live or waiting for reuse, starts at `address`.
#[cfg(target_os = "linux")]
fn mapped_alone(address: usize) -> bool {
    lakeserve_memory::mimalloc::large_allocation_ranges()
        .iter()
        .any(|&(start, _)| start == address)
}

/// A large allocation has a mapping of its own on a huge page that asks for huge pages; freed, its
/// pages wait for the next allocation that fits, and return to the OS when collected. A zeroed
/// allocation takes fresh pages.
#[cfg(target_os = "linux")]
#[test]
fn large_allocations_have_mappings_of_their_own() -> Result<(), Box<dyn Error>> {
    let _large = LargeMappings::from(8 << 20);
    let layout = Layout::from_size_align((12 << 20) + 100, 64)?;
    // SAFETY: each allocation is checked, written within its layout and freed once.
    unsafe {
        let ptr = GLOBAL.alloc(layout);
        assert!(!ptr.is_null());
        assert_eq!(ptr.addr() % HUGE_PAGE, 0);
        assert_eq!(huge_page_advice(ptr.addr())?, (true, false));
        ptr.write_bytes(0xa5, layout.size());
        GLOBAL.dealloc(ptr, layout);
        assert!(mapped_alone(ptr.addr()));

        let again = GLOBAL.alloc(Layout::from_size_align(10 << 20, 8)?);
        assert_eq!(again, ptr);
        GLOBAL.dealloc(again, Layout::from_size_align(10 << 20, 8)?);

        let zeroed = GLOBAL.alloc_zeroed(layout);
        assert!(!zeroed.is_null());
        assert!(
            slice::from_raw_parts(zeroed, layout.size())
                .iter()
                .all(|&x| x == 0)
        );
        GLOBAL.dealloc(zeroed, layout);

        lakeserve_memory::mimalloc::collect(true);
        assert!(!mapped_alone(ptr.addr()));
        assert!(!mapped_alone(zeroed.addr()));
    }
    Ok(())
}

/// An allocation that takes a freed mapping for reuse counts the pages of it that were resident:
/// those its last allocation wrote, and none it never touched.
#[cfg(target_os = "linux")]
#[test]
fn reused_mappings_count_the_pages_they_held() -> Result<(), Box<dyn Error>> {
    let _large = LargeMappings::from(8 << 20);
    let layout = Layout::from_size_align(16 << 20, 64)?;
    // SAFETY: each allocation is checked, written within its layout and freed once.
    unsafe {
        let ptr = GLOBAL.alloc(layout);
        assert!(!ptr.is_null());
        // Half of it written, the other half never touched.
        ptr.write_bytes(0xa5, layout.size() / 2);
        GLOBAL.dealloc(ptr, layout);
        let before = lakeserve_memory::mimalloc::reused_resident_bytes();
        let again = GLOBAL.alloc(layout);
        assert_eq!(again, ptr);
        let reused = lakeserve_memory::mimalloc::reused_resident_bytes().wrapping_sub(before);
        assert_eq!(reused, layout.size() / 2);
        GLOBAL.dealloc(again, layout);
    }
    Ok(())
}

/// The pages of the `len` bytes at `start`, page-aligned, that are resident.
#[cfg(target_os = "linux")]
fn resident_pages(start: usize, len: usize) -> Result<usize, Box<dyn Error>> {
    use std::io::{Read, Seek, SeekFrom};
    const PRESENT: u64 = 1 << 63;

    let mut pagemap = std::fs::File::open("/proc/self/pagemap")?;
    pagemap.seek(SeekFrom::Start((start / 4096 * 8) as u64))?;
    let mut entries = vec![0; len / 4096 * 8];
    pagemap.read_exact(&mut entries)?;
    let present = |entry: &&[u8]| {
        <[u8; 8]>::try_from(*entry).is_ok_and(|e| u64::from_ne_bytes(e) & PRESENT != 0)
    };
    Ok(entries.chunks_exact(8).filter(present).count())
}

/// What is freed in `returning_freed` leaves the process at once, but for the pages it shares with
/// its neighbours, and can be allocated again.
#[cfg(target_os = "linux")]
#[test]
fn memory_freed_to_be_returned_leaves_the_process() -> Result<(), Box<dyn Error>> {
    use lakeserve_memory::mimalloc::returning_freed;

    // SAFETY: each allocation is checked, written within its layout and freed once.
    unsafe {
        for size in [64 << 10, (256 << 10) + 24, 3 << 20] {
            let layout = Layout::from_size_align(size, 4096)?;
            let held = size / 4096 * 4096;
            let ptr = GLOBAL.alloc(layout);
            assert!(!ptr.is_null());
            ptr.write_bytes(0xa5, size);
            assert_eq!(resident_pages(ptr.addr(), held)?, held / 4096);
            returning_freed(|| GLOBAL.dealloc(ptr, layout));
            // The allocator may write a link to its next free block into the first page.
            assert!(resident_pages(ptr.addr(), held)? <= 1);

            let blocks: Vec<_> = (0..8).map(|_| GLOBAL.alloc_zeroed(layout)).collect();
            for block in blocks {
                assert!(!block.is_null());
                assert!(slice::from_raw_parts(block, size).iter().all(|&x| x == 0));
                block.write_bytes(0xa5, size);
                GLOBAL.dealloc(block, layout);
            }
        }
    }
    Ok(())
}

/// A mapping of an allocation's own that is freed to be returned does not wait for reuse.
#[cfg(target_os = "linux")]
#[test]
fn large_allocations_freed_to_be_returned_do_not_wait() -> Result<(), Box<dyn Error>> {
    let _large = LargeMappings::from(8 << 20);
    let layout = Layout::from_size_align(16 << 20, 64)?;
    // SAFETY: the allocation is checked and freed once.
    unsafe {
        let ptr = GLOBAL.alloc(layout);
        assert!(!ptr.is_null());
        assert!(mapped_alone(ptr.addr()));
        lakeserve_memory::mimalloc::returning_freed(|| GLOBAL.dealloc(ptr, layout));
        assert!(!mapped_alone(ptr.addr()));
    }
    Ok(())
}

/// A large allocation keeps its contents and a mapping on a huge page as it grows, and moves to
/// mimalloc when it shrinks below the size for a mapping of its own.
#[cfg(target_os = "linux")]
#[test]
fn large_allocations_keep_their_contents_as_they_grow_and_shrink() -> Result<(), Box<dyn Error>> {
    let _large = LargeMappings::from(8 << 20);
    let small = Layout::from_size_align(4 << 20, 8)?;
    // SAFETY: each pointer is checked; bytes are read only where written and kept by realloc.
    unsafe {
        let ptr = GLOBAL.alloc(small);
        assert!(!mapped_alone(ptr.addr()));
        for i in 0..small.size() {
            ptr.add(i).write((i % 251) as u8);
        }
        let mut size = small.size();
        let mut current = ptr;
        for new_size in [16 << 20, 64 << 20, 40 << 20] {
            let grown = GLOBAL.realloc(current, Layout::from_size_align(size, 8)?, new_size);
            assert!(!grown.is_null());
            assert_eq!(grown.addr() % HUGE_PAGE, 0);
            assert!(mapped_alone(grown.addr()));
            assert_eq!(huge_page_advice(grown.addr())?, (true, false));
            for i in 0..small.size() {
                assert_eq!(grown.add(i).read(), (i % 251) as u8);
            }
            if new_size > size {
                grown.add(size).write_bytes(7, new_size - size);
            }
            (current, size) = (grown, new_size);
        }
        let shrunk = GLOBAL.realloc(current, Layout::from_size_align(size, 8)?, 1 << 20);
        assert!(!shrunk.is_null());
        assert!(!mapped_alone(shrunk.addr()));
        for i in 0..(1 << 20) {
            assert_eq!(shrunk.add(i).read(), (i % 251) as u8);
        }
        GLOBAL.dealloc(shrunk, Layout::from_size_align(1 << 20, 8)?);
    }
    Ok(())
}

/// Allocations made before large ones had mappings of their own free and grow as before.
#[cfg(target_os = "linux")]
#[test]
fn allocations_from_before_mappings_of_their_own_free_as_before() -> Result<(), Box<dyn Error>> {
    let layout = Layout::from_size_align(16 << 20, 8)?;
    let off = LargeMappings::from(0);
    // SAFETY: the allocation is checked, written within its layout and freed once.
    let ptr = unsafe { GLOBAL.alloc(layout) };
    assert!(!ptr.is_null());
    drop(off);
    let _large = LargeMappings::from(8 << 20);
    assert!(!mapped_alone(ptr.addr()));
    // SAFETY: as above.
    unsafe {
        ptr.write_bytes(3, layout.size());
        GLOBAL.dealloc(ptr, layout);
    }
    Ok(())
}

/// Threads allocate, grow and free large allocations and each other's at once.
#[cfg(target_os = "linux")]
#[test]
fn large_allocations_are_shared_between_threads() -> Result<(), Box<dyn Error>> {
    let _large = LargeMappings::from(8 << 20);
    let threads: Vec<_> = (0..8usize)
        .map(|thread| {
            std::thread::spawn(move || {
                let mut kept = Vec::new();
                for round in 0..24usize {
                    let size = (8 << 20) + (((thread * 7 + round * 13) % 12) << 20);
                    let mut block = vec![(thread + round) as u8; size];
                    block.resize(size + (4 << 20), 1);
                    assert!(block[..size].iter().all(|&x| x == (thread + round) as u8));
                    kept.push(block);
                    if kept.len() > 2 {
                        kept.remove(0);
                    }
                }
                kept
            })
        })
        .collect();
    let kept: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().map_err(|_| "allocator thread panicked"))
        .collect::<Result<_, _>>()?;
    drop(kept);
    Ok(())
}
