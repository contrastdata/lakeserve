//! Run alone in this test binary: another test's allocation could take the pages just freed before
//! they are counted.
#![cfg(all(target_os = "linux", feature = "mimalloc"))]

use std::alloc::{GlobalAlloc, Layout};
use std::error::Error;
use std::io::{Read, Seek, SeekFrom};
use std::slice;

use lakeserve_memory::mimalloc::{MiMalloc, returning_freed};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// The pages of the `len` bytes at `start`, page-aligned, that are resident.
fn resident_pages(start: usize, len: usize) -> Result<usize, Box<dyn Error>> {
    const PRESENT: u64 = 1 << 63;

    let mut pagemap = std::fs::File::open("/proc/self/pagemap")?;
    pagemap.seek(SeekFrom::Start((start / 4096 * 8) as u64))?;
    let mut entries = vec![0; len / 4096 * 8];
    pagemap.read_exact(&mut entries)?;
    let (entries, _) = entries.as_chunks::<8>();
    Ok(entries
        .iter()
        .filter(|entry| u64::from_ne_bytes(**entry) & PRESENT != 0)
        .count())
}

/// What is freed in `returning_freed` leaves the process at once, but for the pages it shares with
/// its neighbours, and can be allocated again.
#[test]
fn memory_freed_to_be_returned_leaves_the_process() -> Result<(), Box<dyn Error>> {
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
