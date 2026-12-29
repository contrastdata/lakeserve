//! What `returning_freed` returns to the OS, in a process of its own: other tests could allocate the
//! freed memory before this one looks at its pages.
#![cfg(target_os = "linux")]

use std::alloc::{GlobalAlloc, Layout};
use std::error::Error;
use std::slice;

use lakeserve_memory::mimalloc::{MiMalloc, returning_freed};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const PAGE: usize = 4096;
const HUGE_PAGE: usize = 2 << 20;

/// The pages of the `len` bytes at `start`, page-aligned, that hold memory of this process alone.
///
/// Others may be present: when another process reads this one's memory, as a monitoring agent may,
/// the kernel maps its shared zero page where there was none, which takes no memory.
fn own_pages(start: usize, len: usize) -> Result<usize, Box<dyn Error>> {
    use std::io::{Read, Seek, SeekFrom};
    const PRESENT: u64 = 1 << 63;
    const EXCLUSIVE: u64 = 1 << 56;
    const OWN: u64 = PRESENT | EXCLUSIVE;

    let mut pagemap = std::fs::File::open("/proc/self/pagemap")?;
    pagemap.seek(SeekFrom::Start((start / PAGE * 8) as u64))?;
    let mut entries = vec![0; len / PAGE * 8];
    pagemap.read_exact(&mut entries)?;
    let (entries, _) = entries.as_chunks::<8>();
    Ok(entries
        .iter()
        .filter(|entry| u64::from_ne_bytes(**entry) & OWN == OWN)
        .count())
}

/// What is freed in `returning_freed` leaves the process at once, but for the pages it shares with
/// its neighbours and the one it starts in, and can be allocated again. That holds for an
/// allocation that starts on a huge page too, all of which one write would fault back in.
#[test]
fn memory_freed_to_be_returned_leaves_the_process() -> Result<(), Box<dyn Error>> {
    // SAFETY: each allocation is checked, written within its layout and freed once.
    unsafe {
        for size in [64 << 10, (256 << 10) + 24, 3 << 20] {
            let layout = Layout::from_size_align(size, PAGE)?;
            let held = size / PAGE * PAGE;
            let blocks: Vec<_> = (0..16).map(|_| GLOBAL.alloc(layout)).collect();
            if size > HUGE_PAGE {
                assert!(blocks.iter().any(|ptr| ptr.addr() % HUGE_PAGE == 0));
            }
            for ptr in blocks {
                assert!(!ptr.is_null());
                ptr.write_bytes(0xa5, size);
                assert_eq!(own_pages(ptr.addr(), held)?, held / PAGE);
                returning_freed(|| GLOBAL.dealloc(ptr, layout));
                // The allocator may write a link to its next free block into the first page.
                let left = own_pages(ptr.addr(), held)?;
                assert!(
                    left <= 1,
                    "{left} pages of {size} bytes at {ptr:?} are left"
                );
            }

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
