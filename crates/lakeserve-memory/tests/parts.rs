//! Run alone in this test binary since the measurement covers the whole process.
#![cfg(all(target_os = "linux", feature = "mimalloc"))]

use std::error::Error;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use lakeserve_memory::Purge;
use lakeserve_memory::mimalloc::{self, MiMalloc, collect};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

fn anonymous_kib() -> Result<usize, Box<dyn Error>> {
    let status = std::fs::read_to_string("/proc/self/smaps_rollup")?;
    let kib = status
        .lines()
        .find_map(|line| line.strip_prefix("Anonymous:"))
        .and_then(|size| size.split_whitespace().next())
        .ok_or("Anonymous missing")?;
    Ok(kib.parse()?)
}

/// 512 MiB of which all but an eighth is free, in ranges of less than a huge page: what an
/// operator leaves that frees part of what it holds. Returns what is still in use.
fn leave_parts_free() -> Vec<Vec<u8>> {
    let mut blocks: Vec<_> = (0..32 << 10).map(|_| Some(vec![1u8; 16 << 10])).collect();
    let mut left = vec![];
    for (index, block) in blocks.iter_mut().enumerate() {
        if index / 32 % 8 == 0 {
            left.extend(block.take());
        }
    }
    left
}

/// The free parts of huge pages go back to the OS once memory is short, by the purge that runs all
/// the time and by one that several threads ask for at once.
#[test]
fn a_process_short_of_memory_returns_the_free_parts_of_huge_pages() -> Result<(), Box<dyn Error>> {
    mimalloc::set_transparent_huge_pages(true);
    mimalloc::set_purge_delay(100);
    mimalloc::leave_purging_to_collect();
    collect(Purge::All);
    let before = anonymous_kib()?;
    // 64 MiB are in use, and the pages that the allocator keeps for this thread.
    let limit = 128 << 10;

    let used = leave_parts_free();
    collect(Purge::DueInParts);
    thread::sleep(Duration::from_millis(150));
    assert!(collect(Purge::DueInParts));
    let left = anonymous_kib()?.saturating_sub(before);
    assert!(
        left < limit,
        "{left} KiB were left by the purge that was due"
    );
    drop(used);
    collect(Purge::All);

    for threads in [1, 4] {
        let used = leave_parts_free();
        let start = Arc::new(Barrier::new(threads));
        // These threads have allocated nothing, so mimalloc has no heap for them yet.
        let purges: Vec<_> = (0..threads)
            .map(|_| {
                let start = Arc::clone(&start);
                thread::spawn(move || {
                    start.wait();
                    collect(Purge::All)
                })
            })
            .collect();
        let mut purged = 0;
        for purge in purges {
            purged += usize::from(purge.join().map_err(|_| "a purge panicked")?);
        }
        assert!(purged > 0);
        let left = anonymous_kib()?.saturating_sub(before);
        assert!(
            left < limit,
            "{left} KiB were left by {purged} of {threads} purges"
        );
        drop(used);
        collect(Purge::All);
    }
    Ok(())
}
