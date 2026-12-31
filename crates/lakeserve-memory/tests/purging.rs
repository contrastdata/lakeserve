//! Run alone in this test binary since the measurement covers the whole process.
#![cfg(all(target_os = "linux", feature = "mimalloc"))]

use std::error::Error;
use std::thread;
use std::time::Duration;

use lakeserve_memory::mimalloc::{self, MiMalloc, collect};
use lakeserve_memory::{Purge, QueryMemory, in_scope};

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

/// A thread that answers the last forced collection late, as one that was parked between two
/// queries does, leaves what the last query freed to the governor.
#[test]
fn a_query_thread_does_not_return_what_others_freed() -> Result<(), Box<dyn Error>> {
    mimalloc::set_transparent_huge_pages(false);
    mimalloc::set_purge_delay(500);
    mimalloc::leave_purging_to_collect();
    collect(Purge::All);
    let before = anonymous_kib()?;
    drop(
        (0..256)
            .map(|_| vec![1u8; 256 << 10])
            .collect::<Vec<Vec<u8>>>(),
    );
    let freed = anonymous_kib()?.saturating_sub(before);
    assert!(freed > 48 << 10, "only {freed} KiB were kept when freed");
    // All of it is due now.
    thread::sleep(Duration::from_millis(700));
    thread::spawn(|| in_scope(&QueryMemory::new(), || {}))
        .join()
        .map_err(|_| "worker panicked")?;
    let kept = anonymous_kib()?.saturating_sub(before);
    assert!(
        kept > freed - (4 << 10),
        "of {freed} KiB, {kept} were left after a query's thread left its scope"
    );
    // The governor's thread does this on every tick.
    collect(Purge::Due);
    let left = anonymous_kib()?.saturating_sub(before);
    assert!(
        left < freed / 4,
        "of {freed} KiB, {left} were left after collecting"
    );
    Ok(())
}
