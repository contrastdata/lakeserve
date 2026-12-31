//! Run alone in this test binary since the measurement covers the whole process.
#![cfg(all(target_os = "linux", feature = "mimalloc"))]

use std::error::Error;
use std::sync::mpsc;
use std::thread;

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

#[test]
fn query_threads_return_pages_freed_by_other_threads() -> Result<(), Box<dyn Error>> {
    mimalloc::set_transparent_huge_pages(false);
    mimalloc::set_purge_delay(500);
    mimalloc::leave_purging_to_collect();
    let before = anonymous_kib()?;
    let (send, recv) = mpsc::channel();
    let (resume, next) = mpsc::channel();
    let worker = thread::spawn(move || {
        // Use several batch sizes so the last pages of each size class
        // remain with this worker even after another thread frees the blocks.
        let buffers = in_scope(&QueryMemory::new(), || {
            [64, 96, 128, 192, 256, 512]
                .into_iter()
                .flat_map(|kib| (0..2048 / kib).map(move |_| vec![1u8; kib * 1024]))
                .collect::<Vec<_>>()
        });
        if send.send(Some(buffers)).is_err() || next.recv().is_err() {
            return;
        }
        // A different query gets this worker. Keep it alive through the final
        // measurement, since exiting would also release its pages.
        in_scope(&QueryMemory::new(), || {});
        let _ = send.send(None);
        let _ = next.recv();
    });
    let blocks = recv.recv()?.ok_or("missing buffers")?;
    let peak = anonymous_kib()?;
    // The governor can purge arenas. Only the owner can drain its heap.
    drop(blocks);
    collect(Purge::All);
    resume.send(())?;
    assert!(recv.recv()?.is_none());
    collect(Purge::All);
    let after = anonymous_kib()?;
    resume.send(())?;
    worker.join().map_err(|_| "worker panicked")?;
    // Allow for stacks and page rounding.
    assert!(
        after <= before + peak.saturating_sub(before) / 2 + 2048,
        "anonymous KiB before {before}, live {peak}, after collection {after}"
    );
    Ok(())
}
