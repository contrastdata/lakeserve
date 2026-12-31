//! What a thread gives back before it waits for work, in a process of its own: other tests could
//! allocate the freed memory before this one looks at its pages.
#![cfg(target_os = "linux")]

use std::error::Error;
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

use lakeserve_memory::mimalloc::{MiMalloc, collect, set_purge_delay, set_transparent_huge_pages};
use lakeserve_memory::{Purge, before_idle};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const PAGE: usize = 4096;
/// The least memory that the allocator takes for a page of blocks.
const SLICE: usize = 64 << 10;

/// How many of the pages that `blocks` lie in hold memory of this process alone.
fn own_pages(blocks: &[(usize, usize)]) -> Result<usize, Box<dyn Error>> {
    const PRESENT: u64 = 1 << 63;
    const EXCLUSIVE: u64 = 1 << 56;
    const OWN: u64 = PRESENT | EXCLUSIVE;

    let mut pagemap = std::fs::File::open("/proc/self/pagemap")?;
    let mut own = 0;
    for &(start, len) in blocks {
        pagemap.seek(SeekFrom::Start((start / PAGE * 8) as u64))?;
        let mut entries = vec![0; len / PAGE * 8];
        pagemap.read_exact(&mut entries)?;
        let (entries, _) = entries.as_chunks::<8>();
        own += entries
            .iter()
            .filter(|entry| u64::from_ne_bytes(**entry) & OWN == OWN)
            .count();
    }
    Ok(own)
}

/// A thread that freed all it allocated and then waits holds none of it once the governor asked,
/// but for what the allocator gave out again since. The blocks lie in pages of 512 KiB and of
/// 4 MiB: mimalloc keeps the last page of each size for the thread, and nothing but the thread can
/// give it back.
#[test]
fn a_thread_gives_back_its_empty_pages_before_it_waits() -> Result<(), Box<dyn Error>> {
    // Freed memory returns in the least ranges that mimalloc has.
    set_transparent_huge_pages(false);
    // The governor asks as memory runs short, and each time it returns what has been free for
    // the purge delay.
    given_back_after(|| {
        collect(Purge::All);
    })?;
    set_purge_delay(1);
    given_back_after(|| {
        std::thread::sleep(Duration::from_millis(2));
        collect(Purge::Due);
    })
}

fn given_back_after(collect: impl Fn()) -> Result<(), Box<dyn Error>> {
    let (send_blocks, blocks) = mpsc::channel();
    // Waiting here allocates nothing: allocations age the pages that mimalloc keeps, too.
    let turn = Arc::new(Barrier::new(2));
    let turns = turn.clone();
    let thread = std::thread::spawn(move || {
        // Answers what was asked before.
        before_idle();
        let held: Vec<Vec<u8>> = [48 << 10, 200 << 10, 400 << 10]
            .into_iter()
            .flat_map(|size| (0..4).map(move |_| vec![0xa5; size]))
            .collect();
        // Nothing reads the blocks, but their pages must have been written.
        std::hint::black_box(&held);
        let ranges: Vec<_> = held
            .iter()
            .map(|block| (block.as_ptr().addr(), block.len()))
            .collect();
        let _ = send_blocks.send(ranges);
        drop(held);
        turns.wait();
        // The governor asks.
        turns.wait();
        before_idle();
        turns.wait();
        // The thread lives on until its pages are counted: it would give back all as it ends.
        turns.wait();
    });
    let blocks = blocks.recv()?;
    turn.wait();
    collect();
    let before = own_pages(&blocks)?;
    turn.wait();
    turn.wait();
    collect();
    let left = own_pages(&blocks)?;
    turn.wait();
    thread.join().map_err(|_| "the thread panicked")?;
    let written: usize = blocks.iter().map(|&(_, len)| len / PAGE).sum();
    assert_eq!(
        before, written,
        "a page left before its thread gave it back"
    );
    assert!(
        left <= 2 * SLICE / PAGE,
        "{left} of {before} pages of freed blocks are left"
    );
    Ok(())
}
