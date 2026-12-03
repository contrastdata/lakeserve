//! What reporting to the server costs an allocation: `TrackingAllocator<MiMalloc>` against
//! `MiMalloc`, called directly, one thread and many, at sizes from 16 bytes to 1 MiB.
//!
//! `cargo bench -p lakeserve-memory` prints nanoseconds per allocation and free, best of
//! several runs.

use std::alloc::{GlobalAlloc, Layout};
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use lakeserve_memory::mimalloc::MiMalloc;
use lakeserve_memory::{ServerMemory, TrackingAllocator};

static SERVER: ServerMemory = ServerMemory::new();
static TRACKING: TrackingAllocator<MiMalloc> = TrackingAllocator::new(MiMalloc, &SERVER);
static BARE: MiMalloc = MiMalloc;

const SIZES: [usize; 7] = [16, 64, 256, 1024, 4096, 64 << 10, 1 << 20];
const BATCH: usize = 64;
const RUNS: usize = 7;

/// Allocates `BATCH` blocks of `size` and frees them, `rounds` times; returns the time taken.
fn churn<A: GlobalAlloc>(allocator: &A, size: usize, rounds: usize) -> Duration {
    let Ok(layout) = Layout::from_size_align(size, 8) else {
        return Duration::ZERO;
    };
    let mut blocks = [std::ptr::null_mut::<u8>(); BATCH];
    let started = Instant::now();
    for _ in 0..rounds {
        for block in &mut blocks {
            // SAFETY: the layout has a non-zero size.
            *block = unsafe { allocator.alloc(layout) };
        }
        black_box(&mut blocks);
        for block in blocks {
            if !block.is_null() {
                // SAFETY: allocated just before with the same layout.
                unsafe { allocator.dealloc(block, layout) };
            }
        }
    }
    started.elapsed()
}

/// Nanoseconds per allocation and free with `threads` threads churning at once, best of `RUNS`.
fn measure<A: GlobalAlloc + Sync>(allocator: &'static A, size: usize, threads: usize) -> f64 {
    let rounds = (64 << 20) / (size * BATCH).clamp(1 << 12, 1 << 22) * 16;
    (0..RUNS)
        .map(|_| {
            let barrier = Arc::new(Barrier::new(threads));
            let workers: Vec<_> = (0..threads)
                .map(|_| {
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        churn(allocator, size, rounds)
                    })
                })
                .collect();
            let slowest = workers
                .into_iter()
                .filter_map(|w| w.join().ok())
                .max()
                .unwrap_or_default();
            slowest.as_nanos() as f64 / (rounds * BATCH) as f64
        })
        .fold(f64::INFINITY, f64::min)
}

#[expect(
    clippy::disallowed_methods,
    reason = "a benchmark of the machine it runs on"
)]
fn main() {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    println!(
        "{:>8} {:>7} {:>9} {:>9} {:>8}",
        "size", "threads", "bare ns", "tracked", "overhead"
    );
    for threads in [1, cores] {
        for size in SIZES {
            let bare = measure(&BARE, size, threads);
            let tracked = measure(&TRACKING, size, threads);
            println!(
                "{size:>8} {threads:>7} {bare:>9.2} {tracked:>9.2} {:>7.1}%",
                (tracked / bare - 1.0) * 100.0
            );
        }
    }
}
