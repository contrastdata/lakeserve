//! The server's count, in a process whose global allocator reports to it. One test, so that no
//! other test allocates meanwhile.

use std::alloc::System;
use std::hint::black_box;
use std::sync::{Arc, Barrier, Mutex, mpsc};

use lakeserve_memory::{FLUSH_BYTES, QueryMemory, SERVER, TrackingAllocator, in_scope};

#[global_allocator]
static GLOBAL: TrackingAllocator<System> = TrackingAllocator::new(System, &SERVER);

const MIB: usize = 1 << 20;
/// What threads' bookkeeping, such as spawning one, adds besides what a test allocates.
const NOISE: isize = 64 << 10;
const THREADS: usize = 32;

/// The server's count once this thread reported all it holds back: a batch past the threshold
/// either way flushes it.
fn settled() -> isize {
    drop(black_box(vec![0u8; 2 * FLUSH_BYTES]));
    SERVER.tracker().signed()
}

fn assert_near(actual: isize, expected: usize) {
    let expected = expected.cast_signed();
    assert!(
        (actual - expected).abs() <= NOISE,
        "the server counts {actual} bytes more, expected {expected}"
    );
}

#[test]
fn the_server_counts_what_every_thread_holds() {
    let before = settled();
    let buffer = black_box(vec![1u8; 64 * MIB]);
    assert_near(settled() - before, 64 * MIB);
    drop(buffer);
    assert_near(settled() - before, 0);

    // A thread that exits reports what it held back below a batch: what outlives it here.
    let before = settled();
    let leaked = FLUSH_BYTES - 1024;
    let _ = std::thread::spawn(move || {
        drop(black_box(vec![1u8; 2 * FLUSH_BYTES]));
        let _leaked = Box::leak(black_box(vec![1u8; leaked]).into_boxed_slice());
    })
    .join();
    assert_near(settled() - before, leaked);

    // Many threads allocate and free 16 bytes to 1 MiB, in queries' scopes, and free what
    // others allocated; once they exit, the server is back where it began.
    let before = settled();
    let barrier = Arc::new(Barrier::new(THREADS));
    let queries: Vec<_> = (0..4).map(|_| QueryMemory::new()).collect();
    let (send, receive) = mpsc::channel::<Vec<Vec<u8>>>();
    let handoff = Arc::new(Mutex::new(receive));
    let threads: Vec<_> = (0..THREADS)
        .map(|n| {
            let barrier = Arc::clone(&barrier);
            let query = Arc::clone(&queries[n % queries.len()]);
            let send = send.clone();
            let handoff = Arc::clone(&handoff);
            std::thread::spawn(move || {
                barrier.wait();
                let mut seed = n as u64 + 1;
                for round in 0..200 {
                    let held: Vec<Vec<u8>> = in_scope(&query, || {
                        (0..32)
                            .map(|_| {
                                seed ^= seed << 13;
                                seed ^= seed >> 7;
                                seed ^= seed << 17;
                                vec![0u8; 16 << (seed % 17)]
                            })
                            .collect()
                    });
                    if round % 2 == 0 {
                        let _ = send.send(held);
                    } else {
                        let other = handoff.lock().ok().and_then(|r| r.try_recv().ok());
                        in_scope(&query, || drop((held, other)));
                    }
                }
            })
        })
        .collect();
    drop(send);
    for thread in threads {
        let _ = thread.join();
    }
    if let Ok(receive) = handoff.lock() {
        receive.try_iter().for_each(drop);
    }
    drop((handoff, barrier, queries));
    assert_near(settled() - before, 0);
}
