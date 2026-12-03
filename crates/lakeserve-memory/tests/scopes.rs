//! What queries count, in a process whose global allocator reports to the server.

use std::alloc::System;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Waker};

use futures::{StreamExt, stream};
use lakeserve_memory::{
    Charged, QueryMemory, SERVER, Shared, Tracked, TrackingAllocator, current, detached, in_scope,
    inheriting,
};

#[global_allocator]
static GLOBAL: TrackingAllocator<System> = TrackingAllocator::new(System, &SERVER);

const MIB: usize = 1 << 20;

#[test]
fn a_query_counts_what_it_allocates_and_frees_in_its_scope() {
    let query = QueryMemory::new();
    let buffer = in_scope(&query, || vec![1u8; 64 * MIB]);
    assert_eq!(query.allocated().used(), 64 * MIB);
    let grown = in_scope(&query, || {
        let mut buffer = buffer;
        buffer.reserve_exact(64 * MIB);
        buffer
    });
    assert_eq!(query.allocated().used(), 128 * MIB);
    in_scope(&query, || drop(grown));
    assert_eq!(query.allocated().signed(), 0);
    assert_eq!(query.allocated().peak(), 128 * MIB);
}

#[test]
fn memory_one_thread_allocates_and_another_frees_nets_to_nothing() {
    let query = QueryMemory::new();
    let (send, receive) = mpsc::channel();
    let allocating = Arc::clone(&query);
    std::thread::spawn(move || {
        let buffer = in_scope(&allocating, || vec![1u8; 8 * MIB]);
        let _ = send.send(buffer);
    });
    let buffer = receive.recv().ok();
    assert_eq!(query.allocated().used(), 8 * MIB);
    let freeing = Arc::clone(&query);
    std::thread::spawn(move || in_scope(&freeing, || drop(buffer)))
        .join()
        .ok();
    assert_eq!(query.allocated().signed(), 0);
}

#[test]
fn scopes_nest_and_restore_the_one_before() {
    let (outer, inner) = (QueryMemory::new(), QueryMemory::new());
    assert!(current().is_none());
    in_scope(&outer, || {
        let a = vec![1u8; MIB];
        in_scope(&inner, || {
            assert!(current().is_some_and(|q| Arc::ptr_eq(&q, &inner)));
            drop(vec![1u8; 2 * MIB]);
            let _leaked = std::hint::black_box(vec![1u8; 3 * MIB]).leak();
        });
        assert!(current().is_some_and(|q| Arc::ptr_eq(&q, &outer)));
        detached(|| drop(std::hint::black_box(vec![1u8; 4 * MIB])));
        drop(a);
    });
    assert!(current().is_none());
    assert_eq!(outer.allocated().signed(), 0);
    assert_eq!(inner.allocated().used(), 3 * MIB);
    assert_eq!(inner.allocated().peak(), 3 * MIB);
}

#[test]
fn a_tracked_future_counts_every_poll_and_its_drop_whichever_thread_polls() {
    let query = QueryMemory::new();
    let mut held = Vec::new();
    let mut step = 0;
    let future = std::future::poll_fn(move |cx| {
        step += 1;
        held.push(vec![1u8; MIB]);
        if step < 3 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    });
    let mut future = Box::pin(Tracked::new(future, Arc::clone(&query)));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(future.as_mut().poll(&mut cx).is_pending());
    let mut future = std::thread::spawn(move || {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(future.as_mut().poll(&mut cx).is_pending());
        future
    })
    .join()
    .ok();
    assert!(
        future
            .as_mut()
            .is_some_and(|f| f.as_mut().poll(&mut cx).is_ready())
    );
    // Three buffers, and the vector that holds them.
    let held = query.allocated().used();
    assert!((3 * MIB..3 * MIB + 1024).contains(&held), "{held}");
    drop(future);
    // The drop frees the future's buffers in its query's scope.
    assert_eq!(query.allocated().signed(), 0);
}

#[test]
fn a_tracked_stream_counts_its_polls() {
    let query = QueryMemory::new();
    let tracked = Tracked::new(
        stream::iter(0..4).map(|_| vec![1u8; MIB]),
        Arc::clone(&query),
    );
    let batches = futures::executor::block_on(tracked.collect::<Vec<_>>());
    assert_eq!(query.allocated().used(), 4 * MIB);
    // The vector that collects them is not the query's.
    for batch in batches {
        in_scope(&query, || drop(batch));
    }
    assert_eq!(query.allocated().signed(), 0);
}

#[test]
fn a_charged_value_counts_toward_its_query_and_charges_no_scope_when_freed() {
    let (holder, bystander) = (QueryMemory::new(), QueryMemory::new());
    let buffer = vec![1u8; 2 * MIB];
    let charged = Charged::new(buffer, 2 * MIB, Arc::clone(&holder));
    assert_eq!(holder.held(), 2 * MIB);
    assert_eq!(charged.as_slice().len(), 2 * MIB);
    in_scope(&bystander, || drop(charged));
    assert_eq!(holder.held(), 0);
    assert_eq!(bystander.allocated().signed(), 0);
}

#[test]
fn a_detached_future_counts_toward_no_query_whichever_polls_it() {
    let query = QueryMemory::new();
    let shared = in_scope(&query, || {
        let mut cx = Context::from_waker(Waker::noop());
        let mut read = Box::pin(Tracked::detached(async { vec![1u8; MIB] }));
        match read.as_mut().poll(&mut cx) {
            Poll::Ready(buffer) => buffer,
            Poll::Pending => Vec::new(),
        }
    });
    assert_eq!(shared.len(), MIB);
    // The box of the future, allocated and freed in the query's scope, nets to nothing.
    assert_eq!(query.allocated().signed(), 0);
    detached(|| drop(shared));
}

#[test]
fn work_handed_to_another_thread_counts_toward_the_query_it_was_made_for() {
    let query = QueryMemory::new();
    let work = in_scope(&query, || inheriting(|| vec![1u8; 8 * MIB]));
    let buffer = std::thread::spawn(work).join().ok();
    assert_eq!(query.allocated().used(), 8 * MIB);
    let free = in_scope(&query, || inheriting(move || drop(buffer)));
    std::thread::spawn(free).join().ok();
    assert_eq!(query.allocated().signed(), 0);
    // Made outside any query, it counts toward none, whichever thread runs it.
    let outside = inheriting(|| drop(std::hint::black_box(vec![1u8; 8 * MIB])));
    in_scope(&query, outside);
    assert_eq!(query.allocated().signed(), 0);
}

#[test]
fn a_shared_value_counts_toward_no_query_whichever_frees_it() {
    let (reading, evicting) = (QueryMemory::new(), QueryMemory::new());
    let shared = in_scope(&reading, || detached(|| Shared::new(vec![1u8; 4 * MIB])));
    assert_eq!(shared.len(), 4 * MIB);
    assert_eq!(reading.allocated().signed(), 0);
    in_scope(&evicting, || drop(shared));
    assert_eq!(evicting.allocated().signed(), 0);
}
