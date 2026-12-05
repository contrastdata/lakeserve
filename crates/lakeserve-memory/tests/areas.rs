//! What the parts of the server that are not queries count, in a process whose global allocator
//! reports to the server.

use std::alloc::System;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use lakeserve_memory::{
    Area, AreaHeld, InArea, QueryMemory, SERVER, Tracked, TrackingAllocator, current, current_area,
    in_area, in_scope, measured,
};

#[global_allocator]
static GLOBAL: TrackingAllocator<System> = TrackingAllocator::new(System, &SERVER);

const MIB: usize = 1 << 20;

// Each test counts toward an area of its own: tests run on threads of their own, at once.

#[test]
fn an_area_counts_what_it_allocates_and_frees_outside_any_query() {
    let area = Area::Ingest;
    let before = area.allocated().signed();
    let buffer = in_area(area, || vec![1u8; 32 * MIB]);
    assert_eq!(area.allocated().signed() - before, (32 * MIB) as isize);
    in_area(area, || drop(buffer));
    assert_eq!(area.allocated().signed(), before);
}

#[test]
fn work_for_an_area_inside_a_query_counts_toward_the_area_and_not_the_query() {
    let area = Area::Metadata;
    let before = area.allocated().signed();
    let query = QueryMemory::new();
    let (kept, freed) = in_scope(&query, || {
        let mine = vec![1u8; 2 * MIB];
        let kept = in_area(area, || {
            assert!(current().is_none());
            assert_eq!(current_area(), Some(area));
            vec![1u8; 16 * MIB]
        });
        assert!(current().is_some_and(|q| Arc::ptr_eq(&q, &query)));
        (kept, mine)
    });
    assert_eq!(query.allocated().used(), 2 * MIB);
    assert_eq!(area.allocated().signed() - before, (16 * MIB) as isize);
    in_scope(&query, || drop(freed));
    in_area(area, || drop(kept));
    assert_eq!(query.allocated().signed(), 0);
    assert_eq!(area.allocated().signed(), before);
}

#[test]
fn a_query_inside_an_area_counts_toward_the_query() {
    let area = Area::Publication;
    let before = area.allocated().signed();
    let query = QueryMemory::new();
    in_area(area, || {
        let outside = vec![1u8; 4 * MIB];
        let inside = in_scope(&query, || vec![1u8; 8 * MIB]);
        assert_eq!(current_area(), Some(area));
        assert_eq!(area.allocated().signed() - before, (4 * MIB) as isize);
        in_scope(&query, || drop(inside));
        drop(outside);
    });
    assert_eq!(current_area(), None);
    assert_eq!(query.allocated().signed(), 0);
    assert_eq!(query.allocated().peak(), 8 * MIB);
    assert_eq!(area.allocated().signed(), before);
}

#[test]
fn an_area_future_counts_every_poll_and_its_drop_whichever_thread_polls() {
    let area = Area::Maintenance;
    let before = area.allocated().signed();
    let mut held: [Option<Vec<u8>>; 3] = [None, None, None];
    let mut polls = 0;
    let future = std::future::poll_fn(move |_| {
        held[polls] = Some(vec![1u8; MIB]);
        polls += 1;
        if polls < 3 {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    });
    let mut future = Box::pin(InArea::new(future, area));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(future.as_mut().poll(&mut cx).is_pending());
    let mut future = std::thread::spawn(move || {
        assert!(future.as_mut().poll(&mut cx_noop()).is_pending());
        future
    })
    .join()
    .unwrap_or_else(|_| std::process::abort());
    assert!(future.as_mut().poll(&mut cx).is_ready());
    assert_eq!(area.allocated().signed() - before, (3 * MIB) as isize);
    drop(future);
    assert_eq!(area.allocated().signed(), before);
}

fn cx_noop() -> Context<'static> {
    Context::from_waker(Waker::noop())
}

#[test]
fn a_held_value_is_freed_in_its_area_by_whichever_thread_drops_it() {
    let area = Area::Sessions;
    let before = area.allocated().signed();
    let query = QueryMemory::new();
    let value = AreaHeld::new(in_area(area, || vec![1u8; 8 * MIB]), area);
    assert_eq!(area.allocated().signed() - before, (8 * MIB) as isize);
    std::thread::spawn(move || in_scope(&query, || drop(value)))
        .join()
        .unwrap_or_else(|_| std::process::abort());
    assert_eq!(area.allocated().signed(), before);
}

#[test]
fn a_value_made_for_an_area_counts_as_adopted_while_it_lives_and_is_freed_outside_it() {
    let area = Area::Sessions;
    let query = QueryMemory::new();
    let (made, adopted) = in_scope(&query, || {
        let made = AreaHeld::make(area, || {
            let mut kept = vec![1u8; 4 * MIB];
            drop(std::hint::black_box(vec![1u8; 2 * MIB]));
            kept.truncate(1);
            kept
        });
        (made, area.adopted())
    });
    assert_eq!(made.adopted(), Some(4 * MIB));
    assert!(adopted >= 4 * MIB);
    assert_eq!(query.allocated().signed(), 0);
    let allocated = area.allocated().signed();
    in_area(area, || in_scope(&query, || drop(made)));
    assert_eq!(area.allocated().signed(), allocated);
    assert_eq!(query.allocated().signed(), 0);
}

#[test]
fn measuring_counts_what_is_left_allocated_toward_nothing() {
    let query = QueryMemory::new();
    let (kept, bytes) = in_scope(&query, || measured(|| vec![1u8; 3 * MIB]));
    assert_eq!(bytes, 3 * MIB);
    assert_eq!(query.allocated().signed(), 0);
    drop(kept);
}

#[test]
fn a_tracked_query_future_polled_in_an_area_counts_toward_its_query() {
    let query = QueryMemory::new();
    let future = std::future::poll_fn(move |_| {
        let held = std::hint::black_box(vec![1u8; MIB]);
        Poll::Ready(held.len())
    });
    let mut future = Box::pin(Tracked::new(future, Arc::clone(&query)));
    let mut cx = Context::from_waker(Waker::noop());
    let out = in_area(Area::Ingest, || future.as_mut().poll(&mut cx));
    assert_eq!(out, Poll::Ready(MIB));
    assert_eq!(query.allocated().peak(), MIB);
}
