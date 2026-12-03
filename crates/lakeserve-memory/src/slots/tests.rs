use std::sync::atomic::AtomicUsize;
use std::task::Wake;

use super::*;

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn waker() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    (Arc::clone(&count), Waker::from(count))
}

fn slots(n: usize) -> &'static CpuSlots {
    Box::leak(Box::new(CpuSlots::new(SlotOptions {
        mode: SlotMode::Enforce,
        slots: n,
        decay: Decay {
            half_ns_per_slot: 5e8,
            exponent: 1.0,
            floor: 1.0 / 16.0,
        },
        tick: Duration::from_millis(1),
        demand_hold: Duration::from_millis(5),
        fair_floor: 0.5,
        older_ratio: 2.0,
        memory_yield: MemoryYield::Never,
    })))
}

/// Starts `n` polls of `query`, as tasks that keep running.
fn run(slots: &'static CpuSlots, query: &Arc<QuerySlots>, n: usize) -> usize {
    let mut entered = 0;
    for _ in 0..n {
        let mut ticket = Ticket::default();
        if slots.enter(query, &mut ticket, &waker().1) {
            entered += 1;
        } else {
            slots.abandon(query, &mut ticket);
        }
    }
    entered
}

fn end(slots: &'static CpuSlots, query: &QuerySlots, n: usize) {
    for _ in 0..n {
        finish(slots, query, Duration::ZERO);
    }
}

/// Ends a poll of `query` that held its slot for `held`.
fn finish(slots: &'static CpuSlots, query: &QuerySlots, held: Duration) {
    let mut pending = Duration::ZERO;
    slots.end(query, held, Instant::now(), &mut pending);
    if !pending.is_zero() {
        slots.ran(query, pending, true);
    }
}

#[test]
fn an_uncontended_node_limits_nobody() {
    let slots = slots(16);
    let (a, b) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    assert_eq!(run(slots, &a, 6), 6);
    assert_eq!(run(slots, &b, 6), 6);
    slots.divide(slots.now());
    assert!(!slots.contended.load(Ordering::SeqCst));
    assert_eq!(a.gate.allowed(), UNLIMITED);
    end(slots, &a, 6);
    end(slots, &b, 6);
}

#[test]
fn a_contended_node_divides_by_weight_and_demand() {
    let slots = slots(16);
    let (heavy, light) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    // The heavy query ran ten seconds on every slot: its weight is near the floor.
    heavy.add_ran(Duration::from_secs(160));
    assert_eq!(run(slots, &heavy, 16), 16);
    assert_eq!(run(slots, &light, 16), 16);
    slots.divide(slots.now());
    assert!(slots.contended.load(Ordering::SeqCst));
    // The light query takes all the heavy one leaves, which keeps a quarter of the slots.
    let (h, l) = (heavy.gate.allowed(), light.gate.allowed());
    assert_eq!((h, l), (4, 12));
    // A task over its allowance waits until polls end.
    let (woken, w) = waker();
    let mut ticket = Ticket::default();
    assert!(!slots.enter(&heavy, &mut ticket, &w));
    end(slots, &heavy, 16 - h + 1);
    assert_eq!(woken.0.load(Ordering::SeqCst), 1);
    assert!(slots.enter(&heavy, &mut ticket, &w));
    end(slots, &heavy, h);
    end(slots, &light, 16);
}

#[test]
fn a_new_query_takes_its_share_at_once_and_limits_lift_when_demand_falls() {
    let slots = slots(8);
    let heavy = Arc::new(QuerySlots::default());
    heavy.add_ran(Duration::from_secs(80));
    assert_eq!(run(slots, &heavy, 8), 8);
    let light = Arc::new(QuerySlots::default());
    // Registering while contended divides at once; the first division finds the node contended.
    assert_eq!(run(slots, &light, 1), 1);
    slots.divide(slots.now());
    assert!(heavy.gate.allowed() < 8);
    // The light query ends: the heavy one alone is not limited.
    end(slots, &light, 1);
    slots.unregister(&light);
    std::thread::sleep(Duration::from_millis(6));
    slots.divide(slots.now());
    assert_eq!(heavy.gate.allowed(), UNLIMITED);
    end(slots, &heavy, 8);
}

/// Polls alone, entering and ending as tasks do, without a division asked for: once queries want
/// more than the node has, the polls that end divide it, and a light query beside a heavy one gets
/// most of the slots.
#[test]
fn polls_divide_a_contended_node_by_themselves() {
    /// A task that keeps wanting a slot: running, or waiting with its place in the queue.
    struct Task {
        ticket: Ticket,
        running: bool,
    }

    fn round(slots: &'static CpuSlots, query: &Arc<QuerySlots>, tasks: &mut [Task]) {
        for task in tasks.iter_mut().filter(|task| task.running) {
            finish(slots, query, Duration::ZERO);
            task.running = false;
        }
        for task in tasks.iter_mut() {
            if slots.enter(query, &mut task.ticket, &waker().1) {
                task.running = true;
            }
        }
    }

    let slots = slots(8);
    let (heavy, light) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    heavy.add_ran(Duration::from_secs(80));
    let tasks = || {
        (0..8).map(|_| Task {
            ticket: Ticket::default(),
            running: false,
        })
    };
    let (mut heavy_tasks, mut light_tasks): (Vec<_>, Vec<_>) =
        (tasks().collect(), tasks().collect());
    for _ in 0..20 {
        round(slots, &heavy, &mut heavy_tasks);
        round(slots, &light, &mut light_tasks);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(slots.contended.load(Ordering::SeqCst));
    let (h, l) = (heavy.gate.allowed(), light.gate.allowed());
    assert_eq!((h, l), (2, 6));
    for (query, tasks) in [(&heavy, &mut heavy_tasks), (&light, &mut light_tasks)] {
        for task in tasks.iter_mut() {
            if task.running {
                finish(slots, query, Duration::ZERO);
            } else {
                slots.abandon(query, &mut task.ticket);
            }
        }
    }
    assert_eq!(heavy.gate.demand(), (0, 0));
    assert_eq!(light.gate.demand(), (0, 0));
}

/// A gated task woken by its work counts once as ready to run, until its next poll; not while a
/// poll runs, which counts it already, and never after it is dropped.
#[test]
fn a_woken_task_counts_once_as_ready_until_polled() {
    let query = Arc::new(QuerySlots::default());
    let readiness = Readiness::new(Arc::clone(&query));
    let (woken, task) = waker();
    let wrapped = Waker::from(Arc::clone(&readiness));
    let runnable = || query.runnable.load(Ordering::SeqCst);
    readiness.begin(&task);
    // Woken while its poll runs: counted once the poll ends.
    wrapped.wake_by_ref();
    assert_eq!(runnable(), 0);
    readiness.end();
    assert_eq!(runnable(), 1);
    wrapped.wake_by_ref();
    assert_eq!(runnable(), 1);
    assert_eq!(woken.0.load(Ordering::SeqCst), 1);
    readiness.begin(&task);
    assert_eq!(runnable(), 0);
    readiness.end();
    // Woken between polls, then dropped: no longer counted, and never again.
    wrapped.wake_by_ref();
    assert_eq!(runnable(), 1);
    readiness.close();
    assert_eq!(runnable(), 0);
    wrapped.wake_by_ref();
    assert_eq!(runnable(), 0);
}

/// Queries of about the same age are not limited, however many want slots: limits only serve a
/// query that has done less than the others.
#[test]
fn queries_of_about_the_same_age_are_not_limited() {
    let slots = slots(4);
    let queries: Vec<Arc<QuerySlots>> = (0..6).map(|_| Arc::new(QuerySlots::default())).collect();
    for query in &queries {
        assert_eq!(run(slots, query, 4), 4);
    }
    slots.divide(slots.now());
    assert!(!slots.contended.load(Ordering::SeqCst));
    for query in &queries {
        assert_eq!(query.gate.allowed(), UNLIMITED);
        end(slots, query, 4);
    }
}

#[test]
fn one_query_alone_is_never_limited() {
    let slots = slots(4);
    let query = Arc::new(QuerySlots::default());
    assert_eq!(run(slots, &query, 12), 12);
    slots.divide(slots.now());
    assert!(!slots.contended.load(Ordering::SeqCst));
    assert_eq!(query.gate.allowed(), UNLIMITED);
    end(slots, &query, 12);
}

#[test]
fn ungated_work_counts_as_run_time_and_takes_capacity() {
    let slots = slots(16);
    let query = Arc::new(QuerySlots::default());
    slots.ran(&query, Duration::from_millis(3), false);
    assert_eq!(query.ran(), Duration::from_millis(3));
    // A node whose ungated work keeps four cores busy divides twelve.
    let start = slots.now();
    for millis in 1..=200 {
        slots.ungated.fetch_add(4 * 1_000_000, Ordering::Relaxed);
        let _ = slots.capacity(start + millis * 1_000_000);
    }
    let capacity = slots.capacity(start + 201 * 1_000_000);
    assert!((11..=13).contains(&capacity), "{capacity}");
}

#[test]
fn a_blocking_wait_lends_its_slot_and_does_not_count_as_run_time() {
    let slots = slots(1);
    let (holder, other) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    let mut ticket = Ticket::default();
    assert!(slots.enter(&holder, &mut ticket, &waker().1));
    let previous = begin_frame(Arc::as_ptr(&holder));
    holder.gate.set_allowed(1);
    without_slot(|| {
        assert_eq!(holder.gate.demand(), (0, 0));
        assert!(!inside());
        // A poll of other work inside the wait keeps its own time.
        assert!(slots.enter(&other, &mut Ticket::default(), &waker().1));
        let nested = begin_frame(Arc::as_ptr(&other));
        assert!(end_frame(nested).is_zero());
        finish(slots, &other, Duration::ZERO);
        std::thread::sleep(Duration::from_millis(20));
    });
    assert_eq!(holder.gate.demand(), (1, 0));
    assert!(inside());
    let lent = end_frame(previous);
    assert!(lent >= Duration::from_millis(20), "{lent:?}");
    assert!(!inside());
    finish(
        slots,
        &holder,
        Duration::from_millis(25).saturating_sub(lent),
    );
    assert!(holder.ran() < Duration::from_millis(10));
}

/// Many tasks of several queries on a multi-thread runtime, with polls of random lengths, tasks
/// dropped while they wait and divisions all the while: every task finishes, and every gate ends
/// with nothing running or waiting.
#[test]
fn gated_tasks_of_many_queries_all_finish() {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct Work {
        slots: &'static CpuSlots,
        query: Arc<QuerySlots>,
        ticket: Ticket,
        steps: u32,
    }

    impl Future for Work {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let this = &mut *self;
            if !this.slots.enter(&this.query, &mut this.ticket, cx.waker()) {
                return Poll::Pending;
            }
            let start = Instant::now();
            // Busy for a few microseconds, sometimes for longer.
            let spin = if this.steps.is_multiple_of(7) {
                300
            } else {
                20
            };
            while start.elapsed() < Duration::from_micros(spin) {
                std::hint::spin_loop();
            }
            finish(this.slots, &this.query, start.elapsed());
            this.steps -= 1;
            if this.steps == 0 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    impl Drop for Work {
        fn drop(&mut self) {
            if self.ticket.waiting() {
                self.slots.abandon(&self.query, &mut self.ticket);
            }
        }
    }

    let slots = slots(4);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_time()
        .build()
        .unwrap_or_else(|_| unreachable!());
    let queries: Vec<Arc<QuerySlots>> = (0..5).map(|_| Arc::new(QuerySlots::default())).collect();
    queries[0].add_ran(Duration::from_secs(100));
    runtime.block_on(async {
        let mut handles = Vec::new();
        for round in 0..400u32 {
            let query = Arc::clone(&queries[(round % 5) as usize]);
            handles.push(tokio::spawn(Work {
                slots,
                query,
                ticket: Ticket::default(),
                steps: 5 + round % 13,
            }));
        }
        // Drop a few while they may wait.
        for handle in handles.iter().step_by(17) {
            handle.abort();
        }
        let divider = tokio::spawn(async move {
            for _ in 0..500 {
                slots.divide(slots.now());
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
        });
        let all = futures::future::join_all(handles);
        let finished = tokio::time::timeout(Duration::from_secs(60), all).await;
        assert!(finished.is_ok(), "tasks waited for slots forever");
        divider.abort();
    });
    for query in &queries {
        assert_eq!(query.gate.demand(), (0, 0));
    }
}

#[test]
fn a_query_asked_to_spill_runs_as_a_new_one() {
    let slots = slots(16);
    let (heavy, light) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    heavy.add_ran(Duration::from_secs(160));
    assert_eq!(run(slots, &heavy, 16), 16);
    assert_eq!(run(slots, &light, 16), 16);
    assert!(slots.divide(slots.now()));
    assert!(heavy.gate.allowed() < 16);
    heavy
        .urgent_until
        .store(slots.now() + 1_000_000_000, Ordering::Relaxed);
    assert!(slots.divide(slots.now()));
    assert_eq!(heavy.gate.allowed(), UNLIMITED);
    assert_eq!(light.gate.allowed(), UNLIMITED);
    end(slots, &heavy, 16);
    end(slots, &light, 16);
}

#[test]
fn memory_pressure_lifts_every_limit() {
    let slots = slots(16);
    let (heavy, light) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    heavy.add_ran(Duration::from_secs(160));
    assert_eq!(run(slots, &heavy, 16), 16);
    assert_eq!(run(slots, &light, 16), 16);
    assert!(slots.divide(slots.now()));
    assert!(heavy.gate.allowed() < 16);
    slots.memory_pressure.store(true, Ordering::Release);
    assert!(slots.divide(slots.now()));
    assert_eq!(heavy.gate.allowed(), UNLIMITED);
    assert!(!slots.contended.load(Ordering::Acquire));
    slots.memory_pressure.store(false, Ordering::Release);
    assert!(slots.divide(slots.now()));
    assert!(heavy.gate.allowed() < 16);
    end(slots, &heavy, 16);
    end(slots, &light, 16);
}

#[test]
fn a_poisoned_lock_does_not_stop_the_divisions() {
    let slots = slots(16);
    let (heavy, light) = (
        Arc::new(QuerySlots::default()),
        Arc::new(QuerySlots::default()),
    );
    heavy.add_ran(Duration::from_secs(160));
    assert_eq!(run(slots, &heavy, 16), 16);
    assert_eq!(run(slots, &light, 16), 16);
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _queries = slots.queries.lock();
        std::panic::resume_unwind(Box::new("poison"));
    }));
    assert!(slots.divide(slots.now()));
    assert!(heavy.gate.allowed() < 16);
    end(slots, &heavy, 16);
    end(slots, &light, 16);
}
