//! The time queries' work runs, as the installed CPU slots count it.
#![expect(clippy::expect_used)]

use std::time::Duration;

use lakeserve_memory::slots::{self, Decay, MemoryYield, SlotMode, SlotOptions};
use lakeserve_memory::{QueryMemory, Tracked, run_blocking};

const WORK: Duration = Duration::from_millis(50);

fn runtime() -> tokio::runtime::Runtime {
    slots::install(SlotOptions {
        mode: SlotMode::Enforce,
        slots: 4,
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
    });
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
}

fn about(ran: Duration, expected: Duration) -> bool {
    ran >= expected && ran < expected + Duration::from_millis(30)
}

fn wait() {
    slots::without_slot(|| tokio::task::block_in_place(|| std::thread::sleep(WORK)));
}

#[test]
fn a_query_outliving_its_work_releases_its_slot_identity() {
    runtime().block_on(async {
        let query = lakeserve_memory::Work::new().query();
        let slots = std::sync::Arc::downgrade(query.slots());
        Tracked::gated(async {}, query).await;
        assert!(slots.upgrade().is_none());
    });
}

#[test]
fn work_nested_in_an_ungated_poll_counts_once() {
    runtime().block_on(async {
        let query = QueryMemory::new();
        let inner = Tracked::new(async { std::thread::sleep(WORK) }, query.clone());
        Tracked::new(inner, query.clone()).await;
        assert!(
            about(query.slots().ran(), WORK),
            "{:?}",
            query.slots().ran()
        );
    });
}

#[test]
fn a_blocking_wait_does_not_count_as_run_time_in_any_poll() {
    let runtime = runtime();
    for gated in [false, true] {
        let query = QueryMemory::new();
        let work = async { wait() };
        let task = if gated {
            runtime.spawn(Tracked::gated(work, query.clone()))
        } else {
            runtime.spawn(Tracked::new(work, query.clone()))
        };
        runtime.block_on(task).expect("task");
        assert!(
            query.slots().ran() < Duration::from_millis(10),
            "gated {gated}: {:?}",
            query.slots().ran()
        );
    }
}

#[test]
fn work_on_a_thread_for_blocking_work_counts() {
    let runtime = runtime();
    let query = QueryMemory::new();
    let for_task = query.clone();
    let task = runtime.spawn_blocking(move || {
        run_blocking(&for_task, || std::thread::sleep(WORK));
    });
    runtime.block_on(task).expect("task");
    assert!(
        about(query.slots().ran(), WORK),
        "{:?}",
        query.slots().ran()
    );
}

#[test]
fn short_polls_count_once_their_task_ends() {
    runtime().block_on(async {
        let query = QueryMemory::new();
        tokio::spawn(Tracked::gated(
            async {
                for _ in 0..20 {
                    let start = std::time::Instant::now();
                    while start.elapsed() < Duration::from_micros(20) {
                        std::hint::spin_loop();
                    }
                    tokio::task::yield_now().await;
                }
            },
            query.clone(),
        ))
        .await
        .expect("task");
        let ran = query.slots().ran();
        assert!(
            ran >= Duration::from_micros(400) && ran < Duration::from_millis(20),
            "{ran:?}"
        );
    });
}
