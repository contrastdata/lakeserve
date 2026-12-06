#![expect(clippy::unwrap_used)]

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;
use crate::config::PolicyConfig;
use crate::policy::{Pass, Reason, TierBounds};
use crate::table::{PartitionKey, TableProperties};
use crate::testing::{Event, FakeBackend, MIB, ModelTable, Scripted, day, lock, table};

const TARGET: u64 = 1600;

fn config() -> MaintenanceConfig {
    MaintenanceConfig {
        policy: PolicyConfig::default(),
        scheduler: SchedulerConfig {
            jitter_seed: Some(7),
            max_concurrent_jobs: 1,
            side_passes: false,
            ..SchedulerConfig::default()
        },
    }
}

fn model() -> ModelTable {
    ModelTable::new(TierBounds::new(TARGET, 16, 75))
}

/// A table with `files` files of `size` bytes in each of `partitions` days.
fn model_with(partitions: i32, files: usize, size: u64) -> ModelTable {
    let mut model = model();
    let now = model_time(&model);
    for partition in 0..partitions {
        let batch: Vec<(PartitionKey, u64)> = (0..files).map(|_| (day(partition), size)).collect();
        model.append(now, &batch);
    }
    model
}

fn model_time(_: &ModelTable) -> i64 {
    crate::testing::TestClock::BASE_MS
}

/// A table under hard pressure: 200 L0 files of 50 sizes in one partition.
fn crowded_model() -> ModelTable {
    let mut model = model();
    let batch: Vec<(PartitionKey, u64)> = (0..200).map(|index| (day(0), index % 50 + 1)).collect();
    model.append(model_time(&model), &batch);
    model
}

fn start(backend: &Arc<FakeBackend>, config: MaintenanceConfig) -> Scheduler {
    Scheduler::start(backend.clone(), config, backend.clock.clone()).unwrap()
}

/// Waits until every listed table has been assessed and nothing is running or due.
async fn idle(scheduler: &Scheduler) {
    for _ in 0..1_000_000 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let status = scheduler.status();
        let rested = |table: &TableStatus| {
            table.phase == Phase::Idle && table.checked_at_ms.is_some() && table.blocked.is_empty()
        };
        if !status.tables.is_empty() && status.running == 0 && status.tables.iter().all(rested) {
            return;
        }
    }
    assert_eq!("the scheduler", "idle");
}

fn secs(seconds: f64) -> Duration {
    Duration::from_secs_f64(seconds)
}

#[tokio::test(start_paused = true)]
async fn every_listed_table_is_worked_until_nothing_is_left() {
    let backend = FakeBackend::new();
    let (a, b) = (table("a"), table("b"));
    backend.add(&a, model_with(1, 40, 10));
    backend.add(&b, model_with(1, 3, 10));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;

    assert_eq!(backend.runs(), vec![a.clone()]);
    assert_eq!(backend.reads(&a).len(), 2);
    assert_eq!(backend.reads(&b).len(), 1);

    let status = scheduler.status();
    assert_eq!(status.running, 0);
    let worked = status.table(&a).unwrap();
    assert_eq!(worked.pressure, Pressure::None);
    assert_eq!(worked.phase, Phase::Idle);
    let debt = worked.debt.unwrap();
    assert_eq!((debt.l0.files, debt.l1.files, debt.l1.bytes), (0, 1, 400));
    assert_eq!(worked.counters.actions, 1);
    assert_eq!(worked.counters.state_reads, 2);
    assert_eq!(worked.counters.rewritten_data_files, 40);
    assert_eq!(worked.counters.added_data_files, 1);
    assert_eq!(worked.counters.rewritten_bytes, 400);
    assert_eq!(worked.recent_runs.len(), 1);
    let run = &worked.recent_runs[0];
    assert_eq!(run.reason, Reason::L0Bytes);
    assert_eq!((run.input_files, run.input_bytes), (40, 400));
    assert_eq!(run.duration, Duration::from_millis(100));
    assert!(matches!(run.result, RunResult::Done(_)));
    assert!(worked.checked_at_ms.unwrap() >= run.started_at_ms);

    let quiet = status.table(&b).unwrap();
    assert_eq!(quiet.debt.unwrap().l0.files, 3);
    assert_eq!(quiet.counters.actions, 0);
    assert!(quiet.recent_runs.is_empty());

    let metrics = scheduler.metrics();
    assert_eq!(metrics.state_reads, 3);
    assert_eq!(metrics.actions_started, 1);
    assert_eq!(metrics.actions_succeeded, 1);
    assert_eq!(metrics.rewritten_data_files, 40);
    assert_eq!(metrics.added_data_files, 1);
    assert_eq!(metrics.rewritten_bytes, 400);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_table_runs_one_action_at_a_time_under_the_global_limit() {
    for limit in [1, 2, 3] {
        let backend = FakeBackend::new();
        for name in ["a", "b", "c", "d"] {
            backend.add(&table(name), model_with(3, 40, 10));
        }
        let mut config = config();
        config.scheduler.max_concurrent_jobs = limit;
        let scheduler = start(&backend, config);
        idle(&scheduler).await;
        assert_eq!(backend.runs().len(), 12);
        assert_eq!(backend.max_running.load(Ordering::SeqCst), limit);
        assert!(!backend.table_ran_twice_at_once.load(Ordering::SeqCst));
        scheduler.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_side_pass_runs_l0_of_another_partition_beside_a_long_action() {
    for side_passes in [true, false] {
        let backend = FakeBackend::new();
        let a = table("a");
        backend.add(&a, model_with(2, 40, 10));
        *lock(&backend.run_time) = Duration::from_secs(5);
        let mut config = config();
        config.scheduler.max_concurrent_jobs = 2;
        config.scheduler.side_passes = side_passes;
        let scheduler = start(&backend, config);
        idle(&scheduler).await;

        assert_eq!(backend.runs().len(), 2);
        let status = scheduler.status();
        let worked = status.table(&a).unwrap();
        assert_eq!(worked.debt.unwrap().l0.files, 0);
        let sides = worked.recent_runs.iter().filter(|run| run.side).count();
        if side_passes {
            assert!(backend.table_ran_twice_at_once.load(Ordering::SeqCst));
            assert_eq!(worked.counters.side_actions, 1);
            assert_eq!(sides, 1);
            assert_eq!(scheduler.metrics().side_actions_started, 1);
            assert!(backend.clock.elapsed() < Duration::from_secs(6));
        } else {
            assert!(!backend.table_ran_twice_at_once.load(Ordering::SeqCst));
            assert_eq!(worked.counters.side_actions, 0);
            assert_eq!(sides, 0);
            assert!(backend.clock.elapsed() >= Duration::from_secs(10));
        }
        scheduler.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn no_side_pass_runs_beside_an_action_over_the_same_files() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    *lock(&backend.run_time) = Duration::from_secs(5);
    let mut config = config();
    config.scheduler.max_concurrent_jobs = 2;
    config.scheduler.side_passes = true;
    let scheduler = start(&backend, config);
    tokio::time::sleep(secs(1.0)).await;
    let now = backend.clock.now_ms();
    let batch: Vec<_> = (0..40).map(|_| (day(0), 10)).collect();
    backend.with(&a, |model| model.append(now, &batch));
    scheduler.notify_commit(&a, 40, 400);
    idle(&scheduler).await;

    assert!(!backend.table_ran_twice_at_once.load(Ordering::SeqCst));
    assert_eq!(scheduler.metrics().side_actions_started, 0);
    let status = scheduler.status();
    assert_eq!(status.table(&a).unwrap().debt.unwrap().l0.files, 0);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn tables_take_turns() {
    let backend = FakeBackend::new();
    let (a, b) = (table("a"), table("b"));
    backend.add(&a, model_with(3, 40, 10));
    backend.add(&b, model_with(3, 40, 10));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    let (a, b) = (a.clone(), b.clone());
    assert_eq!(
        backend.runs(),
        vec![a.clone(), b.clone(), a.clone(), b.clone(), a, b]
    );
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_table_under_hard_pressure_goes_first() {
    let backend = FakeBackend::new();
    let (a, c) = (table("a"), table("c"));
    backend.add(&a, model_with(4, 40, 10));
    backend.add(&c, crowded_model());
    let mut config = config();
    config.policy.max_rewrite_files = 64;
    let scheduler = start(&backend, config);
    idle(&scheduler).await;
    let runs = backend.runs();
    assert_eq!(
        runs[..5],
        [a.clone(), c.clone(), c.clone(), c.clone(), a.clone()]
    );
    assert_eq!(runs.iter().filter(|table| **table == a).count(), 4);
    assert_eq!(scheduler.metrics().hard_pressure_raised, 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reported_commits_are_looked_at_once_they_use_up_the_headroom() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 10, 1));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    assert_eq!(backend.reads(&a).len(), 1);

    let append = |files: usize| {
        let now = backend.clock.now_ms();
        let batch: Vec<_> = (0..files).map(|_| (day(0), 1)).collect();
        backend.with(&a, |model| model.append(now, &batch));
        scheduler.notify_commit(&a, files as u64, files as u64);
    };
    append(5);
    tokio::time::sleep(secs(30.0)).await;
    assert_eq!(backend.reads(&a).len(), 1);
    assert!(backend.runs().is_empty());

    append(17);
    idle(&scheduler).await;
    assert_eq!(backend.reads(&a).len(), 3);
    assert_eq!(backend.runs(), vec![a.clone()]);
    let status = scheduler.status();
    let counters = status.table(&a).unwrap().counters;
    assert_eq!(
        (
            counters.notified_commits,
            counters.notified_files,
            counters.notified_bytes
        ),
        (2, 22, 22)
    );
    assert_eq!(counters.rewritten_bytes, 32);
    assert_eq!(counters.write_amplification(), Some(1.0 + 32.0 / 22.0));
    assert_eq!(scheduler.metrics().notified_bytes, 22);

    scheduler.notify_commit(&table("unknown"), 1000, 1000);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(scheduler.status().tables.len(), 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn many_commits_in_a_burst_cost_one_look() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 2, 1));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    let before = backend.reads(&a).len();
    for _ in 0..500 {
        scheduler.notify_commit(&a, 1, 1);
    }
    tokio::time::sleep(secs(0.5)).await;
    assert_eq!(backend.reads(&a).len(), before);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(backend.reads(&a).len(), before + 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_sweep_finds_tables_commits_and_quiet_tables() {
    let backend = FakeBackend::new();
    let (a, b, c) = (table("a"), table("b"), table("c"));
    backend.add(&a, model_with(1, 1, 1));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    assert_eq!(backend.reads(&a).len(), 1);

    backend.add(&b, model_with(1, 40, 10));
    scheduler.notify_commit(&a, 1, 1);
    tokio::time::sleep(secs(50.0)).await;
    assert_eq!(backend.reads(&a).len(), 1);
    assert!(backend.reads(&b).is_empty());
    tokio::time::sleep(secs(15.0)).await;
    assert_eq!(backend.reads(&a).len(), 2);
    assert_eq!(backend.runs(), vec![b.clone()]);

    tokio::time::sleep(secs(9.0 * 60.0)).await;
    assert_eq!(backend.reads(&a).len(), 2, "{:?}", backend.reads(&a));
    tokio::time::sleep(secs(2.0 * 60.0)).await;
    assert_eq!(backend.reads(&a).len(), 3, "{:?}", backend.reads(&a));

    backend.add(&c, model_with(1, 40, 10));
    scheduler.request_check(&c);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(backend.runs(), vec![b.clone(), c.clone()]);

    let reads = backend.reads(&a).len();
    scheduler.request_check(&a);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(backend.reads(&a).len(), reads + 1);

    let watch = scheduler.pressure().watch(&a);
    lock(&backend.tables).remove(&a);
    lock(&backend.tables).remove(&b);
    tokio::time::sleep(secs(61.0)).await;
    let status = scheduler.status();
    assert_eq!(status.tables.len(), 1);
    assert!(status.table(&c).is_some());
    assert_eq!(watch.get(), Pressure::None);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_listing_keeps_the_tables_it_had() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 3, 1));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    backend.list_failures.store(2, Ordering::SeqCst);
    tokio::time::sleep(secs(125.0)).await;
    assert_eq!(scheduler.metrics().table_list_failures, 2);
    assert_eq!(scheduler.status().tables.len(), 1);
    scheduler.shutdown().await;
}

fn gaps(times: &[Duration]) -> Vec<f64> {
    times
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_secs_f64())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn failed_reads_back_off_with_jitter_and_recover() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    lock(&backend.read_failures).insert(a.clone(), 6);
    let mut config = config();
    config.scheduler.backoff_max = Duration::from_secs(10);
    let scheduler = start(&backend, config);

    tokio::time::sleep(secs(0.1)).await;
    let status = scheduler.status();
    let failing = status.table(&a).unwrap();
    assert_eq!(failing.phase, Phase::Backoff);
    assert_eq!(failing.consecutive_failures, 1);
    assert!(
        failing
            .last_error
            .as_deref()
            .unwrap()
            .contains("metadata is away")
    );
    assert_eq!(failing.debt, None);

    idle(&scheduler).await;
    let reads = backend.reads(&a);
    let waits = gaps(&reads[..7]);
    let bounds = [
        (0.5, 1.0),
        (1.0, 2.0),
        (2.0, 4.0),
        (4.0, 8.0),
        (5.0, 10.0),
        (5.0, 10.0),
    ];
    for (wait, (low, high)) in waits.iter().zip(bounds) {
        assert!(low <= *wait && *wait <= high, "waited {waits:?}");
    }
    assert!(
        waits
            .iter()
            .any(|wait| wait.fract() != 0.0 && (wait * 2.0).fract() != 0.0)
    );
    let status = scheduler.status();
    let recovered = status.table(&a).unwrap();
    assert_eq!(recovered.consecutive_failures, 0);
    assert_eq!(recovered.last_error, None);
    assert_eq!(recovered.counters.failures, 6);
    assert_eq!(backend.runs(), vec![a.clone()]);
    assert_eq!(scheduler.metrics().state_read_failures, 6);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_backoff_is_not_cut_short_by_commits_or_sweeps() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    lock(&backend.read_failures).insert(a.clone(), 8);
    let mut config = config();
    config.scheduler.backoff_base = Duration::from_secs(100);
    config.scheduler.backoff_max = Duration::from_secs(1000);
    let scheduler = start(&backend, config);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(backend.reads(&a).len(), 1);
    for _ in 0..40 {
        scheduler.notify_commit(&a, 100, 100);
        scheduler.request_check(&a);
        tokio::time::sleep(secs(1.0)).await;
    }
    assert_eq!(backend.reads(&a).len(), 1);
    tokio::time::sleep(secs(60.0)).await;
    assert_eq!(backend.reads(&a).len(), 2);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_action_backs_off_and_is_retried() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    backend.script(&a, [Scripted::Fail, Scripted::Fail]);
    let scheduler = start(&backend, config());
    idle(&scheduler).await;

    let starts: Vec<_> = backend
        .events_of(|event| matches!(event, Event::RunStarted(_)))
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    let waits = gaps(&starts);
    assert_eq!(waits.len(), 2);
    assert!((0.6..=1.1).contains(&waits[0]), "{waits:?}");
    assert!((1.1..=2.1).contains(&waits[1]), "{waits:?}");

    let status = scheduler.status();
    let runs = &status.table(&a).unwrap().recent_runs;
    assert!(matches!(runs[0].result, RunResult::Done(_)));
    assert!(matches!(&runs[1].result, RunResult::Failed(error) if error.contains("disk is full")));
    assert!(matches!(runs[2].result, RunResult::Failed(_)));
    let metrics = scheduler.metrics();
    assert_eq!((metrics.actions_failed, metrics.actions_succeeded), (2, 1));
    assert_eq!(status.table(&a).unwrap().debt.unwrap().l1.files, 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_panic_in_the_backend_is_a_failure() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    backend.script(&a, [Scripted::Panic]);
    let scheduler = start(&backend, config());
    tokio::time::sleep(secs(0.3)).await;
    let status = scheduler.status();
    assert_eq!(status.table(&a).unwrap().phase, Phase::Backoff);
    assert_eq!(status.running, 0);
    idle(&scheduler).await;
    assert_eq!(backend.runs().len(), 2);
    assert_eq!(
        scheduler.status().table(&a).unwrap().consecutive_failures,
        0
    );
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_conflict_is_retried_at_once_on_fresh_state() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    backend.script(
        &a,
        [Scripted::Conflict, Scripted::Conflict, Scripted::Conflict],
    );
    let scheduler = start(&backend, config());
    idle(&scheduler).await;

    let events = backend.events_of(|event| !matches!(event, Event::Listed));
    let kinds: Vec<_> = events
        .iter()
        .map(|(_, event)| match event {
            Event::Read(_) => "read",
            Event::RunStarted(_) => "start",
            Event::RunEnded(_) => "end",
            Event::Listed => "list",
        })
        .collect();
    let mut expected = ["read", "start", "end"].repeat(4);
    expected.push("read");
    assert_eq!(kinds, expected);
    assert_eq!(events.last().unwrap().0, Duration::from_millis(400));

    let status = scheduler.status();
    let table = status.table(&a).unwrap();
    assert_eq!(table.counters.conflicts, 3);
    assert_eq!(table.counters.failures, 0);
    assert!(matches!(
        table.recent_runs[1].result,
        RunResult::Conflict(_)
    ));
    assert_eq!(scheduler.metrics().conflicts, 3);
    assert_eq!(scheduler.metrics().actions_failed, 0);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn conflicts_without_end_back_off() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    backend.script(&a, [Scripted::Conflict; 5]);
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    let starts: Vec<_> = backend
        .events_of(|event| matches!(event, Event::RunStarted(_)))
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    let waits = gaps(&starts);
    assert_eq!(waits.len(), 5);
    assert!(waits[..3].iter().all(|wait| *wait < 0.11), "{waits:?}");
    assert!((0.6..=1.1).contains(&waits[3]), "{waits:?}");
    assert!((1.1..=2.1).contains(&waits[4]), "{waits:?}");
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn work_without_progress_is_set_aside_while_other_work_goes_on() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(2, 40, 10));
    backend.script(&a, [Scripted::Nothing]);
    let scheduler = start(&backend, config());

    tokio::time::sleep(secs(0.45)).await;
    assert_eq!(backend.runs().len(), 2);
    let status = scheduler.status();
    let stalled = status.table(&a).unwrap();
    assert_eq!(
        stalled.blocked,
        vec![PlanKey::Rewrite {
            partition: day(0),
            pass: Pass::L0
        }]
    );
    assert_eq!(stalled.phase, Phase::Idle);
    assert_eq!(stalled.pressure, Pressure::Soft);
    assert_eq!(stalled.counters.stalls, 1);
    assert!(matches!(
        stalled.recent_runs[1].result,
        RunResult::NoProgress(_)
    ));
    assert_eq!(stalled.consecutive_failures, 0);

    idle(&scheduler).await;
    let starts = backend.events_of(|event| matches!(event, Event::RunStarted(_)));
    assert_eq!(starts.len(), 3);
    let waited = (starts[2].0 - starts[0].0).as_secs_f64();
    assert!((0.6..=1.1).contains(&waited), "{waited}");
    let status = scheduler.status();
    let done = status.table(&a).unwrap();
    assert!(done.blocked.is_empty());
    assert_eq!(done.pressure, Pressure::None);
    assert_eq!(done.debt.unwrap().l1.files, 2);
    assert_eq!(scheduler.metrics().stalls, 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn work_that_never_progresses_is_tried_less_and_less_often() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    backend.script(&a, [Scripted::Nothing; 6]);
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    let starts: Vec<_> = backend
        .events_of(|event| matches!(event, Event::RunStarted(_)))
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    let waits = gaps(&starts);
    assert_eq!(waits.len(), 6, "{:?}", lock(&backend.events));
    let bounds = [
        (0.5, 1.0),
        (1.0, 2.0),
        (2.0, 4.0),
        (4.0, 8.0),
        (8.0, 16.0),
        (16.0, 32.0),
    ];
    for (wait, (low, high)) in waits.iter().zip(bounds) {
        assert!(
            low + 0.1 <= *wait && *wait <= high + 0.2,
            "waited {waits:?}"
        );
    }
    assert_eq!(scheduler.metrics().stalls, 6);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn hard_pressure_falls_while_the_work_that_relieves_it_is_set_aside() {
    let backend = FakeBackend::new();
    let c = table("c");
    backend.add(&c, crowded_model());
    backend.script(&c, [Scripted::Nothing; 8]);
    let scheduler = start(&backend, config());
    let pressure = scheduler.pressure();
    tokio::time::sleep(secs(0.05)).await;
    assert_eq!(pressure.get(&c), Pressure::Hard);

    tokio::time::sleep(secs(0.4)).await;
    let status = scheduler.status();
    let stalled = status.table(&c).unwrap();
    assert!(!stalled.blocked.is_empty(), "{stalled:?}");
    assert_eq!(stalled.phase, Phase::Idle, "{stalled:?}");
    assert_eq!(pressure.get(&c), Pressure::Soft, "{stalled:?}");
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn pressure_rises_to_hard_and_falls_as_work_is_done() {
    let backend = FakeBackend::new();
    let (a, c) = (table("a"), table("c"));
    backend.add(&a, model_with(1, 3, 1));
    backend.add(&c, crowded_model());
    let mut config = config();
    config.policy.max_rewrite_files = 64;
    let scheduler = start(&backend, config);
    let pressure = scheduler.pressure();
    assert_eq!(pressure.get(&c), Pressure::None);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut watch = pressure.watch(&c);
    let follower = tokio::spawn({
        let (seen, clock) = (seen.clone(), backend.clock.clone());
        async move {
            loop {
                let now = watch.changed().await;
                lock(&seen).push((clock.elapsed(), now));
                if now == Pressure::None {
                    break;
                }
            }
        }
    });
    let released = tokio::spawn({
        let (mut watch, clock) = (pressure.watch(&c), backend.clock.clone());
        async move {
            watch.below_hard().await;
            let early = clock.elapsed();
            while watch.get() != Pressure::Hard {
                watch.changed().await;
            }
            watch.below_hard().await;
            (early, clock.elapsed(), watch.get())
        }
    });

    idle(&scheduler).await;
    follower.await.unwrap();
    let seen = lock(&seen).clone();
    let order: Vec<_> = seen.iter().map(|(_, pressure)| *pressure).collect();
    assert_eq!(order, vec![Pressure::Hard, Pressure::Soft, Pressure::None]);
    let (early, at, then) = released.await.unwrap();
    assert_eq!(early, Duration::ZERO);
    assert_eq!((at, then), (seen[1].0, Pressure::Soft));
    assert!(seen[1].0 > seen[0].0);

    assert_eq!(pressure.get(&c), Pressure::None);
    assert_eq!(pressure.get(&a), Pressure::None);
    assert_eq!(pressure.get(&table("unknown")), Pressure::None);
    assert_eq!(scheduler.metrics().hard_pressure_raised, 1);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_the_running_action_and_starts_nothing_else() {
    let backend = FakeBackend::new();
    let (a, c) = (table("a"), table("c"));
    backend.add(&a, model_with(3, 40, 10));
    backend.add(&c, crowded_model());
    *lock(&backend.run_time) = Duration::from_secs(5);
    let scheduler = start(&backend, config());
    let pressure = scheduler.pressure();
    tokio::time::sleep(secs(7.0)).await;
    assert_eq!(pressure.get(&c), Pressure::Hard);
    assert_eq!(scheduler.status().running, 1);

    scheduler.shutdown().await;
    assert_eq!(backend.clock.elapsed(), Duration::from_secs(10));
    let ended = backend.events_of(|event| matches!(event, Event::RunEnded(_)));
    assert_eq!(ended.len(), 2);
    assert_eq!(pressure.get(&c), Pressure::None);
    let mut watch = pressure.watch(&c);
    watch.below_hard().await;

    scheduler.notify_commit(&a, 1000, 1000);
    scheduler.request_check(&a);
    tokio::time::sleep(secs(3600.0)).await;
    assert_eq!(backend.runs().len(), 2);
    assert_eq!(scheduler.status().running, 0);
    scheduler.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_an_action_that_outlasts_the_grace() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 40, 10));
    *lock(&backend.run_time) = Duration::from_secs(600);
    let mut config = config();
    config.scheduler.shutdown_grace = Duration::from_secs(30);
    let scheduler = start(&backend, config);
    tokio::time::sleep(secs(1.0)).await;
    assert_eq!(scheduler.status().running, 1);
    scheduler.shutdown().await;
    assert_eq!(backend.clock.elapsed(), Duration::from_secs(31));
    assert!(
        backend
            .events_of(|event| matches!(event, Event::RunEnded(_)))
            .is_empty()
    );
    assert_eq!(backend.with(&a, |model| model.rewrites), Some(0));
    assert_eq!(scheduler.status().running, 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_every_handle_stops_the_scheduler() {
    let backend = FakeBackend::new();
    let a = table("a");
    backend.add(&a, model_with(1, 3, 1));
    let scheduler = start(&backend, config());
    idle(&scheduler).await;
    let pressure = scheduler.pressure();
    let clone = scheduler.clone();
    drop(scheduler);
    tokio::time::sleep(secs(700.0)).await;
    let reads = backend.reads(&a).len();
    assert!(reads >= 2);
    drop(clone);
    tokio::time::sleep(secs(7000.0)).await;
    assert_eq!(backend.reads(&a).len(), reads);
    assert_eq!(pressure.get(&a), Pressure::None);
}

#[tokio::test(start_paused = true)]
async fn invalid_configuration_does_not_start() {
    let backend = FakeBackend::new();
    let mut config = config();
    config.scheduler.max_concurrent_jobs = 0;
    assert!(Scheduler::start(backend.clone(), config, backend.clock.clone()).is_err());
}

/// An ingest loop against the running scheduler: one append a second, held back while the
/// table's pressure is hard, with an action that takes longer than the gap between appends.
#[tokio::test(start_paused = true)]
async fn ingest_and_the_scheduler_keep_a_table_bounded() {
    let backend = FakeBackend::new();
    let a = table("a");
    let policy = Policy::new(PolicyConfig::default()).unwrap();
    let bounds = policy.bounds(&TableProperties::default());
    backend.add(&a, ModelTable::new(bounds));
    *lock(&backend.run_time) = Duration::from_millis(1500);
    let scheduler = start(&backend, config());
    let mut watch = scheduler.pressure().watch(&a);
    let mut random = StdRng::seed_from_u64(21);
    let (mut most_small, mut most_snapshots, mut held) = (0, 0, Duration::ZERO);
    for _ in 0..4000 {
        tokio::time::sleep(secs(1.0)).await;
        let waiting = tokio::time::Instant::now();
        watch.below_hard().await;
        held += waiting.elapsed();
        let files: Vec<_> = (0..random.random_range(1..=3))
            .map(|_| (day(0), random.random_range(MIB..=6 * MIB)))
            .collect();
        let bytes = files.iter().map(|(_, size)| *size).sum();
        let now = backend.clock.now_ms();
        backend.with(&a, |model| {
            model.append(now, &files);
            most_small = most_small.max(model.max_small_files());
            most_snapshots = most_snapshots.max(model.state.snapshots.len());
        });
        scheduler.notify_commit(&a, files.len() as u64, bytes);
    }
    idle(&scheduler).await;

    let status = scheduler.status();
    let table = status.table(&a).unwrap();
    assert_eq!(table.pressure, Pressure::None);
    assert_eq!(
        table.counters.failures + table.counters.stalls + table.counters.conflicts,
        0
    );
    let amplification = table.counters.write_amplification().unwrap();
    assert!((2.8..=3.0).contains(&amplification), "{amplification}");
    assert!(most_small <= 32 + 16 + 8, "{most_small}");
    assert!(most_snapshots <= 1300, "{most_snapshots}");
    assert_eq!(held, Duration::ZERO);
    let (rewritten_full, writes, amplified) = backend
        .with(&a, |model| {
            (
                model.full_rewritten_without_deletes,
                model.max_writes,
                model.write_amplification(),
            )
        })
        .unwrap();
    assert_eq!(rewritten_full, 0);
    assert_eq!(writes, 3);
    assert!((amplified - amplification).abs() < 1e-9);
    let now = backend.clock.now_ms();
    let left = backend
        .with(&a, |model| policy.assess(&model.state, now))
        .unwrap();
    assert!(left.candidates.is_empty(), "{:?}", left.candidates);
    println!(
        "scheduler: write amplification {amplification:.3}, {} actions, {} state reads for 4000 \
         appends; most small files {most_small}, most snapshots {most_snapshots}",
        table.counters.actions, table.counters.state_reads
    );
    scheduler.shutdown().await;
}
