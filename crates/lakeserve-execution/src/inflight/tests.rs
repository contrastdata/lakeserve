#![expect(clippy::unwrap_used, clippy::panic)]

use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::physical_plan::common::collect;
use futures::StreamExt;

use super::*;
use crate::test_source::{Source, batch};

fn directory() -> Arc<Flights> {
    directory_with_mode(InflightMode::Exact)
}

fn directory_with_mode(mode: InflightMode) -> Arc<Flights> {
    Flights::new(InflightConfig {
        mode,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn inactive_and_underfunded_policies_allocate_no_directory() {
    assert!(Flights::new(InflightConfig::default()).is_none());
    for mode in [
        InflightMode::Exact,
        InflightMode::Compatible,
        InflightMode::Observe,
    ] {
        assert!(
            Flights::new(InflightConfig {
                mode,
                max_size: 4095
            })
            .is_none()
        );
    }
}

#[test]
fn separate_coordinators_never_wait_for_each_other() {
    let (one, two, pool) = (directory(), directory(), pool());
    let _first = producer(&one, &pool, &new_source());
    let _other = producer(&two, &pool, &new_source());
    assert_eq!(pool.reserved(), 0);
    let wait = reader(&one, &pool);
    drop(wait);
    assert_eq!(pool.reserved(), 0);
}

fn pool() -> Arc<dyn MemoryPool> {
    Arc::new(GreedyMemoryPool::new(256 << 20))
}

fn new_source() -> Plan {
    Arc::new(Source::new(Some(7), &[&[&[1], &[2]], &[&[3, 4, 5]]]))
}

fn producer(book: &Arc<Flights>, pool: &Arc<dyn MemoryPool>, input: &Plan) -> Plan {
    let Some(Choice::Produce(capture)) = book.start(shape::fixture(1, 2, 4096), pool) else {
        panic!("missing producer")
    };
    operator::install(input, input, Boundary::Capture(capture)).unwrap()
}

fn reader(book: &Arc<Flights>, pool: &Arc<dyn MemoryPool>) -> Waiting {
    let Some(Choice::Wait(wait)) = book.start(shape::fixture(1, 2, 4096), pool) else {
        panic!("missing receiver")
    };
    wait
}

#[tokio::test]
async fn atomic_publication_preserves_partitions_and_notifies_the_skipped_tree_once() {
    let (book, pool, ctx) = (directory(), pool(), Arc::new(TaskContext::default()));
    let plan = producer(&book, &pool, &new_source());
    assert_eq!(pool.reserved(), 0);
    let mut first = reader(&book, &pool);
    let second = reader(&book, &pool);
    assert_eq!(pool.reserved(), 4096);
    let right = collect(plan.execute(1, Arc::clone(&ctx)).unwrap())
        .await
        .unwrap();
    assert_eq!(right, vec![batch(&[3, 4, 5])]);
    assert!(!first.receiver.has_changed().unwrap());
    assert!(lock(&book.directory).open.is_empty());
    // Two generations may be returning rows concurrently.
    let replacement = producer(&book, &pool, &new_source());
    let left = collect(plan.execute(0, Arc::clone(&ctx)).unwrap())
        .await
        .unwrap();
    assert_eq!(left, vec![batch(&[1]), batch(&[2])]);
    drop(plan);
    assert_eq!(lock(&book.directory).open.len(), 1);
    drop(replacement);
    assert!(lock(&book.directory).open.is_empty());
    first.receiver.changed().await.unwrap();
    drop(first);
    let target = new_source();
    let source = target.downcast_ref::<Source>().unwrap();
    let replay = second.read(&target).await.unwrap();
    let plan = operator::install(&target, &target, Boundary::Replay(Arc::new(replay))).unwrap();
    let a = plan.execute(0, Arc::clone(&ctx)).unwrap();
    let b = plan.execute(1, ctx).unwrap();
    drop(plan);
    assert_eq!(source.ran.load(Relaxed), 0);
    assert_eq!(source.told.load(Relaxed), 1);
    assert_eq!(source.reused.load(Relaxed), 5);
    assert!(pool.reserved() > 0 && pool.reserved() < 4096);
    assert_eq!(collect(a).await.unwrap(), left);
    assert!(pool.reserved() > 0);
    assert_eq!(collect(b).await.unwrap(), right);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn missing_partition_never_publishes_and_wait_is_bounded() {
    let (book, pool) = (directory(), pool());
    let plan = producer(&book, &pool, &new_source());
    let waiter = reader(&book, &pool);
    collect(plan.execute(0, Arc::new(TaskContext::default())).unwrap())
        .await
        .unwrap();
    let before = Instant::now();
    assert!(waiter.read(&new_source()).await.is_none());
    assert!(before.elapsed() >= LIFETIME);
    drop(plan);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn drop_unpolled_partial_or_duplicate_partition_wakes_every_reader() {
    for cut in 0..4 {
        let (book, pool) = (directory(), pool());
        let plan = producer(&book, &pool, &new_source());
        let waiters: Vec<_> = (0..MAX_READERS).map(|_| reader(&book, &pool)).collect();
        assert!(book.start(shape::fixture(1, 2, 4096), &pool).is_none());
        let ctx = Arc::new(TaskContext::default());
        if cut == 0 {
            drop(plan);
        } else {
            let mut stream = plan.execute(0, Arc::clone(&ctx)).unwrap();
            if cut > 1 {
                assert!(stream.next().await.unwrap().is_ok());
            }
            if cut == 3 {
                let duplicate = plan.execute(0, ctx).unwrap();
                assert!(waiters[0].receiver.has_changed().is_err());
                drop(duplicate);
            }
            drop(stream);
        }
        for wait in waiters {
            assert!(wait.receiver.has_changed().is_err());
            assert!(wait.read(&new_source()).await.is_none());
        }
        assert!(lock(&book.directory).open.is_empty());
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn readers_may_leave_before_output_and_one_may_return() {
    let (book, pool) = (directory(), pool());
    let plan = producer(&book, &pool, &new_source());
    let a = reader(&book, &pool);
    let b = reader(&book, &pool);
    drop(a);
    assert_eq!(pool.reserved(), 4096);
    drop(b);
    assert_eq!(pool.reserved(), 0);
    let c = reader(&book, &pool);
    assert_eq!(pool.reserved(), 4096);
    drop(plan);
    assert!(c.read(&new_source()).await.is_none());
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn on_overflow_the_producer_finishes_and_the_next_offer_cools_down() {
    let (book, pool) = (directory(), pool());
    let large = vec![4; 4096];
    let source: Plan = Arc::new(Source::new(Some(1), &[&[&large], &[]]));
    let plan = producer(&book, &pool, &source);
    let wait = reader(&book, &pool);
    let got = collect(plan.execute(0, Arc::new(TaskContext::default())).unwrap())
        .await
        .unwrap();
    assert_eq!(got, vec![batch(&large)]);
    assert!(wait.read(&source).await.is_none());
    assert_eq!(pool.reserved(), 0);
    assert!(book.start(shape::fixture(1, 2, 4096), &pool).is_none());
    lock(&book.directory).declined.front_mut().unwrap().1 = Instant::now();
    assert!(matches!(
        book.start(shape::fixture(1, 2, 4096), &pool),
        Some(Choice::Produce(_))
    ));
}

#[test]
fn observation_neither_subscribes_nor_reserves_memory() {
    let book = Flights::new(InflightConfig {
        mode: InflightMode::Observe,
        ..Default::default()
    })
    .unwrap();
    let pool = pool();
    let observed = || {
        let mut shape = shape::fixture(1, 2, 4096);
        shape.observe = true;
        shape
    };
    let Some(Choice::Produce(owner)) = book.start(observed(), &pool) else {
        panic!("expected an observation window")
    };
    let Some(Choice::Observe(reader)) = book.start(observed(), &pool) else {
        panic!("expected independent execution")
    };
    assert_eq!(pool.reserved(), 0);
    assert_eq!(lock(&book.directory).open[0].sender.receiver_count(), 0);
    drop((owner, reader));
    assert!(lock(&book.directory).open.is_empty());
}

#[test]
fn pressure_refuses_a_reader_before_waiting() {
    let book = directory();
    let pool = pool();
    let _plan = producer(&book, &pool, &new_source());
    let other = MemoryConsumer::new("existing work").register(&pool);
    other.try_grow((256 << 20) - 1).unwrap();
    assert!(book.start(shape::fixture(1, 2, 4096), &pool).is_none());
    drop(other);
    assert_eq!(pool.reserved(), 0);
    drop(reader(&book, &pool));
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn retried_lookup_can_join_but_never_opens_an_offer() {
    let (book, pool) = (directory(), pool());
    let owner = producer(&book, &pool, &new_source());
    let retry = |key| {
        book.lookup(
            &mut lock(&book.directory),
            shape::fixture(key, 2, 4096),
            &pool,
            false,
        )
    };
    assert!(retry(2).is_none());
    assert_eq!(lock(&book.directory).open.len(), 1);
    let Some(Choice::Wait(reader)) = retry(1) else {
        panic!("lost a matching reader")
    };
    assert_eq!(pool.reserved(), 4096);
    drop((reader, owner));
    assert_eq!(pool.reserved(), 0);
    assert!(retry(1).is_none());
    assert!(lock(&book.directory).open.is_empty());
}

#[test]
fn bounded_discovery_and_contended_directory_bypass() {
    let (book, pool) = (directory(), pool());
    let plans: Vec<_> = (0..MAX_OPEN)
        .map(|i| book.start(shape::fixture(i as u8, 2, 4096), &pool).unwrap())
        .collect();
    assert!(book.start(shape::fixture(255, 2, 4096), &pool).is_none());
    {
        let _held = lock(&book.directory);
        let before = INFLIGHT.busy.load(Relaxed);
        assert!(book.start(shape::fixture(1, 2, 4096), &pool).is_none());
        assert!(INFLIGHT.busy.load(Relaxed) > before);
    }
    drop(plans);
    assert!(lock(&book.directory).open.is_empty());
}

fn grouped_scan(
    snapshot: i64,
    rows: u64,
    url: &str,
    mode: datafusion::physical_plan::aggregates::AggregateMode,
) -> Plan {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::{AggregateExec, PhysicalGroupBy};
    use lakeserve_common_datafusion::scan::ScanTable;

    use crate::test_source::schema;

    let mut file = PartitionedFile::new("same.parquet", 10000);
    file.extensions.insert(ScanTable {
        table: "same".into(),
        snapshot,
        rows: Some(rows),
    });
    let source = Arc::new(ParquetSource::new(schema()));
    let scan = FileScanConfigBuilder::new(ObjectStoreUrl::parse(url).unwrap(), source)
        .with_file(file)
        .build();
    let by = PhysicalGroupBy::new_single(vec![(col("v", &schema()).unwrap(), "v".into())]);
    let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("v", &schema()).unwrap()])
        .schema(schema())
        .alias("sum_v")
        .build()
        .unwrap();
    Arc::new(
        AggregateExec::try_new(
            mode,
            by,
            vec![Arc::new(sum)],
            vec![None],
            DataSourceExec::from_data_source(scan),
            schema(),
        )
        .unwrap(),
    )
}

#[test]
fn tiny_inputs_skip_fingerprinting() {
    use std::sync::atomic::AtomicUsize;

    use datafusion::physical_plan::aggregates::AggregateMode;
    use datafusion::physical_plan::fingerprint::PlanFingerprints;
    use datafusion::prelude::SessionConfig;

    use crate::options::default_session_options;

    let book = directory_with_mode(InflightMode::Compatible);
    let visits = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&visits);
    let fingerprints = PlanFingerprints::new(Fingerprint::from_bytes([0; 16]), move |_, _| {
        count.fetch_add(1, Relaxed);
        None
    });
    let config =
        SessionConfig::from(default_session_options()).with_extension(Arc::new(fingerprints));
    let check = |rows| {
        let plan = grouped_scan(1, rows, "s3://bucket", AggregateMode::Single);
        Shape::of(&plan, &config, "user", false, MAX_OUTPUT, &book)
    };
    assert!(check(65_535).is_none());
    let small = visits.load(Relaxed);
    let _ = check(65_536);
    let large = visits.load(Relaxed) - small;
    assert_eq!(small, 0);
    assert!(large > 0);
    assert!(lock(&book.salts.0).is_empty());
}

#[test]
fn compatible_identity_does_not_depend_on_the_query_cache() {
    use datafusion::physical_plan::aggregates::AggregateMode;
    use datafusion::prelude::SessionConfig;
    use lakeserve_common_datafusion::fingerprint::query_fingerprints;

    use crate::options::default_session_options;

    let book = directory_with_mode(InflightMode::Compatible);
    let options = default_session_options();
    let plain = SessionConfig::from(options);
    let cached = plain
        .clone()
        .with_extension(Arc::new(query_fingerprints(plain.options())));
    let key = |config: &SessionConfig| {
        let plan = grouped_scan(1, 1_000_000, "s3://bucket", AggregateMode::Single);
        Shape::of(&plan, config, "user", false, MAX_OUTPUT, &book).unwrap()
    };
    let a = key(&plain);
    assert_eq!(a.exact, key(&plain).exact);
    let b = key(&cached);
    assert_eq!(a.exact, b.exact);
    assert!(a.covers(&b).is_some());
    // Force the covering path even though the full plans were identical.
    let mut reader = b;
    reader.exact = Fingerprint::from_bytes([0; 16]);
    assert!(a.covers(&reader).is_some());

    let mut changed = plain;
    changed
        .options_mut()
        .set("datafusion.execution.time_zone", "+08:00")
        .unwrap();
    assert!(a.covers(&key(&changed)).is_none());
}

#[test]
fn identity_includes_the_reader_snapshot_and_execution_scope() {
    use datafusion::physical_plan::aggregates::AggregateMode;
    use datafusion::prelude::SessionConfig;

    use crate::options::default_session_options;

    let book = directory();
    let config = SessionConfig::from(default_session_options());
    let key = |user, snapshot, background, url: &str, mode| {
        let plan = grouped_scan(snapshot, 1_000_000, url, mode);
        Shape::of(&plan, &config, user, background, MAX_OUTPUT, &book)
    };
    let single = AggregateMode::Single;
    let url = "s3://bucket";
    let a = key("a", 1, false, url, single).unwrap();
    assert!(
        a.covers(&key("a", 1, false, url, single).unwrap())
            .is_some()
    );
    for b in [
        key("b", 1, false, url, single),
        key("a", 2, false, url, single),
        key("a", 1, true, url, single),
        key("a", 1, false, "s3://other", single),
    ] {
        assert!(a.covers(&b.unwrap()).is_none());
    }
    assert!(key("a", 1, false, url, AggregateMode::Partial).is_none());
    assert!(key("a", 1, false, "s3+scoped-0000000000000001://bucket", single).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_finish_and_cancellation_do_not_mix_runs() {
    let pool = pool();
    let book = directory();
    for n in 0..256 {
        let source: Plan = Arc::new(Source::new(Some(1), &[&[&[n]], &[&[n + 1]]]));
        let plan = producer(&book, &pool, &source);
        let survivor = reader(&book, &pool);
        let other = reader(&book, &pool);
        let ctx = Arc::new(TaskContext::default());
        let left = plan.execute(0, Arc::clone(&ctx)).unwrap();
        let right = plan.execute(1, ctx).unwrap();
        let a = tokio::spawn(collect(left));
        let b = tokio::spawn(async move {
            if n % 3 == 0 {
                drop(right);
            } else {
                collect(right).await.unwrap();
            }
        });
        drop(plan);
        drop(other);
        let replay = survivor.read(&source).await;
        a.await.unwrap().unwrap();
        b.await.unwrap();
        if n % 3 == 0 {
            assert!(replay.is_none());
        } else {
            let node = operator::install(
                &source,
                &source,
                Boundary::Replay(Arc::new(replay.unwrap())),
            )
            .unwrap();
            for part in 0..2 {
                let rows = collect(
                    node.execute(part, Arc::new(TaskContext::default()))
                        .unwrap(),
                )
                .await
                .unwrap();
                assert_eq!(rows, vec![batch(&[n + part as i64])]);
            }
        }
        assert_eq!(pool.reserved(), 0);
        assert!(lock(&book.directory).open.is_empty());
    }
}

#[test]
fn remembered_options_are_weak_and_mutation_invalidates_them() {
    use datafusion::prelude::SessionConfig;

    use crate::options::default_session_options;

    let salts = Salts::default();
    let mut config = SessionConfig::from(default_session_options());
    let before = Arc::downgrade(config.options());
    let _ = salts.for_query(config.options());
    let _ = salts.for_query(config.clone().options());
    assert_eq!(lock(&salts.0).len(), 1);
    config
        .options_mut()
        .set("datafusion.execution.time_zone", "+08:00")
        .unwrap();
    assert!(before.upgrade().is_none());
    let _ = salts.for_query(config.options());
    let entries = lock(&salts.0);
    assert_eq!(entries.len(), 1);
    assert!(std::ptr::eq(
        entries[0].0.as_ptr(),
        Arc::as_ptr(config.options())
    ));
    let after = Arc::downgrade(config.options());
    drop(config);
    assert!(after.upgrade().is_none());
}

#[test]
fn foreign_options_and_contended_salt_lookups_bypass_the_memo() {
    use datafusion::common::extensions_options;
    use datafusion::config::ConfigExtension;
    use datafusion::physical_plan::aggregates::AggregateMode;

    use crate::options::default_session_options;
    extensions_options! {
        struct Extra {
            flag: bool, default = false
        }
    }
    impl ConfigExtension for Extra {
        const PREFIX: &'static str = "extra";
    }

    let salts = Salts::default();
    let plan = grouped_scan(1, 1_000_000, "s3://bucket", AggregateMode::Single);
    let mut options = Arc::new(default_session_options());
    let check = |options: &Arc<ConfigOptions>| {
        let direct = query_fingerprints(options).of(&plan).fingerprint.unwrap();
        assert_eq!(
            salts.for_query(options).of(&plan).fingerprint.unwrap(),
            direct
        );
    };
    {
        let held = lock(&salts.0);
        check(&options);
        assert!(held.is_empty());
    }
    Arc::make_mut(&mut options)
        .extensions
        .insert(Extra::default());
    check(&options);
    assert!(lock(&salts.0).is_empty());
}

#[test]
fn remembered_options_are_bounded_and_local_to_a_coordinator() {
    use crate::options::default_session_options;

    let (one, two) = (directory(), directory());
    let configs = (0..=MAX_OPEN)
        .map(|_| Arc::new(default_session_options()))
        .collect::<Vec<_>>();
    for options in &configs {
        let _ = one.salts.for_query(options);
    }
    assert!(lock(&two.salts.0).is_empty());
    let entries = lock(&one.salts.0);
    assert_eq!(entries.len(), MAX_OPEN);
    assert!(
        !entries
            .iter()
            .any(|(k, _)| std::ptr::eq(k.as_ptr(), Arc::as_ptr(&configs[0])))
    );
}
