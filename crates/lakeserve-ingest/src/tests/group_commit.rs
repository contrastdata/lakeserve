use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{Env, status_of, test_config};
use crate::testing::{FakeSink, GatedFs, Op, World, rows, table_id, test_schema};
use crate::{Ingest, IngestError, IngestSink, OpenGate, SyncMode};

#[tokio::test(start_paused = true)]
async fn appends_that_wait_together_share_one_write_and_one_sync() {
    let mut env = Env::new(31);
    env.config.segment_bytes = 1 << 20;
    let table = env.table("t");
    let ingest = Arc::new(env.start().await);
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    let (writes, syncs) = (env.fs.count(Op::Write), env.fs.count(Op::Sync));

    let tasks: Vec<_> = (1..=50)
        .map(|i| {
            let (ingest, table) = (Arc::clone(&ingest), table.clone());
            tokio::spawn(async move { ingest.append(&table, vec![rows(i..i + 1, 8)]).await })
        })
        .collect();
    let mut sequences = Vec::new();
    for task in tasks {
        sequences.push(task.await.unwrap().unwrap().sequence);
    }
    assert_eq!(sequences, (2..=51).collect::<Vec<u64>>());
    assert_eq!(env.fs.count(Op::Write) - writes, 1);
    assert_eq!(env.fs.count(Op::Sync) - syncs, 1);
    let metrics = ingest.metrics();
    assert_eq!(
        (
            metrics.commit_groups,
            metrics.journal_syncs,
            metrics.appends
        ),
        (2, 2, 51)
    );
    let status = status_of(&ingest, &table);
    assert_eq!(
        (status.accepted_sequence, status.durable_sequence),
        (51, 51)
    );
    ingest.wait_published(&table, 51).await.unwrap();
    assert_eq!(env.sink.ids(&table), (0..51).collect::<Vec<_>>());
}

async fn until(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !condition() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_that_arrive_during_a_sync_form_the_next_group() {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config(root.path().join("ingest"));
    config.segment_bytes = 1 << 20;
    config.publish_age = Duration::from_secs(3600);
    let fs = GatedFs::default();
    let sink = FakeSink::new(World::new());
    let table = table_id("t");
    sink.create_table(&table, test_schema());
    let ingest = Arc::new(
        Ingest::start_on(
            config,
            Arc::clone(&sink) as Arc<dyn IngestSink>,
            Arc::new(OpenGate),
            Arc::new(fs.clone()),
        )
        .await
        .unwrap(),
    );
    let append = |i: i64| {
        let (ingest, table) = (Arc::clone(&ingest), table.clone());
        tokio::spawn(async move { ingest.append(&table, vec![rows(i..i + 1, 8)]).await })
    };

    fs.hold();
    let first = append(0);
    until("the first sync", || fs.waiting() == 1).await;
    let one = status_of(&ingest, &table).memory_bytes;
    assert!(one > 0);
    let rest: Vec<_> = (1..=20).map(append).collect();
    until("the appends to queue", || {
        status_of(&ingest, &table).memory_bytes == 21 * one
    })
    .await;
    // Nothing is acknowledged before its sync.
    assert!(!first.is_finished() && rest.iter().all(|task| !task.is_finished()));
    assert_eq!(status_of(&ingest, &table).accepted_sequence, 0);
    assert_eq!(fs.syncs(), 0);

    fs.release();
    assert_eq!(first.await.unwrap().unwrap().sequence, 1);
    let mut sequences = Vec::new();
    for task in rest {
        sequences.push(task.await.unwrap().unwrap().sequence);
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (2..=21).collect::<Vec<u64>>());
    assert_eq!(fs.syncs(), 2);
    let metrics = ingest.metrics();
    assert_eq!((metrics.commit_groups, metrics.journal_syncs), (2, 2));
    ingest.shutdown().await;
    assert_eq!(sink.ids(&table).len(), 21);
}

#[tokio::test(start_paused = true)]
async fn a_group_stops_at_its_byte_limit() {
    let mut env = Env::new(32);
    env.config.segment_bytes = 1 << 20;
    env.config.max_group_bytes = 1000;
    let table = env.table("t");
    let ingest = Arc::new(env.start().await);
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    let tasks: Vec<_> = (1..=12)
        .map(|i| {
            let (ingest, table) = (Arc::clone(&ingest), table.clone());
            tokio::spawn(async move { ingest.append(&table, vec![rows(i..i + 1, 8)]).await })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    // A group takes appends until it holds the limit.
    let metrics = ingest.metrics();
    let per_group = 1000u64.div_ceil(metrics.bytes_appended / metrics.appends);
    assert!((2..=6).contains(&per_group), "{per_group}");
    assert_eq!(metrics.commit_groups, 1 + 12u64.div_ceil(per_group));
    assert_eq!(metrics.journal_syncs, metrics.commit_groups);
}

#[tokio::test(start_paused = true)]
async fn a_group_whose_sync_fails_acknowledges_none_of_its_appends() {
    let env = Env::new(33);
    let table = env.table("t");
    let ingest = Arc::new(env.start().await);
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    env.fs.fail_next(Op::Sync, 1);
    let tasks: Vec<_> = (1..=5)
        .map(|i| {
            let (ingest, table) = (Arc::clone(&ingest), table.clone());
            tokio::spawn(async move { ingest.append(&table, vec![rows(i..i + 1, 8)]).await })
        })
        .collect();
    for task in tasks {
        let error = task.await.unwrap().unwrap_err();
        assert!(matches!(error, IngestError::Unavailable { .. }), "{error}");
        assert!(
            error.to_string().contains("injected Sync failure"),
            "{error}"
        );
        assert!(error.is_retryable());
    }
    let status = status_of(&ingest, &table);
    assert_eq!((status.accepted_sequence, status.buffered_rows), (1, 1));
    assert!(status.last_error.unwrap().contains("injected Sync failure"));
    assert_eq!(ingest.metrics().appends_failed, 5);

    // The next group finds the journal cut back, and takes the sequence the failed one had.
    let receipt = ingest
        .append(&table, vec![rows(100..101, 8)])
        .await
        .unwrap();
    assert_eq!(receipt.sequence, 2);
    assert_eq!(status_of(&ingest, &table).last_error, None);
    ingest.wait_published(&table, 2).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 100]);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_is_not_seen_by_a_restart_after_the_repair() {
    let env = Env::new(34);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    env.fs.fail_next(Op::Write, 1);
    assert!(ingest.append(&table, vec![rows(1..2, 8)]).await.is_err());
    env.fs.fail_next(Op::Truncate, 1);
    let error = ingest
        .append(&table, vec![rows(2..3, 8)])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("injected Truncate failure"),
        "{error}"
    );
    ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
    let ingest = env.crash_and_restart(ingest, true).await;
    let receipt = ingest.append(&table, vec![rows(4..5, 8)]).await.unwrap();
    assert_eq!(receipt.sequence, 3);
    ingest.wait_published(&table, 3).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 3, 4]);
}

#[tokio::test(start_paused = true)]
async fn with_an_interval_appends_are_acknowledged_before_the_sync() {
    let mut env = Env::new(35);
    env.config.sync = SyncMode::Interval(Duration::from_millis(200));
    env.config.segment_bytes = 1 << 20;
    env.config.publish_age = Duration::from_secs(10);
    let table = env.table("t");
    let ingest = env.start().await;
    let started = Instant::now();
    for i in 0..3 {
        ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(started.elapsed() < Duration::from_millis(100));
    let status = status_of(&ingest, &table);
    assert_eq!((status.accepted_sequence, status.durable_sequence), (3, 0));
    assert_eq!(env.fs.count(Op::Sync), 0);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let status = status_of(&ingest, &table);
    assert_eq!((status.accepted_sequence, status.durable_sequence), (3, 3));
    assert_eq!(env.fs.count(Op::Sync), 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(env.fs.count(Op::Sync), 1);

    ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(env.fs.count(Op::Sync), 2);
    assert_eq!(status_of(&ingest, &table).durable_sequence, 4);
}

#[tokio::test(start_paused = true)]
async fn a_failed_interval_sync_is_tried_again() {
    let mut env = Env::new(36);
    env.config.sync = SyncMode::Interval(Duration::from_millis(200));
    env.config.publish_age = Duration::from_secs(60);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    env.fs.fail_next(Op::Sync, 1);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let status = status_of(&ingest, &table);
    assert_eq!(status.durable_sequence, 0);
    assert!(status.last_error.unwrap().contains("injected Sync failure"));
    tokio::time::sleep(Duration::from_millis(250)).await;
    let status = status_of(&ingest, &table);
    assert_eq!((status.durable_sequence, status.last_error), (1, None));
    // The acknowledged frame survived the repair.
    let ingest = env.crash_and_restart(ingest, true).await;
    ingest.wait_published(&table, 1).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0]);
}

#[tokio::test(start_paused = true)]
async fn without_syncs_the_journal_is_synced_at_shutdown() {
    let mut env = Env::new(37);
    env.config.sync = SyncMode::Off;
    env.config.segment_bytes = 1 << 20;
    let table = env.table("t");
    let ingest = env.start().await;
    for i in 0..5 {
        ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
    }
    ingest.wait_published(&table, 5).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(env.fs.count(Op::Sync), 0);
    assert_eq!(status_of(&ingest, &table).durable_sequence, 0);
    let status = ingest.shutdown().await;
    assert_eq!(env.fs.count(Op::Sync), 1);
    assert_eq!(
        (status[0].durable_sequence, status[0].published_sequence),
        (5, 5)
    );
}
