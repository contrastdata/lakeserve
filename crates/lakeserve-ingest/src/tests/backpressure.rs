use std::sync::Arc;
use std::time::Duration;

use super::{Env, status_of, test_config};
use crate::testing::{FakeSink, GatedFs, World, payloads_match, rows, table_id, test_schema};
use crate::{BusyReason, Ingest, IngestError, IngestSink, OpenGate, Pressure};

#[tokio::test(start_paused = true)]
async fn stop_pressure_pauses_publication_until_the_journal_is_full() {
    let mut env = Env::new(51);
    env.config.max_append_bytes = 4 << 10;
    env.config.max_journal_bytes = 8 << 10;
    let table = env.table("t");
    env.gate.set(&table, Pressure::Stop);
    let ingest = env.start().await;

    let mut accepted = 0;
    let error = loop {
        match ingest
            .append(&table, vec![rows(accepted..accepted + 1, 1000)])
            .await
        {
            Ok(receipt) => {
                accepted += 1;
                assert_eq!(receipt.sequence, accepted as u64);
            }
            Err(error) => break error,
        }
    };
    // The journal took the appends that fit its limit, and not one more.
    let frame = status_of(&ingest, &table).journal_bytes / accepted as u64;
    assert!(frame > 1000);
    assert_eq!(accepted as u64, (8 << 10) / frame);
    assert!(error.is_retryable());
    assert_eq!(error.retry_after(), Some(Duration::from_secs(5)));
    assert!(
        matches!(
            &error,
            IngestError::Busy {
                reason: BusyReason::JournalFull,
                ..
            }
        ),
        "{error}"
    );
    assert!(error.to_string().contains("retry in 5000 ms"), "{error}");

    tokio::time::sleep(Duration::from_secs(30)).await;
    let status = status_of(&ingest, &table);
    assert!(status.paused);
    assert_eq!(
        (status.accepted_sequence, status.published_sequence),
        (accepted as u64, 0)
    );
    assert_eq!(status.buffered_rows, accepted as u64);
    assert!(status.journal_bytes <= 8 << 10);
    assert_eq!(env.sink.appends(), 0);
    let metrics = ingest.metrics();
    assert_eq!((metrics.appends_busy, metrics.publish_pauses), (1, 1));

    env.gate.set(&table, Pressure::Soft);
    ingest
        .wait_published(&table, accepted as u64)
        .await
        .unwrap();
    assert!(!status_of(&ingest, &table).paused);
    assert_eq!(env.sink.ids(&table), (0..accepted).collect::<Vec<_>>());
    let receipt = ingest
        .append(&table, vec![rows(accepted..accepted + 1, 1000)])
        .await
        .unwrap();
    assert_eq!(receipt.sequence, accepted as u64 + 1);
}

#[tokio::test(start_paused = true)]
async fn a_full_journal_behind_a_failing_engine_suggests_the_publishers_delay() {
    let mut env = Env::new(52);
    env.config.max_append_bytes = 4 << 10;
    env.config.max_journal_bytes = 8 << 10;
    let table = env.table("t");
    let ingest = env.start().await;
    env.sink.fail_appends(1000, 0);
    let mut accepted = 0;
    let mut delays = Vec::new();
    for _ in 0..40 {
        match ingest
            .append(&table, vec![rows(accepted..accepted + 1, 1000)])
            .await
        {
            Ok(_) => accepted += 1,
            Err(error) => {
                assert!(
                    matches!(
                        &error,
                        IngestError::Busy {
                            reason: BusyReason::JournalFull,
                            ..
                        }
                    ),
                    "{error}"
                );
                delays.push(error.retry_after().unwrap());
            }
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    let status = status_of(&ingest, &table);
    assert_eq!(
        accepted as u64,
        (8 << 10) / (status.journal_bytes / accepted as u64)
    );
    // The suggested delay is the publisher's wait before its next attempt, which grows.
    assert!(
        delays.first().unwrap() < &Duration::from_secs(1),
        "{delays:?}"
    );
    assert!(
        delays.windows(2).all(|pair| pair[0] <= pair[1]),
        "{delays:?}"
    );
    assert!(
        delays.last().unwrap() >= &Duration::from_secs(3),
        "{delays:?}"
    );
    assert!(delays.iter().all(|delay| delay <= &Duration::from_secs(30)));
    assert_eq!(status.accepted_sequence, accepted as u64);

    env.sink.fail_appends(0, 0);
    ingest
        .wait_published(&table, accepted as u64)
        .await
        .unwrap();
    assert_eq!(env.sink.ids(&table), (0..accepted).collect::<Vec<_>>());
    ingest
        .append(&table, vec![rows(accepted..accepted + 1, 1000)])
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn appends_are_refused_once_the_oldest_waited_the_longest_publication_lag() {
    // A table that publishes, but slower than appends come.
    let env = Env::new(53);
    let table = env.table("t");
    let stopped = env.table("s");
    env.gate.set(&stopped, Pressure::Stop);
    let lag = env.config.max_publish_lag;
    let ingest = env.start().await;
    env.sink.set_delay(Duration::from_secs(10));
    let mut accepted = 0;
    let refused = loop {
        match ingest
            .append(&table, vec![rows(accepted..accepted + 1, 100)])
            .await
        {
            Ok(_) => accepted += 1,
            Err(error) => break error,
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    assert!(
        matches!(
            &refused,
            IngestError::Busy {
                reason: BusyReason::Behind,
                ..
            }
        ),
        "{refused}"
    );
    assert_eq!(refused.retry_after(), Some(Duration::from_secs(1)));
    // The first append waited a little longer than the bound when one more was refused.
    let waited = Duration::from_millis(500) * u32::try_from(accepted).unwrap();
    assert!(
        waited > lag && waited <= lag + Duration::from_millis(500),
        "{waited:?}"
    );
    assert_eq!(
        status_of(&ingest, &table).accepted_sequence,
        accepted as u64
    );

    // A table whose publication stop pressure pauses takes appends as long as its journal can.
    for id in 0..(2 * accepted) {
        ingest
            .append(&stopped, vec![rows(id..id + 1, 100)])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    env.sink.set_delay(Duration::ZERO);
    ingest
        .wait_published(&table, accepted as u64)
        .await
        .unwrap();
    ingest
        .append(&table, vec![rows(accepted..accepted + 1, 100)])
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn frames_past_the_memory_limit_are_read_back_from_the_journal() {
    let mut env = Env::new(53);
    env.config.max_append_bytes = 4 << 10;
    env.config.max_buffered_bytes = 8 << 10;
    env.config.max_publish_bytes = 16 << 10;
    env.config.publish_bytes = 16 << 10;
    let table = env.table("t");
    env.gate.set(&table, Pressure::Stop);
    let ingest = env.start().await;
    for i in 0..40 {
        ingest
            .append(&table, vec![rows(i..i + 1, 1000)])
            .await
            .unwrap();
        let status = status_of(&ingest, &table);
        assert!(status.memory_bytes <= 4 << 10, "{}", status.memory_bytes);
    }
    let status = status_of(&ingest, &table);
    assert_eq!(status.buffered_rows, 40);
    assert!(status.buffered_bytes > 40 << 10);
    assert!(status.memory_bytes > 0);
    let kept = (4 << 10) / (status.buffered_bytes / 40);

    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 40).await.unwrap();
    assert_eq!(env.sink.ids(&table), (0..40).collect::<Vec<_>>());
    let commits = env.sink.commits(&table);
    assert!(commits.len() >= 4, "{}", commits.len());
    assert!(
        commits
            .iter()
            .all(|c| c.batches.iter().all(|b| payloads_match(b, 1000)))
    );
    // Only the frames that fit half of the limit were kept in memory.
    assert!((1..=3).contains(&kept), "{kept}");
    assert_eq!(ingest.metrics().frames_read_back, 40 - kept);
    assert_eq!(status_of(&ingest, &table).memory_bytes, 0);
}

/// Appends one row every 100 ms for `seconds` and returns the published sequence after each
/// second.
async fn trickle(ingest: &Ingest, table: &crate::TableId, from: i64, seconds: i64) -> Vec<u64> {
    let mut published = vec![];
    for second in 0..seconds {
        for tenth in 0..10 {
            let id = from + second * 10 + tenth;
            ingest
                .append(table, vec![rows(id..id + 1, 100)])
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        published.push(status_of(ingest, table).published_sequence);
    }
    published
}

#[tokio::test(start_paused = true)]
async fn hard_pressure_publishes_less_often_in_larger_commits() {
    let env = Env::new(54);
    let table = env.table("t");
    let ingest = env.start().await;
    let (age, throttled) = (env.config.publish_age, env.config.throttled_publish_age);
    assert_eq!(
        (age, throttled),
        (Duration::from_secs(1), Duration::from_secs(4))
    );

    trickle(&ingest, &table, 0, 20).await;
    let free = env.sink.commits(&table).len();
    assert!(
        (18..=21).contains(&free),
        "{free} commits in 20 s without pressure"
    );

    env.gate.set(&table, Pressure::Hard);
    let published = trickle(&ingest, &table, 200, 40).await;
    let status = status_of(&ingest, &table);
    assert!(status.throttled && !status.paused);
    let throttled_commits = env.sink.commits(&table).len() - free;
    assert!(
        (9..=11).contains(&throttled_commits),
        "{throttled_commits} commits in 40 s under hard pressure"
    );
    // Every row is still published, at most the throttled age and a commit after it came.
    let lag = published
        .iter()
        .enumerate()
        .map(|(second, &sequence)| 200 + (second as u64 + 1) * 10 - sequence)
        .max()
        .unwrap();
    assert!(lag <= 50, "{lag} appends waited");
    let commits = env.sink.commits(&table);
    let rows_per_commit = |commits: &[crate::testing::Commit]| {
        commits
            .iter()
            .map(|c| c.batches.iter().map(|b| b.num_rows()).sum::<usize>())
            .sum::<usize>()
            / commits.len()
    };
    assert!(rows_per_commit(&commits[free + 1..]) >= 4 * rows_per_commit(&commits[1..free]));
    assert!(ingest.metrics().publications_throttled >= 9);
    assert_eq!(ingest.metrics().publish_pauses, 0);

    // A throttled table that buffers `max_publish_bytes` publishes at once.
    let before = env.sink.commits(&table).len();
    for i in 0..20 {
        ingest
            .append(&table, vec![rows(1000 + i * 10..1000 + i * 10 + 10, 1000)])
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(env.sink.commits(&table).len() > before);

    env.gate.set(&table, Pressure::None);
    ingest
        .wait_published(&table, status_of(&ingest, &table).accepted_sequence)
        .await
        .unwrap();
    assert!(!status_of(&ingest, &table).throttled);
    assert_eq!(
        env.sink.ids(&table).len(),
        200 + 400 + 200,
        "every row once"
    );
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
async fn appends_that_wait_for_a_slow_disk_are_bounded_in_memory() {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config(root.path().join("ingest"));
    config.segment_bytes = 1 << 20;
    config.max_append_bytes = 4 << 10;
    config.max_buffered_bytes = 16 << 10;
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
        tokio::spawn(async move { ingest.append(&table, vec![rows(i..i + 1, 1000)]).await })
    };

    fs.hold();
    let first = append(0);
    until("the first sync", || fs.waiting() == 1).await;
    let one = status_of(&ingest, &table).memory_bytes;
    // Half of the limit is for appends that wait for the disk.
    let fit = (8 << 10) / one;
    assert!((3..=6).contains(&fit), "{fit}");
    let rest: Vec<_> = (1..12).map(append).collect();
    until("the appends to queue or be refused", || {
        ingest.metrics().appends_busy == 12 - fit
    })
    .await;
    assert_eq!(status_of(&ingest, &table).memory_bytes, fit * one);

    fs.release();
    assert!(first.await.unwrap().is_ok());
    let mut acknowledged = 1;
    for task in rest {
        match task.await.unwrap() {
            Ok(_) => acknowledged += 1,
            Err(error) => {
                assert!(
                    matches!(
                        &error,
                        IngestError::Busy {
                            reason: BusyReason::MemoryFull,
                            ..
                        }
                    ),
                    "{error}"
                );
                assert_eq!(error.retry_after(), Some(Duration::from_millis(100)));
            }
        }
    }
    assert_eq!(acknowledged, fit);
    assert!(append(100).await.unwrap().is_ok());
    ingest.shutdown().await;
    assert_eq!(sink.ids(&table).len() as u64, fit + 1);
}
