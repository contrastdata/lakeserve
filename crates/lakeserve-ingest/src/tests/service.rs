use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{Env, settle, status_of, test_config};
use crate::testing::{FakeSink, World, payloads_match, rows, table_id, test_schema};
use crate::{Ingest, IngestError, IngestSink, OpenGate, Pressure, Receipt, SyncMode, TableState};

#[tokio::test(start_paused = true)]
async fn an_append_is_acknowledged_when_durable_and_published_later() {
    let env = Env::new(1);
    let table = env.table("t");
    let ingest = env.start().await;
    assert!(ingest.status().is_empty());

    let receipt = ingest.append(&table, vec![rows(0..3, 8)]).await.unwrap();
    assert_eq!(
        receipt,
        Receipt {
            sequence: 1,
            rows: 3
        }
    );
    let status = status_of(&ingest, &table);
    assert_eq!(status.state, TableState::Active);
    assert_eq!(
        (
            status.accepted_sequence,
            status.durable_sequence,
            status.published_sequence
        ),
        (1, 1, 0)
    );
    assert_eq!(status.buffered_rows, 3);
    assert!(status.buffered_bytes > 0 && status.memory_bytes == status.buffered_bytes);
    assert!(status.journal_bytes > status.buffered_bytes);
    assert_eq!(
        (status.journal_segments, status.last_error, status.paused),
        (1, None, false)
    );
    assert!(env.sink.ids(&table).is_empty());

    let started = Instant::now();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(990),
        "{:?}",
        started.elapsed()
    );
    assert!(
        started.elapsed() <= Duration::from_millis(1100),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(env.sink.ids(&table), [0, 1, 2]);
    assert_eq!(env.sink.committed(&table), Some(1));
    let status = status_of(&ingest, &table);
    assert_eq!((status.published_sequence, status.buffered_rows), (1, 0));
    assert_eq!((status.buffered_bytes, status.memory_bytes), (0, 0));

    let metrics = ingest.metrics();
    assert_eq!((metrics.appends, metrics.rows_appended), (1, 3));
    assert_eq!((metrics.commit_groups, metrics.journal_syncs), (1, 1));
    assert_eq!((metrics.publications, metrics.rows_published), (1, 3));
    assert_eq!(metrics.bytes_appended, metrics.bytes_published);
    assert!(metrics.counters().contains(&("rows_published", 3)));
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_publication_holds_the_appends_since_the_last_in_order() {
    let env = Env::new(2);
    let table = env.table("t");
    let ingest = env.start().await;
    let mut last = 0;
    for i in 0..5 {
        last = ingest
            .append(&table, vec![rows(i * 2..i * 2 + 2, 8)])
            .await
            .unwrap()
            .sequence;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    ingest.wait_published(&table, last).await.unwrap();
    let commits = env.sink.commits(&table);
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].through, 5);
    // The appends of one publication reach the engine joined into one batch.
    assert_eq!(commits[0].batches.len(), 1);
    assert_eq!(env.sink.ids(&table), (0..10).collect::<Vec<_>>());
    assert!(payloads_match(&commits[0].batches[0], 8));
}

#[tokio::test(start_paused = true)]
async fn rows_or_bytes_publish_before_the_age() {
    let mut env = Env::new(3);
    env.config.publish_rows = 10;
    env.config.publish_bytes = 4000;
    env.config.publish_age = Duration::from_secs(60);
    let table = env.table("t");
    let ingest = env.start().await;

    let started = Instant::now();
    ingest.append(&table, vec![rows(0..9, 8)]).await.unwrap();
    settle().await;
    assert!(env.sink.ids(&table).is_empty());
    let receipt = ingest.append(&table, vec![rows(9..10, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(env.sink.commits(&table).len(), 1);

    let receipt = ingest
        .append(&table, vec![rows(10..12, 2500)])
        .await
        .unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));

    let receipt = ingest.append(&table, vec![rows(12..13, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_secs(60));
    assert_eq!(env.sink.ids(&table), (0..13).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_publication_takes_whole_appends_up_to_its_byte_limit() {
    let mut env = Env::new(4);
    // A row of 1500 payload bytes encodes to about 2100: two fit a publication.
    env.config.max_publish_bytes = 4500;
    env.config.publish_bytes = 4500;
    let table = env.table("t");
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    for i in 0..6 {
        ingest
            .append(&table, vec![rows(i..i + 1, 1500)])
            .await
            .unwrap();
    }
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 6).await.unwrap();
    let commits = env.sink.commits(&table);
    assert_eq!(
        commits
            .iter()
            .map(|commit| commit.through)
            .collect::<Vec<_>>(),
        [2, 4, 6]
    );
    assert_eq!(env.sink.ids(&table), (0..6).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn commits_to_a_table_start_no_closer_than_the_interval() {
    let mut env = Env::new(5);
    env.config.publish_rows = 1;
    env.config.min_commit_interval = Duration::from_millis(400);
    let table = env.table("t");
    let ingest = env.start().await;
    let started = Instant::now();
    for i in 0..4 {
        let receipt = ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
        ingest
            .wait_published(&table, receipt.sequence)
            .await
            .unwrap();
    }
    assert_eq!(env.sink.commits(&table).len(), 4);
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(1200), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(1300), "{elapsed:?}");
}

#[tokio::test(start_paused = true)]
async fn the_commit_budget_is_shared_by_all_tables() {
    let mut env = Env::new(6);
    env.config.publish_rows = 1;
    env.config.max_commits_per_second = 2;
    let tables: Vec<_> = (0..4).map(|i| env.table(&format!("t{i}"))).collect();
    let ingest = env.start().await;
    let started = Instant::now();
    for table in &tables {
        ingest.append(table, vec![rows(0..1, 8)]).await.unwrap();
    }
    for table in &tables {
        ingest.wait_published(table, 1).await.unwrap();
    }
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(1500), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(1600), "{elapsed:?}");
    assert_eq!(ingest.status().len(), 4);
}

#[tokio::test(start_paused = true)]
async fn a_failed_publication_is_retried_with_a_growing_delay() {
    let env = Env::new(7);
    let table = env.table("t");
    let ingest = env.start().await;
    env.sink.fail_appends(3, 0);
    let started = Instant::now();
    let receipt = ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1050)).await;
    let status = status_of(&ingest, &table);
    assert_eq!(
        status.last_error.as_deref(),
        Some("injected append failure")
    );
    assert!(!status.stalled);
    assert_eq!(status.buffered_rows, 2);

    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    // The age, then waits of 100, 200 and 400 ms.
    let elapsed = started.elapsed();
    assert!(elapsed >= Duration::from_millis(1700), "{elapsed:?}");
    assert!(elapsed < Duration::from_millis(1800), "{elapsed:?}");
    assert_eq!(env.sink.appends(), 4);
    assert_eq!(env.sink.ids(&table), [0, 1]);
    assert_eq!(status_of(&ingest, &table).last_error, None);
    assert_eq!(ingest.metrics().publish_failures, 3);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_reported_a_failure_is_not_made_again() {
    let env = Env::new(8);
    let table = env.table("t");
    let ingest = env.start().await;
    env.sink.fail_appends(0, 1);
    let receipt = ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert_eq!(env.sink.appends(), 1);
    assert_eq!(env.sink.ids(&table), [0, 1]);
    assert_eq!(ingest.metrics().publish_recovered, 1);

    let receipt = ingest.append(&table, vec![rows(2..3, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2]);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn nothing_is_appended_again_until_the_committed_sequence_is_read() {
    let env = Env::new(9);
    let table = env.table("t");
    let ingest = env.start().await;
    env.sink.fail_appends(0, 1);
    let receipt = ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1050)).await;
    // The commit happened, the publisher was told it failed, and now it cannot ask.
    env.sink.fail_reads(5);
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert_eq!(env.sink.appends(), 1);
    assert_eq!(env.sink.ids(&table), [0, 1]);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_commit_by_another_writer_stops_publication() {
    let env = Env::new(10);
    let table = env.table("t");
    let ingest = env.start().await;
    env.sink.fail_appends(1, 0);
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1050)).await;
    env.sink.set_committed(&table, Some(7));
    tokio::time::sleep(Duration::from_secs(10)).await;
    let status = status_of(&ingest, &table);
    assert!(status.stalled);
    assert!(
        status
            .last_error
            .as_deref()
            .unwrap()
            .contains("another ingest writer"),
        "{:?}",
        status.last_error
    );
    assert_eq!(env.sink.appends(), 1);
    assert_eq!(status.buffered_rows, 2);
}

#[tokio::test(start_paused = true)]
async fn an_append_names_the_committed_sequence_it_follows() {
    let env = Env::new(25);
    let table = env.table("t");
    let ingest = env.start().await;
    for i in 0..3 {
        let receipt = ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
        ingest
            .wait_published(&table, receipt.sequence)
            .await
            .unwrap();
    }
    // The fake commits only onto the sequence an append expects: none, then 1, then 2.
    assert_eq!(env.sink.commits(&table).len(), 3);
    assert_eq!(env.sink.conflicts(), 0);
    // A restart takes the table's committed sequence as the one to follow.
    ingest.shutdown().await;
    let ingest = env.start().await;
    let receipt = ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2, 3]);
    assert_eq!(env.sink.conflicts(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_engine_refuses_an_append_onto_a_table_that_another_writer_moved() {
    let env = Env::new(26);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    ingest.wait_published(&table, 1).await.unwrap();
    // Another writer commits. The publisher has not failed, so it has no reason to ask.
    env.sink.set_committed(&table, Some(9));
    ingest.append(&table, vec![rows(2..4, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1050)).await;
    assert_eq!(env.sink.conflicts(), 1);
    let status = status_of(&ingest, &table);
    assert_eq!(
        status.last_error.as_deref(),
        Some("the committed sequence of main.db.t is Some(9), and the append expects Some(1)")
    );

    tokio::time::sleep(Duration::from_secs(20)).await;
    let status = status_of(&ingest, &table);
    assert!(status.stalled);
    assert!(
        status
            .last_error
            .as_deref()
            .unwrap()
            .contains("another ingest writer"),
        "{:?}",
        status.last_error
    );
    // Once refused, the publisher reads the table and does not try again.
    assert_eq!((env.sink.conflicts(), env.sink.appends()), (1, 2));
    assert_eq!(env.sink.ids(&table), [0, 1]);
    assert_eq!((status.published_sequence, status.buffered_rows), (1, 2));
    assert!(env.sink.violations().is_empty());

    let conflict = IngestError::SequenceConflict {
        table: table.clone(),
        expected: Some(1),
        committed: Some(9),
    };
    assert!(!conflict.is_retryable());
    assert_eq!(conflict.retry_after(), None);
}

#[tokio::test(start_paused = true)]
async fn a_table_rolled_back_under_the_publisher_stops_publication_until_a_restart() {
    let env = Env::new(27);
    let table = env.table("t");
    let ingest = env.start().await;
    for i in 0..2 {
        let receipt = ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
        ingest
            .wait_published(&table, receipt.sequence)
            .await
            .unwrap();
    }
    env.sink.set_committed(&table, Some(1));
    ingest.append(&table, vec![rows(2..3, 8)]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let status = status_of(&ingest, &table);
    assert!(status.stalled);
    assert!(
        status
            .last_error
            .as_deref()
            .unwrap()
            .contains("rolled back or replaced"),
        "{:?}",
        status.last_error
    );
    assert_eq!(env.sink.conflicts(), 1);
    assert_eq!(env.sink.commits(&table).len(), 2);

    // A restart reads the table again, and publishes what the journal holds above it.
    ingest.shutdown().await;
    let ingest = env.start().await;
    ingest.wait_published(&table, 3).await.unwrap();
    let commits = env.sink.commits(&table);
    assert_eq!(commits.len(), 3);
    assert_eq!(commits[2].through, 3);
    assert_eq!(crate::testing::ids(&commits[2].batches[0]), [1, 2]);
    assert!(!status_of(&ingest, &table).stalled);
    assert_eq!(env.sink.conflicts(), 1);
}

#[tokio::test(start_paused = true)]
async fn shutdown_publishes_what_is_buffered_and_refuses_appends() {
    let mut env = Env::new(11);
    env.config.publish_age = Duration::from_secs(3600);
    let table = env.table("t");
    let other = env.table("other");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..3, 8)]).await.unwrap();
    ingest.append(&other, vec![rows(10..12, 8)]).await.unwrap();
    let started = Instant::now();
    let status = ingest.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(status.len(), 2);
    for status in &status {
        assert_eq!(status.state, TableState::Closed);
        assert_eq!((status.published_sequence, status.buffered_rows), (1, 0));
    }
    assert_eq!(env.sink.ids(&table), [0, 1, 2]);
    assert_eq!(env.sink.ids(&other), [10, 11]);
    assert!(matches!(
        ingest.append(&table, vec![rows(3..4, 8)]).await,
        Err(IngestError::Closed)
    ));
    assert!(matches!(
        ingest.append(&env.table("new"), vec![rows(3..4, 8)]).await,
        Err(IngestError::Closed)
    ));
    // The directory is free for the next service.
    let ingest = env.start().await;
    settle().await;
    assert_eq!(status_of(&ingest, &table).published_sequence, 1);
    assert_eq!(
        ingest
            .append(&table, vec![rows(3..4, 8)])
            .await
            .unwrap()
            .sequence,
        2
    );
}

#[tokio::test(start_paused = true)]
async fn shutdown_leaves_what_it_cannot_publish_to_the_next_start() {
    let mut env = Env::new(12);
    env.config.shutdown_timeout = Duration::from_secs(5);
    let paused = env.table("paused");
    let failing = env.table("failing");
    env.gate.set(&paused, Pressure::Hard);
    let ingest = env.start().await;
    ingest.append(&paused, vec![rows(0..3, 8)]).await.unwrap();
    ingest
        .append(&failing, vec![rows(10..12, 8)])
        .await
        .unwrap();
    env.sink.fail_appends(1000, 0);
    let started = Instant::now();
    let status = ingest.shutdown().await;
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert!(started.elapsed() < Duration::from_secs(6));
    assert_eq!(
        status
            .iter()
            .map(|s| (s.published_sequence, s.buffered_rows))
            .collect::<Vec<_>>(),
        [(0, 2), (0, 3)]
    );
    assert!(env.sink.ids(&paused).is_empty());

    env.sink.fail_appends(0, 0);
    env.gate.set(&paused, Pressure::None);
    let ingest = env.start().await;
    ingest.wait_published(&paused, 1).await.unwrap();
    ingest.wait_published(&failing, 1).await.unwrap();
    assert_eq!(env.sink.ids(&paused), [0, 1, 2]);
    assert_eq!(env.sink.ids(&failing), [10, 11]);
    assert_eq!(ingest.metrics().frames_replayed, 2);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_table_the_engine_does_not_know_gets_no_journal() {
    let env = Env::new(13);
    let ingest = env.start().await;
    let unknown = table_id("unknown");
    assert!(matches!(
        ingest.append(&unknown, vec![rows(0..1, 8)]).await,
        Err(IngestError::TableNotFound(table)) if table == unknown
    ));
    assert!(ingest.status().is_empty());
    assert!(env.fs.files(&env.config.dir).is_empty());
    assert!(matches!(
        ingest.wait_published(&unknown, 1).await,
        Err(IngestError::InvalidInput(_))
    ));
    ingest.wait_published(&unknown, 0).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn waiting_for_a_sequence_that_was_never_given_is_an_error() {
    let env = Env::new(14);
    let table = env.table("t");
    let ingest = env.start().await;
    let receipt = ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    let error = ingest
        .wait_published(&table, receipt.sequence + 1)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("was never acknowledged"),
        "{error}"
    );
    assert!(!error.is_retryable());
    // An append without rows is acknowledged with the sequence before it.
    let empty = ingest.append(&table, vec![rows(0..0, 8)]).await.unwrap();
    assert_eq!(
        empty,
        Receipt {
            sequence: 1,
            rows: 0
        }
    );
    assert_eq!(ingest.append(&table, vec![]).await.unwrap().sequence, 1);
    ingest.wait_published(&table, 1).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0]);
}

#[tokio::test(start_paused = true)]
async fn a_waiter_is_released_when_the_service_stops() {
    let env = Env::new(15);
    let table = env.table("t");
    env.gate.set(&table, Pressure::Hard);
    let ingest = Arc::new(env.start().await);
    ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
    let waiter = {
        let (ingest, table) = (Arc::clone(&ingest), table.clone());
        tokio::spawn(async move { ingest.wait_published(&table, 1).await })
    };
    settle().await;
    assert!(!waiter.is_finished());
    ingest.shutdown().await;
    assert!(matches!(waiter.await.unwrap(), Err(IngestError::Closed)));
}

#[tokio::test(start_paused = true)]
async fn the_directory_has_one_owner() {
    let env = Env::new(16);
    let first = env.start().await;
    let error = env.try_start().await.err().unwrap();
    assert!(
        error.to_string().contains("another process holds the lock"),
        "{error}"
    );
    first.shutdown().await;
    env.start().await;
}

#[tokio::test(start_paused = true)]
async fn a_table_whose_recovery_fails_says_so_and_keeps_trying() {
    let env = Env::new(17);
    let table = env.table("t");
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    ingest.crash().await;
    env.fs.kill();
    env.sink.fail_reads(3);
    let ingest = env.start().await;
    settle().await;
    let status = status_of(&ingest, &table);
    assert_eq!(status.state, TableState::Failed);
    assert_eq!(status.last_error.as_deref(), Some("injected read failure"));
    let error = ingest
        .append(&table, vec![rows(2..3, 8)])
        .await
        .unwrap_err();
    assert!(matches!(error, IngestError::Unavailable { .. }), "{error}");
    assert!(error.is_retryable());

    tokio::time::sleep(Duration::from_secs(2)).await;
    let status = status_of(&ingest, &table);
    assert_eq!(
        (status.state, status.last_error),
        (TableState::Active, None)
    );
    let receipt = ingest.append(&table, vec![rows(2..3, 8)]).await.unwrap();
    ingest
        .wait_published(&table, receipt.sequence)
        .await
        .unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2]);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_table_is_reported_until_its_journal_is_discarded() {
    let env = Env::new(18);
    let table = env.table("t");
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    ingest.shutdown().await;
    env.sink.drop_table(&table);
    env.gate.set(&table, Pressure::None);

    let ingest = env.start().await;
    settle().await;
    let status = status_of(&ingest, &table);
    assert_eq!(status.state, TableState::Failed);
    assert!(status.last_error.unwrap().contains("does not exist"));
    assert_eq!(ingest.discard(&table).await.unwrap(), 0);
    assert!(ingest.status().is_empty());
    assert!(env.fs.files(&env.config.dir).is_empty());
    assert_eq!(ingest.discard(&table).await.unwrap(), 0);

    // The table is created again: its journal starts over.
    env.sink.create_table(&table, test_schema());
    let receipt = ingest.append(&table, vec![rows(5..6, 8)]).await.unwrap();
    assert_eq!(receipt.sequence, 1);
    ingest.wait_published(&table, 1).await.unwrap();
    assert_eq!(env.sink.ids(&table), [5]);
}

#[tokio::test(start_paused = true)]
async fn discarding_a_live_journal_counts_the_rows_it_drops() {
    let env = Env::new(19);
    let table = env.table("t");
    env.gate.set(&table, Pressure::Hard);
    let ingest = env.start().await;
    ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
    ingest.append(&table, vec![rows(2..5, 8)]).await.unwrap();
    assert_eq!(ingest.discard(&table).await.unwrap(), 5);
    env.gate.set(&table, Pressure::None);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(env.sink.ids(&table).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_table_replaced_under_a_trimmed_journal_is_refused() {
    let mut env = Env::new(20);
    env.config.segment_bytes = 200;
    let table = env.table("t");
    let ingest = env.start().await;
    for i in 0..6 {
        let receipt = ingest
            .append(&table, vec![rows(i..i + 1, 100)])
            .await
            .unwrap();
        ingest
            .wait_published(&table, receipt.sequence)
            .await
            .unwrap();
    }
    ingest.shutdown().await;
    // The table is created anew: it has no committed sequence, and the journal was trimmed.
    env.sink.create_table(&table, test_schema());
    let ingest = env.start().await;
    settle().await;
    let status = status_of(&ingest, &table);
    assert_eq!(status.state, TableState::Failed);
    assert!(
        status
            .last_error
            .as_deref()
            .unwrap()
            .contains("replaced or rolled back"),
        "{:?}",
        status.last_error
    );
    assert!(env.sink.ids(&table).is_empty());
    ingest.discard(&table).await.unwrap();
    assert_eq!(
        ingest
            .append(&table, vec![rows(9..10, 8)])
            .await
            .unwrap()
            .sequence,
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_lost_journal_starts_above_the_committed_sequence() {
    let env = Env::new(21);
    let table = env.table("t");
    let ingest = env.start().await;
    for i in 0..3 {
        ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
    }
    ingest.wait_published(&table, 3).await.unwrap();
    ingest.shutdown().await;
    for (path, _) in env.fs.files(&env.config.dir) {
        if path.extension().is_some_and(|extension| extension == "seg") {
            crate::fs::FileSystem::remove_file(&env.fs, &path).unwrap();
        }
    }
    let ingest = env.start().await;
    let receipt = ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
    assert_eq!(receipt.sequence, 4);
    ingest.wait_published(&table, 4).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2, 3]);
    assert!(env.sink.violations().is_empty());
}

#[tokio::test(start_paused = true)]
async fn bodies_of_json_lines_and_arrow_streams_are_appended() {
    let env = Env::new(22);
    let table = env.table("t");
    let ingest = env.start().await;
    let json = b"{\"id\": 1, \"payload\": \"a\"}\n{\"id\": 2}\n";
    let receipt = ingest.append_ndjson(&table, json).await.unwrap();
    assert_eq!(
        receipt,
        Receipt {
            sequence: 1,
            rows: 2
        }
    );
    let stream = crate::codec::encode(&test_schema(), &[rows(3..5, 4)]).unwrap();
    let receipt = ingest.append_ipc_stream(&table, &stream).await.unwrap();
    assert_eq!(
        receipt,
        Receipt {
            sequence: 2,
            rows: 2
        }
    );
    ingest.wait_published(&table, 2).await.unwrap();
    assert_eq!(env.sink.ids(&table), [1, 2, 3, 4]);

    for body in [
        &b"{\"id\": 1, \"nope\": 2}"[..],
        b"{\"payload\": \"a\"}",
        b"{",
    ] {
        let error = ingest.append_ndjson(&table, body).await.unwrap_err();
        assert!(matches!(error, IngestError::InvalidInput(_)), "{error}");
    }
    assert!(matches!(
        ingest.append_ipc_stream(&table, b"junk").await,
        Err(IngestError::InvalidInput(_))
    ));
    assert_eq!(status_of(&ingest, &table).accepted_sequence, 2);
    assert_eq!(ingest.schema(&table).await.unwrap(), test_schema());
}

#[tokio::test(start_paused = true)]
async fn an_append_past_the_size_limit_is_refused() {
    let mut env = Env::new(23);
    env.config.max_append_bytes = 2500;
    let table = env.table("t");
    let ingest = env.start().await;
    let error = ingest
        .append(&table, vec![rows(0..2, 1500)])
        .await
        .unwrap_err();
    assert!(
        matches!(error, IngestError::TooLarge { limit: 2500, .. }),
        "{error}"
    );
    assert_eq!(status_of(&ingest, &table).accepted_sequence, 0);
    ingest.append(&table, vec![rows(0..1, 1500)]).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_configuration_that_cannot_work_is_refused() {
    let invalid = [
        |c: &mut crate::IngestConfig| c.segment_bytes = 10,
        |c: &mut crate::IngestConfig| c.max_append_bytes = 0,
        |c: &mut crate::IngestConfig| c.publish_rows = 0,
        |c: &mut crate::IngestConfig| c.max_publish_bytes = 1,
        |c: &mut crate::IngestConfig| c.max_commits_per_second = 0,
        |c: &mut crate::IngestConfig| c.retry_backoff_max = Duration::from_millis(1),
        |c: &mut crate::IngestConfig| c.max_journal_bytes = 100,
        |c: &mut crate::IngestConfig| c.max_buffered_bytes = 1000,
        |c: &mut crate::IngestConfig| c.sync = SyncMode::Interval(Duration::ZERO),
    ];
    for (i, change) in invalid.iter().enumerate() {
        let mut env = Env::new(24);
        change(&mut env.config);
        assert!(
            matches!(env.try_start().await, Err(IngestError::Config(_))),
            "change {i}"
        );
    }
    assert!(crate::IngestConfig::new("/x").validate().is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_from_many_tasks_reach_the_table_once_on_local_files() {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config(root.path().join("ingest"));
    config.publish_age = Duration::from_millis(20);
    let world = World::new();
    let sink = FakeSink::new(world);
    let tables = [table_id("a"), table_id("b")];
    for table in &tables {
        sink.create_table(table, test_schema());
    }
    let start = || {
        Ingest::start(
            config.clone(),
            Arc::clone(&sink) as Arc<dyn IngestSink>,
            Arc::new(OpenGate),
        )
    };
    let ingest = Arc::new(start().await.unwrap());
    let mut tasks = Vec::new();
    for task in 0..8i64 {
        let ingest = Arc::clone(&ingest);
        let table = tables[task as usize % 2].clone();
        tasks.push(tokio::spawn(async move {
            let mut receipts = Vec::new();
            for i in 0..25 {
                let first = task * 1000 + i * 3;
                receipts.push(
                    ingest
                        .append(&table, vec![rows(first..first + 3, 40)])
                        .await
                        .unwrap(),
                );
            }
            receipts
        }));
    }
    let mut sequences = [Vec::new(), Vec::new()];
    for (task, handle) in tasks.into_iter().enumerate() {
        let receipts = handle.await.unwrap();
        assert!(
            receipts
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
        sequences[task % 2].extend(receipts.iter().map(|receipt| receipt.sequence));
    }
    for sequences in &mut sequences {
        sequences.sort_unstable();
        assert_eq!(*sequences, (1..=100).collect::<Vec<u64>>());
    }
    let status = ingest.shutdown().await;
    assert!(
        status
            .iter()
            .all(|s| s.published_sequence == 100 && s.buffered_rows == 0)
    );
    for table in &tables {
        let mut ids = sink.ids(table);
        assert_eq!(ids.len(), 300);
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 300);
        assert!(
            sink.commits(table)
                .iter()
                .all(|c| c.batches.iter().all(|b| payloads_match(b, 40)))
        );
    }
    let metrics = ingest.metrics();
    assert_eq!(metrics.appends, 200);
    assert!(metrics.segments_deleted > 0);
    assert!(sink.violations().is_empty());

    // A new service finds nothing to replay, and goes on above the old sequences.
    let ingest = start().await.unwrap();
    let receipt = ingest
        .append(&tables[0], vec![rows(9000..9001, 40)])
        .await
        .unwrap();
    assert_eq!(receipt.sequence, 101);
    ingest.shutdown().await;
    assert_eq!(ingest.metrics().frames_replayed, 0);
    assert_eq!(sink.ids(&tables[0]).len(), 301);
}
