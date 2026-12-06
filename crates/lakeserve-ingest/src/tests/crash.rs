use std::time::Duration;

use super::{Env, settle, status_of};
use crate::testing::{Op, rows};
use crate::{Pressure, SyncMode};

fn without_duplicates(ids: &[i64]) -> bool {
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    sorted.windows(2).all(|pair| pair[0] != pair[1])
}

#[tokio::test(start_paused = true)]
async fn a_crash_before_the_sync_loses_only_what_was_not_acknowledged() {
    let mut outcomes = [0, 0];
    for seed in 0..60 {
        for op in [Op::Write, Op::Sync] {
            let env = Env::new(seed);
            let table = env.table("t");
            let ingest = env.start().await;
            ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
            env.fs.crash_at(op);
            assert!(ingest.append(&table, vec![rows(2..4, 8)]).await.is_err());
            assert!(env.world.is_frozen());

            let ingest = env.crash_and_restart(ingest, true).await;
            let receipt = ingest.append(&table, vec![rows(4..6, 8)]).await.unwrap();
            ingest
                .wait_published(&table, receipt.sequence)
                .await
                .unwrap();
            let ids = env.sink.ids(&table);
            // The rows that were not acknowledged are in the table whole or not at all.
            match ids.as_slice() {
                [0, 1, 4, 5] => outcomes[0] += 1,
                [0, 1, 2, 3, 4, 5] => outcomes[1] += 1,
                other => unreachable!("seed {seed}, {op:?}: {other:?}"),
            }
            assert_eq!(receipt.sequence, ids.len() as u64 / 2, "seed {seed}");
            assert!(env.sink.violations().is_empty(), "seed {seed}");
        }
    }
    assert!(outcomes[0] > 0 && outcomes[1] > 0, "{outcomes:?}");
}

#[tokio::test(start_paused = true)]
async fn a_crash_after_the_sync_and_before_publication_replays_the_rows() {
    for seed in 0..20 {
        let env = Env::new(seed);
        let table = env.table("t");
        env.gate.set(&table, Pressure::Stop);
        let ingest = env.start().await;
        for i in 0..4 {
            ingest
                .append(&table, vec![rows(i * 2..i * 2 + 2, 300)])
                .await
                .unwrap();
        }
        assert!(env.sink.ids(&table).is_empty());
        let ingest = env.crash_and_restart(ingest, true).await;
        settle().await;
        let status = status_of(&ingest, &table);
        assert_eq!(
            (status.accepted_sequence, status.published_sequence),
            (4, 0)
        );
        assert_eq!((status.buffered_rows, status.memory_bytes), (8, 0));
        env.gate.set(&table, Pressure::None);
        ingest.wait_published(&table, 4).await.unwrap();
        assert_eq!(
            env.sink.ids(&table),
            (0..8).collect::<Vec<_>>(),
            "seed {seed}"
        );
        assert_eq!(ingest.metrics().frames_replayed, 4);
        assert_eq!(ingest.metrics().frames_read_back, 4);
        assert!(env.sink.violations().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_crash_during_the_commit_delivers_the_rows_once() {
    for after_commit in [false, true] {
        for power_loss in [false, true] {
            let env = Env::new(41);
            let table = env.table("t");
            let ingest = env.start().await;
            ingest.append(&table, vec![rows(0..3, 8)]).await.unwrap();
            env.sink.crash_in_next_append(after_commit);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert!(env.world.is_frozen());
            assert_eq!(env.sink.committed(&table), after_commit.then_some(1));

            let ingest = env.crash_and_restart(ingest, power_loss).await;
            let receipt = ingest.append(&table, vec![rows(3..5, 8)]).await.unwrap();
            assert_eq!(receipt.sequence, 2);
            ingest.wait_published(&table, 2).await.unwrap();
            assert_eq!(
                env.sink.ids(&table),
                [0, 1, 2, 3, 4],
                "after commit: {after_commit}"
            );
            // The rows committed before the crash are not sent again.
            assert_eq!(env.sink.appends(), if after_commit { 2 } else { 3 });
            assert_eq!(ingest.metrics().frames_replayed, u64::from(!after_commit));
            assert!(env.sink.violations().is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_crash_between_the_commit_and_the_trim_does_not_publish_again() {
    for seed in 0..20 {
        let mut env = Env::new(seed);
        // Every frame takes a segment of its own.
        env.config.segment_bytes = 200;
        let table = env.table("t");
        let ingest = env.start().await;
        for i in 0..3 {
            ingest
                .append(&table, vec![rows(i..i + 1, 8)])
                .await
                .unwrap();
        }
        env.fs.crash_at(Op::Remove);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(env.world.is_frozen());
        assert_eq!(env.sink.committed(&table), Some(3));
        assert!(env.fs.files(&env.config.dir).len() >= 2);

        let ingest = env.crash_and_restart(ingest, true).await;
        settle().await;
        let status = status_of(&ingest, &table);
        assert_eq!(
            (status.accepted_sequence, status.published_sequence),
            (3, 3)
        );
        assert_eq!((status.buffered_rows, status.journal_segments), (0, 1));
        let receipt = ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
        assert_eq!(receipt.sequence, 4);
        ingest.wait_published(&table, 4).await.unwrap();
        assert_eq!(env.sink.ids(&table), [0, 1, 2, 3], "seed {seed}");
        assert_eq!(env.sink.commits(&table).len(), 2);
        assert_eq!(ingest.metrics().frames_replayed, 0);
        assert!(env.sink.violations().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_crash_while_recovery_cuts_a_torn_tail_recovers_on_the_next_start() {
    for seed in 0..40 {
        let env = Env::new(seed);
        let table = env.table("t");
        let ingest = env.start().await;
        ingest.append(&table, vec![rows(0..2, 8)]).await.unwrap();
        env.fs.crash_at(Op::Write);
        assert!(ingest.append(&table, vec![rows(2..4, 8)]).await.is_err());
        ingest.crash().await;
        env.fs.kill();
        env.world.revive();

        // Recovery finds the part of a frame that the write left, and dies cutting it.
        env.fs.crash_at(Op::Truncate);
        let ingest = env.start().await;
        settle().await;
        let ingest = env.crash_and_restart(ingest, true).await;
        let receipt = ingest.append(&table, vec![rows(4..6, 8)]).await.unwrap();
        ingest
            .wait_published(&table, receipt.sequence)
            .await
            .unwrap();
        let ids = env.sink.ids(&table);
        assert!(
            ids == [0, 1, 4, 5] || ids == [0, 1, 2, 3, 4, 5],
            "seed {seed}: {ids:?}"
        );
        assert!(env.sink.violations().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_crash_while_a_group_rotates_segments_keeps_what_was_acknowledged() {
    for seed in 0..40 {
        for op in [Op::Create, Op::SyncDir, Op::Write, Op::Sync] {
            let mut env = Env::new(seed);
            env.config.segment_bytes = 200;
            let table = env.table("t");
            let ingest = env.start().await;
            ingest.append(&table, vec![rows(0..1, 8)]).await.unwrap();
            ingest.append(&table, vec![rows(1..2, 8)]).await.unwrap();
            env.fs.crash_at(op);
            assert!(ingest.append(&table, vec![rows(2..3, 8)]).await.is_err());
            let ingest = env.crash_and_restart(ingest, true).await;
            let receipt = ingest.append(&table, vec![rows(3..4, 8)]).await.unwrap();
            ingest
                .wait_published(&table, receipt.sequence)
                .await
                .unwrap();
            let ids = env.sink.ids(&table);
            assert!(
                ids == [0, 1, 3] || ids == [0, 1, 2, 3],
                "seed {seed}, {op:?}: {ids:?}"
            );
            assert!(env.sink.violations().is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn without_a_sync_per_group_a_power_loss_loses_rows_but_never_repeats_one() {
    let mut lost = 0;
    for seed in 0..60 {
        let mut env = Env::new(seed);
        env.config.sync = if seed % 2 == 0 {
            SyncMode::Off
        } else {
            SyncMode::Interval(Duration::from_secs(3600))
        };
        env.config.publish_rows = 3;
        env.config.publish_age = Duration::from_secs(3600);
        let table = env.table("t");
        let ingest = env.start().await;
        // The first three appends are published, the last two only acknowledged.
        for i in 0..5 {
            ingest
                .append(&table, vec![rows(i..i + 1, 8)])
                .await
                .unwrap();
        }
        ingest.wait_published(&table, 3).await.unwrap();
        let ingest = env.crash_and_restart(ingest, true).await;
        let receipt = ingest.append(&table, vec![rows(5..6, 8)]).await.unwrap();
        ingest.shutdown().await;
        let ids = env.sink.ids(&table);
        assert!(without_duplicates(&ids), "seed {seed}: {ids:?}");
        assert_eq!(ids[..3], [0, 1, 2], "seed {seed}: {ids:?}");
        assert_eq!(ids.last(), Some(&5), "seed {seed}: {ids:?}");
        assert!(
            ids.windows(2).all(|pair| pair[0] < pair[1]),
            "seed {seed}: {ids:?}"
        );
        assert_eq!(receipt.sequence, ids.len() as u64, "seed {seed}: {ids:?}");
        lost += 6 - ids.len();
        assert!(env.sink.violations().is_empty(), "seed {seed}");
    }
    assert!(lost > 0);
}

#[tokio::test(start_paused = true)]
async fn without_a_sync_per_group_a_killed_process_loses_nothing() {
    let mut env = Env::new(42);
    env.config.sync = SyncMode::Off;
    let table = env.table("t");
    env.gate.set(&table, Pressure::Stop);
    let ingest = env.start().await;
    for i in 0..5 {
        ingest
            .append(&table, vec![rows(i..i + 1, 8)])
            .await
            .unwrap();
    }
    let ingest = env.crash_and_restart(ingest, false).await;
    env.gate.set(&table, Pressure::None);
    ingest.wait_published(&table, 5).await.unwrap();
    assert_eq!(env.sink.ids(&table), [0, 1, 2, 3, 4]);
}
