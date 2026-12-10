#![expect(clippy::unwrap_used, clippy::panic)]

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    Append, Buffer, BufferOptions, Busy, InsertError, InsertPressure, NoPressure, Pressure,
    TableKey, Unreserved, Work,
};

#[derive(Debug)]
struct Failed(String);

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failed {}

/// A commit the fake saw: when it started and ended, and the rows of each batch.
#[derive(Debug, Clone)]
struct Seen {
    started: Instant,
    ended: Instant,
    table: Uuid,
    name: Vec<String>,
    rows: Vec<usize>,
}

/// Appends that take a permit of `gate` each, so that a test holds a commit open.
#[derive(Clone)]
struct Fake {
    seen: Arc<Mutex<Vec<Seen>>>,
    gate: Arc<Semaphore>,
    fail: Arc<Mutex<Option<String>>>,
    took: Duration,
    next: Arc<AtomicI64>,
}

impl Fake {
    fn new() -> Self {
        Self {
            seen: Arc::default(),
            gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
            fail: Arc::default(),
            took: Duration::from_millis(10),
            next: Arc::new(AtomicI64::new(1)),
        }
    }

    fn held() -> Self {
        Self {
            gate: Arc::new(Semaphore::new(0)),
            ..Self::new()
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl Append for Fake {
    type Error = Failed;

    async fn append(
        &self,
        table: &TableKey,
        _work: &Arc<Work>,
        batches: Vec<RecordBatch>,
    ) -> Result<i64, Failed> {
        let started = Instant::now();
        self.gate.acquire().await.unwrap().forget();
        tokio::time::sleep(self.took).await;
        self.seen.lock().unwrap().push(Seen {
            started,
            ended: Instant::now(),
            table: table.uuid,
            name: table.name.clone(),
            rows: batches.iter().map(RecordBatch::num_rows).collect(),
        });
        match self.fail.lock().unwrap().clone() {
            Some(message) => Err(Failed(message)),
            None => Ok(self.next.fetch_add(1, Ordering::Relaxed)),
        }
    }
}

/// The pressure a test sets.
#[derive(Clone, Default)]
struct Set(Arc<Mutex<Option<InsertPressure>>>);

#[async_trait]
impl Pressure for Set {
    fn current(&self, _table: &TableKey) -> Option<InsertPressure> {
        *self.0.lock().unwrap()
    }

    async fn refresh(&self, table: &TableKey) -> InsertPressure {
        self.current(table).unwrap_or(InsertPressure::None)
    }
}

fn key(name: &str) -> TableKey {
    TableKey {
        uuid: Uuid::new_v4(),
        schema_id: 0,
        name: vec!["c".into(), "db".into(), name.into()],
    }
}

fn rows(n: usize) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
    let values = Int64Array::from((0..n as i64).collect::<Vec<_>>());
    vec![RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap()]
}

fn options() -> BufferOptions {
    BufferOptions {
        interval: Duration::from_millis(500),
        commit_size: 1 << 20,
        max_size: 16 << 20,
        idle: Duration::from_secs(60),
        retry_after: Duration::from_secs(1),
    }
}

fn buffer(fake: &Fake, options: BufferOptions) -> Buffer<Fake> {
    Buffer::new(
        fake.clone(),
        Box::new(NoPressure),
        Box::new(Unreserved),
        options,
    )
}

/// Lets the buffer's tasks run until they wait on time or on a commit.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_table_commits_at_once_and_rows_during_a_commit_go_into_the_next() {
    let fake = Fake::held();
    let buffer = buffer(&fake, options());
    let table = key("t");
    let first = tokio::spawn({
        let (buffer, table) = (buffer.clone(), table.clone());
        async move { buffer.insert(&table, rows(1), 1).await }
    });
    settle().await;
    let started = Instant::now();
    let during: Vec<_> = [2, 3]
        .into_iter()
        .map(|n| {
            let (buffer, table) = (buffer.clone(), table.clone());
            tokio::spawn(async move { buffer.insert(&table, rows(n), n as u64).await })
        })
        .collect();
    settle().await;
    fake.gate.add_permits(10);
    let first = first.await.unwrap().unwrap();
    let mut later = Vec::new();
    for statement in during {
        later.push(statement.await.unwrap().unwrap());
    }
    let seen = fake.seen();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].rows, vec![1]);
    assert_eq!(seen[1].rows.iter().sum::<usize>(), 5);
    // The statement that found the table idle committed without waiting for the interval.
    assert_eq!(seen[0].started, started);
    // The next commit waited for the interval after the first ended.
    assert!(seen[1].started >= seen[0].ended + Duration::from_millis(500));
    assert_ne!(first, later[0]);
    assert_eq!(later[0], later[1]);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn consecutive_inserts_from_one_client_respect_the_minimum_interval() {
    let fake = Fake::new();
    let options = options();
    let interval = options.interval;
    let buffer = buffer(&fake, options);
    let table = key("t");
    for _ in 0..2 {
        buffer.insert(&table, rows(1), 1).await.unwrap();
    }
    let seen = fake.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].started, seen[0].ended + interval);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn commits_to_a_table_never_overlap_and_a_statement_is_never_split() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let table = key("t");
    let mut statements = Vec::new();
    for n in 1..=40 {
        let (buffer, table) = (buffer.clone(), table.clone());
        statements.push(tokio::spawn(async move {
            buffer.insert(&table, rows(n), n as u64).await
        }));
        tokio::time::sleep(Duration::from_millis(37)).await;
    }
    for statement in statements {
        statement.await.unwrap().unwrap();
    }
    let seen = fake.seen();
    for pair in seen.windows(2) {
        assert!(pair[1].started >= pair[0].ended + Duration::from_millis(500));
    }
    let mut committed: Vec<usize> = seen.iter().flat_map(|s| s.rows.clone()).collect();
    committed.sort_unstable();
    assert_eq!(committed, (1..=40).collect::<Vec<_>>());
    // A trickle of small inserts shares commits.
    assert!(seen.len() < 10, "{} commits", seen.len());
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn rows_past_the_commit_size_commit_without_waiting_for_the_interval() {
    let fake = Fake::new();
    let buffer = buffer(
        &fake,
        BufferOptions {
            commit_size: rows(1000)[0].get_array_memory_size(),
            interval: Duration::from_secs(30),
            ..options()
        },
    );
    let table = key("t");
    buffer.insert(&table, rows(1), 1).await.unwrap();
    let ended = Instant::now();
    buffer.insert(&table, rows(1000), 1000).await.unwrap();
    assert!(Instant::now() < ended + Duration::from_secs(1));
    assert_eq!(fake.seen().len(), 2);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_commit_fails_every_statement_in_it() {
    let fake = Fake::held();
    let buffer = buffer(&fake, options());
    let table = key("t");
    *fake.fail.lock().unwrap() = Some("commit state unknown".into());
    let statements: Vec<_> = (1..=3)
        .map(|n| {
            let (buffer, table) = (buffer.clone(), table.clone());
            tokio::spawn(async move { buffer.insert(&table, rows(n), n as u64).await })
        })
        .collect();
    settle().await;
    fake.gate.add_permits(10);
    let mut errors = Vec::new();
    for statement in statements {
        match statement.await.unwrap() {
            Err(InsertError::Commit(e)) => errors.push(e),
            other => panic!("{other:?}"),
        }
    }
    assert!(errors.iter().all(|e| e.0 == "commit state unknown"));
    assert_eq!(buffer.stats().failed_commits, fake.seen().len() as u64);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn tables_commit_apart() {
    let fake = Fake::held();
    let buffer = buffer(&fake, options());
    let (a, b) = (key("a"), key("b"));
    let inserts: Vec<_> = [&a, &b]
        .into_iter()
        .map(|table| {
            let (buffer, table) = (buffer.clone(), table.clone());
            tokio::spawn(async move { buffer.insert(&table, rows(2), 2).await })
        })
        .collect();
    settle().await;
    fake.gate.add_permits(2);
    for insert in inserts {
        insert.await.unwrap().unwrap();
    }
    let mut tables: Vec<_> = fake.seen().iter().map(|s| s.table).collect();
    tables.sort();
    let mut expected = vec![a.uuid, b.uuid];
    expected.sort();
    assert_eq!(tables, expected);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_renamed_tables_next_commit_uses_its_new_name() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let mut table = key("old");
    buffer.insert(&table, rows(1), 1).await.unwrap();
    table.name = key("new").name;
    buffer.insert(&table, rows(1), 1).await.unwrap();
    assert_eq!(fake.seen()[1].name, table.name);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn rows_beyond_the_bound_are_refused_with_a_delay_to_retry() {
    let fake = Fake::held();
    let size = rows(100)[0].get_array_memory_size();
    let buffer = buffer(
        &fake,
        BufferOptions {
            max_size: size * 2,
            ..options()
        },
    );
    let (a, b) = (key("a"), key("b"));
    let held: Vec<_> = [&a, &b]
        .into_iter()
        .map(|table| {
            let (buffer, table) = (buffer.clone(), table.clone());
            tokio::spawn(async move { buffer.insert(&table, rows(100), 100).await })
        })
        .collect();
    settle().await;
    // The bound is one over all tables.
    match buffer.insert(&key("c"), rows(100), 100).await {
        Err(InsertError::Busy {
            retry_after,
            reason: Busy::Memory,
        }) => assert_eq!(retry_after, Duration::from_secs(1)),
        other => panic!("{other:?}"),
    }
    fake.gate.add_permits(10);
    for insert in held {
        insert.await.unwrap().unwrap();
    }
    // Committed rows give their room back.
    buffer.insert(&a, rows(100), 100).await.unwrap();
    assert_eq!(buffer.stats().refused, 1);
    buffer.close().await;
}

/// Memory that holds at most a set number of bytes.
struct Limited(Mutex<usize>);

impl crate::Reserve for Limited {
    fn try_grow(&self, bytes: usize) -> bool {
        let mut left = self.0.lock().unwrap();
        match left.checked_sub(bytes) {
            Some(rest) => {
                *left = rest;
                true
            }
            None => false,
        }
    }

    fn shrink(&self, bytes: usize) {
        *self.0.lock().unwrap() += bytes;
    }
}

#[tokio::test(start_paused = true)]
async fn rows_the_server_has_no_memory_for_are_refused() {
    let fake = Fake::new();
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(NoPressure),
        Box::new(Limited(Mutex::new(10))),
        options(),
    );
    assert!(matches!(
        buffer.insert(&key("t"), rows(100), 100).await,
        Err(InsertError::Busy {
            reason: Busy::Memory,
            ..
        })
    ));
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn unknown_pressure_accepts_the_insert_and_refreshes_in_the_background() {
    struct Unknown {
        known: Mutex<Option<InsertPressure>>,
        refreshes: AtomicUsize,
        gate: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl Pressure for Unknown {
        fn current(&self, _: &TableKey) -> Option<InsertPressure> {
            *self.known.lock().unwrap()
        }
        async fn refresh(&self, _: &TableKey) -> InsertPressure {
            self.refreshes.fetch_add(1, Ordering::Relaxed);
            self.gate.notified().await;
            let pressure = InsertPressure::Reject {
                retry_after: Duration::from_secs(1),
            };
            *self.known.lock().unwrap() = Some(pressure);
            pressure
        }
    }
    let gate = Arc::new(tokio::sync::Notify::new());
    let pressure = Arc::new(Unknown {
        known: Mutex::new(None),
        refreshes: AtomicUsize::new(0),
        gate: Arc::clone(&gate),
    });
    struct Ref(Arc<Unknown>);
    #[async_trait]
    impl Pressure for Ref {
        fn current(&self, k: &TableKey) -> Option<InsertPressure> {
            self.0.current(k)
        }
        async fn refresh(&self, k: &TableKey) -> InsertPressure {
            self.0.refresh(k).await
        }
    }
    let fake = Fake::new();
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(Ref(Arc::clone(&pressure))),
        Box::new(Unreserved),
        options(),
    );
    // Even while the background pressure refresh is blocked, the insert with unknown pressure
    // commits without waiting on it.
    buffer.insert(&key("t"), rows(1), 1).await.unwrap();
    assert_eq!(fake.seen().len(), 1);
    assert_eq!(pressure.refreshes.load(Ordering::Relaxed), 1);

    // Once the background refresh finishes and records Reject, the next insert is refused.
    gate.notify_waiters();
    settle().await;
    let checking = tokio::spawn({
        let buffer = buffer.clone();
        async move { buffer.insert(&key("t"), rows(1), 1).await }
    });
    settle().await;
    gate.notify_waiters();
    assert!(matches!(
        checking.await.unwrap(),
        Err(InsertError::Busy {
            reason: Busy::Backlog,
            ..
        })
    ));
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn pressure_refresh_holds_and_releases_the_waiting_rows_reservation() {
    struct Waiting;
    #[async_trait]
    impl Pressure for Waiting {
        fn current(&self, _: &TableKey) -> Option<InsertPressure> {
            Some(InsertPressure::Reject {
                retry_after: Duration::from_secs(1),
            })
        }
        async fn refresh(&self, _: &TableKey) -> InsertPressure {
            std::future::pending().await
        }
    }
    let buffer = Buffer::new(
        Fake::new(),
        Box::new(Waiting),
        Box::new(Unreserved),
        options(),
    );
    let waiting = tokio::spawn({
        let buffer = buffer.clone();
        async move { buffer.insert(&key("t"), rows(100), 100).await }
    });
    settle().await;
    assert_eq!(
        buffer.stats().buffered_bytes,
        rows(100)[0].get_array_memory_size()
    );
    waiting.abort();
    let _ = waiting.await;
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn inserts_resume_after_an_external_compaction_relaxes_pressure() {
    struct Compacted;
    #[async_trait]
    impl Pressure for Compacted {
        fn current(&self, _: &TableKey) -> Option<InsertPressure> {
            Some(InsertPressure::Reject {
                retry_after: Duration::from_secs(1),
            })
        }
        async fn refresh(&self, _: &TableKey) -> InsertPressure {
            InsertPressure::None
        }
    }
    let buffer = Buffer::new(
        Fake::new(),
        Box::new(Compacted),
        Box::new(Unreserved),
        options(),
    );
    buffer.insert(&key("t"), rows(1), 1).await.unwrap();
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_table_under_pressure_refuses_rows_or_commits_less_often() {
    let fake = Fake::new();
    let pressure = Set::default();
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(pressure.clone()),
        Box::new(Unreserved),
        options(),
    );
    let table = key("t");
    *pressure.0.lock().unwrap() = Some(InsertPressure::Reject {
        retry_after: Duration::from_secs(7),
    });
    match buffer.insert(&table, rows(1), 1).await {
        Err(InsertError::Busy {
            retry_after,
            reason: Busy::Backlog,
        }) => assert_eq!(retry_after, Duration::from_secs(7)),
        other => panic!("{other:?}"),
    }
    assert!(fake.seen().is_empty());
    *pressure.0.lock().unwrap() = Some(InsertPressure::Slow {
        extra_interval: Duration::from_secs(2),
    });
    buffer.insert(&table, rows(1), 1).await.unwrap();
    buffer.insert(&table, rows(1), 1).await.unwrap();
    let seen = fake.seen();
    assert!(seen[1].started >= seen[0].ended + Duration::from_millis(2500));
    *pressure.0.lock().unwrap() = None;
    buffer.insert(&table, rows(1), 1).await.unwrap();
    let seen = fake.seen();
    let gap = seen[2].started - seen[1].ended;
    assert!(gap >= Duration::from_millis(500) && gap < Duration::from_millis(600));
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn closing_commits_what_is_buffered_and_refuses_more() {
    let fake = Fake::new();
    let buffer = buffer(
        &fake,
        BufferOptions {
            interval: Duration::from_secs(3600),
            ..options()
        },
    );
    let table = key("t");
    buffer.insert(&table, rows(1), 1).await.unwrap();
    let waiting = tokio::spawn({
        let (buffer, table) = (buffer.clone(), table.clone());
        async move { buffer.insert(&table, rows(5), 5).await }
    });
    settle().await;
    let started = Instant::now();
    buffer.close().await;
    assert!(Instant::now() < started + Duration::from_secs(1));
    waiting.await.unwrap().unwrap();
    assert_eq!(fake.seen()[1].rows, vec![5]);
    assert!(matches!(
        buffer.insert(&table, rows(1), 1).await,
        Err(InsertError::Closed)
    ));
    assert_eq!(buffer.stats().tables, 0);
}

#[tokio::test(start_paused = true)]
async fn closing_does_not_wait_for_stalled_pressure_reads() {
    struct Stalled(Arc<tokio::sync::Barrier>);
    #[async_trait]
    impl Pressure for Stalled {
        fn current(&self, table: &TableKey) -> Option<InsertPressure> {
            if table.name.last()?.as_str() == "checking" {
                Some(InsertPressure::Reject {
                    retry_after: Duration::from_secs(1),
                })
            } else {
                None
            }
        }
        async fn refresh(&self, _: &TableKey) -> InsertPressure {
            self.0.wait().await;
            std::future::pending().await
        }
    }
    let reading = Arc::new(tokio::sync::Barrier::new(3));
    let buffer = Buffer::new(
        Fake::new(),
        Box::new(Stalled(Arc::clone(&reading))),
        Box::new(Unreserved),
        options(),
    );
    let insert = |name| {
        let buffer = buffer.clone();
        tokio::spawn(async move { buffer.insert(&key(name), rows(1), 1).await })
    };
    let accepted = insert("accepted");
    let checking = insert("checking");
    reading.wait().await;
    tokio::time::timeout(Duration::from_secs(1), async {
        buffer.close().await;
        accepted.await.unwrap().unwrap();
        assert!(matches!(checking.await.unwrap(), Err(InsertError::Closed)));
    })
    .await
    .unwrap();
    assert_eq!(buffer.stats().buffered_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn an_idle_table_is_forgotten_and_its_work_kept_while_rows_come() {
    let fake = Fake::new();
    let buffer = buffer(
        &fake,
        BufferOptions {
            idle: Duration::from_secs(10),
            ..options()
        },
    );
    let table = key("t");
    let work = buffer.work(&table).unwrap();
    buffer.insert(&table, rows(1), 1).await.unwrap();
    assert!(Arc::ptr_eq(&work, &buffer.work(&table).unwrap()));
    assert_eq!(buffer.stats().tables, 1);
    tokio::time::sleep(Duration::from_secs(11)).await;
    settle().await;
    assert_eq!(buffer.stats().tables, 0);
    assert!(!Arc::ptr_eq(&work, &buffer.work(&table).unwrap()));
    buffer.close().await;
}
