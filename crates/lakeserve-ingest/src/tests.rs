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
    Append, Buffer, BufferOptions, Busy, FittedRows, InsertError, InsertPressure, NoPressure,
    Pressure, TableKey, Unreserved, Work,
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
    slots: Arc<Semaphore>,
    admissions: Arc<AtomicUsize>,
    fail: Arc<Mutex<Option<String>>>,
    took: Duration,
    write_delay: Duration,
    fail_writer: Option<usize>,
    descriptor_bytes: usize,
    file_size: u64,
    file_target: u64,
    next: Arc<AtomicI64>,
}

impl Fake {
    fn new() -> Self {
        Self {
            seen: Arc::default(),
            gate: Arc::new(Semaphore::new(Semaphore::MAX_PERMITS)),
            slots: Arc::new(Semaphore::new(1024)),
            admissions: Arc::default(),
            fail: Arc::default(),
            took: Duration::from_millis(10),
            write_delay: Duration::ZERO,
            fail_writer: None,
            descriptor_bytes: 1,
            file_size: 0,
            file_target: 0,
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
    type Files = Vec<RecordBatch>;

    async fn admit(&self) -> Result<Box<dyn Send + Sync>, Failed> {
        let permit = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| Failed("no slot".into()))?;
        self.admissions.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(permit))
    }

    async fn write(
        &self,
        _: &TableKey,
        _: &Arc<Work>,
        batches: Vec<RecordBatch>,
        previous: Option<Self::Files>,
    ) -> Result<crate::Staged<Self::Files>, Failed> {
        if !self.write_delay.is_zero() {
            tokio::time::sleep(self.write_delay).await;
        }
        let mut files = previous.unwrap_or_default();
        if self.fail_writer == Some(files.len() + 1) {
            return Err(Failed("writer failed".into()));
        }
        files.extend(batches);
        Ok(crate::Staged {
            count: files.len(),
            bytes: files.len() * self.descriptor_bytes,
            data_bytes: files.len() as u64 * self.file_size,
            unfilled_file_target: (self.file_size < self.file_target).then_some(self.file_target),
            files,
        })
    }

    async fn publish(
        &self,
        table: &TableKey,
        work: &Arc<Work>,
        files: Self::Files,
    ) -> Result<i64, Failed> {
        self.append(table, work, files).await
    }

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

#[test]
fn fitted_rows_charge_shared_allocations_once_but_keep_the_whole_allocation() {
    use arrow::array::{Array, ArrayRef, StringViewArray, StructArray};

    let strings: ArrayRef =
        Arc::new(StringViewArray::from_iter((0..32_768).map(|i| {
            (i % 3 != 0).then(|| format!("long string number {i}"))
        })));
    let nested: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("s", DataType::Utf8View, true)),
        Arc::clone(&strings),
    )]));
    let batch = RecordBatch::try_from_iter([("s", strings), ("nested", nested)]).unwrap();
    let retained = batch.column(0).get_buffer_memory_size();
    let slices = (0..32).map(|i| batch.slice(i * 1024, 1024)).collect();
    let bytes = FittedRows::new(slices).bytes();
    assert!(bytes >= retained);
    assert!(
        bytes < 2 * retained,
        "{bytes} for {retained} bytes of shared buffers"
    );
    // Keeping even one row still pins the entire input. The counter must be per statement.
    assert!(FittedRows::new(vec![batch.slice(0, 1)]).bytes() >= retained);
    let first = rows(32_768);
    let size = FittedRows::new(first.clone()).bytes();
    assert_eq!(
        FittedRows::new([first, rows(32_768)].concat()).bytes(),
        2 * size
    );
}

fn options() -> BufferOptions {
    BufferOptions {
        commit_size: 1 << 20,
        max_size: 16 << 20,
        ..BufferOptions::default()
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

#[test]
fn table_properties_cannot_raise_server_limits_or_silently_disable_a_limit() {
    let opts = options();
    let policy = opts
        .for_table(&[
            ("lakeserve.ingest.batch-wait-ms".into(), " 0 ".into()),
            ("lakeserve.ingest.batch-bytes".into(), "8192".into()),
            ("lakeserve.ingest.batch-statements".into(), "20".into()),
            ("lakeserve.ingest.buffer-bytes".into(), "4096".into()),
            ("write.target-file-size-bytes".into(), "256".into()),
        ])
        .unwrap();
    assert_eq!(policy.wait, Some(Duration::ZERO));
    assert_eq!(policy.bytes, 4096);
    assert_eq!(policy.statements, 20);
    assert_eq!(policy.buffer_bytes, 4096);
    assert_eq!(
        opts.for_table(&[(
            "lakeserve.ingest.buffer-bytes".into(),
            usize::MAX.to_string()
        )])
        .unwrap(),
        opts.default_policy()
    );
    for (key, value) in [
        ("batch-wait-ms", "-1"),
        ("batch-wait-ms", "18446744073709551616"),
        ("batch-statements", "0"),
        ("batch-bytes", "1MiB"),
        ("buffer-bytes", "0"),
    ] {
        assert!(
            opts.for_table(&[(format!("lakeserve.ingest.{key}"), value.into())])
                .unwrap_err()
                .contains(key)
        );
    }
}

fn queue<A: Append<Error = Failed>>(
    buffer: &Buffer<A>,
    table: &TableKey,
    policy: crate::BatchPolicy,
    n: usize,
) -> tokio::task::JoinHandle<Result<crate::Committed, InsertError<Failed>>> {
    let (buffer, table) = (buffer.clone(), table.clone());
    tokio::spawn(async move {
        buffer
            .insert_with_policy(&table, policy, FittedRows::new(rows(n)), n as u64)
            .await
    })
}

#[tokio::test(start_paused = true)]
async fn losing_a_writer_after_publication_never_strands_or_replays_rows() {
    struct LoseReply(Fake);

    #[async_trait]
    impl Append for LoseReply {
        type Error = Failed;
        type Files = Vec<RecordBatch>;

        async fn write(
            &self,
            table: &TableKey,
            work: &Arc<Work>,
            batches: Vec<RecordBatch>,
            previous: Option<Self::Files>,
        ) -> Result<crate::Staged<Self::Files>, Failed> {
            self.0.write(table, work, batches, previous).await
        }

        async fn publish(
            &self,
            table: &TableKey,
            work: &Arc<Work>,
            files: Self::Files,
        ) -> Result<i64, Failed> {
            self.append(table, work, files).await
        }

        async fn append(
            &self,
            table: &TableKey,
            work: &Arc<Work>,
            batches: Vec<RecordBatch>,
        ) -> Result<i64, Failed> {
            let id = self.0.append(table, work, batches).await?;
            if id == 1 {
                panic!("lost the first reply after publishing the snapshot");
            }
            Ok(id)
        }
    }

    // A statement can also have pinned the old queue without enqueuing yet.
    #[derive(Clone, Default)]
    struct Stalled(Arc<std::sync::atomic::AtomicBool>);

    #[async_trait]
    impl Pressure for Stalled {
        fn current(&self, _: &TableKey) -> Option<InsertPressure> {
            self.0
                .load(Ordering::Relaxed)
                .then_some(InsertPressure::Reject {
                    retry_after: Duration::from_secs(1),
                })
        }

        async fn refresh(&self, table: &TableKey) -> InsertPressure {
            if self.current(table).is_some() {
                std::future::pending().await
            } else {
                InsertPressure::None
            }
        }
    }

    let fake = Fake::held();
    let stalled = Stalled::default();
    let buffer = Buffer::new(
        LoseReply(fake.clone()),
        Box::new(stalled.clone()),
        Box::new(Unreserved),
        options(),
    );
    let table = key("t");
    let policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(30)),
        statements: 2,
        ..options().default_policy()
    };
    let a = queue(&buffer, &table, policy, 1);
    settle().await;
    let b = queue(&buffer, &table, policy, 2);
    settle().await;
    let waiting = queue(&buffer, &table, policy, 3);
    settle().await;
    stalled.0.store(true, Ordering::Relaxed);
    let checking = queue(&buffer, &table, policy, 4);
    settle().await;
    assert_eq!(buffer.stats().statements, 3);
    fake.gate.add_permits(1);
    for active in [a, b] {
        assert!(matches!(
            active.await.unwrap(),
            Err(InsertError::CommitStateUnknown)
        ));
    }
    for unsubmitted in [waiting, checking] {
        assert!(matches!(
            unsubmitted.await.unwrap(),
            Err(InsertError::WriterStopped)
        ));
    }
    let stats = buffer.stats();
    assert_eq!(stats.failed_commits, 1);
    assert_eq!(stats.tables, 0);
    assert_eq!(stats.buffered_bytes, 0);
    stalled.0.store(false, Ordering::Relaxed);
    fake.gate.add_permits(1);
    assert_eq!(
        buffer.insert(&table, rows(5), 5).await.unwrap().snapshot_id,
        2
    );
    buffer.close().await;
    let seen = fake.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].rows, [1, 2]);
    assert_eq!(seen[1].rows, [5]);
}

#[tokio::test(start_paused = true)]
async fn the_first_arrival_starts_a_fixed_window_even_when_the_table_was_idle() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let table = key("t");
    let policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(2)),
        ..options().default_policy()
    };
    let start = Instant::now();
    let first = queue(&buffer, &table, policy, 1);
    settle().await;
    tokio::time::advance(Duration::from_millis(1900)).await;
    assert!(fake.seen().is_empty());
    let later = queue(&buffer, &table, policy, 2);
    assert_eq!(first.await.unwrap().unwrap(), later.await.unwrap().unwrap());
    assert_eq!(fake.seen()[0].started, start + Duration::from_secs(2));
    assert_eq!(buffer.stats().queue_time, Duration::from_secs(2));
    assert_eq!(buffer.stats().commit_time, fake.took);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_commit_uses_up_the_next_groups_wait() {
    let fake = Fake::held();
    let buffer = buffer(&fake, options());
    let table = key("t");
    let policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(2)),
        ..options().default_policy()
    };
    let first = queue(&buffer, &table, policy, 1);
    settle().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    settle().await;
    let second = queue(&buffer, &table, policy, 2);
    settle().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    fake.gate.add_permits(2);
    assert_ne!(
        first.await.unwrap().unwrap(),
        second.await.unwrap().unwrap()
    );
    let seen = fake.seen();
    assert_eq!(seen[0].ended, seen[1].started);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn either_size_or_statement_count_can_flush_a_group_and_neither_splits_a_statement() {
    for (bytes, statements) in [
        (usize::MAX, 2),
        (rows(1)[0].get_array_memory_size() + 1, usize::MAX),
    ] {
        let fake = Fake::new();
        let buffer = buffer(&fake, options());
        let table = key("t");
        let policy = crate::BatchPolicy {
            wait: Some(Duration::from_secs(60)),
            bytes,
            statements,
            ..options().default_policy()
        };
        let first = queue(&buffer, &table, policy, 1);
        settle().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        let now = Instant::now();
        let second = queue(&buffer, &table, policy, 100);
        assert_eq!(
            first.await.unwrap().unwrap(),
            second.await.unwrap().unwrap()
        );
        assert_eq!(fake.seen()[0].started, now);
        assert_eq!(fake.seen()[0].rows, vec![1, 100]);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn policy_and_schema_boundaries_drain_in_order_even_if_a_client_disconnects() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let mut table = key("t");
    let mut policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(3600)),
        ..options().default_policy()
    };
    let first = queue(&buffer, &table, policy, 1);
    settle().await;
    first.abort();
    let _ = first.await;
    let start = Instant::now();
    policy.statements = 7;
    let second = queue(&buffer, &table, policy, 2);
    settle().await;
    table.schema_id += 1;
    let third = queue(&buffer, &table, policy, 3);
    settle().await;
    // No timer or shutdown needed to drain the first two groups.
    second.await.unwrap().unwrap();
    assert!(!third.is_finished());
    buffer.close().await;
    third.await.unwrap().unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(
        fake.seen().into_iter().map(|s| s.rows).collect::<Vec<_>>(),
        vec![vec![1], vec![2], vec![3]]
    );
    assert_eq!(buffer.stats().buffered_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn the_table_limit_holds_through_commit_and_leaves_space_for_other_tables() {
    let fake = Fake::held();
    let size = rows(10)[0].get_array_memory_size();
    let opts = BufferOptions {
        max_size: size * 3,
        ..options()
    };
    let buffer = buffer(&fake, opts);
    let table = key("hot");
    let policy = opts
        .for_table(&[(
            "lakeserve.ingest.buffer-bytes".into(),
            (2 * size).to_string(),
        )])
        .unwrap();
    let first = queue(&buffer, &table, policy, 10);
    settle().await;
    let second = queue(&buffer, &table, policy, 10);
    settle().await;
    assert!(matches!(
        buffer
            .insert_with_policy(&table, policy, FittedRows::new(rows(10)), 10)
            .await,
        Err(InsertError::Busy {
            reason: Busy::TableMemory,
            ..
        })
    ));
    let other = queue(&buffer, &key("other"), opts.default_policy(), 10);
    settle().await;
    assert_eq!(buffer.stats().buffered_bytes, 3 * size);
    assert_eq!(buffer.stats().table_full, 1);
    assert!(matches!(
        buffer.insert(&key("third"), rows(1), 1).await,
        Err(InsertError::Busy {
            reason: Busy::Memory,
            ..
        })
    ));
    fake.gate.add_permits(4);
    for task in [first, second, other] {
        task.await.unwrap().unwrap();
    }
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer
        .insert_with_policy(&table, policy, FittedRows::new(rows(10)), 10)
        .await
        .unwrap();
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn pressure_extends_a_tables_wait_but_shutdown_still_drains_it() {
    let fake = Fake::new();
    let pressure = Set::default();
    *pressure.0.lock().unwrap() = Some(InsertPressure::Slow {
        extra_interval: Duration::from_secs(5),
    });
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(pressure),
        Box::new(Unreserved),
        options(),
    );
    let table = key("t");
    let policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(1)),
        ..options().default_policy()
    };
    for _ in 0..2 {
        buffer
            .insert_with_policy(&table, policy, FittedRows::new(rows(1)), 1)
            .await
            .unwrap();
    }
    let seen = fake.seen();
    assert_eq!(seen[1].started - seen[0].ended, Duration::from_secs(6));
    // A busy table that always hits its size threshold still backs off.
    let full = crate::BatchPolicy { bytes: 1, ..policy };
    buffer
        .insert_with_policy(&table, full, FittedRows::new(rows(1)), 1)
        .await
        .unwrap();
    assert_eq!(
        fake.seen()[2].started - seen[1].ended,
        Duration::from_secs(5)
    );
    let last = queue(&buffer, &table, policy, 1);
    settle().await;
    buffer.close().await;
    last.await.unwrap().unwrap();
    let seen = fake.seen();
    assert_eq!(seen[3].started, seen[2].ended);
}

/// Force a scheduler turn between arrivals while the same table is waiting. This exercises
/// the cost of admission and waking a commit task independently of the catalog and Parquet.
#[tokio::test(start_paused = true)]
#[ignore = "reports the cost of filling a group with one-row statements"]
async fn queue_cost() {
    for n in [64, 1024, 4096, 16384] {
        for _ in 0..5 {
            let fake = Fake::new();
            let buffer = buffer(
                &fake,
                BufferOptions {
                    interval: Duration::from_secs(60),
                    commit_size: 64 << 20,
                    ..options()
                },
            );
            let table = key("events");
            let one = rows(1);
            buffer.insert(&table, one.clone(), 1).await.unwrap();
            let mut tasks = Vec::with_capacity(n);
            let start = std::time::Instant::now();
            for _ in 0..n {
                let (buffer, table, one) = (buffer.clone(), table.clone(), one.clone());
                tasks.push(tokio::spawn(
                    async move { buffer.insert(&table, one, 1).await },
                ));
                tokio::task::yield_now().await;
            }
            settle().await;
            let queued = start.elapsed();
            assert_eq!(buffer.stats().statements, n as u64 + 1);
            buffer.close().await;
            for task in tasks {
                assert_eq!(task.await.unwrap().unwrap().snapshot_id, 2);
            }
            let total = start.elapsed();
            println!("queue,{n},{},{}", queued.as_micros(), total.as_micros());
            assert_eq!(buffer.stats().buffered_bytes, 0);
            assert_eq!(buffer.stats().commits, 2);
        }
    }
}

/// The queue and the table registry use separate locks. Closing while inserts are crossing
/// that boundary must leave each caller either refused or in exactly one finished commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_races_with_enqueues_without_stranding_a_statement_or_reservation() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let tables = [key("a"), key("b"), key("c")];
    let policy = crate::BatchPolicy {
        wait: Some(Duration::from_secs(60)),
        statements: 16,
        ..options().default_policy()
    };
    let mut inserts = Vec::new();
    for n in 1..=512 {
        inserts.push(queue(&buffer, &tables[n % tables.len()], policy, n));
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        while buffer.stats().statements < 32 {
            tokio::task::yield_now().await;
        }
        buffer.close().await;
        let mut answered = vec![];
        for (index, insert) in inserts.into_iter().enumerate() {
            match insert.await.unwrap() {
                Ok(_) => answered.push(index + 1),
                Err(InsertError::Closed) => {}
                other => panic!("{other:?}"),
            }
        }
        let mut written: Vec<_> = fake.seen().into_iter().flat_map(|seen| seen.rows).collect();
        written.sort_unstable();
        assert_eq!(written, answered);
        assert_eq!(written.len() as u64, buffer.stats().statements);
        assert_eq!(buffer.stats().buffered_bytes, 0);
        assert_eq!(buffer.stats().tables, 0);
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn full_groups_still_back_off_without_a_table_timer() {
    let fake = Fake::new();
    let pressure = Set::default();
    *pressure.0.lock().unwrap() = Some(InsertPressure::Slow {
        extra_interval: Duration::from_secs(2),
    });
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(pressure),
        Box::new(Unreserved),
        options(),
    );
    let table = key("t");
    for (bytes, statements) in [(1, usize::MAX), (usize::MAX, 1)] {
        let policy = crate::BatchPolicy {
            bytes,
            statements,
            ..options().default_policy()
        };
        for _ in 0..2 {
            buffer
                .insert_with_policy(&table, policy, FittedRows::new(rows(1)), 1)
                .await
                .unwrap();
        }
    }
    let seen = fake.seen();
    assert_eq!(seen.len(), 4);
    for pair in seen.windows(2) {
        assert_eq!(pair[1].started - pair[0].ended, Duration::from_secs(2));
    }
    buffer.close().await;
}

fn early_writer(wait: u64) -> crate::BatchPolicy {
    options()
        .for_table(&[
            ("lakeserve.ingest.write-bytes".into(), "1".into()),
            ("lakeserve.ingest.batch-wait-ms".into(), wait.to_string()),
        ])
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn prepared_rows_release_credit_and_wait_for_one_snapshot_at_the_original_deadline() {
    let fake = Fake {
        slots: Arc::new(Semaphore::new(1)),
        ..Fake::new()
    };
    let buffer = buffer(&fake, options());
    let table = key("events");
    let start = Instant::now();
    let mut policy = early_writer(500);
    let input = FittedRows::new(rows(20_000)).bytes();
    policy.buffer_bytes = input + 1024;
    let a = queue(&buffer, &table, policy, 20_000);
    settle().await;
    assert_eq!(buffer.stats().writer_jobs, 1);
    assert_eq!(fake.slots.available_permits(), 1);
    assert!((1..1024).contains(&buffer.stats().buffered_bytes));
    assert!(!a.is_finished());
    tokio::time::advance(Duration::from_millis(490)).await;
    let b = queue(&buffer, &table, policy, 20_000);
    settle().await;
    assert_eq!(buffer.stats().writer_jobs, 2);
    assert_eq!(fake.slots.available_permits(), 1);
    assert!(!b.is_finished());
    assert_eq!(a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
    assert_eq!(fake.seen()[0].started, start + Duration::from_millis(500));
    assert_eq!(fake.seen()[0].rows, vec![20_000; 2]);
    assert_eq!(buffer.stats().combined_commits, 1);
    assert_eq!(buffer.stats().staged_commits, 1);
    assert_eq!(buffer.stats().collection_time, Duration::from_millis(500));
    assert_eq!(fake.admissions.load(Ordering::Relaxed), 3);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn hard_publication_limits_include_completed_jobs_and_the_partial_tail() {
    for by_count in [true, false] {
        let fake = Fake::new();
        let buffer = buffer(&fake, options());
        let table = key("events");
        let mut policy = early_writer(60_000);
        let full = FittedRows::new(rows(4096)).bytes();
        policy.write_bytes = Some(full);
        if by_count {
            policy.statements = 2;
        } else {
            policy.bytes = full + 1;
        }
        let start = Instant::now();
        let a = queue(&buffer, &table, policy, 4096);
        settle().await;
        assert_eq!(buffer.stats().writer_jobs, 1);
        let b = queue(&buffer, &table, policy, 1);
        assert_eq!(a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
        assert_eq!(fake.seen()[0].started, start);
        assert_eq!(fake.seen()[0].rows, vec![4096, 1]);
        assert_eq!(buffer.stats().buffered_bytes, 0);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn closing_and_schema_changes_do_not_strand_or_mix_prepared_files() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let mut table = key("events");
    let policy = early_writer(60_000);
    let start = Instant::now();
    let a = queue(&buffer, &table, policy, 512);
    settle().await;
    a.abort();
    let _ = a.await;
    assert_eq!(buffer.stats().writer_jobs, 1);
    table.schema_id += 1;
    let b = queue(&buffer, &table, policy, 256);
    settle().await;
    tokio::time::advance(fake.took).await;
    settle().await;
    assert_eq!(buffer.stats().writer_jobs, 2);
    buffer.close().await;
    assert_eq!(b.await.unwrap().unwrap().snapshot_id, 2);
    assert_eq!(
        fake.seen().into_iter().map(|s| s.rows).collect::<Vec<_>>(),
        vec![vec![512], vec![256]]
    );
    assert_eq!(buffer.stats().buffered_bytes, 0);
    assert_eq!(start.elapsed(), fake.took * 2);
}

#[tokio::test(start_paused = true)]
async fn publication_failure_is_shared_by_all_writers_and_releases_credit() {
    let fake = Fake::new();
    *fake.fail.lock().unwrap() = Some("unknown outcome".into());
    let buffer = buffer(&fake, options());
    let table = key("events");
    let policy = early_writer(500);
    let a = queue(&buffer, &table, policy, 512);
    settle().await;
    let b = queue(&buffer, &table, policy, 256);
    for handle in [a, b] {
        assert!(
            matches!(handle.await.unwrap(), Err(InsertError::Commit(e)) if e.0=="unknown outcome")
        );
    }
    assert_eq!(buffer.stats().writer_jobs, 2);
    assert_eq!(buffer.stats().failed_commits, 1);
    assert_eq!(buffer.stats().staged_commits, 0);
    assert_eq!(buffer.stats().commits, 0);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    assert_eq!(fake.seen().len(), 1);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn sustained_work_is_bounded_even_if_the_deadline_is_far_away() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let table = key("events");
    let policy = early_writer(60_000);
    let mut clients = Vec::new();
    for _ in 0..8 {
        clients.push(queue(&buffer, &table, policy, 100));
        settle().await;
    }
    let start = Instant::now();
    for request in clients {
        assert_eq!(request.await.unwrap().unwrap().snapshot_id, 1);
    }
    assert_eq!(start.elapsed(), fake.took);
    assert_eq!(buffer.stats().writer_jobs, 8);
    assert_eq!(buffer.stats().staged_files, 8);
    assert_eq!(buffer.stats().combined_commits, 1);
    buffer.close().await;
}

#[test]
fn explicit_batch_controls_preserve_their_existing_flush_behavior() {
    let opts = BufferOptions {
        adaptive: true,
        ..options()
    };
    assert_eq!(opts.default_policy().write_bytes, None);
    let immediate = BufferOptions {
        commit_size: 0,
        ..opts
    };
    assert_eq!(immediate.default_policy().write_bytes, Some(0));
    for (name, value) in [
        ("batch-bytes", "8192"),
        ("batch-wait-ms", "0"),
        ("batch-statements", "1"),
        ("write-bytes", "0"),
    ] {
        let policy = opts
            .for_table(&[(format!("lakeserve.ingest.{name}"), value.into())])
            .unwrap();
        assert_eq!(policy.write_bytes, Some(0));
    }
    assert!(
        opts.for_table(&[("lakeserve.ingest.write-bytes".into(), "-1".into())])
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn overlapping_full_groups_keep_single_job_commits_by_default_and_with_a_table_opt_out() {
    let opts = BufferOptions {
        commit_size: FittedRows::new(rows(500)).bytes(),
        ..BufferOptions::default()
    };
    let enabled = BufferOptions {
        adaptive: true,
        ..opts
    };
    let opt_out = [("lakeserve.ingest.write-bytes".into(), "0".into())];
    for (opts, policy) in [
        (opts, opts.for_table(&[]).unwrap()),
        (enabled, enabled.for_table(&opt_out).unwrap()),
    ] {
        let fake = Fake {
            write_delay: Duration::from_millis(25),
            ..Fake::new()
        };
        let buffer = buffer(&fake, opts);
        let table = key("events");
        let first = queue(&buffer, &table, policy, 1024);
        settle().await;
        let a = queue(&buffer, &table, policy, 500);
        assert_eq!(first.await.unwrap().unwrap().snapshot_id, 1);
        settle().await;
        let start = Instant::now();
        let b = queue(&buffer, &table, policy, 600);
        assert_eq!(a.await.unwrap().unwrap().snapshot_id, 2);
        assert_eq!(b.await.unwrap().unwrap().snapshot_id, 3);
        assert_eq!(start.elapsed(), fake.took * 2);
        assert_eq!(buffer.stats().writer_jobs, 0);
        assert_eq!(buffer.stats().buffered_bytes, 0);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn automatic_staging_combines_overlapping_writes_but_never_waits_for_an_empty_queue() {
    let fake = Fake {
        write_delay: Duration::from_millis(25),
        ..Fake::new()
    };
    let opts = BufferOptions {
        adaptive: true,
        commit_size: FittedRows::new(rows(500)).bytes(),
        ..options()
    };
    let policy = opts.default_policy();
    let buffer = buffer(&fake, opts);
    let table = key("events");
    let first = queue(&buffer, &table, policy, 1024);
    settle().await;
    let a = queue(&buffer, &table, policy, 500);
    assert_eq!(first.await.unwrap().unwrap().snapshot_id, 1);
    settle().await;
    let start = Instant::now();
    let b = queue(&buffer, &table, policy, 600);
    assert_eq!(a.await.unwrap().unwrap().snapshot_id, 2);
    assert_eq!(b.await.unwrap().unwrap().snapshot_id, 2);
    assert_eq!(start.elapsed(), fake.write_delay * 2 + fake.took);
    assert_eq!(fake.seen()[1].rows, vec![500, 600]);
    assert_eq!(buffer.stats().writer_jobs, 2);
    assert_eq!(buffer.stats().combined_commits, 1);
    // No independent work arrived during the publication. The next full
    // insert can commit immediately without even a second admission.
    tokio::time::advance(Duration::from_millis(1)).await;
    let start = Instant::now();
    let c = queue(&buffer, &table, policy, 512);
    assert_eq!(c.await.unwrap().unwrap().snapshot_id, 3);
    assert_eq!(start.elapsed(), fake.took);
    assert_eq!(buffer.stats().writer_jobs, 2);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn failed_second_writer_aborts_its_predecessor_but_leaves_the_table_usable() {
    let fake = Fake {
        fail_writer: Some(2),
        ..Fake::new()
    };
    let buffer = buffer(&fake, options());
    let table = key("events");
    let mut policy = early_writer(500);
    let a = queue(&buffer, &table, policy, 512);
    settle().await;
    let b = queue(&buffer, &table, policy, 128);
    for handle in [a, b] {
        assert!(
            matches!(handle.await.unwrap(), Err(InsertError::Commit(e)) if e.0=="writer failed")
        );
    }
    assert_eq!(buffer.stats().buffered_bytes, 0);
    assert_eq!(buffer.stats().failed_commits, 1);
    assert_eq!(buffer.stats().writer_jobs, 1);
    assert!(fake.seen().is_empty());
    policy.statements = 1;
    assert_eq!(
        queue(&buffer, &table, policy, 10)
            .await
            .unwrap()
            .unwrap()
            .snapshot_id,
        1
    );
    assert_eq!(fake.seen()[0].rows, vec![10]);
    buffer.close().await;
}

#[test]
fn tables_can_opt_into_early_writing_with_the_default_server_settings() {
    let opts = BufferOptions::default();
    assert!(!opts.adaptive);
    assert_eq!(opts.for_table(&[]).unwrap().write_bytes, Some(0));
    let policy = opts
        .for_table(&[
            ("lakeserve.ingest.write-bytes".into(), "2048".into()),
            ("lakeserve.ingest.buffer-bytes".into(), "4096".into()),
            ("lakeserve.ingest.batch-bytes".into(), "8192".into()),
        ])
        .unwrap();
    assert_eq!(policy.write_threshold(), 2048);
    assert_eq!(policy.wait, Some(opts.interval));
    assert_eq!(policy.buffer_bytes, 4096);
    assert_eq!(policy.bytes, 8192);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_tail_cannot_hold_up_a_full_automatic_writer() {
    for count in 0..=2 {
        let fake = Fake {
            write_delay: Duration::from_millis(25),
            ..Fake::new()
        };
        let opts = BufferOptions {
            adaptive: true,
            commit_size: FittedRows::new(rows(500)).bytes(),
            ..options()
        };
        let policy = opts.default_policy();
        let buffer = buffer(&fake, opts);
        let table = key("t");
        let first = queue(&buffer, &table, policy, 500);
        settle().await;
        let full = queue(&buffer, &table, policy, 500);
        first.await.unwrap().unwrap();
        settle().await;
        let start = Instant::now();
        let mut tail = vec![];
        for _ in 0..count {
            tokio::time::advance(Duration::from_millis(10)).await;
            tail.push(queue(&buffer, &table, policy, 10));
            settle().await;
        }
        assert_eq!(full.await.unwrap().unwrap().snapshot_id, 2);
        // With two arrivals, at 10 and 20 ms, the quiet gap expires
        // at 50 ms. With one or none the writer publishes as soon as it finishes.
        let wait = if count == 2 {
            Duration::from_millis(50)
        } else {
            fake.write_delay
        };
        assert_eq!(start.elapsed(), wait + fake.took);
        let published = Instant::now();
        for request in tail {
            assert_eq!(request.await.unwrap().unwrap().snapshot_id, 3);
            assert_eq!(published.elapsed(), opts.interval + fake.took);
        }
        assert_eq!(buffer.stats().writer_jobs, 1);
        assert_eq!(buffer.stats().combined_commits, 0);
        assert_eq!(buffer.stats().buffered_bytes, 0);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_shorter_quiet_gap_can_end_collection_before_the_first_alarm() {
    let fake = Fake {
        write_delay: Duration::from_millis(25),
        ..Fake::new()
    };
    let opts = BufferOptions {
        adaptive: true,
        commit_size: FittedRows::new(rows(500)).bytes(),
        ..options()
    };
    let policy = opts.default_policy();
    let buffer = buffer(&fake, opts);
    let table = key("events");
    let first = queue(&buffer, &table, policy, 500);
    settle().await;
    let full = queue(&buffer, &table, policy, 500);
    first.await.unwrap().unwrap();
    settle().await;
    let start = Instant::now();
    // At writer completion (25 ms) the first two arrivals, 20 ms apart,
    // suggest a quiet deadline of 72 ms. A burst at 26 ms shortens the
    // mean gap to 4 ms. The full job should publish at 38 ms.
    let mut tail = Vec::new();
    for pause in [2, 20, 4, 0, 0, 0, 0] {
        tokio::time::advance(Duration::from_millis(pause)).await;
        tail.push(queue(&buffer, &table, policy, 10));
        settle().await;
    }
    assert_eq!(full.await.unwrap().unwrap().snapshot_id, 2);
    assert_eq!(fake.seen()[1].started, start + Duration::from_millis(38));
    buffer.close().await;
    for request in tail {
        assert_eq!(request.await.unwrap().unwrap().snapshot_id, 3);
    }
    assert_eq!(buffer.stats().buffered_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn continued_arrivals_cannot_move_the_automatic_deadline() {
    let fake = Fake {
        write_delay: Duration::from_millis(25),
        ..Fake::new()
    };
    let opts = BufferOptions {
        adaptive: true,
        interval: Duration::from_millis(120),
        commit_size: FittedRows::new(rows(500)).bytes(),
        ..options()
    };
    let buffer = buffer(&fake, opts);
    let policy = opts.default_policy();
    let table = key("events");
    let first = queue(&buffer, &table, policy, 500);
    settle().await;
    let start = Instant::now();
    let full = queue(&buffer, &table, policy, 500);
    first.await.unwrap().unwrap();
    settle().await;
    let mut tail = Vec::new();
    for _ in 0..4 {
        tokio::time::advance(Duration::from_millis(10)).await;
        tail.push(queue(&buffer, &table, policy, 10));
        settle().await;
        assert!(!full.is_finished());
    }
    // The last insert arrived at 50 ms. The quiet gap would allow waiting
    // until 80 ms, but the clock started before the first commit finished.
    assert_eq!(full.await.unwrap().unwrap().snapshot_id, 2);
    assert_eq!(fake.seen()[1].started, start + Duration::from_millis(60));
    assert_eq!(fake.seen()[1].rows, vec![500]);
    for request in tail {
        assert_eq!(request.await.unwrap().unwrap().snapshot_id, 3);
    }
    assert_eq!(fake.seen()[2].rows, vec![10; 4]);
    assert_eq!(buffer.stats().writer_jobs, 1);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_burst_stops_coalescing_at_half_the_table_limit() {
    let fake = Fake::new();
    let one = FittedRows::new(rows(100)).bytes();
    let opts = BufferOptions {
        adaptive: true,
        commit_size: 2 * one,
        max_size: 16 * one,
        ..options()
    };
    let mut policy = opts.default_policy();
    policy.buffer_bytes = 8 * one;
    let table = key("t");
    let buffer = buffer(&fake, opts);
    queue(&buffer, &table, policy, 10).await.unwrap().unwrap();
    let start = Instant::now();
    let mut clients = vec![];
    for _ in 0..4 {
        clients.push(queue(&buffer, &table, policy, 100));
        settle().await;
    }
    for request in clients {
        assert_eq!(request.await.unwrap().unwrap().snapshot_id, 2);
    }
    assert_eq!(fake.seen()[1].started, start);
    assert_eq!(fake.seen()[1].rows, vec![100; 4]);
    assert_eq!(buffer.stats().writer_jobs, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn a_burst_checks_the_space_left_by_other_tables() {
    for occupied in [false, true] {
        let fake = Fake::new();
        let one = FittedRows::new(rows(100)).bytes();
        let opts = BufferOptions {
            adaptive: true,
            commit_size: 2 * one,
            max_size: 8 * one,
            ..options()
        };
        let buffer = buffer(&fake, opts);
        let table = key("events");
        let policy = opts.default_policy();
        queue(&buffer, &table, policy, 10).await.unwrap().unwrap();
        let mut waiting = Vec::new();
        if occupied {
            let other = key("other");
            let slow = opts
                .for_table(&[
                    ("lakeserve.ingest.batch-wait-ms".into(), "1000".into()),
                    ("lakeserve.ingest.batch-bytes".into(), (4 * one).to_string()),
                ])
                .unwrap();
            waiting.push(queue(&buffer, &other, slow, 100));
            waiting.push(queue(&buffer, &other, slow, 100));
            settle().await;
            assert_eq!(buffer.stats().buffered_bytes, 2 * one);
        }
        let start = Instant::now();
        let a = queue(&buffer, &table, policy, 100);
        let b = queue(&buffer, &table, policy, 100);
        for request in [a, b] {
            assert_eq!(request.await.unwrap().unwrap().snapshot_id, 2);
        }
        let delay = if occupied { 0 } else { 2 };
        assert_eq!(fake.seen()[1].started, start + Duration::from_millis(delay));
        assert!(waiting.iter().all(|request| !request.is_finished()));
        buffer.close().await;
        for request in waiting {
            assert_eq!(request.await.unwrap().unwrap().snapshot_id, 3);
        }
        assert_eq!(buffer.stats().buffered_bytes, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn file_pressure_never_turns_a_writer_trigger_into_a_publication_trigger() {
    let fake = Fake::new();
    let pressure = Set::default();
    let extra = Duration::from_millis(100);
    *pressure.0.lock().unwrap() = Some(InsertPressure::Slow {
        extra_interval: extra,
    });
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(pressure),
        Box::new(Unreserved),
        options(),
    );
    let table = key("events");
    buffer.insert(&table, rows(1), 1).await.unwrap();
    let start = Instant::now();
    let mut policy = early_writer(500);
    queue(&buffer, &table, policy, 100).await.unwrap().unwrap();
    assert_eq!(
        fake.seen()[1].started,
        start + Duration::from_millis(500) + extra
    );
    policy.statements = 2;
    let start = Instant::now();
    let a = queue(&buffer, &table, policy, 100);
    settle().await;
    let b = queue(&buffer, &table, policy, 100);
    assert_eq!(a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
    assert_eq!(fake.seen()[2].started, start + extra);
    assert_eq!(buffer.stats().writer_jobs, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn oversized_writer_output_cannot_wait_for_another_job_without_credit() {
    let input = FittedRows::new(rows(10)).bytes();
    let fake = Fake {
        slots: Arc::new(Semaphore::new(1)),
        descriptor_bytes: input * 2,
        ..Fake::new()
    };
    let table = key("events");
    for limit in [input, input * 4] {
        let before = fake.admissions.load(Ordering::Relaxed);
        let mut policy = early_writer(60_000);
        policy.buffer_bytes = limit;
        // Exercise the per-table limit and then the global pool refusal.
        let buffer = Buffer::new(
            fake.clone(),
            Box::new(NoPressure),
            Box::new(Limited(Mutex::new(input))),
            options(),
        );
        let start = Instant::now();
        for _ in 0..2 {
            queue(&buffer, &table, policy, 10).await.unwrap().unwrap();
            assert_eq!(buffer.stats().buffered_bytes, 0);
        }
        assert_eq!(buffer.stats().writer_jobs, 2);
        assert_eq!(fake.admissions.load(Ordering::Relaxed) - before, 2);
        assert_eq!(fake.slots.available_permits(), 1);
        assert_eq!(start.elapsed(), fake.took * 2);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_large_fanout_publishes_its_whole_writer_immediately() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let table = key("events");
    let start = Instant::now();
    let batches: Vec<_> = (0..1025).flat_map(|_| rows(1)).collect();
    buffer
        .insert_with_policy(&table, early_writer(60_000), FittedRows::new(batches), 1025)
        .await
        .unwrap();
    assert_eq!(fake.seen()[0].rows, vec![1; 1025]);
    assert_eq!(buffer.stats().staged_files, 1025);
    assert_eq!(start.elapsed(), fake.took);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn an_upload_trades_its_credit_for_rows_even_in_a_full_pool() {
    let fake = Fake::held();
    let table = key("t");
    let rows = FittedRows::new(rows(32));
    let bytes = rows.bytes();
    let options = BufferOptions {
        max_size: bytes,
        ..options()
    };
    let policy = options.default_policy();
    let buffer = Buffer::new(
        fake.clone(),
        Box::new(NoPressure),
        Box::new(Limited(Mutex::new(bytes))),
        options,
    );
    let mut input = buffer.begin_input(&table, policy, bytes).unwrap();
    // The queue and the work identity must stay pinned across slow uploads.
    let before = buffer.work(&table).unwrap();
    tokio::time::advance(options.idle * 2).await;
    settle().await;
    assert!(Arc::ptr_eq(&before, &buffer.work(&table).unwrap()));
    assert!(matches!(
        buffer.begin_input(&key("other"), policy, 1),
        Err(InsertError::Busy {
            reason: Busy::Memory,
            ..
        })
    ));
    // A shared buffer needs no second reservation.
    input.resize(bytes, 0).unwrap();
    let waiting = tokio::spawn(input.insert(policy, rows, 32));
    settle().await;
    assert_eq!(buffer.stats().statements, 1);
    waiting.abort();
    settle().await;
    assert_eq!(buffer.stats().buffered_bytes, bytes);
    fake.gate.add_permits(1);
    settle().await;
    tokio::time::advance(fake.took).await;
    settle().await;
    assert_eq!(buffer.stats().buffered_bytes, 0);
    assert_eq!(buffer.stats().commits, 1);
    buffer.close().await;
}

#[tokio::test(start_paused = true)]
async fn refused_expansion_rolls_back_and_cancellation_returns_both_charges() {
    let fake = Fake::new();
    let policy = options().default_policy();
    let buffer = Buffer::new(
        fake,
        Box::new(NoPressure),
        Box::new(Limited(Mutex::new(100))),
        options(),
    );
    let table = key("events");
    let mut input = buffer.begin_input(&table, policy, 20).unwrap();
    input.resize(40, 20).unwrap();
    assert_eq!(buffer.stats().buffered_bytes, 40);
    assert_eq!(buffer.stats().overlap_bytes, 20);
    // A failed growth must preserve both old charges.
    assert!(matches!(
        input.resize(70, 40),
        Err(InsertError::Busy {
            reason: Busy::Memory,
            ..
        })
    ));
    assert_eq!(buffer.stats().buffered_bytes, 40);
    assert_eq!(buffer.stats().overlap_bytes, 20);
    input.resize(60, 40).unwrap();
    // A conversion can retain both allocations (e.g. IPC with mixed
    // compression). Transfer credit even when no fresh bytes are available.
    input.resize(100, 0).unwrap();
    assert_eq!(buffer.stats().buffered_bytes, 100);
    assert_eq!(buffer.stats().overlap_bytes, 0);
    input.resize(60, 40).unwrap();
    drop(input);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    assert_eq!(buffer.stats().overlap_bytes, 0);
    let mut remaining = buffer.begin_input(&table, policy, 100).unwrap();
    buffer.close().await;
    assert!(matches!(remaining.resize(50, 0), Err(InsertError::Closed)));
    drop(remaining);
    assert_eq!(buffer.stats().buffered_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn slow_inputs_observe_table_shares_and_policy_changes_before_enqueue() {
    let fake = Fake::new();
    let buffer = buffer(&fake, options());
    let table = key("hot");
    let fitted = FittedRows::new(rows(16));
    let bytes = fitted.bytes();
    let mut policy = options().default_policy();
    policy.buffer_bytes = bytes * 2;
    let first = buffer.begin_input(&table, policy, bytes).unwrap();
    let mut second = buffer.begin_input(&table, policy, bytes).unwrap();
    assert!(matches!(
        second.resize(bytes + 1, 0),
        Err(InsertError::Busy {
            reason: Busy::TableMemory,
            ..
        })
    ));
    buffer.insert(&key("cold"), rows(16), 16).await.unwrap();
    policy.buffer_bytes = bytes;
    assert!(matches!(
        first.insert(policy, fitted, 16).await,
        Err(InsertError::Busy {
            reason: Busy::TableMemory,
            ..
        })
    ));
    assert_eq!(buffer.stats().table_full, 2);
    assert_eq!(buffer.stats().statements, 1);
    drop(second);
    assert_eq!(buffer.stats().buffered_bytes, 0);
    buffer.close().await;
}

#[test]
fn writer_target_accounts_for_compression_fanout_and_headroom() {
    let mut policy = BufferOptions {
        adaptive: true,
        commit_size: 100,
        max_size: 800,
        ..options()
    }
    .default_policy();
    // At the same encoded size a single file is healthy, two are small.
    assert_eq!(policy.writer_target(100, 1, 120, Some(100)), 100);
    assert_eq!(policy.writer_target(100, 2, 120, Some(100)), 167);
    // A full file followed by a short tail can have the same mean.
    assert_eq!(policy.writer_target(100, 2, 120, None), 100);
    assert_eq!(early_writer(500).writer_target(100, 2, 120, Some(100)), 1);
    assert_eq!(policy.writer_target(100, 2, 150, Some(100)), 100);
    assert_eq!(policy.writer_target(100, 1, 1, Some(100)), 200);
    assert_eq!(
        policy.writer_target(usize::MAX, usize::MAX, 1, Some(u64::MAX)),
        200
    );
    for (files, size, target) in [(0, 1, 100), (1, 0, 100), (1, 1, 0)] {
        assert_eq!(policy.writer_target(100, files, size, Some(target)), 100);
    }
    policy.buffer_bytes = 320;
    assert_eq!(policy.writer_target(100, 2, 120, Some(100)), 160);
    policy.buffer_bytes = 150;
    assert_eq!(policy.writer_target(100, 2, 120, Some(100)), 100);
}

#[tokio::test(start_paused = true)]
async fn small_files_can_grow_a_full_second_writer_without_holding_a_permit() {
    let one = FittedRows::new(rows(100)).bytes();
    let ms = Duration::from_millis;
    // One successful extension, one stalled burst, and three reasons to
    // proceed immediately: healthy files, a short window or a live upload.
    for (file_size, interval, upload, more, delay) in [
        (10, 500, false, true, 3),
        (10, 500, false, false, 5),
        (75, 500, false, false, 0),
        (10, 50, false, false, 0),
        (10, 500, true, false, 0),
    ] {
        let fake = Fake {
            slots: Arc::new(Semaphore::new(1)),
            write_delay: ms(20),
            file_size,
            file_target: 100,
            ..Fake::new()
        };
        let opts = BufferOptions {
            adaptive: true,
            commit_size: 2 * one,
            interval: ms(interval),
            ..options()
        };
        let mut policy = opts.default_policy();
        policy.buffer_bytes = 10 * one;
        let buffer = buffer(&fake, opts);
        let table = key("events");
        let first = queue(&buffer, &table, policy, 250);
        settle().await;
        let full = queue(&buffer, &table, policy, 250);
        first.await.unwrap().unwrap();
        settle().await;
        let start = Instant::now();
        let held = upload.then(|| buffer.begin_input(&table, policy, 3 * one).unwrap());
        let mut tail = Vec::new();
        // Two producers fill the base trigger just before the first writer
        // finishes. A short window only has time for the write itself.
        for at in [17, 19] {
            tokio::time::sleep_until(start + ms(at)).await;
            tail.push(queue(&buffer, &table, policy, 100));
            settle().await;
        }
        tokio::time::sleep_until(start + ms(20)).await;
        settle().await;
        assert_eq!(fake.slots.available_permits(), usize::from(delay > 0));
        if more {
            for at in [21, 23] {
                tokio::time::sleep_until(start + ms(at)).await;
                tail.push(queue(&buffer, &table, policy, 100));
                settle().await;
            }
            assert_eq!(fake.slots.available_permits(), 0);
        }
        let expected = tail.len();
        assert_eq!(full.await.unwrap().unwrap().snapshot_id, 2);
        assert_eq!(start.elapsed(), ms(50 + delay));
        for request in tail {
            assert_eq!(request.await.unwrap().unwrap().snapshot_id, 2);
        }
        drop(held);
        let stats = buffer.stats();
        assert_eq!(stats.combined_commits, 1);
        assert_eq!(stats.staged_files, 1 + expected as u64);
        assert_eq!(stats.staged_data_bytes, file_size * stats.staged_files);
        assert_eq!(
            stats.staged_input_bytes,
            (FittedRows::new(rows(250)).bytes() + expected * one) as u64
        );
        assert_eq!(stats.buffered_bytes, 0);
        buffer.close().await;
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_successful_publication_can_advise_its_compatible_successor() {
    let ms = Duration::from_millis;
    for (fail, new_schema, gap, wait) in [
        (false, false, 4, 11),
        (true, false, 4, 2),
        (false, true, 4, 2),
        (false, false, 7, 2),
    ] {
        let fake = Fake {
            write_delay: ms(10),
            file_size: 10,
            file_target: 100,
            ..Fake::new()
        };
        let opts = BufferOptions {
            adaptive: true,
            commit_size: 2 * FittedRows::new(rows(100)).bytes(),
            ..options()
        };
        let policy = opts.default_policy();
        let buffer = buffer(&fake, opts);
        let mut table = key("events");
        let first = queue(&buffer, &table, policy, 250);
        settle().await;
        let full = queue(&buffer, &table, policy, 250);
        first.await.unwrap().unwrap();
        settle().await;
        let start = Instant::now();
        if fail {
            *fake.fail.lock().unwrap() = Some("publication failed".into());
        }
        if new_schema {
            table.schema_id += 1;
        }
        // Both arrivals overlap publication. Three 4 ms gaps fit in the
        // 20 ms burst, three 7 ms gaps do not. One ms has already elapsed.
        tokio::time::sleep_until(start + ms(19 - gap)).await;
        let a = queue(&buffer, &table, policy, 100);
        settle().await;
        tokio::time::sleep_until(start + ms(19)).await;
        let b = queue(&buffer, &table, policy, 100);
        settle().await;
        assert_eq!(full.await.unwrap().is_err(), fail);
        *fake.fail.lock().unwrap() = None;
        assert_eq!(a.await.unwrap().unwrap(), b.await.unwrap().unwrap());
        let seen = fake.seen();
        assert_eq!(seen[2].started - seen[1].ended, ms(wait) + fake.write_delay);
        assert_eq!(buffer.stats().buffered_bytes, 0);
        buffer.close().await;
    }
}
