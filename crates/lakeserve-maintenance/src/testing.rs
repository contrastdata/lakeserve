//! Test doubles: a model of an Iceberg table that carries out procedure calls the way the
//! procedures are specified, and a backend over a set of such tables.
//!
//! The model reads only what a real procedure would get: the rendered [`ProcedureCall`],
//! never the [`Action`]'s own fields.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use rand::RngExt;
use rand::rngs::StdRng;
use tokio::time::Instant;

use crate::action::{
    Action, Argument, EXPIRE_SNAPSHOTS, OPTION_DELETE_FILE_THRESHOLD,
    OPTION_DELETE_RATIO_THRESHOLD, OPTION_INPUT_MAX_FILE_SIZE, OPTION_INPUT_MIN_FILE_SIZE,
    OPTION_MAX_FILE_SIZE, OPTION_MIN_FILE_SIZE, OPTION_MIN_INPUT_FILES, OPTION_TARGET_FILE_SIZE,
    Outcome, PartitionFilter, ProcedureCall, REWRITE_DATA_FILES, REWRITE_MANIFESTS,
};
use crate::backend::{Clock, MaintenanceBackend};
use crate::error::{MaintenanceError, Result};
use crate::policy::TierBounds;
use crate::table::{
    DataFile, PartitionField, PartitionKey, PartitionSpec, PartitionValue, SnapshotInfo, TableId,
    TableProperties, TableState, Transform,
};

pub(crate) const MIB: u64 = 1 << 20;
const MANIFEST_TARGET: u64 = 8 * MIB;
const MANIFEST_BYTES: u64 = 8192;
const ROW_BYTES: u64 = 1024;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) fn table(name: &str) -> TableId {
    TableId::new("lake", ["db"], name)
}

/// The partition of day `day` in a table partitioned by `day(ts)`.
pub(crate) fn day(day: i32) -> PartitionKey {
    PartitionKey {
        spec_id: 0,
        values: vec![PartitionValue::Date(day)],
    }
}

pub(crate) fn day_spec() -> BTreeMap<i32, PartitionSpec> {
    BTreeMap::from([(
        0,
        PartitionSpec {
            fields: vec![PartitionField {
                name: "ts_day".to_string(),
                source_column: "ts".to_string(),
                transform: Transform::Day,
            }],
        },
    )])
}

/// A table that appends, and that rewrites and expires as the procedures say.
pub(crate) struct ModelTable {
    pub bounds: TierBounds,
    /// What a backend would report. Every data file knows when it was added.
    pub state: TableState,
    /// Per data file, how many times its oldest bytes have been written, the append included.
    pub writes: Vec<u32>,
    /// Whether a commit merges manifests once there are 100, as the table default does.
    pub merge_manifests_on_commit: bool,
    /// When set, a rewrite closes each file somewhere between 90% and 105% of the target it
    /// was given, as a writer that estimates sizes does.
    pub writer_noise: Option<StdRng>,
    next_snapshot: i64,
    pub appended_bytes: u64,
    /// Bytes that rewrites wrote.
    pub rewrite_bytes: u64,
    pub rewrites: u64,
    /// Full files that a rewrite read although they were not past a delete threshold.
    pub full_rewritten_without_deletes: u64,
    pub max_writes: u32,
}

impl ModelTable {
    pub fn new(bounds: TierBounds) -> Self {
        Self {
            bounds,
            state: TableState {
                specs: day_spec(),
                properties: TableProperties {
                    target_file_size_bytes: Some(bounds.target),
                    ..TableProperties::default()
                },
                ..TableState::default()
            },
            writes: Vec::new(),
            merge_manifests_on_commit: true,
            writer_noise: None,
            next_snapshot: 1,
            appended_bytes: 0,
            rewrite_bytes: 0,
            rewrites: 0,
            full_rewritten_without_deletes: 0,
            max_writes: 0,
        }
    }

    fn commit(&mut self, now_ms: i64, new_manifest: bool) {
        for snapshot in &mut self.state.snapshots {
            snapshot.referenced = false;
        }
        self.state.snapshots.push(SnapshotInfo {
            snapshot_id: self.next_snapshot,
            timestamp_ms: now_ms,
            referenced: true,
        });
        self.next_snapshot += 1;
        let manifests = &mut self.state.manifests;
        if new_manifest {
            manifests.count += 1;
            manifests.bytes += MANIFEST_BYTES;
            if self.merge_manifests_on_commit && manifests.count >= 100 {
                manifests.count = manifests.bytes.div_ceil(MANIFEST_TARGET).max(1);
            }
        }
        self.state.delete_file_count = self
            .state
            .data_files
            .iter()
            .map(|file| u64::from(file.delete_files))
            .sum();
    }

    /// One append commit of files with these sizes.
    pub fn append(&mut self, now_ms: i64, files: &[(PartitionKey, u64)]) {
        for (partition, size) in files {
            self.appended_bytes += size;
            self.max_writes = self.max_writes.max(1);
            self.state.data_files.push(DataFile {
                partition: partition.clone(),
                size_bytes: *size,
                record_count: (size / ROW_BYTES).max(1),
                deleted_rows: 0,
                delete_files: 0,
                added_at_ms: Some(now_ms),
            });
            self.writes.push(1);
        }
        self.commit(now_ms, true);
    }

    /// A delete commit that removes this share of one file's rows with one more delete file.
    pub fn delete_rows(&mut self, now_ms: i64, file: usize, percent: u64) {
        let file = &mut self.state.data_files[file];
        file.deleted_rows =
            (file.deleted_rows + file.record_count * percent / 100).min(file.record_count);
        file.delete_files += 1;
        self.commit(now_ms, true);
    }

    /// Files below full size per partition.
    pub fn small_files_by_partition(&self) -> BTreeMap<&PartitionKey, u64> {
        let mut counts = BTreeMap::new();
        for file in &self.state.data_files {
            if file.size_bytes < self.bounds.full_min {
                *counts.entry(&file.partition).or_default() += 1;
            }
        }
        counts
    }

    pub fn max_small_files(&self) -> u64 {
        self.small_files_by_partition()
            .values()
            .copied()
            .max()
            .unwrap_or(0)
    }

    /// Bytes written per byte appended.
    pub fn write_amplification(&self) -> f64 {
        1.0 + self.rewrite_bytes as f64 / self.appended_bytes.max(1) as f64
    }

    fn matches(&self, file: &DataFile, call: &ProcedureCall) -> bool {
        let Some(Argument::Predicate(wanted)) = call.argument("where") else {
            return true;
        };
        let own = PartitionFilter {
            key: file.partition.clone(),
            fields: self
                .state
                .specs
                .get(&file.partition.spec_id)
                .map(|spec| spec.fields.clone())
                .unwrap_or_default(),
        }
        .predicate();
        wanted.terms.iter().all(|term| own.terms.contains(term))
    }

    /// Carries out an action through its procedure call.
    pub fn run(&mut self, action: &Action, now_ms: i64) -> Result<Outcome> {
        let call = action.procedure_call();
        match call.procedure {
            REWRITE_DATA_FILES => self.rewrite_data_files(&call, now_ms),
            EXPIRE_SNAPSHOTS => self.expire_snapshots(&call),
            REWRITE_MANIFESTS => {
                let manifests = &mut self.state.manifests;
                let before = manifests.count;
                let after = manifests.bytes.div_ceil(MANIFEST_TARGET).max(1).min(before);
                manifests.count = after;
                if before > 0 {
                    self.commit(now_ms, false);
                }
                Ok(Outcome::RewriteManifests {
                    rewritten_manifests: before,
                    added_manifests: after,
                })
            }
            other => Err(MaintenanceError::backend(format!(
                "unknown procedure {other}"
            ))),
        }
    }

    /// `rewrite_data_files` as Iceberg's bin-packing does it, with the two input size options:
    /// a file is a candidate when it matches `where`, its size is in the input range, and it
    /// is too small, too large or past a delete threshold; a partition's candidates are
    /// rewritten when there are `min-input-files` of them, when they hold more than one
    /// target, or when one is past a delete threshold.
    fn rewrite_data_files(&mut self, call: &ProcedureCall, now_ms: i64) -> Result<Outcome> {
        let number = |name: &str| -> Result<Option<u64>> {
            call.option(name)
                .map(|text| {
                    text.parse::<u64>()
                        .map_err(|_| MaintenanceError::backend(format!("bad option {name}={text}")))
                })
                .transpose()
        };
        let target = number(OPTION_TARGET_FILE_SIZE)?.unwrap_or(self.bounds.target);
        let min_size = number(OPTION_MIN_FILE_SIZE)?.unwrap_or(target / 4 * 3);
        let max_size = number(OPTION_MAX_FILE_SIZE)?.unwrap_or(target / 5 * 9);
        let min_input_files = number(OPTION_MIN_INPUT_FILES)?.unwrap_or(5);
        let input_min = number(OPTION_INPUT_MIN_FILE_SIZE)?.unwrap_or(0);
        let input_max = number(OPTION_INPUT_MAX_FILE_SIZE)?.unwrap_or(u64::MAX);
        let delete_files = number(OPTION_DELETE_FILE_THRESHOLD)?.unwrap_or(u64::MAX);
        let delete_ratio = match call.option(OPTION_DELETE_RATIO_THRESHOLD) {
            Some(text) => text
                .parse::<f64>()
                .map_err(|_| MaintenanceError::backend(format!("bad delete ratio {text}")))?,
            None => 0.3,
        };
        if min_size >= target || target >= max_size {
            return Err(MaintenanceError::backend(format!(
                "min-file-size-bytes {min_size} < target {target} < max-file-size-bytes \
                 {max_size} does not hold"
            )));
        }
        let hollow = |file: &DataFile| {
            file.deleted_rows > 0
                && file.deleted_rows as f64 >= file.record_count as f64 * delete_ratio
                || u64::from(file.delete_files) >= delete_files
        };

        let mut groups: BTreeMap<PartitionKey, Vec<usize>> = BTreeMap::new();
        for (index, file) in self.state.data_files.iter().enumerate() {
            let in_range = input_min <= file.size_bytes && file.size_bytes < input_max;
            let picked = file.size_bytes < min_size || file.size_bytes > max_size || hollow(file);
            if in_range && picked && self.matches(file, call) {
                groups
                    .entry(file.partition.clone())
                    .or_default()
                    .push(index);
            }
        }

        let mut removed = BTreeSet::new();
        let mut added = Vec::new();
        let (mut rewritten_bytes, mut removed_delete_files) = (0u64, 0u64);
        for (partition, members) in groups {
            let files = members.iter().map(|index| &self.state.data_files[*index]);
            let bytes: u64 = files.clone().map(|file| file.size_bytes).sum();
            let enough = members.len() as u64 >= min_input_files
                || members.len() > 1 && bytes > target
                || files.clone().any(hollow);
            if !enough {
                continue;
            }
            let (mut live_bytes, mut live_rows, mut writes) = (0u64, 0u64, 0u32);
            for index in &members {
                let file = &self.state.data_files[*index];
                let live = file.record_count.saturating_sub(file.deleted_rows);
                live_rows += live;
                live_bytes += (u128::from(file.size_bytes) * u128::from(live)
                    / u128::from(file.record_count.max(1))) as u64;
                writes = writes.max(self.writes[*index]);
                removed_delete_files += u64::from(file.delete_files);
                if file.size_bytes >= self.bounds.full_min && !hollow(file) {
                    self.full_rewritten_without_deletes += 1;
                }
            }
            rewritten_bytes += bytes;
            removed.extend(members);
            let mut left = live_bytes;
            while left > 0 {
                let roll = match &mut self.writer_noise {
                    Some(random) => target / 100 * random.random_range(90..=105u64),
                    None => target,
                };
                let size = left.min(roll.max(1));
                left -= size;
                let rows = u128::from(live_rows) * u128::from(size) / u128::from(live_bytes);
                added.push((
                    DataFile {
                        partition: partition.clone(),
                        size_bytes: size,
                        record_count: (rows as u64).max(1),
                        deleted_rows: 0,
                        delete_files: 0,
                        added_at_ms: Some(now_ms),
                    },
                    writes + 1,
                ));
            }
            self.rewrite_bytes += live_bytes;
            self.max_writes = self.max_writes.max(writes + 1);
        }
        let outcome = Outcome::RewriteDataFiles {
            rewritten_data_files: removed.len() as u64,
            added_data_files: added.len() as u64,
            rewritten_bytes,
            failed_data_files: 0,
            removed_delete_files,
        };
        if !removed.is_empty() {
            self.rewrites += 1;
            let mut index = 0;
            self.state.data_files.retain(|_| {
                index += 1;
                !removed.contains(&(index - 1))
            });
            index = 0;
            self.writes.retain(|_| {
                index += 1;
                !removed.contains(&(index - 1))
            });
            for (file, writes) in added {
                self.state.data_files.push(file);
                self.writes.push(writes);
            }
            self.commit(now_ms, true);
        }
        Ok(outcome)
    }

    fn expire_snapshots(&mut self, call: &ProcedureCall) -> Result<Outcome> {
        let (Some(Argument::TimestampMillis(older_than)), Some(Argument::Int(retain_last))) =
            (call.argument("older_than"), call.argument("retain_last"))
        else {
            return Err(MaintenanceError::backend(
                "expire_snapshots needs both arguments",
            ));
        };
        let snapshots = &mut self.state.snapshots;
        let before = snapshots.len();
        let keep_from = before.saturating_sub(usize::try_from(*retain_last).unwrap_or(1).max(1));
        let mut index = 0;
        snapshots.retain(|snapshot| {
            index += 1;
            index > keep_from || snapshot.referenced || snapshot.timestamp_ms >= *older_than
        });
        Ok(Outcome::ExpireSnapshots {
            deleted_data_files: 0,
            deleted_delete_files: 0,
            deleted_manifests: 0,
            deleted_manifest_lists: (before - snapshots.len()) as u64,
            deleted_statistics_files: 0,
        })
    }
}

/// Wall-clock time that follows tokio's clock, so that paused time moves both.
pub(crate) struct TestClock {
    started: Instant,
    base_ms: i64,
}

impl TestClock {
    pub const BASE_MS: i64 = 1_800_000_000_000;

    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            base_ms: Self::BASE_MS,
        }
    }

    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        self.base_ms + self.started.elapsed().as_millis() as i64
    }
}

/// What the next run of a table does instead of touching the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scripted {
    Fail,
    Conflict,
    /// Reports a rewrite that replaced nothing.
    Nothing,
    Panic,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Event {
    Listed,
    Read(TableId),
    RunStarted(TableId),
    RunEnded(TableId),
}

/// A backend over model tables that records what the scheduler asks of it.
pub(crate) struct FakeBackend {
    pub clock: Arc<TestClock>,
    pub tables: Mutex<BTreeMap<TableId, ModelTable>>,
    /// How long a run takes on tokio's clock.
    pub run_time: Mutex<Duration>,
    pub scripts: Mutex<HashMap<TableId, VecDeque<Scripted>>>,
    /// State reads of a table that fail before one succeeds.
    pub read_failures: Mutex<HashMap<TableId, u32>>,
    pub list_failures: AtomicUsize,
    pub events: Mutex<Vec<(Duration, Event)>>,
    running: Mutex<BTreeSet<TableId>>,
    pub max_running: AtomicUsize,
    pub table_ran_twice_at_once: AtomicBool,
}

impl FakeBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::new(TestClock::new()),
            tables: Mutex::new(BTreeMap::new()),
            run_time: Mutex::new(Duration::from_millis(100)),
            scripts: Mutex::new(HashMap::new()),
            read_failures: Mutex::new(HashMap::new()),
            list_failures: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
            running: Mutex::new(BTreeSet::new()),
            max_running: AtomicUsize::new(0),
            table_ran_twice_at_once: AtomicBool::new(false),
        })
    }

    pub fn add(&self, table: &TableId, model: ModelTable) {
        lock(&self.tables).insert(table.clone(), model);
    }

    pub fn with<T>(&self, table: &TableId, read: impl FnOnce(&mut ModelTable) -> T) -> Option<T> {
        lock(&self.tables).get_mut(table).map(read)
    }

    pub fn script(&self, table: &TableId, steps: impl IntoIterator<Item = Scripted>) {
        lock(&self.scripts)
            .entry(table.clone())
            .or_default()
            .extend(steps);
    }

    fn record(&self, event: Event) {
        lock(&self.events).push((self.clock.elapsed(), event));
    }

    pub fn events_of(&self, wanted: impl Fn(&Event) -> bool) -> Vec<(Duration, Event)> {
        lock(&self.events)
            .iter()
            .filter(|(_, event)| wanted(event))
            .cloned()
            .collect()
    }

    /// The tables whose runs started, in order.
    pub fn runs(&self) -> Vec<TableId> {
        lock(&self.events)
            .iter()
            .filter_map(|(_, event)| match event {
                Event::RunStarted(table) => Some(table.clone()),
                _ => None,
            })
            .collect()
    }

    pub fn reads(&self, table: &TableId) -> Vec<Duration> {
        lock(&self.events)
            .iter()
            .filter(|(_, event)| *event == Event::Read(table.clone()))
            .map(|(at, _)| *at)
            .collect()
    }
}

struct Running<'a> {
    backend: &'a FakeBackend,
    table: &'a TableId,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        lock(&self.backend.running).remove(self.table);
    }
}

#[async_trait]
impl MaintenanceBackend for FakeBackend {
    async fn tables(&self) -> Result<Vec<TableId>> {
        self.record(Event::Listed);
        let failing = self
            .list_failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if failing {
            return Err(MaintenanceError::backend("catalog is away"));
        }
        Ok(lock(&self.tables).keys().cloned().collect())
    }

    async fn table_state(&self, table: &TableId) -> Result<TableState> {
        self.record(Event::Read(table.clone()));
        if let Some(left) = lock(&self.read_failures).get_mut(table)
            && *left > 0
        {
            *left -= 1;
            return Err(MaintenanceError::backend("metadata is away"));
        }
        lock(&self.tables)
            .get(table)
            .map(|model| model.state.clone())
            .ok_or_else(|| MaintenanceError::backend(format!("no table {table}")))
    }

    #[expect(clippy::panic)]
    async fn run(&self, table: &TableId, action: &Action) -> Result<Outcome> {
        {
            let mut running = lock(&self.running);
            if !running.insert(table.clone()) {
                self.table_ran_twice_at_once.store(true, Ordering::SeqCst);
            }
            self.max_running.fetch_max(running.len(), Ordering::SeqCst);
        }
        let _running = Running {
            backend: self,
            table,
        };
        self.record(Event::RunStarted(table.clone()));
        let run_time = *lock(&self.run_time);
        tokio::time::sleep(run_time).await;
        let scripted = lock(&self.scripts)
            .get_mut(table)
            .and_then(VecDeque::pop_front);
        let result = match scripted {
            Some(Scripted::Fail) => Err(MaintenanceError::backend("disk is full")),
            Some(Scripted::Conflict) => Err(MaintenanceError::Conflict(
                "an input file was removed".to_string(),
            )),
            Some(Scripted::Nothing) => Ok(Outcome::RewriteDataFiles {
                rewritten_data_files: 0,
                added_data_files: 0,
                rewritten_bytes: 0,
                failed_data_files: 0,
                removed_delete_files: 0,
            }),
            Some(Scripted::Panic) => panic!("the backend panicked"),
            None => match lock(&self.tables).get_mut(table) {
                Some(model) => model.run(action, self.clock.now_ms()),
                None => Err(MaintenanceError::backend(format!("no table {table}"))),
            },
        };
        self.record(Event::RunEnded(table.clone()));
        result
    }
}
