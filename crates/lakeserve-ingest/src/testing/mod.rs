//! Test doubles: a file system that fails on request and loses what was never synced, a sink
//! that keeps its tables in memory and fails or "crashes" on request, and a gate to set by hand.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use async_trait::async_trait;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::error::{IngestError, Result};
use crate::fs::{AppendFile, DirEntry, FileSystem};
use crate::sink::{IngestSink, Pressure, PublishGate, TableId};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The process that the doubles pretend to be part of. Once it is frozen every file and sink
/// operation fails, as if the process had died at that operation.
#[derive(Debug, Default)]
pub(crate) struct World {
    frozen: AtomicBool,
    countdown: Mutex<Option<u64>>,
}

impl World {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Freezes the world at the `operations`-th mutating file or sink operation from now.
    pub(crate) fn crash_after(&self, operations: u64) {
        *lock(&self.countdown) = Some(operations);
    }

    pub(crate) fn freeze(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    pub(crate) fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::SeqCst)
    }

    /// Counts a mutating operation. `true` when the armed crash happens at it.
    fn tick(&self) -> bool {
        let mut countdown = lock(&self.countdown);
        match countdown.as_mut() {
            Some(0) => {
                *countdown = None;
                true
            }
            Some(left) => {
                *left -= 1;
                false
            }
            None => false,
        }
    }

    /// The process starts again.
    pub(crate) fn revive(&self) {
        *lock(&self.countdown) = None;
        self.frozen.store(false, Ordering::SeqCst);
    }
}

fn crashed() -> io::Error {
    io::Error::other("simulated crash")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Op {
    Write,
    Sync,
    Create,
    Remove,
    Truncate,
    SyncDir,
}

#[derive(Clone, Debug)]
struct SimFile {
    data: Vec<u8>,
    /// The prefix of `data` that a sync covers.
    synced: usize,
    /// Whether the directory was synced since the file was created.
    named: bool,
}

#[derive(Debug)]
struct State {
    files: BTreeMap<PathBuf, SimFile>,
    dirs: BTreeSet<PathBuf>,
    /// Removed files whose directory was not synced since.
    removed: Vec<(PathBuf, SimFile)>,
    locks: HashSet<PathBuf>,
    failing: HashMap<Op, u32>,
    /// The process dies at the next operation of this kind.
    crash_at: Option<Op>,
    counts: HashMap<Op, u64>,
    rng: StdRng,
    /// Handles opened before the last crash no longer write.
    generation: u64,
}

enum Verdict {
    Proceed,
    /// The operation fails. A write still leaves part of its bytes.
    Fail,
    /// The process dies at the operation, which may have taken effect in part.
    Crash,
}

/// An in-memory file system with the durability rules of a real one: bytes are durable once
/// their file is synced, and a created or removed name once its directory is.
#[derive(Clone, Debug)]
pub(crate) struct SimFs {
    world: Arc<World>,
    state: Arc<Mutex<State>>,
}

impl SimFs {
    pub(crate) fn new(world: Arc<World>, seed: u64) -> Self {
        Self {
            world,
            state: Arc::new(Mutex::new(State {
                files: BTreeMap::new(),
                dirs: BTreeSet::new(),
                removed: Vec::new(),
                locks: HashSet::new(),
                failing: HashMap::new(),
                crash_at: None,
                counts: HashMap::new(),
                rng: StdRng::seed_from_u64(seed),
                generation: 0,
            })),
        }
    }

    /// Makes the next `times` operations of a kind fail.
    pub(crate) fn fail_next(&self, op: Op, times: u32) {
        lock(&self.state).failing.insert(op, times);
    }

    pub(crate) fn clear_failures(&self) {
        let mut state = lock(&self.state);
        state.failing.clear();
        state.crash_at = None;
    }

    /// Makes the process die at the next operation of a kind, which takes effect in part.
    pub(crate) fn crash_at(&self, op: Op) {
        lock(&self.state).crash_at = Some(op);
    }

    pub(crate) fn count(&self, op: Op) -> u64 {
        lock(&self.state).counts.get(&op).copied().unwrap_or(0)
    }

    /// The files under `dir` with their contents, in name order.
    pub(crate) fn files(&self, dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        lock(&self.state)
            .files
            .iter()
            .filter(|(path, _)| path.starts_with(dir))
            .map(|(path, file)| (path.clone(), file.data.clone()))
            .collect()
    }

    /// Overwrites a file as damage on the device would, synced.
    pub(crate) fn set_file(&self, path: &Path, data: Vec<u8>) {
        let synced = data.len();
        lock(&self.state).files.insert(
            path.to_path_buf(),
            SimFile {
                data,
                synced,
                named: true,
            },
        );
    }

    /// The process was killed: what it wrote stays, its handles and locks are gone.
    pub(crate) fn kill(&self) {
        let mut state = lock(&self.state);
        state.locks.clear();
        state.generation += 1;
    }

    /// The machine lost power: every file keeps what was synced and an arbitrary part of what
    /// was not, sometimes damaged; names that their directory never synced may be lost, and
    /// unsynced removals undone.
    pub(crate) fn power_loss(&self) {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        state.locks.clear();
        state.generation += 1;
        let paths: Vec<PathBuf> = state.files.keys().cloned().collect();
        for path in paths {
            let named = state.files.get(&path).is_some_and(|file| file.named);
            if !named && state.rng.random_bool(0.5) {
                state.files.remove(&path);
                continue;
            }
            let Some(file) = state.files.get_mut(&path) else {
                continue;
            };
            let unsynced = file.data.len() - file.synced;
            if unsynced > 0 {
                let kept = state.rng.random_range(0..=unsynced);
                file.data.truncate(file.synced + kept);
                if kept > 0 && state.rng.random_bool(0.4) {
                    let from = file.synced + state.rng.random_range(0..kept);
                    let to = state.rng.random_range(from..file.data.len()) + 1;
                    if state.rng.random_bool(0.5) {
                        file.data[from..to].fill(0);
                    } else {
                        file.data[from] ^= 1 << state.rng.random_range(0..8);
                    }
                }
            }
            file.synced = file.data.len();
            file.named = true;
        }
        for (path, file) in std::mem::take(&mut state.removed) {
            if state.rng.random_bool(0.5) && !state.files.contains_key(&path) {
                let mut file = file;
                file.data.truncate(file.synced);
                file.named = true;
                state.files.insert(path, file);
            }
        }
    }

    fn verdict(&self, state: &mut State, op: Op) -> io::Result<Verdict> {
        if self.world.is_frozen() {
            return Err(crashed());
        }
        *state.counts.entry(op).or_default() += 1;
        if self.world.tick() || state.crash_at == Some(op) {
            state.crash_at = None;
            self.world.freeze();
            return Ok(Verdict::Crash);
        }
        if let Some(left) = state.failing.get_mut(&op)
            && *left > 0
        {
            *left -= 1;
            return Ok(Verdict::Fail);
        }
        Ok(Verdict::Proceed)
    }

    fn alive(&self) -> io::Result<()> {
        if self.world.is_frozen() {
            Err(crashed())
        } else {
            Ok(())
        }
    }
}

fn injected(op: Op) -> io::Error {
    io::Error::other(format!("injected {op:?} failure"))
}

fn not_found(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("no file {}", path.display()),
    )
}

impl FileSystem for SimFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.alive()?;
        let mut state = lock(&self.state);
        for ancestor in dir.ancestors() {
            state.dirs.insert(ancestor.to_path_buf());
        }
        Ok(())
    }

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<DirEntry>> {
        self.alive()?;
        let state = lock(&self.state);
        if !state.dirs.contains(dir) {
            return Err(not_found(dir));
        }
        let name = |path: &Path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .map(str::to_string)
        };
        let files = state
            .files
            .iter()
            .filter(|(path, _)| path.parent() == Some(dir))
            .filter_map(|(path, file)| {
                Some(DirEntry {
                    name: name(path)?,
                    len: file.data.len() as u64,
                    is_dir: false,
                })
            });
        let dirs = state
            .dirs
            .iter()
            .filter(|path| path.parent() == Some(dir))
            .filter_map(|path| {
                Some(DirEntry {
                    name: name(path)?,
                    len: 0,
                    is_dir: true,
                })
            });
        Ok(files.chain(dirs).collect())
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.alive()?;
        let state = lock(&self.state);
        state
            .files
            .get(path)
            .map(|file| file.data.clone())
            .ok_or_else(|| not_found(path))
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let data = self.read(path)?;
        let start = offset as usize;
        data.get(start..start + len)
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "read past the end"))
    }

    fn open_append(&self, path: &Path, create: bool) -> io::Result<Box<dyn AppendFile>> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        if create {
            let verdict = self.verdict(state, Op::Create)?;
            if state.files.contains_key(path) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "the file exists",
                ));
            }
            let created = match verdict {
                Verdict::Proceed => true,
                Verdict::Fail => return Err(injected(Op::Create)),
                Verdict::Crash => state.rng.random_bool(0.5),
            };
            if created {
                state.removed.retain(|(removed, _)| removed != path);
                state.files.insert(
                    path.to_path_buf(),
                    SimFile {
                        data: Vec::new(),
                        synced: 0,
                        named: false,
                    },
                );
            }
            if matches!(verdict, Verdict::Crash) {
                return Err(crashed());
            }
        } else {
            self.alive()?;
            if !state.files.contains_key(path) {
                return Err(not_found(path));
            }
        }
        Ok(Box::new(SimHandle {
            fs: self.clone(),
            path: path.to_path_buf(),
            generation: state.generation,
        }))
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        let verdict = self.verdict(state, Op::Truncate)?;
        let done = match verdict {
            Verdict::Proceed => true,
            Verdict::Fail => return Err(injected(Op::Truncate)),
            Verdict::Crash => state.rng.random_bool(0.5),
        };
        let file = state.files.get_mut(path).ok_or_else(|| not_found(path))?;
        if done {
            file.data.truncate(len as usize);
            file.synced = file.data.len();
        }
        if matches!(verdict, Verdict::Crash) {
            return Err(crashed());
        }
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        let verdict = self.verdict(state, Op::Remove)?;
        let done = match verdict {
            Verdict::Proceed => true,
            Verdict::Fail => return Err(injected(Op::Remove)),
            Verdict::Crash => state.rng.random_bool(0.5),
        };
        if !state.files.contains_key(path) {
            return Err(not_found(path));
        }
        if done
            && let Some(file) = state.files.remove(path)
            && file.named
        {
            state.removed.push((path.to_path_buf(), file));
        }
        if matches!(verdict, Verdict::Crash) {
            return Err(crashed());
        }
        Ok(())
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.alive()?;
        let mut state = lock(&self.state);
        state.files.retain(|path, _| !path.starts_with(dir));
        state.removed.retain(|(path, _)| !path.starts_with(dir));
        state.dirs.retain(|path| !path.starts_with(dir));
        Ok(())
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        let mut guard = lock(&self.state);
        let state = &mut *guard;
        let verdict = self.verdict(state, Op::SyncDir)?;
        let done = match verdict {
            Verdict::Proceed => true,
            Verdict::Fail => return Err(injected(Op::SyncDir)),
            Verdict::Crash => state.rng.random_bool(0.5),
        };
        if done {
            for (path, file) in &mut state.files {
                if path.parent() == Some(dir) {
                    file.named = true;
                }
            }
            state.removed.retain(|(path, _)| path.parent() != Some(dir));
        }
        if matches!(verdict, Verdict::Crash) {
            return Err(crashed());
        }
        Ok(())
    }

    fn lock(&self, path: &Path) -> io::Result<Box<dyn Send + Sync>> {
        self.alive()?;
        let mut state = lock(&self.state);
        if !state.locks.insert(path.to_path_buf()) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "another process holds the lock",
            ));
        }
        Ok(Box::new(SimLock {
            state: Arc::clone(&self.state),
            path: path.to_path_buf(),
            generation: state.generation,
        }))
    }

    fn blocking(&self) -> bool {
        false
    }
}

struct SimLock {
    state: Arc<Mutex<State>>,
    path: PathBuf,
    generation: u64,
}

impl Drop for SimLock {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if state.generation == self.generation {
            state.locks.remove(&self.path);
        }
    }
}

struct SimHandle {
    fs: SimFs,
    path: PathBuf,
    generation: u64,
}

impl SimHandle {
    fn file<'a>(&self, state: &'a mut State) -> io::Result<&'a mut SimFile> {
        if state.generation != self.generation {
            return Err(crashed());
        }
        state
            .files
            .get_mut(&self.path)
            .ok_or_else(|| not_found(&self.path))
    }
}

impl AppendFile for SimHandle {
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        let mut guard = lock(&self.fs.state);
        let state = &mut *guard;
        let verdict = self.fs.verdict(state, Op::Write)?;
        let written = match verdict {
            Verdict::Proceed => data.len(),
            Verdict::Fail | Verdict::Crash => state.rng.random_range(0..=data.len()),
        };
        self.file(state)?.data.extend_from_slice(&data[..written]);
        match verdict {
            Verdict::Proceed => Ok(()),
            Verdict::Fail => Err(injected(Op::Write)),
            Verdict::Crash => Err(crashed()),
        }
    }

    fn sync(&mut self) -> io::Result<()> {
        let mut guard = lock(&self.fs.state);
        let state = &mut *guard;
        let verdict = self.fs.verdict(state, Op::Sync)?;
        let done = match verdict {
            Verdict::Proceed => true,
            Verdict::Fail => return Err(injected(Op::Sync)),
            Verdict::Crash => state.rng.random_bool(0.5),
        };
        let file = self.file(state)?;
        if done {
            file.synced = file.data.len();
        }
        if matches!(verdict, Verdict::Crash) {
            return Err(crashed());
        }
        Ok(())
    }
}

/// One commit that the fake sink took.
#[derive(Clone, Debug)]
pub(crate) struct Commit {
    pub(crate) through: u64,
    pub(crate) batches: Vec<RecordBatch>,
}

#[derive(Debug)]
struct SinkTable {
    schema: SchemaRef,
    committed: Option<u64>,
    commits: Vec<Commit>,
}

#[derive(Debug, Default)]
struct SinkState {
    tables: HashMap<TableId, SinkTable>,
    /// Appends that fail without committing.
    fail_before: u32,
    /// Appends that commit and then report a failure.
    fail_after: u32,
    /// Reads of the schema or the committed sequence that fail.
    fail_reads: u32,
    /// Whether an armed crash that hits an append lets the commit through first.
    crash_after_commit: bool,
    /// The process dies in the next append: after its commit when `true`, before it otherwise.
    crash_next: Option<bool>,
    delay: Duration,
    violations: Vec<String>,
    /// Appends refused because their `after` was not the committed sequence.
    conflicts: u64,
    appends: u64,
    schema_reads: u64,
}

/// An engine in memory. Its tables record every commit, so a test can see exactly what was
/// delivered, and it commits only onto the committed sequence that the append expects.
#[derive(Debug)]
pub(crate) struct FakeSink {
    world: Arc<World>,
    state: Mutex<SinkState>,
}

impl FakeSink {
    pub(crate) fn new(world: Arc<World>) -> Arc<Self> {
        Arc::new(Self {
            world,
            state: Mutex::new(SinkState::default()),
        })
    }

    pub(crate) fn create_table(&self, table: &TableId, schema: SchemaRef) {
        lock(&self.state).tables.insert(
            table.clone(),
            SinkTable {
                schema,
                committed: None,
                commits: Vec::new(),
            },
        );
    }

    pub(crate) fn drop_table(&self, table: &TableId) {
        lock(&self.state).tables.remove(table);
    }

    pub(crate) fn set_schema(&self, table: &TableId, schema: SchemaRef) {
        if let Some(table) = lock(&self.state).tables.get_mut(table) {
            table.schema = schema;
        }
    }

    pub(crate) fn set_committed(&self, table: &TableId, committed: Option<u64>) {
        if let Some(table) = lock(&self.state).tables.get_mut(table) {
            table.committed = committed;
        }
    }

    pub(crate) fn fail_appends(&self, before_commit: u32, after_commit: u32) {
        let mut state = lock(&self.state);
        state.fail_before = before_commit;
        state.fail_after = after_commit;
    }

    pub(crate) fn fail_reads(&self, times: u32) {
        lock(&self.state).fail_reads = times;
    }

    pub(crate) fn crash_after_commit(&self, after: bool) {
        lock(&self.state).crash_after_commit = after;
    }

    /// Makes the process die in the next append, before or after its commit.
    pub(crate) fn crash_in_next_append(&self, after_commit: bool) {
        lock(&self.state).crash_next = Some(after_commit);
    }

    pub(crate) fn clear_failures(&self) {
        let mut state = lock(&self.state);
        state.fail_before = 0;
        state.fail_after = 0;
        state.fail_reads = 0;
        state.crash_next = None;
    }

    /// How long an append takes before it commits.
    pub(crate) fn set_delay(&self, delay: Duration) {
        lock(&self.state).delay = delay;
    }

    pub(crate) fn commits(&self, table: &TableId) -> Vec<Commit> {
        lock(&self.state)
            .tables
            .get(table)
            .map(|table| table.commits.clone())
            .unwrap_or_default()
    }

    pub(crate) fn committed(&self, table: &TableId) -> Option<u64> {
        lock(&self.state)
            .tables
            .get(table)
            .and_then(|table| table.committed)
    }

    /// The `id` column of every committed row, in commit order.
    pub(crate) fn ids(&self, table: &TableId) -> Vec<i64> {
        self.commits(table)
            .iter()
            .flat_map(|commit| commit.batches.iter().flat_map(ids))
            .collect()
    }

    pub(crate) fn conflicts(&self) -> u64 {
        lock(&self.state).conflicts
    }

    pub(crate) fn appends(&self) -> u64 {
        lock(&self.state).appends
    }

    pub(crate) fn schema_reads(&self) -> u64 {
        lock(&self.state).schema_reads
    }

    /// What the service did that an engine must never see.
    pub(crate) fn violations(&self) -> Vec<String> {
        lock(&self.state).violations.clone()
    }

    fn alive(&self) -> Result<()> {
        if self.world.is_frozen() {
            Err(IngestError::sink("simulated crash"))
        } else {
            Ok(())
        }
    }

    fn read(&self) -> Result<MutexGuard<'_, SinkState>> {
        self.alive()?;
        let mut state = lock(&self.state);
        if state.fail_reads > 0 {
            state.fail_reads -= 1;
            return Err(IngestError::sink("injected read failure"));
        }
        Ok(state)
    }
}

#[async_trait]
impl IngestSink for FakeSink {
    async fn schema(&self, table: &TableId) -> Result<SchemaRef> {
        let mut state = self.read()?;
        state.schema_reads += 1;
        state
            .tables
            .get(table)
            .map(|table| Arc::clone(&table.schema))
            .ok_or_else(|| IngestError::TableNotFound(table.clone()))
    }

    async fn committed_sequence(&self, table: &TableId) -> Result<Option<u64>> {
        let state = self.read()?;
        state
            .tables
            .get(table)
            .map(|table| table.committed)
            .ok_or_else(|| IngestError::TableNotFound(table.clone()))
    }

    async fn append(
        &self,
        table: &TableId,
        batches: Vec<RecordBatch>,
        after: Option<u64>,
        through: u64,
    ) -> Result<()> {
        self.alive()?;
        let delay = lock(&self.state).delay;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
            self.alive()?;
        }
        let ticked = self.world.tick();
        let mut state = lock(&self.state);
        state.appends += 1;
        let armed = state.crash_next.take();
        let crash = ticked || armed.is_some();
        let after_commit = armed.unwrap_or(state.crash_after_commit);
        if crash && !after_commit {
            self.world.freeze();
            return Err(IngestError::sink("simulated crash"));
        }
        if !crash && state.fail_before > 0 {
            state.fail_before -= 1;
            return Err(IngestError::sink("injected append failure"));
        }
        let mut violations = Vec::new();
        let Some(entry) = state.tables.get_mut(table) else {
            return Err(IngestError::TableNotFound(table.clone()));
        };
        if batches.iter().any(|batch| batch.schema() != entry.schema) {
            return Err(IngestError::sink(
                "the batches do not have the table's schema",
            ));
        }
        if entry.committed != after {
            let committed = entry.committed;
            state.conflicts += 1;
            return Err(IngestError::SequenceConflict {
                table: table.clone(),
                expected: after,
                committed,
            });
        }
        if after.is_some_and(|after| through <= after) {
            violations.push(format!(
                "an append through {through} to {table} after {after:?}"
            ));
        }
        if batches.iter().all(|batch| batch.num_rows() == 0) {
            violations.push(format!(
                "an append through {through} to {table} without rows"
            ));
        }
        if !violations.is_empty() {
            state.violations.extend(violations);
            return Err(IngestError::sink("refused"));
        }
        entry.committed = Some(through);
        entry.commits.push(Commit { through, batches });
        if crash {
            self.world.freeze();
            return Err(IngestError::sink("simulated crash"));
        }
        if state.fail_after > 0 {
            state.fail_after -= 1;
            return Err(IngestError::sink("injected failure after the commit"));
        }
        Ok(())
    }
}

/// A gate that tests set by hand.
#[derive(Debug, Default)]
pub(crate) struct TestGate {
    pressure: Mutex<HashMap<TableId, Pressure>>,
}

impl TestGate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn set(&self, table: &TableId, pressure: Pressure) {
        lock(&self.pressure).insert(table.clone(), pressure);
    }
}

impl PublishGate for TestGate {
    fn pressure(&self, table: &TableId) -> Pressure {
        lock(&self.pressure).get(table).copied().unwrap_or_default()
    }
}

pub(crate) fn table_id(name: &str) -> TableId {
    TableId::new(["main", "db", name]).unwrap_or_else(|_| unreachable!("a valid name"))
}

/// The schema of the test tables: a required `id` and an optional `payload`.
pub(crate) fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, true),
    ]))
}

/// Rows with the given ids, each with a payload of `payload_len` bytes derived from its id.
pub(crate) fn rows(ids: impl IntoIterator<Item = i64>, payload_len: usize) -> RecordBatch {
    let ids: Vec<i64> = ids.into_iter().collect();
    let payloads: Vec<String> = ids.iter().map(|id| payload_of(*id, payload_len)).collect();
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .unwrap_or_else(|error| unreachable!("a valid batch: {error}"))
}

/// The payload that [`rows`] gives a row.
pub(crate) fn payload_of(id: i64, payload_len: usize) -> String {
    format!("{id:0>width$}", width = payload_len)
}

/// The `payload` column of a batch.
pub(crate) fn payloads(batch: &RecordBatch) -> Vec<Option<String>> {
    let Some(column) = batch.column_by_name("payload") else {
        return vec![None; batch.num_rows()];
    };
    let column = column.as_string::<i32>();
    (0..column.len())
        .map(|row| (!column.is_null(row)).then(|| column.value(row).to_string()))
        .collect()
}

/// The `id` column of a batch.
pub(crate) fn ids(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column_by_name("id")
        .map(|column| column.as_primitive::<Int64Type>().values().to_vec())
        .unwrap_or_default()
}

/// Whether every row's payload is the one [`rows`] derives from its id.
pub(crate) fn payloads_match(batch: &RecordBatch, payload_len: usize) -> bool {
    ids(batch)
        .iter()
        .zip(payloads(batch))
        .all(|(id, payload)| payload.as_deref() == Some(payload_of(*id, payload_len).as_str()))
}

/// The local file system, with syncs that wait while the gate is held and are counted.
#[derive(Clone, Debug, Default)]
pub(crate) struct GatedFs {
    inner: crate::fs::LocalFs,
    gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
    syncs: Arc<std::sync::atomic::AtomicU64>,
    waiting: Arc<std::sync::atomic::AtomicU64>,
}

impl GatedFs {
    /// Holds every sync from now on until [`GatedFs::release`].
    pub(crate) fn hold(&self) {
        *lock(&self.gate.0) = true;
    }

    pub(crate) fn release(&self) {
        *lock(&self.gate.0) = false;
        self.gate.1.notify_all();
    }

    pub(crate) fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::SeqCst)
    }

    /// Syncs that wait at the gate now.
    pub(crate) fn waiting(&self) -> u64 {
        self.waiting.load(Ordering::SeqCst)
    }
}

struct GatedFile {
    inner: Box<dyn AppendFile>,
    fs: GatedFs,
}

impl AppendFile for GatedFile {
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        self.inner.write_all(data)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.fs.waiting.fetch_add(1, Ordering::SeqCst);
        let mut held = lock(&self.fs.gate.0);
        while *held {
            held = self
                .fs
                .gate
                .1
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        drop(held);
        self.fs.waiting.fetch_sub(1, Ordering::SeqCst);
        self.fs.syncs.fetch_add(1, Ordering::SeqCst);
        self.inner.sync()
    }
}

impl FileSystem for GatedFs {
    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.inner.create_dir_all(dir)
    }

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<DirEntry>> {
        self.inner.read_dir(dir)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read(path)
    }

    fn read_at(&self, path: &Path, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.inner.read_at(path, offset, len)
    }

    fn open_append(&self, path: &Path, create: bool) -> io::Result<Box<dyn AppendFile>> {
        Ok(Box::new(GatedFile {
            inner: self.inner.open_append(path, create)?,
            fs: self.clone(),
        }))
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        self.inner.truncate(path, len)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.inner.remove_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.inner.sync_dir(dir)
    }

    fn lock(&self, path: &Path) -> io::Result<Box<dyn Send + Sync>> {
        self.inner.lock(path)
    }
}
