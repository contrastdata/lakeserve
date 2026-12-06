//! Seeded random schedules of appends, engine and disk failures, pressure, crashes and
//! restarts, checked against what the engine ends up holding.
//!
//! A schedule is a function of its seed: the clock is paused, the file system is in memory and
//! runs on the calling thread, and every choice comes from one generator. A failure prints the
//! seed, and `LAKESERVE_INGEST_SIM_SEED=<seed> cargo test -p lakeserve-ingest simulation`
//! runs that schedule alone. `LAKESERVE_INGEST_SIM_SEEDS` sets how many seeds run.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::task::JoinHandle;

use super::Env;
use crate::testing::{Op, ids, payload_of, payloads, rows};
use crate::{Ingest, IngestError, Pressure, SyncMode, TableId, TableState};

const DEFAULT_SEEDS: u64 = 300;
const STEPS: usize = 150;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// The append was sent and its answer never came: the rows may or may not be journaled.
    Unknown,
    Acknowledged {
        sequence: u64,
    },
    /// Refused before anything was journaled: the rows must never reach the table.
    Refused,
}

#[derive(Clone, Copy, Debug)]
struct Attempt {
    table: usize,
    rows: i64,
    payload: usize,
    outcome: Outcome,
}

/// Every append the clients tried, by the id of its first row.
type Oracle = Arc<Mutex<BTreeMap<i64, Attempt>>>;

/// What a schedule left in the engine, to compare two runs of one seed.
type Delivered = Vec<Vec<(u64, Vec<i64>)>>;

struct Run {
    rng: StdRng,
    env: Env,
    tables: Vec<TableId>,
    oracle: Oracle,
    clients: Vec<JoinHandle<()>>,
    next_id: i64,
    power_lost: bool,
    log: Vec<String>,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut env = Env::new(seed);
        let config = &mut env.config;
        config.sync = match rng.random_range(0..10) {
            0..=6 => SyncMode::Group,
            7..=8 => SyncMode::Interval(Duration::from_millis(rng.random_range(20..500))),
            _ => SyncMode::Off,
        };
        config.segment_bytes = rng.random_range(300..6000);
        config.max_append_bytes = 4 << 10;
        config.max_group_bytes = rng.random_range(500..20_000);
        config.publish_rows = rng.random_range(2..40);
        config.publish_bytes = rng.random_range(2_000..20_000);
        config.max_publish_bytes = config.publish_bytes + rng.random_range(0..20_000);
        config.publish_age = Duration::from_millis(rng.random_range(20..1500));
        config.min_commit_interval = Duration::from_millis(rng.random_range(0..80));
        config.max_commits_per_second = rng.random_range(5..200);
        config.retry_backoff_min = Duration::from_millis(rng.random_range(5..100));
        config.retry_backoff_max = Duration::from_millis(rng.random_range(100..2000));
        config.max_journal_bytes = rng.random_range(8_000..80_000);
        config.max_buffered_bytes = rng.random_range(8_192..60_000);
        config.gate_poll_interval = Duration::from_millis(rng.random_range(10..200));
        config.schema_max_age = Duration::from_millis(rng.random_range(100..5000));
        config.shutdown_timeout = Duration::from_millis(rng.random_range(100..3000));
        let tables = (0..3).map(|i| env.table(&format!("t{i}"))).collect();
        Self {
            rng,
            env,
            tables,
            oracle: Arc::default(),
            clients: Vec::new(),
            next_id: 0,
            power_lost: false,
            log: Vec::new(),
        }
    }

    fn append(&mut self, ingest: &Arc<Ingest>) {
        let table = self.rng.random_range(0..self.tables.len());
        let count = self.rng.random_range(1..5);
        let payload = match self.rng.random_range(0..10) {
            0 => self.rng.random_range(500..1500),
            _ => self.rng.random_range(0..120),
        };
        let first = self.next_id;
        self.next_id += count;
        let attempt = Attempt {
            table,
            rows: count,
            payload,
            outcome: Outcome::Unknown,
        };
        lock(&self.oracle).insert(first, attempt);
        let (ingest, id, oracle) = (
            Arc::clone(ingest),
            self.tables[table].clone(),
            Arc::clone(&self.oracle),
        );
        self.clients.push(tokio::spawn(async move {
            let outcome = match ingest
                .append(&id, vec![rows(first..first + count, payload)])
                .await
            {
                Ok(receipt) => Outcome::Acknowledged {
                    sequence: receipt.sequence,
                },
                Err(IngestError::Busy { .. } | IngestError::TooLarge { .. }) => Outcome::Refused,
                Err(_) => Outcome::Unknown,
            };
            if let Some(attempt) = lock(&oracle).get_mut(&first) {
                attempt.outcome = outcome;
            }
        }));
    }

    /// The process dies where it is and starts again.
    async fn crash(&mut self, ingest: Arc<Ingest>) -> Arc<Ingest> {
        ingest.crash().await;
        for client in self.clients.drain(..) {
            client.abort();
            let _ = client.await;
        }
        drop(ingest);
        if self.rng.random_bool(0.6) {
            self.power_lost = true;
            self.env.fs.power_loss();
            self.log.push("power loss".to_string());
        } else {
            self.env.fs.kill();
            self.log.push("kill".to_string());
        }
        self.env.fs.clear_failures();
        self.env.sink.clear_failures();
        self.env.world.revive();
        Arc::new(self.env.start().await)
    }

    async fn step(&mut self, mut ingest: Arc<Ingest>) -> Arc<Ingest> {
        if self.env.world.is_frozen() {
            return self.crash(ingest).await;
        }
        match self.rng.random_range(0..100) {
            0..=54 => self.append(&ingest),
            55..=74 => {
                let wait = self.rng.random_range(1..400);
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            75..=79 => {
                if self.rng.random_bool(0.5) {
                    self.env.sink.fail_appends(self.rng.random_range(1..4), 0);
                } else {
                    self.env.sink.fail_appends(0, self.rng.random_range(1..3));
                }
            }
            80..=83 => {
                let ops = [
                    Op::Write,
                    Op::Sync,
                    Op::Create,
                    Op::Remove,
                    Op::Truncate,
                    Op::SyncDir,
                ];
                let op = ops[self.rng.random_range(0..ops.len())];
                self.env.fs.fail_next(op, self.rng.random_range(1..3));
            }
            84..=87 => {
                let table = self.rng.random_range(0..self.tables.len());
                let pressure = [
                    Pressure::None,
                    Pressure::Soft,
                    Pressure::Hard,
                    Pressure::Stop,
                ][self.rng.random_range(0..4)];
                self.env.gate.set(&self.tables[table], pressure);
            }
            88..=89 => self.env.sink.fail_reads(self.rng.random_range(1..4)),
            90..=91 => {
                let delay = self.rng.random_range(0..300);
                self.env.sink.set_delay(Duration::from_millis(delay));
            }
            92..=95 => {
                // The process dies at one of the next file or engine operations.
                self.env.sink.crash_after_commit(self.rng.random_bool(0.5));
                self.env.world.crash_after(self.rng.random_range(0..12));
            }
            96..=97 => ingest = self.crash(ingest).await,
            _ => {
                ingest.shutdown().await;
                for client in self.clients.drain(..) {
                    let _ = client.await;
                }
                if self.env.world.is_frozen() {
                    // The armed crash came during the shutdown.
                    return self.crash(ingest).await;
                }
                drop(ingest);
                self.log.push("restart".to_string());
                ingest = Arc::new(self.env.start().await);
            }
        }
        ingest
    }

    /// Stops the failures and waits until every table holds what its journal accepted.
    async fn drain(&mut self, mut ingest: Arc<Ingest>) -> Result<Arc<Ingest>, String> {
        if self.env.world.is_frozen() {
            ingest = self.crash(ingest).await;
        }
        // Disarms a crash that has not happened yet.
        self.env.world.revive();
        self.env.fs.clear_failures();
        self.env.sink.clear_failures();
        self.env.sink.set_delay(Duration::ZERO);
        for table in &self.tables {
            self.env.gate.set(table, Pressure::None);
        }
        for client in self.clients.drain(..) {
            let _ = client.await;
        }
        let drained = tokio::time::timeout(Duration::from_secs(600), async {
            loop {
                let status = ingest.status();
                if status.iter().all(|table| {
                    table.state == TableState::Active
                        && table.published_sequence == table.accepted_sequence
                        && table.buffered_rows == 0
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        match drained {
            Ok(()) => Ok(ingest),
            Err(_) => Err(format!("the tables did not drain: {:?}", ingest.status())),
        }
    }

    /// Compares what the engine holds with what the clients were told.
    fn check(&self) -> Result<Delivered, String> {
        let violations = self.env.sink.violations();
        if !violations.is_empty() {
            return Err(format!("the engine was asked for {violations:?}"));
        }
        // With one writer the publisher always knows where the table is.
        let conflicts = self.env.sink.conflicts();
        if conflicts > 0 {
            return Err(format!(
                "{conflicts} appends expected another committed sequence than the table's"
            ));
        }
        let oracle = lock(&self.oracle);
        let mut delivered_firsts: HashSet<i64> = HashSet::new();
        let mut delivered = Vec::new();
        for (index, table) in self.tables.iter().enumerate() {
            let commits = self.env.sink.commits(table);
            let mut seen: HashSet<i64> = HashSet::new();
            // The first id of every delivered append, in the order of the table's rows.
            let mut order: Vec<i64> = Vec::new();
            let mut summary = Vec::new();
            let mut last_through = 0;
            for commit in &commits {
                if commit.through <= last_through {
                    return Err(format!(
                        "{table}: commit through {} after {last_through}",
                        commit.through
                    ));
                }
                last_through = commit.through;
                let mut commit_ids = Vec::new();
                let mut commit_payloads = Vec::new();
                for batch in &commit.batches {
                    commit_ids.extend(ids(batch));
                    commit_payloads.extend(payloads(batch));
                }
                let mut at = 0;
                while at < commit_ids.len() {
                    let first = commit_ids[at];
                    let Some(attempt) = oracle.get(&first) else {
                        return Err(format!("{table}: row {first} does not start an append"));
                    };
                    if attempt.table != index {
                        return Err(format!(
                            "{table}: row {first} was appended to another table"
                        ));
                    }
                    let expected: Vec<i64> = (first..first + attempt.rows).collect();
                    let end = at + expected.len();
                    if commit_ids.get(at..end) != Some(expected.as_slice()) {
                        return Err(format!("{table}: the append at row {first} is not whole"));
                    }
                    if !seen.insert(first) {
                        return Err(format!(
                            "{table}: the append at row {first} was delivered twice"
                        ));
                    }
                    if attempt.outcome == Outcome::Refused {
                        return Err(format!(
                            "{table}: the refused append at row {first} was delivered"
                        ));
                    }
                    let intact =
                        expected
                            .iter()
                            .zip(&commit_payloads[at..end])
                            .all(|(id, payload)| {
                                payload.as_deref()
                                    == Some(payload_of(*id, attempt.payload).as_str())
                            });
                    if !intact {
                        return Err(format!(
                            "{table}: a payload of the append at row {first} changed"
                        ));
                    }
                    order.push(first);
                    at = end;
                }
                summary.push((commit.through, commit_ids));
            }
            // Acknowledged appends are in the table in the order of their sequences.
            let mut last_sequence = 0;
            for first in &order {
                if let Some(Outcome::Acknowledged { sequence }) =
                    oracle.get(first).map(|a| a.outcome)
                {
                    if sequence <= last_sequence {
                        return Err(format!(
                            "{table}: the append at row {first} (sequence {sequence}) follows sequence {last_sequence}"
                        ));
                    }
                    last_sequence = sequence;
                }
            }
            delivered_firsts.extend(seen);
            delivered.push(summary);
        }
        // Nothing acknowledged is lost, unless the sync mode allows a power loss to lose it.
        let durable = self.env.config.sync == SyncMode::Group || !self.power_lost;
        if durable {
            for (first, attempt) in oracle.iter() {
                if matches!(attempt.outcome, Outcome::Acknowledged { .. })
                    && !delivered_firsts.contains(first)
                {
                    return Err(format!(
                        "{}: the acknowledged append at row {first} ({:?}) is not in the table",
                        self.tables[attempt.table], attempt.outcome
                    ));
                }
            }
        }
        Ok(delivered)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What one schedule delivered and how often each kind of event happened in it.
struct Report {
    delivered: Delivered,
    acknowledged: usize,
    refused: usize,
    crashes: usize,
    metrics: crate::MetricsSnapshot,
}

fn run(seed: u64, steps: usize) -> Result<Report, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let mut run = Run::new(seed);
        let mut ingest = Arc::new(run.env.start().await);
        for _ in 0..steps {
            ingest = run.step(ingest).await;
        }
        let ingest = run.drain(ingest).await.map_err(|error| {
            format!(
                "{error}\nconfig: {:?}\nevents: {:?}",
                run.env.config, run.log
            )
        })?;
        let delivered = run.check().map_err(|error| {
            format!(
                "{error}\nconfig: {:?}\nevents: {:?}",
                run.env.config, run.log
            )
        })?;
        let metrics = ingest.metrics();
        ingest.shutdown().await;
        let oracle = lock(&run.oracle);
        let count = |wanted: fn(&Outcome) -> bool| {
            oracle
                .values()
                .filter(|attempt| wanted(&attempt.outcome))
                .count()
        };
        Ok(Report {
            delivered,
            acknowledged: count(|outcome| matches!(outcome, Outcome::Acknowledged { .. })),
            refused: count(|outcome| *outcome == Outcome::Refused),
            crashes: run.log.iter().filter(|event| *event != "restart").count(),
            metrics,
        })
    })
}

fn env_number(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
}

#[test]
fn random_schedules_deliver_every_acknowledged_row_once_and_in_order() {
    let seeds: Vec<u64> = match env_number("LAKESERVE_INGEST_SIM_SEED") {
        Some(seed) => vec![seed],
        None => (0..env_number("LAKESERVE_INGEST_SIM_SEEDS").unwrap_or(DEFAULT_SEEDS)).collect(),
    };
    let mut totals: HashMap<&str, u64> = HashMap::new();
    for &seed in &seeds {
        let report = match run(seed, STEPS) {
            Ok(report) => report,
            Err(error) => unreachable!(
                "seed {seed} failed (LAKESERVE_INGEST_SIM_SEED={seed} runs it alone): {error}"
            ),
        };
        *totals.entry("acknowledged").or_default() += report.acknowledged as u64;
        *totals.entry("refused").or_default() += report.refused as u64;
        *totals.entry("crashes").or_default() += report.crashes as u64;
        *totals.entry("replayed").or_default() += report.metrics.frames_replayed;
        *totals.entry("read back").or_default() += report.metrics.frames_read_back;
        *totals.entry("torn").or_default() += u64::from(report.metrics.torn_bytes_truncated > 0);
        *totals.entry("recovered").or_default() += report.metrics.publish_recovered;
        *totals.entry("journal errors").or_default() += report.metrics.journal_errors;
        *totals.entry("trimmed").or_default() += report.metrics.segments_deleted;
    }
    // The schedules must reach the cases they are meant to cover.
    if seeds.len() as u64 >= DEFAULT_SEEDS {
        for case in [
            "acknowledged",
            "refused",
            "crashes",
            "replayed",
            "read back",
            "torn",
            "recovered",
            "journal errors",
            "trimmed",
        ] {
            assert!(
                totals.get(case).copied().unwrap_or(0) > 0,
                "no schedule had {case}: {totals:?}"
            );
        }
    }
}

#[test]
fn a_seed_always_gives_the_same_schedule() {
    for seed in [3, 17, 42] {
        let first = run(seed, STEPS).unwrap();
        let second = run(seed, STEPS).unwrap();
        assert_eq!(first.delivered, second.delivered, "seed {seed}");
        assert_eq!(first.metrics, second.metrics, "seed {seed}");
        assert!(first.acknowledged > 0);
    }
}
