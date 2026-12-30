//! Whether work small enough for one worker runs whole on one, or spread over the owners of its
//! ranges: whichever is estimated to cost less, the query and the queries already running.
//!
//! A query or stage that decodes little runs whole on one worker by default
//! (`single_worker_threshold`): it then starts no task on every worker, gathers no partial
//! results, and no two workers read one file's metadata. But the stages of other queries read each
//! range on the worker that owns it, so one worker reading a whole query reads the ranges that
//! other workers hold from object storage, as if they were not cached. Spread over the owners of
//! its ranges, a partitioned scan reads each range where it is cached. A collected join reads
//! its other side whole on each worker of its stage, even the ranges another worker holds.
//!
//! What each costs depends on where the ranges were read and on how busy the workers are:
//!
//! - Where: the coordinator records the workers that read each column of each range
//!   ([`ReadLocality`]). Of each range, the columns the work reads are warm on the workers that read
//!   them. For a measured local scan on one host, the workers also share the OS page cache.
//!   Otherwise a column is cold on a worker that has not read it, unless a peer serves it.
//!   What no worker is known to have read is cold anywhere: spreading it is not credited with
//!   fetching it faster, so work whose data is nowhere warm stays whole, and is warm on its worker
//!   when it runs again. Data starts out warm on its owners when it is written through the cluster,
//!   or read by a stage that fans out.
//! - How busy: the coordinator times the tasks it runs on each worker ([`TaskTimes`]). Under
//!   load a task waits before and while it runs, and that wait is about as long for a small task
//!   as for one many times its size and varies widely from task to task. Work spread over several
//!   workers finishes with its slowest task, so it pays the longest of their waits, which exceeds
//!   the average wait the more workers it waits on (fork-join queueing; Dean and Barroso, "The
//!   Tail at Scale"). Each way is costed as the expected time of its slowest task, from the waits
//!   the latest small tasks on each worker met beyond their estimated time on an idle worker, as
//!   far as the tasks that ran beside them explain (a task alone waited for nothing), scaled by the tasks each worker runs now over those it ran on average (Little's law over the
//!   same task times), plus the core time it takes from the tasks running there: to first order,
//!   processor sharing delays each of them by that much. An
//!   idle cluster spreads work wherever that is faster; a busy one keeps small work whole, where
//!   its one task waits once. Whole work runs on the worker where it is expected to cost least:
//!   where it is warm unless that worker waits longer than fetching it elsewhere takes.
//! - Switching: another placement may cost more only until it has read the data once. Keep
//!   the cheaper placement until the time the alternative would have saved with warm data
//!   covers that first read. For joins that repeat scans, a less busy worker running the
//!   whole join can save more than spreading it.
//!
//! The rates are those of a worker reading Parquet from object storage, measured on Graviton4
//! hosts against S3 (see the constants). The choice follows from their ratios and the query's own
//! data, locality and load, not from a size threshold.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use datafusion::datasource::listing::PartitionedFile;
use lakeserve_execution::options::DistributedOptions;
use lakeserve_mesh::WorkerInfo;
use lakeserve_mesh::proto::TaskCost;

use super::placement::{Distribution, spread_owners};
use super::split::{OWNER_SCORE_BUDGET, Split, owner_of, ranked_workers};
use crate::locality::{ReadLocality, worker_bit};
use crate::steer::model::{Priors, local_seconds, serving_seconds};
use crate::task_times::Recent;
#[cfg(doc)]
use crate::task_times::TaskTimes;

/// Decoded bytes a core scans, filters and aggregates per second: the scans and aggregations of
/// single tables, warm on one worker, took 1.2 to 2.9 GB per second of a Graviton4 core, 1.4 at
/// the median.
pub(super) const DECODE_BYTES_PER_CORE_SECOND: f64 = 1.4e9;

/// Decoded bytes a worker fetches per second of ranges it does not hold: a cold read of a narrow
/// column from S3 by one worker measured about 175 MB/s decoded.
const FETCH_BYTES_PER_SECOND: f64 = 200e6;

/// The first byte of a worker's cold reads from object storage: a round trip to S3 takes 20 to
/// 30 ms, and a worker's reads of its ranges and their files' metadata go out together.
const FETCH_LATENCY_SECONDS: f64 = 0.025;

/// Decoded bytes a worker reads per second of ranges that another worker's cache holds, through
/// that worker, when workers read one another's caches (`peer_cache_reads`). A worker keeps as
/// many bytes in flight either way, so by Little's law its rate goes as the inverse of a read's
/// latency: reads of 1.2 to 1.3 MB that owners held took 3.7 to 4.3 ms on Graviton4 hosts, where
/// an S3 request for as much takes about 41 ms, so about ten times [`FETCH_BYTES_PER_SECOND`].
pub(super) const PEER_BYTES_PER_SECOND: f64 = 2e9;

/// The first byte of a worker's reads from another worker's cache: owners read the blocks they
/// held in 0.3 to 0.5 ms, before a round trip within the cluster.
const PEER_LATENCY_SECONDS: f64 = 0.001;

/// What each task beyond the first adds to a query's time: its start, plan decoding and the
/// gathering of its partial results.
pub(super) const TASK_LATENCY_SECONDS: f64 = 0.002;

/// Core time each task takes besides its scan: decoding its plan, opening its scans, and
/// producing and merging partial results. Under saturation, spreading the short queries of a
/// dashboard mix over four workers cost about 2% of throughput, some 5 ms of a core per task.
const TASK_CORE_SECONDS: f64 = 0.005;

/// How a query or stage small enough for one worker runs.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Choice {
    /// Whole on one worker, the first of this ranking that has room for it; each worker with the
    /// bytes of the work's ranges it is expected to hold, by which it is ranked.
    Whole(Vec<(usize, u64)>),
    /// Over the owners of its ranges, as a fanned-out stage is placed.
    Spread,
    /// Only the idle scan benefits from spreading over shared file pages.
    SharedPages,
}

/// What a worker would do of one way of running the work, in decoded bytes.
#[derive(Debug, Default, Clone, Copy)]
struct Share {
    /// Of ranges it holds.
    warm: f64,
    /// Of ranges it reads from the cache of their owner, which holds them.
    peer: f64,
    /// Of ranges only other workers hold, which it fetches from object storage, or has their
    /// owner fetch.
    elsewhere: f64,
    /// Of ranges no worker is known to have read.
    nowhere: f64,
    /// Of ranges it owns and serves to the workers that read them from its cache.
    served: f64,
    /// Whether the worker runs a task of it.
    tasked: bool,
}

/// Where a range is read when the query spreads. Leaf stages split their partitioned
/// ranges between workers and repeat the rest on just those workers. Above an exchange
/// every worker runs a task. Work with no repeated scans is placed together as stage zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Read {
    Partitioned(usize),
    Repeated(usize),
    All,
}

impl Default for Read {
    fn default() -> Self {
        Self::Partitioned(0)
    }
}

/// The owner of each range for locality, and the indices read on each worker if spread.
/// Only partitioned ranges compete for space under the stage's load bound.
fn distribute(
    workers: &[WorkerInfo],
    ranges: &[(&Split, Read)],
    distribution: Distribution<'_>,
) -> (Vec<usize>, Vec<Vec<usize>>) {
    #[derive(Default)]
    struct Leaf {
        partitioned: Vec<usize>,
        repeated: Vec<usize>,
    }
    let mut leaves = BTreeMap::<usize, Leaf>::new();
    let mut owners = vec![0; ranges.len()];
    let mut runs = vec![vec![]; workers.len()];
    for (i, &(split, read)) in ranges.iter().enumerate() {
        match read {
            Read::Partitioned(stage) => {
                leaves.entry(stage).or_default().partitioned.push(i);
                continue;
            }
            Read::Repeated(stage) => leaves.entry(stage).or_default().repeated.push(i),
            Read::All => {
                for run in &mut runs {
                    run.push(i);
                }
            }
        }
        owners[i] = owner_of(workers, location(&split.file), split.range).unwrap_or_default();
    }
    for Leaf {
        partitioned,
        repeated,
    } in leaves.into_values()
    {
        let splits = partitioned.iter().map(|&i| ranges[i].0).collect::<Vec<_>>();
        // If sampling missed the stage's partitioned ranges, assume all workers take part.
        let mut participants = vec![partitioned.is_empty(); workers.len()];
        for (i, owner) in partitioned
            .into_iter()
            .zip(spread_owners(workers, &splits, distribution))
        {
            owners[i] = owner;
            runs[owner].push(i);
            participants[owner] = true;
        }
        for (run, participates) in runs.iter_mut().zip(participants) {
            if participates {
                run.extend_from_slice(&repeated);
            }
        }
    }
    (owners, runs)
}

/// How a worker reads a column that only another worker has read.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fetch {
    Store,
    Peer,
    PageCache,
}

/// Chooses whether `splits`, which decode `decoded` bytes, run whole on one of `workers` or
/// spread over the owners of their ranges, where spreading runs `stages` tasks on each worker
/// and places ranges according to `distribution`. `recent` gives how busy each worker
/// is, and `locality` the readers of each range.
#[expect(clippy::too_many_arguments)]
pub(super) fn choose(
    mut splits: Vec<(&Split, Read)>,
    decoded: u64,
    stages: usize,
    workers: &[WorkerInfo],
    distribution: Distribution<'_>,
    recent: &[Recent],
    locality: &ReadLocality,
    memory: Option<Memory>,
    fetch: Fetch,
    measured: Option<f64>,
) -> (Choice, Vec<f64>, Memory) {
    // As `by_owned_bytes` bounds the rendezvous scores of a task: past the budget, the largest
    // splits stand for the rest.
    let limit = (OWNER_SCORE_BUDGET / workers.len().max(1)).max(1);
    if splits.len() > limit {
        splits.select_nth_unstable_by(limit - 1, |a, b| b.0.bytes.cmp(&a.0.bytes));
        splits.truncate(limit);
    }
    let total: u64 = splits.iter().map(|(split, _)| split.bytes).sum();
    let Some((largest, _)) = splits.iter().max_by_key(|(split, _)| split.bytes) else {
        return (
            Choice::Whole((0..workers.len()).map(|worker| (worker, 0)).collect()),
            vec![],
            Memory::default(),
        );
    };
    // Ties go to the rendezvous order of the largest range, as a lookup of one file retries.
    let fallback = ranked_workers(workers, location(&largest.file), largest.range);
    if workers.len() < 2 || total == 0 {
        return (
            Choice::Whole(fallback.into_iter().map(|worker| (worker, 0)).collect()),
            vec![],
            Memory::default(),
        );
    }
    let bits: Vec<u64> = workers.iter().map(|w| worker_bit(&w.id)).collect();
    // The share of each range's columns that each worker read, its columns taken as alike in size,
    // and the most that any worker read.
    let readers = locality.readers(
        splits
            .iter()
            .map(|(split, _)| (location(&split.file), split.range, &split.columns[..])),
    );
    let read: Vec<Vec<f64>> = readers
        .iter()
        .map(|columns| {
            bits.iter()
                .map(|&bit| {
                    let held = columns
                        .iter()
                        .filter(|&&readers| readers & bit != 0)
                        .count();
                    held as f64 / columns.len().max(1) as f64
                })
                .collect()
        })
        .collect();
    let most: Vec<f64> = read
        .iter()
        .map(|shares| shares.iter().copied().fold(0.0, f64::max))
        .collect();
    let (owners, runs) = distribute(workers, &splits, distribution);
    // A worker holds what it read, and is taken to hold what it owns and no worker is known to
    // have read, as owners do once a stage reads it.
    let mut held = vec![0u64; workers.len()];
    for (i, ((split, _), &owner)) in splits.iter().zip(&owners).enumerate() {
        for (worker, held) in held.iter_mut().enumerate() {
            let unread = if worker == owner { 1.0 - most[i] } else { 0.0 };
            *held += (split.bytes as f64 * (read[i][worker] + unread)).round() as u64;
        }
    }
    let decoded_of = |split: &Split| decoded as f64 * split.bytes as f64 / total as f64;
    // With peer reads, the owner of each range, whose cache a worker reads it from.
    let owner: Vec<Option<usize>> = splits
        .iter()
        .map(|(split, _)| match fetch {
            Fetch::Peer => owner_of(workers, location(&split.file), split.range),
            _ => None,
        })
        .collect();
    // What each worker would do, its ranges where they are held now or, `warmed`, once it read
    // them: of each range, the columns it read are warm, those that only another worker read are
    // elsewhere, and those that none read nowhere, the most read by one worker standing for all
    // that any read. With peer reads, a worker reads what the range's owner holds from it, and
    // the rest through it; the owner keeps what it serves, and the worker what it reads again.
    let shares = |whole: Option<usize>, warmed: bool| {
        let mut shares = vec![Share::default(); workers.len()];
        let mut charge = |i: usize, worker: usize| {
            let split = splits[i].0;
            shares[worker].tasked = true;
            let bytes = decoded_of(split);
            let own = read[i][worker];
            let owner = owner[i].filter(|&owner| owner != worker);
            let (warm, peer, elsewhere) = match (owner, warmed) {
                (_, true) => (1.0, 0.0, 0.0),
                (None, false) => (own, 0.0, most[i] - own),
                (Some(owner), false) => {
                    let peer = (read[i][owner] - own).max(0.0);
                    (own, peer, (most[i] - own - peer).max(0.0))
                }
            };
            let share = &mut shares[worker];
            share.warm += bytes * warm;
            share.peer += bytes * peer;
            share.elsewhere += bytes * elsewhere;
            share.nowhere += bytes * (1.0 - warm - peer - elsewhere).max(0.0);
            // The owner sends the runner all that the runner does not hold, fetching first what
            // the owner does not hold itself.
            if let Some(owner) = owner {
                shares[owner].served += bytes * (1.0 - warm);
            }
        };
        match whole {
            Some(worker) => (0..splits.len()).for_each(|i| charge(i, worker)),
            None => {
                for (worker, run) in runs.iter().enumerate() {
                    for &i in run {
                        charge(i, worker);
                    }
                }
            }
        }
        shares
    };
    let stages = stages.max(1);
    let decode = measured.map_or(DECODE_BYTES_PER_CORE_SECOND, |seconds| {
        decoded.max(1) as f64 / (seconds - TASK_CORE_SECONDS)
    });
    // Ranges never read share the store across the cluster. Their
    // reader does not get a shorter first byte by choosing whichever
    // worker most recently happened to see the shortest request.
    let mut first = recent
        .iter()
        .filter_map(|load| load.timings.map(|s| s.store_first_byte_us))
        .filter(|&us| us > 0)
        .collect::<Vec<_>>();
    let middle = first.len() / 2;
    let shared_start = if first.is_empty() {
        FETCH_LATENCY_SECONDS
    } else {
        *first.select_nth_unstable(middle).1 as f64 / 1e6
    };
    let cost =
        |shares: &[Share], stages| cost(shares, stages, workers, recent, decode, shared_start);
    // Whole, the work may run on any worker: the one that holds its ranges reads them warm, and
    // another fetches them, but may finish sooner if it waits less. Each is costed alike, and the
    // ranking puts the cheapest first, so that work that a busy worker holds goes to one less busy
    // when the waiting saved there outweighs the reading (as affinity scheduling weighs the
    // queues of the servers that hold a task's data against those of the rest; Xie, Yekkehkhany
    // and Lu, "Scheduling with multi-level data locality", 2016). Work warm on several workers
    // goes to the least busy of them. Ties keep the order of the bytes held, then the rendezvous
    // order.
    let wholes: Vec<(f64, f64)> = (0..workers.len())
        .map(|worker| {
            let (cost, idle) = cost(&shares(Some(worker), false), 1);
            (cost, idle[worker])
        })
        .collect();
    let mut ranking = fallback;
    ranking.sort_by_key(|&worker| std::cmp::Reverse(held[worker]));
    // For a first read or a learned price, sample counts must not break
    // locality ties by rounding. Keep the existing full-precision ranking
    // for cached work priced by bytes, including the inputs of joins.
    let stabilize = measured.is_some() || most.iter().all(|&held| held == 0.0);
    let rank_cost = |worker: usize| {
        let seconds = wholes[worker].0;
        if stabilize {
            (seconds * 1e9).round()
        } else {
            seconds
        }
    };
    ranking.sort_by(|&a, &b| rank_cost(a).total_cmp(&rank_cost(b)));
    let whole = wholes[ranking[0]].0;
    let mut distributed = shares(None, false);
    let (spread, spread_idle) = cost(&distributed, stages);
    log::debug!(
        "{} ranges decoding {decoded} bytes in {stages} stages ({} reads), recent {:?}: whole on {} {whole:.4} s, \
         spread {spread:.4} s",
        splits.len(),
        runs.iter().map(Vec::len).sum::<usize>(),
        recent
            .iter()
            .map(|r| (r.delays.len(), mean(&r.delays), r.jobs, r.running))
            .collect::<Vec<_>>(),
        workers[ranking[0]].id,
    );
    // The price now and once warm, for a whole run at a given rank or for spreading.
    #[derive(Clone, Copy)]
    struct Estimate {
        rank: Option<usize>,
        now: f64,
        warm: f64,
    }
    let whole_at = |rank: usize| {
        let worker = ranking[rank];
        Estimate {
            rank: Some(rank),
            now: wholes[worker].0,
            warm: cost(&shares(Some(worker), true), 1).0,
        }
    };
    let fanned = Estimate {
        rank: None,
        now: spread,
        warm: cost(&shares(None, true), stages).0,
    };
    let (mut chosen, mut other) = if spread < whole {
        (fanned, whole_at(0))
    } else {
        (whole_at(0), fanned)
    };
    // Spreading a join that repeats scans may leave its busiest worker doing nearly
    // all the work. If a busy worker would run it whole, also consider warming a
    // less busy worker to take entire runs of the join.
    let running = recent[ranking[0]].running;
    if chosen.rank.is_some()
        && running > 0.0
        && splits
            .iter()
            .any(|(_, read)| matches!(read, Read::Repeated(_) | Read::All))
    {
        for (rank, &worker) in ranking.iter().enumerate().skip(1) {
            if recent[worker].running < running {
                let candidate = whole_at(rank);
                if candidate.warm < chosen.warm.min(other.warm) {
                    other = candidate;
                }
            }
        }
    }
    // As in the rent-or-buy problem (Karlin et al., competitive snoopy caching),
    // pay for a colder first run once the savings with its data warm cover the
    // extra fetch. A passing change of load need not pay for a switch.
    let toward = match other.rank {
        None => Toward::Spread,
        Some(0) => Toward::Whole,
        Some(rank) => Toward::Move(twox_hash::XxHash3_64::oneshot(
            workers[ranking[rank]].id.as_bytes(),
        )),
    };
    let mut regret = memory
        .filter(|m| m.toward == toward)
        .map_or(0.0, |m| m.regret);
    if other.warm < chosen.warm {
        regret += chosen.warm - other.warm;
        let switching = (other.now - other.warm) - (chosen.now - chosen.warm);
        if regret >= switching {
            chosen = other;
            regret = 0.0;
        }
    }
    let spreads = chosen.rank.is_none();
    let memory = Memory {
        toward,
        regret,
        spreads,
    };
    if let Some(rank) = chosen.rank {
        ranking[..=rank].rotate_right(1);
    }
    // Keep accumulating savings toward the ordinary switch. Until it pays
    // for itself, only this idle scan can borrow the other workers' file
    // pages. Compare both placements at that price and leave unread columns
    // cold. Once the ordinary choice spreads, record its readers as usual.
    let mut single = shares(Some(ranking[0]), false);
    let read = single[ranking[0]];
    if !spreads && fetch == Fetch::PageCache {
        for share in single.iter_mut().chain(&mut distributed) {
            share.warm += share.elsewhere;
            share.elsewhere = 0.0;
        }
        let (shared, idle) = cost(&distributed, stages);
        let whole = cost(&single, 1).0;
        if shared < whole {
            log::debug!(
                "spread over shared file pages: whole {whole:.4} s, spread {shared:.4} s, {:.0} bytes warm",
                single[ranking[0]].warm
            );
            return (Choice::SharedPages, idle, memory);
        }
    }
    log::debug!(
        "{}: whole on {} would read {:.0} bytes warm, {:.0} from their owners' caches, {:.0} that \
         other workers hold, {:.0} that none read",
        if spreads { "spread" } else { "whole" },
        workers[ranking[0]].id,
        read.warm,
        read.peer,
        read.elsewhere,
        read.nowhere,
    );
    if spreads {
        (Choice::Spread, spread_idle, memory)
    } else {
        // A whole run may start on another worker of the ranking, expected to take what it would
        // there when idle.
        let idle = wholes.iter().map(|&(_, idle)| idle).collect();
        (
            Choice::Whole(ranking.into_iter().map(|w| (w, held[w])).collect()),
            idle,
            memory,
        )
    }
}

/// A switch between running whole and spreading, or a move between workers.
/// Savings toward a move belong to the destination worker, whose rank can change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Toward {
    #[default]
    Spread,
    Whole,
    Move(u64),
}

/// Seconds the alternative placement would have saved with its data warm.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Memory {
    toward: Toward,
    regret: f64,
    spreads: bool,
}

/// Two whole executions confirm a price. Until then only the parallel
/// portion of a first observation can pay for opening a scan elsewhere.
#[derive(Debug, Clone, Copy)]
pub(crate) struct History {
    at: Instant,
    last: f64,
    confirmed: f64,
    provisional: f64,
    /// Savings toward a switch at the learned price belong only to this expression.
    pub(crate) placement: Memory,
}

const HISTORY_AGE: Duration = Duration::from_secs(120);

impl History {
    pub(crate) fn observe(previous: Option<Self>, sample: TaskCost, now: Instant) -> Self {
        let last = if sample.cpu_us >= sample.elapsed_us && sample.elapsed_us != 0 {
            sample.cpu_us as f64 / 1e6
        } else {
            0.0
        };
        let recent = previous.filter(|history| now.duration_since(history.at) < HISTORY_AGE);
        let confirmed = recent.map_or(0.0, |history| last.min(history.last));
        // A cold start can include serial work opening files. Discount a full
        // core for the duration of the task and amortize what remains over
        // the two observations normally needed. A second, cheaper sample
        // (including a blocked task) always supersedes this estimate.
        let provisional = if recent.is_none() && last > 0.0 {
            (last - sample.elapsed_us as f64 / 1e6) / 2.0
        } else {
            0.0
        };
        log::debug!("whole execution {sample:?}, confirmed {confirmed:.6} core seconds");
        Self {
            at: now,
            last,
            confirmed,
            provisional,
            placement: recent
                .filter(|_| confirmed > 0.0)
                .map(|history| history.placement)
                .unwrap_or_default(),
        }
    }

    fn seconds(self, now: Instant) -> Option<f64> {
        (now.duration_since(self.at) < HISTORY_AGE && self.confirmed > 0.0)
            .then_some(self.confirmed)
    }

    /// A worker that served a column may still need its file's metadata. Require
    /// enough additional CPU time to pay for opening the scan on a new worker.
    pub(super) fn price(
        self,
        recent: &[Recent],
        decoded: u64,
        workers: &[WorkerInfo],
        options: &DistributedOptions,
        peer_reads: bool,
    ) -> Option<f64> {
        let now = Instant::now();
        let seconds = self.seconds(now).or_else(|| {
            (peer_reads && now.duration_since(self.at) < HISTORY_AGE && self.provisional > 0.0)
                .then_some(self.provisional)
        })?;
        let extra = seconds - TASK_CORE_SECONDS - decoded as f64 / DECODE_BYTES_PER_CORE_SECOND;
        if extra <= 0.0 {
            return None;
        }
        // Once this expression spread, a change in store latency alone
        // need not pay the opening cost again. The current locality and
        // task costs still decide whether it should stay spread.
        if peer_reads && !self.placement.spreads {
            let priors = Priors::new(options, true);
            for (worker, load) in workers.iter().zip(recent) {
                let startup = priors.observed(load.timings).store_costs.0;
                if extra * 1e6 / f64::from(worker.cores.max(1)) <= startup {
                    return None;
                }
            }
        }
        Some(seconds)
    }
}

/// The mean of `samples`, if any.
fn mean(samples: &[f64]) -> Option<f64> {
    (!samples.is_empty()).then(|| samples.iter().sum::<f64>() / samples.len() as f64)
}

/// What a worker's task of the work takes: the first round trip of its cold reads, then its
/// fetching overlapped with its core time.
#[derive(Debug, Default, Clone, Copy)]
struct TaskTime {
    first: f64,
    fetch: f64,
    /// Seconds on the worker's cores when it runs nothing else.
    cpu: f64,
}

impl TaskTime {
    fn idle(&self) -> f64 {
        self.first + self.fetch.max(self.cpu)
    }

    /// What it may take on a worker, given how its recent tasks fared: its idle time, delayed
    /// as one of them was, scaled to the tasks the worker runs now.
    fn outcomes(&self, recent: &Recent) -> Vec<f64> {
        let scale = recent.wait_scale();
        match recent.delays.is_empty() {
            true => vec![self.idle()],
            false => recent
                .delays
                .iter()
                .map(|delay| self.idle() + delay * scale)
                .collect(),
        }
    }
}

/// The expected time until the slowest of several workers finishes, given what each worker's
/// task may take as equally likely outcomes, independently; workers with none run no task. A query
/// waits for all of its tasks, so spreading it pays the slowest worker's delay, which under load
/// exceeds the average delay (fork-join queueing).
fn expected_slowest(outcomes: &[Vec<f64>]) -> f64 {
    let mut points: Vec<(f64, usize)> = outcomes
        .iter()
        .enumerate()
        .flat_map(|(worker, values)| values.iter().map(move |&value| (value, worker)))
        .collect();
    points.sort_by(|a, b| a.0.total_cmp(&b.0));
    // The distribution of the slowest is the product of the workers' distributions.
    let mut counts = vec![0usize; outcomes.len()];
    let mut missing = outcomes.iter().filter(|values| !values.is_empty()).count();
    let mut product = 1.0;
    let mut before = 0.0;
    let mut expected = 0.0;
    for (value, worker) in points {
        let count = &mut counts[worker];
        product *= match *count {
            0 => {
                missing -= 1;
                1.0 / outcomes[worker].len() as f64
            }
            had => (had + 1) as f64 / had as f64,
        };
        *count += 1;
        let cdf = if missing == 0 { product } else { 0.0 };
        expected += value * (cdf - before);
        before = cdf;
    }
    expected
}

/// The estimated seconds a way of running the work costs, with `stages` tasks on each worker
/// that runs some of it: the time until its slowest task finishes, and the delay its core time
/// causes the jobs running where it runs.
///
/// A worker overlaps fetching with decoding, so its time is the longer of the two, after the first
/// round trip of its cold reads. Ranges only other workers hold are fetched by each worker at its
/// own rate. Ranges no worker is known to have read are charged whole to every worker that reads
/// any of them, as from one pipe: spreading cold data is not credited with fetching it faster,
/// since workers that split a file each read its metadata.
fn cost(
    shares: &[Share],
    stages: usize,
    workers: &[WorkerInfo],
    recent: &[Recent],
    decode: f64,
    shared_start: f64,
) -> (f64, Vec<f64>) {
    let nowhere = shares.iter().map(|share| share.nowhere).sum::<f64>() / FETCH_BYTES_PER_SECOND;
    let mut outcomes: Vec<Vec<f64>> = vec![vec![]; workers.len()];
    let mut idle = vec![0.0; workers.len()];
    let mut taken = 0.0;
    let mut tasks = 0usize;
    for (worker, ((share, info), recent)) in shares.iter().zip(workers).zip(recent).enumerate() {
        let cores = f64::from(info.cores.max(1));
        // Serving its ranges to the workers that read them takes the cores of the jobs running
        // on the owner.
        let sample = recent.timings.unwrap_or_default();
        taken += share.served * serving_seconds(sample) / cores * recent.running;
        if !share.tasked {
            continue;
        }
        tasks += stages;
        let core_seconds = (share.warm + share.peer + share.elsewhere + share.nowhere) / decode
            + TASK_CORE_SECONDS * stages as f64;
        let store = match sample.store_first_byte_us {
            0 => FETCH_LATENCY_SECONDS,
            us => us as f64 / 1e6,
        };
        // Per-request rates include queueing and overlap. They price
        // individual pieces, whereas this estimate models the aggregate
        // throughput of a whole task with many concurrent streams.
        let time = TaskTime {
            first: if share.nowhere > 0.0 {
                shared_start
            } else if share.elsewhere > 0.0 {
                store
            } else if share.peer > 0.0 {
                PEER_LATENCY_SECONDS
            } else {
                0.0
            },
            fetch: share.warm * local_seconds(sample) / cores
                + share.peer / PEER_BYTES_PER_SECOND
                + share.elsewhere / FETCH_BYTES_PER_SECOND
                + if share.nowhere > 0.0 { nowhere } else { 0.0 },
            cpu: core_seconds / cores,
        };
        idle[worker] = time.idle();
        outcomes[worker] = time.outcomes(recent);
        // Its core time delays each job running there by as much, as processor sharing divides
        // the cores between them (to first order).
        taken += core_seconds / cores * recent.running;
    }
    (
        expected_slowest(&outcomes) + TASK_LATENCY_SECONDS * tasks.saturating_sub(1) as f64 + taken,
        idle,
    )
}

fn location(file: &PartitionedFile) -> &str {
    file.object_meta.location.as_ref()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::split;
    use crate::test::worker;

    /// The default `fanout_load_bound`.
    const BOUND: Distribution<'static> = Distribution::Bytes(1.25);

    fn splits(count: usize, bytes: u64) -> Vec<Split> {
        (0..count)
            .map(|i| Split {
                file: PartitionedFile::new(format!("t/{i}.parquet"), bytes),
                range: 0,
                bytes,
                columns: std::sync::Arc::new([]),
            })
            .collect()
    }

    fn partitioned<'a>(splits: &[&'a Split]) -> Vec<(&'a Split, Read)> {
        splits
            .iter()
            .map(|&split| (split, Read::default()))
            .collect()
    }

    /// The choice with each worker running `jobs` lately, its small work delayed by about as many
    /// times 10 ms.
    fn pick(
        splits: &[&Split],
        decoded: u64,
        stages: usize,
        workers: &[WorkerInfo],
        jobs: &[f64],
        locality: &ReadLocality,
        previous: Option<Memory>,
    ) -> Choice {
        let recent: Vec<Recent> = jobs.iter().map(|&jobs| loaded(jobs)).collect();
        choose(
            partitioned(splits),
            decoded,
            stages,
            workers,
            BOUND,
            &recent,
            locality,
            previous,
            Fetch::Store,
            None,
        )
        .0
    }

    fn loaded(jobs: f64) -> Recent {
        Recent {
            delays: match jobs > 0.0 {
                true => vec![0.0, 0.02 * jobs],
                false => vec![],
            },
            jobs,
            running: jobs,
            timings: None,
        }
    }

    #[test]
    fn only_recent_repeated_parallel_work_raises_the_estimate() {
        let now = Instant::now();
        let sample = TaskCost {
            cpu_us: 600_000,
            elapsed_us: 100_000,
        };
        let first = History::observe(None, sample, now);
        assert_eq!(first.seconds(now), None);
        let second = History::observe(
            Some(first),
            TaskCost {
                cpu_us: 900_000,
                ..sample
            },
            now,
        );
        assert_eq!(second.seconds(now), Some(0.6));
        let mut second = second;
        second.placement.regret = 0.75;
        assert_eq!(
            History::observe(Some(second), sample, now).placement.regret,
            0.75
        );
        let later = now + HISTORY_AGE;
        assert_eq!(second.seconds(later), None);
        let fresh = History::observe(Some(second), sample, later);
        assert_eq!(fresh.seconds(later), None);
        assert_eq!(fresh.placement.regret, 0.0);
        let blocked = History::observe(
            Some(fresh),
            TaskCost {
                elapsed_us: 800_000,
                ..sample
            },
            later,
        );
        assert_eq!(blocked.seconds(later), None);
        assert_eq!(
            History::observe(Some(blocked), sample, later).seconds(later),
            None
        );
    }

    #[test]
    fn the_slowest_worker_is_expected_past_the_mean_of_any() {
        assert!((expected_slowest(&[vec![1.0]]) - 1.0).abs() < 1e-9);
        assert!((expected_slowest(&[vec![1.0, 3.0]]) - 2.0).abs() < 1e-9);
        // Two workers each 1 or 3 equally: the slowest is 3 unless both are 1.
        let both = expected_slowest(&[vec![1.0, 3.0], vec![1.0, 3.0]]);
        assert!((both - 2.5).abs() < 1e-9, "{both}");
        // A worker that runs nothing does not count.
        let one = expected_slowest(&[vec![1.0, 3.0], vec![]]);
        assert!((one - 2.0).abs() < 1e-9, "{one}");
    }

    fn workers() -> Vec<WorkerInfo> {
        ["a", "b", "c", "d"].map(|id| worker(id, 8)).to_vec()
    }

    /// Each of `stages` read where a fanned-out stage places its splits.
    fn read_by_owners(workers: &[WorkerInfo], stages: &[&[Split]]) -> ReadLocality {
        let locality = ReadLocality::default();
        for splits in stages {
            let refs: Vec<&Split> = splits.iter().collect();
            for (split, owner) in splits.iter().zip(spread_owners(workers, &refs, BOUND)) {
                locality.record(&workers[owner].id, &split::reads([split])[..]);
            }
        }
        locality
    }

    #[test]
    fn a_repeated_scan_runs_only_on_workers_of_its_own_stage() {
        let workers = workers();
        let splits = splits(4, 8 << 20);
        let ranges = [
            (&splits[0], Read::Partitioned(1)),
            (&splits[0], Read::Repeated(1)),
            (&splits[2], Read::All),
            (&splits[3], Read::Partitioned(2)),
        ];
        let (owners, runs) = distribute(&workers, &ranges, BOUND);
        for (i, run) in runs.iter().enumerate() {
            assert_eq!(run.contains(&0), owners[0] == i);
            assert_eq!(run.contains(&1), owners[0] == i);
            assert!(run.contains(&2));
            assert_eq!(run.contains(&3), owners[3] == i);
        }
    }

    #[test]
    fn work_whose_ranges_their_owners_hold_spreads_on_an_idle_cluster() {
        let workers = workers();
        let splits = splits(12, 8 << 20);
        let locality = read_by_owners(&workers, &[&splits[..]]);
        let refs: Vec<&Split> = splits.iter().collect();
        assert_eq!(
            pick(&refs, 60 << 20, 1, &workers, &[0.0; 4], &locality, None),
            Choice::Spread
        );
        // The more stages spreading starts, the more it costs; past the time it saves, never.
        let staged = pick(&refs, 60 << 20, 100, &workers, &[0.0; 4], &locality, None);
        assert!(matches!(staged, Choice::Whole(_)), "{staged:?}");
    }

    #[test]
    fn only_a_large_parallel_first_sample_can_pay_for_an_early_spread() {
        let now = Instant::now();
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let price = |h: History, peers| {
            h.price(
                &[Recent::default(), Recent::default()],
                1 << 20,
                &workers,
                &options,
                peers,
            )
        };
        let heavy = TaskCost {
            cpu_us: 3_000_000,
            elapsed_us: 1_000_000,
        };
        let first = History::observe(None, heavy, now);
        assert_eq!(price(first, true), Some(1.0));
        assert_eq!(price(first, false), None);
        let expired = History {
            at: now - HISTORY_AGE,
            ..first
        };
        assert_eq!(price(expired, true), None);
        let blocked = TaskCost {
            cpu_us: 500_000,
            ..heavy
        };
        assert_eq!(
            price(History::observe(Some(first), blocked, now), true),
            None
        );
        let serial = TaskCost {
            elapsed_us: heavy.cpu_us,
            ..heavy
        };
        assert_eq!(price(History::observe(None, serial, now), true), None);
        assert_eq!(
            price(History::observe(Some(first), heavy, now), true),
            Some(3.0)
        );
    }

    #[test]
    fn a_warm_spread_does_not_pay_to_open_the_scan_again() {
        let now = Instant::now();
        let sample = TaskCost {
            cpu_us: 200_000,
            elapsed_us: 80_000,
        };
        let first = History::observe(None, sample, now);
        let mut history = History::observe(Some(first), sample, now);
        let workers = [worker("a", 4), worker("b", 4)];
        let options = DistributedOptions::default();
        let costs = |h: History| {
            h.price(
                &[Recent::default(), Recent::default()],
                1 << 20,
                &workers,
                &options,
                true,
            )
        };
        assert_eq!(costs(history), None);
        history.placement.spreads = true;
        assert_eq!(costs(history), Some(0.2));
        history.at = now - HISTORY_AGE;
        assert_eq!(costs(history), None);
    }

    #[test]
    fn work_whose_ranges_no_worker_holds_runs_whole() {
        let workers = workers();
        let splits = splits(12, 8 << 20);
        let refs: Vec<&Split> = splits.iter().collect();
        let choice = pick(
            &refs,
            60 << 20,
            1,
            &workers,
            &[0.0; 4],
            &ReadLocality::default(),
            None,
        );
        assert!(matches!(choice, Choice::Whole(_)), "{choice:?}");
    }

    #[test]
    fn idle_sample_counts_do_not_break_ties_for_cold_or_measured_scans() {
        let workers = workers();
        let splits = splits(12, 8 << 20);
        let refs: Vec<_> = splits.iter().collect();
        let locality = ReadLocality::default();
        let rank = |recent: &[Recent], measured| {
            let (choice, _, _) = choose(
                partitioned(&refs),
                60 << 20,
                1,
                &workers,
                BOUND,
                recent,
                &locality,
                None,
                Fetch::Peer,
                measured,
            );
            order(&choice)
        };
        for (cached, measured) in [(0, None), (1, Some(0.1))] {
            for worker in &workers {
                locality.record(&worker.id, &split::reads(&splits[..cached])[..]);
            }
            let mut recent = vec![Recent::default(); workers.len()];
            let idle = rank(&recent, measured);
            for count in 1..=64 {
                recent[idle[0]].delays = vec![0.0; count];
                assert_eq!(rank(&recent, measured), idle);
            }
            recent[idle[0]] = loaded(3.0);
            assert_ne!(rank(&recent, measured)[0], idle[0]);
        }
    }

    #[test]
    fn work_that_ran_whole_on_a_worker_runs_there_again() {
        let workers = workers();
        let splits = splits(12, 8 << 20);
        let locality = ReadLocality::default();
        locality.record("c", &split::reads(&splits)[..]);
        let refs: Vec<&Split> = splits.iter().collect();
        let choice = pick(&refs, 60 << 20, 1, &workers, &[0.0; 4], &locality, None);
        assert!(matches!(choice, Choice::Whole(_)), "{choice:?}");
        let Choice::Whole(ranking) = choice else {
            return;
        };
        assert_eq!(
            ranking[0],
            (2, 12 * (8 << 20)),
            "the worker that read it all"
        );
    }

    #[test]
    fn work_runs_whole_where_other_queries_read_most_of_its_columns() {
        let workers = workers();
        let columns = |names: &[&str]| -> std::sync::Arc<[std::sync::Arc<str>]> {
            names
                .iter()
                .map(|&name| std::sync::Arc::from(name))
                .collect()
        };
        let splits = split::reading(splits(4, 8 << 20), &columns(&["x", "y", "z"]));
        // Another query read two of its three columns on "c", and a third the other on "a".
        let locality = ReadLocality::default();
        let read = |worker: &str, names: &[&str]| {
            let splits = split::reading(splits.clone(), &columns(names));
            locality.record(worker, &split::reads(&splits)[..]);
        };
        read("c", &["x", "y"]);
        read("a", &["z"]);
        let refs: Vec<&Split> = splits.iter().collect();
        let choice = pick(&refs, 30 << 20, 1, &workers, &[0.0; 4], &locality, None);
        assert_eq!(order(&choice)[..2], [2, 0], "{choice:?}");
        let Choice::Whole(ranking) = choice else {
            return;
        };
        // It holds two thirds of each range, and the third that no worker read of those it owns.
        let held = |worker: usize| {
            ranking
                .iter()
                .find(|&&(w, _)| w == worker)
                .map_or(0, |&(_, held)| held)
        };
        let range = (8u64 << 20) as f64;
        let owned = |worker: usize| {
            let owners = spread_owners(&workers, &refs, BOUND);
            owners.iter().filter(|&&owner| owner == worker).count() as f64
        };
        for (worker, read) in [(2, 2.0 / 3.0), (0, 1.0 / 3.0), (1, 0.0)] {
            let expected = range * (4.0 * read + owned(worker) / 3.0);
            assert!(
                (held(worker) as f64 - expected).abs() < 4.0,
                "{worker}: {ranking:?}"
            );
        }
    }

    /// The workers of a whole choice, the first first.
    fn order(choice: &Choice) -> Vec<usize> {
        match choice {
            Choice::Whole(ranking) => ranking.iter().map(|&(worker, _)| worker).collect(),
            Choice::Spread | Choice::SharedPages => vec![],
        }
    }

    #[test]
    fn a_busy_holder_gives_small_work_to_a_less_busy_worker_and_keeps_large_work() {
        let workers = workers();
        let small = splits(1, 2 << 20);
        let large = splits(12, 64 << 20);
        let locality = ReadLocality::default();
        locality.record("c", &split::reads(&small)[..]);
        locality.record("c", &split::reads(&large)[..]);
        let small: Vec<&Split> = small.iter().collect();
        let large: Vec<&Split> = large.iter().collect();
        // The holder's small tasks waited up to 200 ms lately; the others' up to 20 ms.
        let busy = [1.0, 1.0, 10.0, 1.0];
        // Fetching 2 MiB takes some 35 ms: less than the wait it saves.
        let choice = pick(&small, 2 << 20, 1, &workers, &busy, &locality, None);
        assert!(order(&choice)[0] != 2, "{choice:?}");
        assert_eq!(order(&choice).last(), Some(&2), "{choice:?}");
        // Fetching 768 MiB takes seconds: it stays with its holder, the rest in rendezvous order.
        let choice = pick(&large, 768 << 20, 1, &workers, &busy, &locality, None);
        assert_eq!(order(&choice)[0], 2, "{choice:?}");
        // Unloaded, the holder keeps both.
        let choice = pick(&small, 2 << 20, 1, &workers, &[0.0; 4], &locality, None);
        assert_eq!(order(&choice)[0], 2, "{choice:?}");
    }

    #[test]
    fn work_warm_on_several_workers_runs_on_the_least_busy() {
        let workers = workers();
        let splits = splits(4, 8 << 20);
        let locality = ReadLocality::default();
        locality.record("a", &split::reads(&splits)[..]);
        locality.record("d", &split::reads(&splits)[..]);
        let refs: Vec<&Split> = splits.iter().collect();
        let choice = pick(
            &refs,
            32 << 20,
            1,
            &workers,
            &[6.0, 0.0, 0.0, 2.0],
            &locality,
            None,
        );
        assert_eq!(order(&choice)[..2], [3, 0], "{choice:?}");
        // Each worker is expected to take its own time when idle: cold where it holds nothing.
        let recent: Vec<Recent> = [6.0, 0.0, 0.0, 2.0].map(loaded).to_vec();
        let (_, idle, _) = choose(
            partitioned(&refs),
            32 << 20,
            1,
            &workers,
            BOUND,
            &recent,
            &locality,
            None,
            Fetch::Store,
            None,
        );
        assert!(idle[1] > idle[3] + 0.1, "{idle:?}");
        assert_eq!(idle[0], idle[3]);
    }

    #[test]
    fn work_placed_on_a_worker_meanwhile_sends_the_next_elsewhere() {
        let workers = workers();
        let splits = splits(4, 8 << 20);
        let locality = ReadLocality::default();
        locality.record("a", &split::reads(&splits)[..]);
        locality.record("d", &split::reads(&splits)[..]);
        let refs: Vec<&Split> = splits.iter().collect();
        // Both waited alike lately, but four tasks have since started on the first.
        let mut recent: Vec<Recent> = [2.0; 4].map(loaded).to_vec();
        let choice = |recent: &[Recent]| {
            let chosen = choose(
                partitioned(&refs),
                32 << 20,
                1,
                &workers,
                BOUND,
                recent,
                &locality,
                None,
                Fetch::Store,
                None,
            );
            order(&chosen.0)
        };
        let first = choice(&recent)[0];
        assert!([0, 3].contains(&first));
        recent[first].running += 4.0;
        let next = choice(&recent)[0];
        assert!([0, 3].contains(&next) && next != first, "{next}");
    }

    #[test]
    fn workers_holding_nothing_fall_back_in_the_rendezvous_order_of_the_largest_range() {
        let workers = workers();
        let one = splits(1, 8 << 20);
        let refs: Vec<&Split> = one.iter().collect();
        let choice = pick(
            &refs,
            8 << 20,
            1,
            &workers,
            &[0.0; 4],
            &ReadLocality::default(),
            None,
        );
        assert!(matches!(choice, Choice::Whole(_)), "{choice:?}");
        let Choice::Whole(ranking) = choice else {
            return;
        };
        let order: Vec<usize> = ranking.iter().map(|&(worker, _)| worker).collect();
        assert_eq!(order, ranked_workers(&workers, "t/0.parquet", 0));
    }

    #[test]
    fn a_busy_cluster_keeps_small_work_whole_and_spreads_what_saves_more() {
        let workers = workers();
        let small = splits(4, 128 << 10);
        let large = splits(12, 10 << 20);
        let locality = read_by_owners(&workers, &[&small[..], &large[..]]);
        let small: Vec<&Split> = small.iter().collect();
        let large: Vec<&Split> = large.iter().collect();
        // Every worker runs a job per core; half its small work waited some 160 ms.
        let busy = [8.0; 4];
        let choice = pick(&small, 512 << 10, 1, &workers, &busy, &locality, None);
        assert!(matches!(choice, Choice::Whole(_)), "{choice:?}");
        // Idle, the same small work spreads: its ranges are cached on their owners.
        assert_eq!(
            pick(&small, 512 << 10, 1, &workers, &[0.0; 4], &locality, None),
            Choice::Spread
        );
        // Work that would read 90 MiB cold on one worker still spreads.
        assert_eq!(
            pick(&large, 120 << 20, 1, &workers, &busy, &locality, None),
            Choice::Spread
        );
    }

    #[test]
    fn sustained_waits_can_warm_another_worker_without_spreading_the_join() {
        let workers = [worker("a", 4), worker("b", 4)];
        let splits = splits(2, 32 << 20);
        let locality = ReadLocality::default();
        locality.record("a", &split::reads(&splits)[..]);
        let pick = |workers: &[WorkerInfo], jobs, memory| {
            let (choice, _, kept) = choose(
                vec![(&splits[0], Read::All), (&splits[1], Read::Partitioned(0))],
                64 << 20,
                2,
                workers,
                BOUND,
                &[loaded(jobs), loaded(0.0)],
                &locality,
                memory,
                Fetch::Store,
                None,
            );
            (order(&choice).first().copied(), kept)
        };
        // A passing delay costs less than fetching the input again.
        let (first, mut saved) = pick(&workers, 1.0, None);
        assert_eq!(first, Some(0));
        assert!(matches!(saved.toward, Toward::Move(_)));
        assert!(saved.regret > 0.0);
        let (idle, reset) = pick(&workers, 0.0, Some(saved));
        assert_eq!(idle, Some(0));
        assert_eq!(reset.regret, 0.0);
        // Savings toward warming b cannot pay for a replacement worker.
        let replacement = [worker("a", 4), worker("c", 4)];
        let (_, restarted) = pick(&replacement, 1.0, Some(saved));
        assert_eq!(restarted.regret, saved.regret);
        let mut runs = 1;
        loop {
            let (next, kept) = pick(&workers, 1.0, Some(saved));
            if next == Some(1) {
                assert_eq!(kept.regret, 0.0);
                break;
            }
            assert_eq!(next, Some(0));
            runs += 1;
            assert!(
                runs < 100,
                "a sustained wait should pay for warming the idle worker"
            );
            saved = kept;
        }
    }

    #[test]
    fn work_switches_ways_once_staying_has_cost_what_switching_does() {
        let workers = workers();
        let splits = splits(12, 64 << 20);
        // One worker read it all: spread, the owners would read their shares cold.
        let locality = ReadLocality::default();
        locality.record("c", &split::reads(&splits)[..]);
        let refs: Vec<&Split> = splits.iter().collect();
        let idle = vec![Recent::default(); 4];
        let mut memory = None;
        let mut runs = 0;
        loop {
            let (choice, _, kept) = choose(
                partitioned(&refs),
                768 << 20,
                1,
                &workers,
                BOUND,
                &idle,
                &locality,
                memory,
                Fetch::Store,
                None,
            );
            runs += 1;
            if choice == Choice::Spread {
                assert_eq!(kept.regret, 0.0, "a switch spends what was saved up");
                break;
            }
            assert!(runs < 100, "never spread");
            memory = Some(kept);
        }
        // Each run whole costs some 50 ms more than spread over owners holding their shares
        // would, and warming them about a second: some twenty runs.
        assert!((10..40).contains(&runs), "{runs}");
    }

    #[test]
    fn many_splits_are_weighed_by_the_largest() {
        let workers = workers();
        let many = splits(OWNER_SCORE_BUDGET, 64 << 10);
        let locality = read_by_owners(&workers, &[&many[..]]);
        let refs: Vec<&Split> = many.iter().collect();
        assert_eq!(
            pick(&refs, 100 << 20, 1, &workers, &[0.0; 4], &locality, None),
            Choice::Spread
        );
    }

    #[test]
    fn sharing_file_pages_leaves_unread_columns_cold() {
        let workers = [worker("a", 4), worker("b", 4)];
        let mut splits = splits(2, 32 << 20);
        let locality = ReadLocality::default();
        for split in &mut splits {
            split.columns = ["x".into()].into();
        }
        locality.record("a", &split::reads(&splits)[..]);
        for split in &mut splits {
            split.columns = ["x".into(), "y".into()].into();
        }
        let refs = splits.iter().collect::<Vec<_>>();
        let (choice, idle, _) = choose(
            partitioned(&refs),
            64 << 20,
            1,
            &workers,
            BOUND,
            &[Recent::default(), Recent::default()],
            &locality,
            None,
            Fetch::PageCache,
            Some(0.2),
        );
        assert_eq!(order(&choice)[0], 0);
        let cold_half = FETCH_LATENCY_SECONDS + (32 << 20) as f64 / FETCH_BYTES_PER_SECOND;
        assert!((idle[0] - cold_half).abs() < 1e-9);
        assert!(idle[1] > cold_half);
    }

    #[test]
    fn a_busy_owner_gives_small_work_to_an_idle_worker_that_reads_its_cache() {
        let workers = workers();
        let splits = splits(1, 16 << 20);
        let refs: Vec<&Split> = splits.iter().collect();
        let owner = owner_of(&workers, "t/0.parquet", 0).unwrap_or(usize::MAX);
        let locality = read_by_owners(&workers, &[&splits]);
        let mut jobs = [0.0; 4];
        jobs[owner] = 6.0;
        let recent: Vec<Recent> = jobs.map(loaded).to_vec();
        let first = |fetch| {
            let chosen = choose(
                partitioned(&refs),
                64 << 20,
                1,
                &workers,
                BOUND,
                &recent,
                &locality,
                None,
                fetch,
                None,
            );
            order(&chosen.0).first().copied()
        };
        // Fetched from object storage, the range costs another worker more than the owner's wait.
        assert_eq!(first(Fetch::Store), Some(owner));
        // From the owner's cache, it costs less.
        assert!(first(Fetch::Peer).is_some_and(|worker| worker != owner));
    }

    #[test]
    fn a_worker_that_reads_its_owners_cache_is_expected_to_finish_sooner_than_one_that_fetches() {
        let workers = workers();
        let splits = splits(1, 16 << 20);
        let refs: Vec<&Split> = splits.iter().collect();
        let owner = owner_of(&workers, "t/0.parquet", 0).unwrap_or(usize::MAX);
        let locality = read_by_owners(&workers, &[&splits]);
        let idle = vec![Recent::default(); 4];
        let times = |fetch| {
            let (choice, times, _) = choose(
                partitioned(&refs),
                64 << 20,
                1,
                &workers,
                BOUND,
                &idle,
                &locality,
                None,
                fetch,
                None,
            );
            assert_eq!(order(&choice).first(), Some(&owner));
            times
        };
        let (fetching, reading) = (times(Fetch::Store), times(Fetch::Peer));
        for (worker, (fetching, reading)) in fetching.iter().zip(&reading).enumerate() {
            match worker == owner {
                true => assert_eq!(reading, fetching),
                false => assert!(reading < fetching, "{reading} {fetching}"),
            }
        }
    }

    #[test]
    fn serving_a_range_delays_the_jobs_on_its_owner() {
        let workers = workers();
        let share = Share {
            served: 8e9,
            ..Share::default()
        };
        let mut shares = vec![Share::default(); 4];
        shares[0] = share;
        shares[1] = Share {
            warm: 1e6,
            tasked: true,
            ..Share::default()
        };
        let busy: Vec<Recent> = [4.0, 0.0, 0.0, 0.0].map(loaded).to_vec();
        let idle = vec![Recent::default(); 4];
        let decode = DECODE_BYTES_PER_CORE_SECOND;
        let (loaded_cost, _) = cost(&shares, 1, &workers, &busy, decode, FETCH_LATENCY_SECONDS);
        let (idle_cost, _) = cost(&shares, 1, &workers, &idle, decode, FETCH_LATENCY_SECONDS);
        // A second of a core of one of its eight, for each of the four jobs running there.
        assert!(
            (loaded_cost - idle_cost - 4.0 / 8.0).abs() < 1e-9,
            "{loaded_cost} {idle_cost}"
        );
    }
}
