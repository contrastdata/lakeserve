//! Results of parts of plans, kept in memory for later queries whose plans compute the same.
//!
//! An artifact is what a part of a plan computed from the data it read: its rows, or the table a
//! hash join built of them. It is kept by a fingerprint that covers that part of the plan, the
//! data it read, and what kind of artifact it is, so a query finds an artifact only for a part
//! that would compute it again.
//!
//! The cache owns the memory of what it holds, which no query reserves. It holds at most its
//! limit, and less while the memory governor has it give memory back to queries
//! ([`ArtifactCache::resize`]). What it keeps is what saves the most time for the memory it
//! takes: the benefit of an artifact is the time it took to compute per byte, counted once when
//! it is stored and again each time a query uses it, and halved every five minutes. To make room
//! the cache evicts the artifact of the least benefit among a few taken at random, and declines
//! an artifact of less benefit than what it would evict.
//!
//! A query that uses an artifact shares it, and evicting it then would free nothing: the cache
//! evicts only what nothing else holds, and counts the rest as held, beyond its capacity if need
//! be, until a later call finds it free.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use datafusion::config::ConfigOptions;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::fingerprint::{Fingerprint, PlanFingerprints};
use datafusion::physical_plan::joins::JoinBuildHistory;
use datafusion::physical_plan::reuse::{PlanArtifacts, artifact_kind};
use datafusion::prelude::{SessionConfig, SessionContext};
use lakeserve_common_datafusion::fingerprint::{fingerprint_in, query_fingerprints};
use rand::{RngExt, rng};

use crate::kept_rows::KeptRows;
use crate::options::{JoinBuildReuse, LakeserveOptions};

/// The benefit of an artifact halves in this time.
const HALF_LIFE: Duration = Duration::from_secs(300);
/// To make room the cache evicts the artifact of the least benefit among this many taken at
/// random.
const SAMPLE: usize = 8;
/// An artifact takes at most this part of the limit: a larger one would evict most of the others.
const ENTRY_SHARE: usize = 4;
/// What an entry takes beside its artifact, roughly: its key, its place in the index and its
/// counts.
const ENTRY_OVERHEAD: usize = 160;

/// The scan bytes worth trading for a resident hash build. Its size estimates the cost
/// of materializing it again; a CPU-heavy build counts the time it took instead, as bytes at
/// 128 MiB/s.
pub fn build_savings_bytes(cost: Duration, resident_bytes: u64) -> u128 {
    let time_bytes = cost.as_micros() * (128 << 20) / 1_000_000;
    time_bytes.max(u128::from(resident_bytes))
}

/// What a cache holds: an operator knows the type of the artifacts it keeps.
pub type Artifact = Arc<dyn Any + Send + Sync>;

struct Entry {
    key: Fingerprint,
    artifact: Artifact,
    /// What kind of artifact it is, by the name users see.
    kind: &'static str,
    /// What it takes of the cache: the bytes of its artifact and of its entry.
    bytes: usize,
    /// The time its artifact took to compute, which each use saves.
    cost: Duration,
    /// Its benefit at `as_of`, when it was stored or last used.
    benefit: f64,
    as_of: Instant,
    /// The times that queries used it.
    hits: u64,
}

impl Entry {
    /// What one use adds to its benefit: the time saved per byte kept.
    fn benefit_of_use(&self) -> f64 {
        self.cost.as_secs_f64() / self.bytes as f64
    }

    fn benefit(&self, now: Instant) -> f64 {
        decayed(self.benefit, self.as_of, now)
    }
}

/// Frees what the cache evicted outside any query's scope: the cache owns it, and the query whose
/// thread evicts it, or the memory governor's, is not to be credited with memory it never counted.
/// The cache evicts only what nothing else holds, so this frees the artifacts themselves.
fn free(evicted: Vec<Entry>) {
    lakeserve_memory::detached(|| drop(evicted));
}

/// `benefit` as of `as_of`, as of `now`.
fn decayed(benefit: f64, as_of: Instant, now: Instant) -> f64 {
    let age = now.saturating_duration_since(as_of);
    benefit * (-age.as_secs_f64() / HALF_LIFE.as_secs_f64()).exp2()
}

/// What became of an artifact that the cache was given to keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Insertion {
    /// The cache holds it.
    Stored,
    /// The cache holds another of its key, which it keeps.
    Held,
    /// The cache does not hold it: it is larger than one may be, or of less benefit than what
    /// it would evict.
    Declined,
}

/// The name users see of the kind of `artifact`: the rows that a query returned, those of a
/// part of a plan, or what a hash join builds.
fn kind_of(artifact: &Artifact) -> &'static str {
    match artifact.downcast_ref::<KeptRows>() {
        Some(rows) => rows.kind(),
        None if artifact.is::<crate::pruning_keys::PruningBuild>() => "pruning_keys",
        None if artifact.is::<lakeserve_iceberg::datasource::scan::PlannedFiles>() => "scan_files",
        None => artifact_kind(artifact.as_ref()).unwrap_or("other"),
    }
}

/// An entry of the cache, as [`ArtifactCache::entries`] lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct ArtifactEntry {
    /// What kind of artifact it is: `result`, `part`, `join_table`, `join_tables`,
    /// `pruning_keys` or `scan_files`.
    pub kind: &'static str,
    /// The key the artifact is kept by.
    pub key: Fingerprint,
    /// What it takes of the cache: the bytes of its artifact and of its entry.
    pub bytes: usize,
    /// The time the artifact took to compute, which each use saves.
    pub cost: Duration,
    /// The times that queries used it.
    pub hits: u64,
    /// When a query last used it, or when it was stored if none has.
    pub last_used: SystemTime,
    /// Its benefit now: the time that it saved per byte, counted once when it was stored and
    /// again for each use, and halved every five minutes. The cache evicts the entries of the
    /// least benefit first.
    pub benefit: f64,
}

#[derive(Default)]
struct State {
    entries: Vec<Entry>,
    // Bound both routing metadata and each advertisement. Losing a hint only costs locality.
    advertised: HashMap<Fingerprint, (u128, Fingerprint)>,
    changes: tokio::sync::watch::Sender<()>,
    /// Where the entry of a key is in `entries`.
    index: HashMap<Fingerprint, usize>,
    held: usize,
    /// What the memory governor lets the cache hold.
    capacity: usize,
}

impl State {
    fn push(&mut self, entry: Entry) {
        self.held += entry.bytes;
        self.index.insert(entry.key, self.entries.len());
        self.entries.push(entry);
    }

    /// Takes the entry at `at` out of the cache. Its routing advertisements stay until
    /// [`State::forget`] commits the eviction, so an eviction undone keeps them.
    fn take(&mut self, at: usize) -> Entry {
        let entry = self.entries.swap_remove(at);
        self.index.remove(&entry.key);
        if let Some(moved) = self.entries.get(at) {
            self.index.insert(moved.key, at);
        }
        self.held -= entry.bytes;
        entry
    }

    /// Stops advertising the hash tables of `evicted`.
    fn forget(&mut self, evicted: &[Entry]) {
        let tables: HashSet<Fingerprint> = evicted
            .iter()
            .filter(|entry| matches!(entry.kind, "join_table" | "join_tables"))
            .map(|entry| entry.key)
            .collect();
        if tables.is_empty() {
            return;
        }
        let previous = self.advertised.len();
        self.advertised
            .retain(|_, (_, actual)| !tables.contains(actual));
        if self.advertised.len() != previous {
            self.changes.send_replace(());
        }
    }

    /// The entry of the least benefit that nothing else holds, among [`SAMPLE`] taken at random,
    /// or among all if they are fewer or none of those is free.
    ///
    /// Whoever holds an artifact got it from [`ArtifactCache::get`] under the lock of the cache,
    /// or kept its own when it stored it: an artifact that only the cache holds, read under that
    /// lock, is one that evicting frees.
    fn victim(&self, now: Instant) -> Option<usize> {
        let least = |sample: &mut dyn Iterator<Item = usize>| {
            sample
                .filter(|&at| Arc::strong_count(&self.entries[at].artifact) == 1)
                .min_by(|&a, &b| {
                    let (a, b) = (&self.entries[a], &self.entries[b]);
                    a.benefit(now).total_cmp(&b.benefit(now))
                })
        };
        let entries = self.entries.len();
        if entries > SAMPLE {
            let mut rng = rng();
            let sample = &mut (0..SAMPLE).map(|_| rng.random_range(0..entries));
            if let Some(at) = least(sample) {
                return Some(at);
            }
        }
        least(&mut (0..entries))
    }

    /// Evicts entries that nothing else holds until the cache holds no more than its capacity,
    /// or only entries that are held; returns them.
    fn trim(&mut self, now: Instant) -> Vec<Entry> {
        let mut evicted = Vec::new();
        while self.held > self.capacity {
            let Some(at) = self.victim(now) else {
                break;
            };
            evicted.push(self.take(at));
        }
        self.forget(&evicted);
        evicted
    }

    /// Evicts entries that nothing else holds until the cache holds `additional` bytes less than
    /// its capacity, none of more benefit than `at_most`; returns them, or `None` with nothing
    /// evicted if that leaves too little room.
    fn make_room(&mut self, additional: usize, at_most: f64, now: Instant) -> Option<Vec<Entry>> {
        let mut evicted = Vec::new();
        while self.held.saturating_add(additional) > self.capacity {
            match self.victim(now) {
                Some(at) if self.entries[at].benefit(now) <= at_most => {
                    evicted.push(self.take(at));
                }
                _ => {
                    evicted.into_iter().for_each(|entry| self.push(entry));
                    return None;
                }
            }
        }
        self.forget(&evicted);
        Some(evicted)
    }
}

/// What the cache did since it started.
#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    stored: AtomicU64,
    evicted: AtomicU64,
    declined_size: AtomicU64,
    declined_room: AtomicU64,
    saved_nanos: AtomicU64,
    stored_nanos: AtomicU64,
}

/// A snapshot of the cache, for metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArtifactCacheStats {
    pub entries: usize,
    pub held_bytes: usize,
    pub capacity_bytes: usize,
    pub limit_bytes: usize,
    /// Artifacts that queries took from the cache, and those they asked for that it did not hold.
    pub hits: u64,
    pub misses: u64,
    pub stored: u64,
    pub evicted: u64,
    /// Artifacts not stored: larger than one may be, and of less benefit than what they would
    /// evict.
    pub declined_size: u64,
    pub declined_room: u64,
    /// The time that the artifacts taken from the cache took to compute, and that those stored
    /// did.
    pub saved_nanos: u64,
    pub stored_nanos: u64,
}

/// The artifacts a server keeps, of the plans of all its sessions.
pub struct ArtifactCache {
    join_history: Mutex<Option<Arc<JoinBuildHistory>>>,
    limit: usize,
    state: Mutex<State>,
    counters: Counters,
}

impl std::fmt::Debug for ArtifactCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArtifactCache")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl ArtifactCache {
    /// An empty cache of at most `limit` bytes; `None` if `limit` is zero.
    pub fn new(limit: usize) -> Option<Arc<Self>> {
        (limit > 0).then(|| {
            Arc::new(Self {
                limit,
                state: Mutex::new(State {
                    capacity: limit,
                    ..State::default()
                }),
                counters: Counters::default(),
                join_history: Mutex::default(),
            })
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The artifact of `key`, if the cache holds it, for a query that uses it in the place of
    /// computing it: the use counts toward the benefit of the artifact, and as time saved.
    pub fn get(&self, key: &Fingerprint) -> Option<Artifact> {
        self.get_at(key, Instant::now())
    }

    /// The artifact of `key`, if the cache holds it, for a caller that computes it anyway, as a
    /// session that verifies what it could take: no use of it, and counted as none.
    pub fn peek(&self, key: &Fingerprint) -> Option<Artifact> {
        let state = self.state();
        let at = state.index.get(key)?;
        Some(Arc::clone(&state.entries[*at].artifact))
    }

    fn get_at(&self, key: &Fingerprint, now: Instant) -> Option<Artifact> {
        let found = {
            let mut state = self.state();
            let at = state.index.get(key).copied();
            at.map(|at| {
                let entry = &mut state.entries[at];
                entry.benefit = entry.benefit(now) + entry.benefit_of_use();
                entry.as_of = now;
                entry.hits += 1;
                (Arc::clone(&entry.artifact), entry.cost)
            })
        };
        let counters = &self.counters;
        let Some((artifact, cost)) = found else {
            counters.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        counters.hits.fetch_add(1, Ordering::Relaxed);
        counters
            .saved_nanos
            .fetch_add(nanos(cost), Ordering::Relaxed);
        Some(artifact)
    }

    /// Keeps `artifact` of `bytes` bytes, which took `cost` to compute, as that of `key`; returns
    /// whether the cache holds it then. It does not if the artifact is larger than one may be,
    /// or of less benefit than what it would evict.
    ///
    /// The artifact must be all that the part of the plan computes: one of a part that stopped
    /// early, as below a limit or in a query that was cancelled or failed, would give later
    /// queries fewer rows than theirs.
    pub fn insert(
        &self,
        key: Fingerprint,
        artifact: Artifact,
        bytes: usize,
        cost: Duration,
    ) -> bool {
        self.insert_at(key, artifact, bytes, cost, Instant::now())
    }

    fn insert_at(
        &self,
        key: Fingerprint,
        artifact: Artifact,
        bytes: usize,
        cost: Duration,
        now: Instant,
    ) -> bool {
        self.store(key, artifact, bytes, cost, now) != Insertion::Declined
    }

    fn store(
        &self,
        key: Fingerprint,
        artifact: Artifact,
        bytes: usize,
        cost: Duration,
        now: Instant,
    ) -> Insertion {
        let counters = &self.counters;
        let bytes = bytes.saturating_add(ENTRY_OVERHEAD);
        if bytes > self.limit / ENTRY_SHARE {
            counters.declined_size.fetch_add(1, Ordering::Relaxed);
            return Insertion::Declined;
        }
        let mut entry = Entry {
            key,
            kind: kind_of(&artifact),
            artifact,
            bytes,
            cost,
            benefit: 0.0,
            as_of: now,
            hits: 0,
        };
        entry.benefit = entry.benefit_of_use();
        // Dropped once the cache is unlocked: freeing what they hold may take long.
        let (evicted, stored) = {
            let mut state = self.state();
            if state.index.contains_key(&key) {
                return Insertion::Held;
            }
            // What the cache holds beyond its capacity, it held while queries used it.
            let mut evicted = state.trim(now);
            let room = state.make_room(bytes, entry.benefit, now);
            let stored = room.is_some();
            if let Some(more) = room {
                evicted.extend(more);
                state.push(entry);
            }
            (evicted, stored)
        };
        counters
            .evicted
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        free(evicted);
        if !stored {
            counters.declined_room.fetch_add(1, Ordering::Relaxed);
            return Insertion::Declined;
        }
        counters.stored.fetch_add(1, Ordering::Relaxed);
        counters
            .stored_nanos
            .fetch_add(nanos(cost), Ordering::Relaxed);
        Insertion::Stored
    }

    /// What the cache holds: more than its capacity while queries use what it would evict.
    pub fn held(&self) -> usize {
        self.state().held
    }

    /// The most the memory governor lets the cache hold now.
    pub fn capacity(&self) -> usize {
        self.state().capacity
    }

    /// The most the cache holds.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// The most bytes of one artifact that the cache keeps now: a quarter of its limit, and no
    /// more than the memory governor lets it hold.
    pub fn room(&self) -> usize {
        (self.limit / ENTRY_SHARE)
            .min(self.capacity())
            .saturating_sub(ENTRY_OVERHEAD)
    }

    /// Lets the cache hold at most `capacity` bytes, up to its limit, evicting what it holds
    /// beyond that and nothing else holds; returns the bytes of what it evicted, which are those
    /// the process gets back. What a query still uses stays, and is evicted by a later call
    /// that finds it free.
    pub fn resize(&self, capacity: usize) -> usize {
        let now = Instant::now();
        let evicted = {
            let mut state = self.state();
            state.capacity = capacity.min(self.limit);
            state.trim(now)
        };
        self.counters
            .evicted
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        let bytes = evicted.iter().map(|entry| entry.bytes).sum();
        free(evicted);
        bytes
    }

    /// Evicts every artifact that no query holds, and forgets what the builds of joins cost, as
    /// a server that starts holds and knows nothing; returns the bytes evicted. What a query
    /// still holds stays, and is evicted once it is free.
    pub fn clear(&self) -> usize {
        let now = Instant::now();
        let evicted = {
            let mut state = self.state();
            let capacity = state.capacity;
            state.capacity = 0;
            let evicted = state.trim(now);
            state.capacity = capacity;
            evicted
        };
        *self
            .join_history
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        self.counters
            .evicted
            .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        let bytes = evicted.iter().map(|entry| entry.bytes).sum();
        free(evicted);
        bytes
    }

    /// The entries of the cache as of now. Listing them uses none, and changes neither their
    /// benefit nor the counts of the cache; the cache is locked only while they are copied.
    pub fn entries(&self) -> Vec<ArtifactEntry> {
        let (now, wall) = (Instant::now(), SystemTime::now());
        let copied: Vec<_> = {
            let state = self.state();
            let entries = state.entries.iter();
            entries
                .map(|entry| {
                    let Entry {
                        key,
                        artifact: _,
                        kind,
                        bytes,
                        cost,
                        benefit,
                        as_of,
                        hits,
                    } = entry;
                    (*kind, *key, *bytes, *cost, *benefit, *as_of, *hits)
                })
                .collect()
        };
        copied
            .into_iter()
            .map(|(kind, key, bytes, cost, benefit, as_of, hits)| {
                let since = now.saturating_duration_since(as_of);
                ArtifactEntry {
                    kind,
                    key,
                    bytes,
                    cost,
                    hits,
                    last_used: wall.checked_sub(since).unwrap_or(wall),
                    benefit: decayed(benefit, as_of, now),
                }
            })
            .collect()
    }

    /// Subscribe to changes in the bounded set of reusable join tables advertised by a worker.
    pub fn watch_builds(&self) -> tokio::sync::watch::Receiver<()> {
        self.state().changes.subscribe()
    }

    /// Advertise the coordinator's identity only while the prepared worker plan's actual
    /// hash table is resident. Placement aliases are never used to retrieve cached results.
    pub fn observe_build(&self, routing: Fingerprint, actual: Fingerprint) {
        const MAX_ADVERTISED: usize = 64;
        let mut state = self.state();
        let Some(entry) = state.index.get(&actual).map(|&at| &state.entries[at]) else {
            return;
        };
        if !matches!(entry.kind, "join_table" | "join_tables") {
            return;
        }
        let hint = (build_savings_bytes(entry.cost, entry.bytes as u64), actual);
        if state.advertised.get(&routing) == Some(&hint) {
            return;
        }
        if state.advertised.len() >= MAX_ADVERTISED && !state.advertised.contains_key(&routing) {
            let least = state
                .advertised
                .iter()
                .min_by_key(|(key, (saved, _))| (*saved, **key))
                .map(|(key, (saved, _))| (*saved, *key));
            if let Some((saved, key)) = least {
                if (hint.0, routing) <= (saved, key) {
                    return;
                }
                state.advertised.remove(&key);
            }
        }
        state.advertised.insert(routing, hint);
        state.changes.send_replace(());
    }

    pub fn cached_builds(&self) -> Vec<(Duration, Fingerprint, usize)> {
        let state = self.state();
        state
            .advertised
            .iter()
            .filter_map(|(key, (_, actual))| {
                let &at = state.index.get(actual)?;
                let entry = &state.entries[at];
                Some((entry.cost, *key, entry.bytes))
            })
            .collect()
    }

    pub fn stats(&self) -> ArtifactCacheStats {
        let counters = &self.counters;
        let state = self.state();
        ArtifactCacheStats {
            entries: state.entries.len(),
            held_bytes: state.held,
            capacity_bytes: state.capacity,
            limit_bytes: self.limit,
            hits: counters.hits.load(Ordering::Relaxed),
            misses: counters.misses.load(Ordering::Relaxed),
            stored: counters.stored.load(Ordering::Relaxed),
            evicted: counters.evicted.load(Ordering::Relaxed),
            declined_size: counters.declined_size.load(Ordering::Relaxed),
            declined_room: counters.declined_room.load(Ordering::Relaxed),
            saved_nanos: counters.saved_nanos.load(Ordering::Relaxed),
            stored_nanos: counters.stored_nanos.load(Ordering::Relaxed),
        }
    }
}

/// The cache as the operators of the sessions that reuse artifacts find it.
impl PlanArtifacts for ArtifactCache {
    fn join_build_history(&self, options: &ConfigOptions) -> Option<Arc<JoinBuildHistory>> {
        let reuse = &LakeserveOptions::of(options).ok()?.reuse;
        (reuse.enabled && reuse.join_builds == JoinBuildReuse::Adaptive).then(|| {
            let mut history = self
                .join_history
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            Arc::clone(history.get_or_insert_with(Default::default))
        })
    }

    fn fingerprint(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> Option<Fingerprint> {
        // The plans that operators ask about are the build sides of joins.
        let reuses = |options: &LakeserveOptions| {
            options.reuse.enabled && options.reuse.join_builds != JoinBuildReuse::Off
        };
        if !LakeserveOptions::of(config.options()).is_ok_and(reuses) {
            return None;
        }
        let fingerprint = fingerprint_in(plan, config);
        // One of several valid results stands in for another only where a single copy of it
        // feeds a query: an artifact would make it the result of every query. The states of an
        // aggregation stand in for no other run's.
        if fingerprint.any_valid || fingerprint.partial {
            return None;
        }
        fingerprint.fingerprint.ok()
    }

    fn verify(&self, options: &ConfigOptions) -> bool {
        LakeserveOptions::of(options).is_ok_and(|options| options.reuse.verify)
    }

    fn get(&self, key: &Fingerprint) -> Option<Artifact> {
        ArtifactCache::get(self, key)
    }

    fn peek(&self, key: &Fingerprint) -> Option<Artifact> {
        ArtifactCache::peek(self, key)
    }

    fn begin_lookup(&self, key: &Fingerprint) -> Option<Artifact> {
        self.peek(key)
    }

    fn finish_lookup(&self, key: &Fingerprint, used: bool) {
        if used {
            // The caller pins the entry through this call.
            drop(self.get(key));
        } else {
            self.counters.misses.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn insert(&self, key: Fingerprint, artifact: Artifact, bytes: usize, cost: Duration) -> bool {
        self.store(key, artifact, bytes, cost, Instant::now()) == Insertion::Stored
    }

    fn room(&self) -> usize {
        ArtifactCache::room(self)
    }

    fn max_bytes(&self, options: &ConfigOptions) -> usize {
        let of_session =
            LakeserveOptions::of(options).map_or(0, |options| options.reuse.join_builds_max_size);
        ArtifactCache::room(self).min(usize::try_from(of_session).unwrap_or(usize::MAX))
    }
}

/// The fingerprints that the parts of one query of a session with `options` share, if the
/// session reuses what its plans compute: the query carries them in the configuration of its
/// session, where each part that asks for the fingerprint of a node finds it, computed once for
/// the query.
pub fn fingerprints_for_query(options: &ConfigOptions) -> Option<Arc<PlanFingerprints>> {
    let reuse = &LakeserveOptions::of(options).ok()?.reuse;
    let fingerprinted = reuse.rows || reuse.subplans || reuse.join_builds != JoinBuildReuse::Off;
    (reuse.enabled && fingerprinted).then(|| Arc::new(query_fingerprints(options)))
}

/// A context of one query of the session of `ctx`, whose configuration carries the fingerprints
/// that the parts of the query share, if the session reuses what its plans compute (see
/// [`fingerprints_for_query`]): a copy of the state of the session, with its runtime and its
/// extensions.
pub fn query_context(ctx: &SessionContext) -> Option<SessionContext> {
    let fingerprints = fingerprints_for_query(ctx.state_ref().read().config().options())?;
    let mut state = ctx.state();
    state.config_mut().set_extension(fingerprints);
    Some(SessionContext::new_with_state(state))
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    fn key(n: u64) -> Fingerprint {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&n.to_le_bytes());
        Fingerprint::from_bytes(bytes)
    }

    /// The number kept as the artifact of the key of `n`, if the cache holds one.
    fn get(cache: &ArtifactCache, n: u64) -> Option<u64> {
        let artifact = cache.get(&key(n))?;
        Some(*artifact.downcast::<u64>().unwrap())
    }

    fn secs(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    /// A cache that holds `artifacts` artifacts of `bytes` bytes.
    fn cache(artifacts: usize, bytes: usize) -> Arc<ArtifactCache> {
        ArtifactCache::new(artifacts * (bytes + ENTRY_OVERHEAD)).unwrap()
    }

    /// Keeps the number `n` as the artifact of the key of `n`.
    fn insert(cache: &ArtifactCache, n: u64, bytes: usize, cost: Duration) -> bool {
        cache.insert(key(n), Arc::new(n), bytes, cost)
    }

    #[test]
    fn routing_advertises_only_resident_builds_and_bounds_the_report() {
        let cache = cache(256, 128);
        let mut changes = cache.watch_builds();
        let entry = |n, kind| Entry {
            key: key(n),
            kind,
            artifact: Arc::new(n),
            bytes: 64,
            cost: Duration::from_millis(n),
            benefit: 1.,
            as_of: Instant::now(),
            hits: 0,
        };
        let mut state = cache.state();
        for n in 0..100 {
            state.push(entry(n, "join_table"));
        }
        state.push(entry(100, "part"));
        // A large build from warm input can be cheap to construct and still avoid a large read.
        state.push(Entry {
            bytes: 64 << 20,
            cost: Duration::ZERO,
            ..entry(101, "join_table")
        });
        drop(state);
        for n in 0..=102 {
            cache.observe_build(key(1000 + n), key(n));
        }
        let mut hints = cache.cached_builds();
        hints.sort_unstable();
        assert_eq!(hints.len(), 64);
        assert_eq!(hints[0].1, key(1101));
        assert_eq!(hints[1].1, key(1037));
        assert_eq!(hints[63].1, key(1099));
        changes.borrow_and_update();
        cache.resize(0);
        assert!(changes.has_changed().unwrap());
        assert!(cache.cached_builds().is_empty());
    }

    #[test]
    fn a_declined_insertion_keeps_advertising_the_tables_it_did_not_evict() {
        let cache = cache(2, 64);
        let now = Instant::now();
        let entry = |n, kind, benefit| Entry {
            key: key(n),
            kind,
            artifact: Arc::new(n),
            bytes: 64 + ENTRY_OVERHEAD,
            cost: Duration::from_millis(n),
            benefit,
            as_of: now,
            hits: 0,
        };
        let mut state = cache.state();
        state.push(entry(1, "join_table", 1.));
        state.push(entry(2, "part", 100.));
        drop(state);
        cache.observe_build(key(1001), key(1));
        assert_eq!(cache.cached_builds().len(), 1);
        let mut changes = cache.watch_builds();
        changes.borrow_and_update();
        // Room for this needs both entries; the second is worth more than it, so nothing goes.
        let room = cache.state().make_room(2 * (64 + ENTRY_OVERHEAD), 10., now);
        assert!(room.is_none());
        assert!(holds(&cache, 1));
        assert_eq!(cache.cached_builds().len(), 1);
        assert!(!changes.has_changed().unwrap());
        // A committed eviction stops the advertisement and wakes the reporter.
        let room = cache.state().make_room(64 + ENTRY_OVERHEAD, 10., now);
        assert_eq!(room.unwrap().len(), 1);
        assert!(cache.cached_builds().is_empty());
        assert!(changes.has_changed().unwrap());
    }

    fn holds(cache: &ArtifactCache, n: u64) -> bool {
        cache.state().index.contains_key(&key(n))
    }

    /// Fails unless the cache is within its bounds and its index and its count of bytes agree
    /// with its entries.
    fn check(cache: &ArtifactCache) {
        let state = cache.state();
        assert!(state.capacity <= cache.limit);
        assert!(state.held <= state.capacity);
        assert_eq!(
            state.held,
            state.entries.iter().map(|entry| entry.bytes).sum::<usize>()
        );
        assert_eq!(state.index.len(), state.entries.len());
        for (at, entry) in state.entries.iter().enumerate() {
            assert_eq!(state.index.get(&entry.key), Some(&at));
        }
    }

    #[test]
    fn an_artifact_is_found_by_its_key() {
        let cache = cache(4, 1000);
        assert!(insert(&cache, 1, 1000, secs(3)));
        assert_eq!(get(&cache, 1), Some(1));
        assert_eq!(get(&cache, 2), None);
        assert_eq!(
            cache.stats(),
            ArtifactCacheStats {
                entries: 1,
                held_bytes: 1000 + ENTRY_OVERHEAD,
                capacity_bytes: cache.limit(),
                limit_bytes: 4 * (1000 + ENTRY_OVERHEAD),
                hits: 1,
                misses: 1,
                stored: 1,
                saved_nanos: 3_000_000_000,
                stored_nanos: 3_000_000_000,
                ..Default::default()
            }
        );
        check(&cache);
    }

    #[test]
    fn the_entries_are_listed_with_what_each_saves_and_listing_them_changes_nothing() {
        let cache = cache(4, 1000);
        let before = SystemTime::now();
        assert!(insert(&cache, 1, 1000, secs(3)));
        assert!(insert(&cache, 2, 500, secs(1)));
        assert_eq!(get(&cache, 1), Some(1));
        assert_eq!(get(&cache, 1), Some(1));
        let state = |cache: &ArtifactCache| {
            let state = cache.state();
            let entries = state.entries.iter();
            entries
                .map(|entry| (entry.key, entry.benefit, entry.as_of, entry.hits))
                .collect::<Vec<_>>()
        };
        let (held, stats) = (state(&cache), cache.stats());
        let mut entries = cache.entries();
        for _ in 0..3 {
            assert_eq!(cache.entries().len(), 2);
        }
        assert_eq!((state(&cache), cache.stats()), (held, stats));
        entries.sort_by_key(|entry| entry.key);
        assert_eq!(entries.len(), 2);
        let mut entries = entries.iter();
        let (first, second) = (entries.next().unwrap(), entries.next().unwrap());
        assert_eq!(
            (first.kind, first.key, first.bytes, first.cost, first.hits),
            ("other", key(1), 1000 + ENTRY_OVERHEAD, secs(3), 2)
        );
        assert_eq!(
            (
                second.kind,
                second.key,
                second.bytes,
                second.cost,
                second.hits
            ),
            ("other", key(2), 500 + ENTRY_OVERHEAD, secs(1), 0)
        );
        // Each use of the first added what it saves per byte to what it saved when stored.
        let use_of = 3.0 / (1000 + ENTRY_OVERHEAD) as f64;
        assert!(first.benefit <= 3.0 * use_of && first.benefit > 2.9 * use_of);
        assert!(second.benefit <= 1.0 / (500 + ENTRY_OVERHEAD) as f64);
        let now = SystemTime::now();
        assert!(before <= second.last_used && second.last_used <= first.last_used);
        assert!(first.last_used <= now);
    }

    #[test]
    fn the_artifacts_tell_an_operator_whether_they_keep_its_artifact() {
        let cache = cache(4, 1000);
        let artifacts = Arc::clone(&cache) as Arc<dyn PlanArtifacts>;
        assert!(artifacts.insert(key(1), Arc::new(1u64), 1000, secs(1)));
        // Another of the same key is not kept, though the cache holds the first.
        assert!(!artifacts.insert(key(1), Arc::new(2u64), 1000, secs(1)));
        assert!(cache.insert(key(1), Arc::new(2u64), 1000, secs(1)));
        assert!(!artifacts.insert(key(2), Arc::new(2u64), 1001, secs(1)));
        assert_eq!(get(&cache, 1), Some(1));
    }

    #[test]
    fn a_declined_decode_does_not_increase_benefit_or_saved_time() {
        let cache = cache(4, 1000);
        assert!(insert(&cache, 1, 1000, secs(2)));
        let entry = cache.begin_lookup(&key(1)).unwrap();
        cache.finish_lookup(&key(1), false);
        assert_eq!(
            (
                cache.stats().misses,
                cache.stats().hits,
                cache.stats().saved_nanos
            ),
            (1, 0, 0)
        );
        cache.resize(0);
        cache.finish_lookup(&key(1), true);
        assert_eq!(cache.stats().saved_nanos, 2_000_000_000);
        drop(entry);
        cache.resize(0);
        assert_eq!(cache.stats().entries, 0);
    }

    #[test]
    fn a_cache_without_memory_is_none() {
        assert!(ArtifactCache::new(0).is_none());
    }

    #[test]
    fn the_first_artifact_of_a_key_is_kept() {
        let cache = cache(4, 1000);
        assert!(cache.insert(key(1), Arc::new(1u64), 1000, secs(1)));
        assert!(cache.insert(key(1), Arc::new(2u64), 1000, secs(1)));
        assert_eq!(get(&cache, 1), Some(1));
        assert_eq!(cache.stats().stored, 1);
        assert_eq!(cache.held(), 1000 + ENTRY_OVERHEAD);
    }

    #[test]
    fn an_artifact_takes_at_most_a_quarter_of_the_limit() {
        let cache = cache(4, 1000);
        assert!(!insert(&cache, 1, 1001, secs(1000)));
        assert!(!insert(&cache, 2, usize::MAX, secs(1000)));
        assert_eq!(cache.held(), 0);
        assert_eq!(cache.stats().declined_size, 2);
        assert!(insert(&cache, 3, 1000, secs(1)));
    }

    #[test]
    fn the_artifact_of_the_least_benefit_makes_room() {
        let cache = cache(4, 1000);
        for n in 1..=4 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        assert_eq!(cache.held(), cache.limit());
        assert!(insert(&cache, 5, 1000, secs(5)));
        assert!(!holds(&cache, 1));
        assert!((2..=5).all(|n| holds(&cache, n)));
        // A small artifact that took as long saves more for its bytes than a large one.
        assert!(insert(&cache, 6, 500, secs(2)));
        assert!(!holds(&cache, 2));
        // Two small ones fit in the room of a large one.
        assert!(insert(&cache, 7, 500 - ENTRY_OVERHEAD, secs(2)));
        assert!((3..=7).all(|n| holds(&cache, n)));
        assert_eq!(cache.stats().evicted, 2);
        check(&cache);
    }

    #[test]
    fn an_artifact_of_less_benefit_than_what_it_would_evict_is_declined() {
        let cache = cache(4, 1000);
        for n in 1..=4 {
            assert!(insert(&cache, n, 1000, secs(10 * n)));
        }
        assert!(!insert(&cache, 5, 1000, secs(9)));
        assert!((1..=4).all(|n| holds(&cache, n)));
    }

    #[test]
    fn an_artifact_that_is_declined_evicts_nothing() {
        let cache = cache(8, 1000);
        for n in 1..=8 {
            assert!(insert(&cache, n, 1000, secs(10 * n)));
        }
        // It needs the room of two: per byte it saves more than the first and less than the
        // second.
        let large = 2000;
        assert!(!insert(&cache, 9, large, secs(35)));
        assert!((1..=8).all(|n| holds(&cache, n)));
        assert_eq!(cache.held(), cache.limit());
        assert_eq!(cache.stats().declined_room, 1);
        assert_eq!(cache.stats().evicted, 0);
        check(&cache);
        assert!(insert(&cache, 9, large, secs(70)));
        assert!(!holds(&cache, 1) && !holds(&cache, 2));
        check(&cache);
    }

    #[test]
    fn each_use_adds_to_the_benefit_of_an_artifact() {
        let cache = cache(4, 1000);
        for n in 1..=4 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        // Used three times, the first saved more than the others did when computed.
        for _ in 0..3 {
            assert!(get(&cache, 1).is_some());
        }
        assert!(insert(&cache, 5, 1000, secs(5)));
        assert!(holds(&cache, 1) && !holds(&cache, 2));
        assert!(!insert(&cache, 6, 1000, secs(2)));
    }

    #[test]
    fn the_benefit_of_an_artifact_halves_every_five_minutes() {
        let cache = cache(4, 1000);
        let start = Instant::now();
        let later = start + 12 * HALF_LIFE;
        assert!(cache.insert_at(key(1), Arc::new(1u64), 1000, secs(100), start));
        for n in 2..=4 {
            assert!(cache.insert_at(key(n), Arc::new(n), 1000, secs(10), later));
        }
        // An hour on, what took 100 s counts as 100 / 4096 s: less than what took 1 s now.
        assert!(cache.insert_at(key(5), Arc::new(5u64), 1000, secs(1), later));
        assert!(!holds(&cache, 1));
        // A use then counts in full, and halves from then on.
        assert!(cache.get_at(&key(5), later).is_some());
        let state = cache.state();
        let entry = &state.entries[state.index[&key(5)]];
        let use_of = entry.benefit_of_use();
        assert!((entry.benefit(later) - 2.0 * use_of).abs() < 1e-12);
        assert!((entry.benefit(later + HALF_LIFE) - use_of).abs() < 1e-12);
        // An entry is never read as of before it was last used.
        assert!((entry.benefit(start) - 2.0 * use_of).abs() < 1e-12);
    }

    #[test]
    fn the_cache_gives_back_what_it_holds_beyond_its_capacity() {
        let cache = cache(8, 1000);
        let entry = 1000 + ENTRY_OVERHEAD;
        for n in 1..=8 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        // Those that save the least go first.
        assert_eq!(cache.resize(5 * entry + 1), 3 * entry);
        assert_eq!(cache.held(), 5 * entry);
        assert_eq!(cache.capacity(), 5 * entry + 1);
        assert!((4..=8).all(|n| holds(&cache, n)));
        // It keeps to its capacity: an artifact is stored in the room of those it evicts.
        assert!(!insert(&cache, 9, 1000, secs(1)));
        assert!(insert(&cache, 9, 1000, secs(9)));
        assert_eq!(cache.held(), 5 * entry);
        // Its capacity grows to its limit and no further.
        assert_eq!(cache.resize(usize::MAX), 0);
        assert_eq!(cache.capacity(), cache.limit());
        assert!(insert(&cache, 10, 1000, secs(1)));
        // Without capacity it holds nothing and stores nothing.
        assert_eq!(cache.resize(0), 6 * entry);
        assert_eq!((cache.held(), cache.stats().entries), (0, 0));
        assert!(!insert(&cache, 11, 1000, secs(1000)));
        assert_eq!(cache.stats().evicted, 3 + 1 + 6);
        check(&cache);
    }

    #[test]
    fn an_artifact_that_a_query_uses_is_held_until_the_query_lets_it_go() {
        let cache = cache(4, 1000);
        let entry = 1000 + ENTRY_OVERHEAD;
        assert!(insert(&cache, 1, 1000, secs(1)));
        assert!(insert(&cache, 2, 1000, secs(2)));
        let used = cache.get(&key(1)).unwrap();
        // Evicting it would free nothing: the cache gives back the other, and says so.
        assert_eq!(cache.resize(0), entry);
        assert_eq!((cache.held(), cache.capacity()), (entry, 0));
        assert_eq!(cache.resize(0), 0);
        assert_eq!(cache.stats().evicted, 1);
        assert!(holds(&cache, 1));
        // Once the query lets go of it, the next call that makes room evicts it.
        drop(used);
        assert_eq!(cache.resize(0), entry);
        assert_eq!((cache.held(), cache.stats().evicted), (0, 2));
        // So does the next artifact that arrives, kept or not.
        cache.resize(usize::MAX);
        assert!(insert(&cache, 1, 1000, secs(1)));
        let used = cache.get(&key(1)).unwrap();
        assert_eq!(cache.resize(0), 0);
        drop(used);
        assert!(!insert(&cache, 3, 1000, secs(1000)));
        assert_eq!((cache.held(), cache.stats().evicted), (0, 3));
        check(&cache);
    }

    #[test]
    fn clearing_evicts_what_no_query_uses_and_keeps_the_capacity() {
        let cache = cache(4, 1000);
        let entry = 1000 + ENTRY_OVERHEAD;
        for n in 1..=3 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        let used = cache.get(&key(1)).unwrap();
        assert_eq!(cache.clear(), 2 * entry);
        assert_eq!(cache.held(), entry);
        assert_eq!(cache.capacity(), cache.limit());
        assert!(holds(&cache, 1) && !holds(&cache, 2) && !holds(&cache, 3));
        drop(used);
        assert_eq!(cache.clear(), entry);
        assert_eq!((cache.held(), cache.stats().entries), (0, 0));
        // It stores again as an empty cache does.
        assert!(insert(&cache, 4, 1000, secs(1)));
        check(&cache);
    }

    #[test]
    fn an_artifact_makes_room_among_those_that_no_query_uses() {
        let cache = cache(4, 1000);
        for n in 1..=4 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        // The one of the least benefit is in use: the next one goes.
        let used = cache.get(&key(1)).unwrap();
        assert!(insert(&cache, 5, 1000, secs(5)));
        assert!(holds(&cache, 1) && !holds(&cache, 2));
        // With all of them in use, an artifact is declined whatever it saves.
        let all: Vec<_> = (3..=5).map(|n| cache.get(&key(n)).unwrap()).collect();
        assert!(!insert(&cache, 6, 1000, secs(1000)));
        assert_eq!(cache.stats().declined_room, 1);
        assert_eq!(cache.held(), cache.limit());
        drop((used, all));
        assert!(insert(&cache, 6, 1000, secs(1000)));
        check(&cache);
    }

    #[test]
    fn an_artifact_that_is_looked_at_and_not_used_counts_as_no_use() {
        let cache = cache(4, 1000);
        for n in 1..=4 {
            assert!(insert(&cache, n, 1000, secs(n)));
        }
        let before = cache.stats();
        for _ in 0..3 {
            let looked_at = cache.peek(&key(1)).unwrap().downcast::<u64>().unwrap();
            assert_eq!(*looked_at, 1);
        }
        assert!(cache.peek(&key(9)).is_none());
        assert_eq!(cache.stats(), before);
        // It saves no more than it did: it is still the first to go.
        assert!(insert(&cache, 5, 1000, secs(5)));
        assert!(!holds(&cache, 1));
    }

    #[test]
    fn an_artifact_is_no_larger_than_the_cache_may_hold_now() {
        let cache = cache(8, 1000);
        assert_eq!(cache.room(), 2000 + ENTRY_OVERHEAD);
        cache.resize(1000 + ENTRY_OVERHEAD);
        assert_eq!(cache.room(), 1000);
        cache.resize(0);
        assert_eq!(cache.room(), 0);
    }

    #[test]
    fn the_cache_keeps_to_its_bounds_through_any_sequence_of_calls() {
        use rand::RngExt;

        let cache = cache(64, 1000);
        let mut rng = StdRng::seed_from_u64(7);
        let (mut gets, mut inserts, mut kept) = (0, 0, 0);
        for step in 0..200_000 {
            let n = rng.random_range(0..512u64);
            match rng.random_range(0..100) {
                0..50 => {
                    gets += 1;
                    if let Some(found) = get(&cache, n) {
                        assert_eq!(found, n);
                    }
                }
                50..98 => {
                    inserts += 1;
                    // Up to half more than an artifact may take.
                    let bytes = rng.random_range(0..cache.limit() / ENTRY_SHARE * 3 / 2);
                    let cost = Duration::from_millis(rng.random_range(0..10_000));
                    kept += usize::from(insert(&cache, n, bytes, cost));
                }
                _ => {
                    let capacity = rng.random_range(0..cache.limit() * 2);
                    let held = cache.held();
                    let gave = cache.resize(capacity);
                    assert_eq!(cache.held(), held - gave);
                }
            }
            let state = cache.state();
            assert!(state.held <= state.capacity && state.capacity <= cache.limit());
            drop(state);
            if step % 1000 == 0 {
                check(&cache);
            }
        }
        check(&cache);
        let stats = cache.stats();
        assert_eq!(stats.hits + stats.misses, gets);
        assert!(stats.stored + stats.declined_size + stats.declined_room <= inserts);
        assert!(stats.stored as usize <= kept);
        assert_eq!(stats.stored - stats.evicted, stats.entries as u64);
        // Every outcome happened.
        assert!(stats.hits > 0 && stats.misses > 0 && stats.evicted > 0);
        assert!(stats.declined_size > 0 && stats.declined_room > 0);
    }

    #[test]
    fn threads_that_share_the_cache_keep_it_to_its_bounds() {
        use rand::RngExt;

        let cache = cache(256, 1000);
        let threads: Vec<_> = (0..8u64)
            .map(|thread| {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    let mut rng = StdRng::seed_from_u64(thread);
                    let (mut found, mut gets) = (0u64, 0u64);
                    for _ in 0..50_000 {
                        let n = rng.random_range(0..4096u64);
                        match rng.random_range(0..100) {
                            0..60 => {
                                gets += 1;
                                if let Some(artifact) = get(&cache, n) {
                                    assert_eq!(artifact, n);
                                    found += 1;
                                }
                            }
                            60..99 => {
                                let bytes = rng.random_range(0..4000);
                                let cost = Duration::from_millis(rng.random_range(0..10_000));
                                insert(&cache, n, bytes, cost);
                            }
                            _ => {
                                cache.resize(rng.random_range(0..cache.limit() * 2));
                            }
                        }
                        assert!(cache.held() <= cache.limit());
                    }
                    (found, gets)
                })
            })
            .collect();
        let (found, gets) = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .fold((0, 0), |(found, gets), (f, g)| (found + f, gets + g));
        // What a thread used while another made room is evicted now that none does.
        cache.resize(cache.capacity());
        check(&cache);
        let stats = cache.stats();
        assert_eq!(stats.hits, found);
        assert_eq!(stats.hits + stats.misses, gets);
        assert_eq!(stats.stored - stats.evicted, stats.entries as u64);
    }

    #[test]
    fn a_million_artifacts_pass_through_a_cache_that_holds_few() {
        // 16 MiB of artifacts of 100 to 1000 bytes: about 23,000 at a time.
        let cache = ArtifactCache::new(16 << 20).unwrap();
        for n in 0..1_000_000u64 {
            // Every tenth took a hundred times as long to compute.
            let cost = Duration::from_micros(if n % 10 == 0 { 100_000 } else { 1_000 });
            insert(&cache, n, 100 + (n % 10) as usize * 100, cost);
        }
        check(&cache);
        let stats = cache.stats();
        assert!(stats.held_bytes > cache.limit() * 99 / 100);
        assert_eq!(stats.stored + stats.declined_room, 1_000_000);
        // What it kept is mostly what saves the most: the costly tenth of the last ones stored.
        let state = cache.state();
        let costly = state
            .entries
            .iter()
            .filter(|entry| entry.cost == Duration::from_millis(100))
            .count();
        assert!(
            costly * 10 > state.entries.len() * 9,
            "{costly} of {}",
            state.entries.len()
        );
    }
}
