//! The history: the rows that queries observed, by key, least recently used first out once it
//! holds its size.
//!
//! A key holds a table but not its snapshot (see [`super::key`]), and each observation the
//! snapshots it read and their rows. An observation serves a scan of the same snapshots as it
//! stands; one of other snapshots, of tables whose rows changed by at most
//! [`HistoryOptions::max_drift`], scaled by how much the largest of them grew or shrank, as a
//! join's output grows with its largest input; and none past that.

use std::collections::{BTreeMap, HashMap, hash_map};
use std::mem::size_of;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::history::consulted::{asked_joins, asked_rows};
use crate::history::key::JoinKey;
use crate::history::observe::Observation;
use crate::history::validate::Verdicts;
use crate::scan::ScanTable;

/// The bounds of a history.
#[derive(Debug, Clone, Copy)]
pub struct HistoryOptions {
    /// The most memory the history holds, in bytes.
    pub size_limit: usize,
    /// The share by which a table's rows may have changed since an observation for the
    /// observation to serve a scan of the table.
    pub max_drift: f64,
    /// How many times cheaper, by the corrected estimates, a join order must be than the one
    /// planning picks without the history, for planning to take it; 0 to take it however small
    /// the difference. Corrected estimates of some joins make the uncorrected estimates of
    /// others decide: the history changes a join order only with this margin.
    pub switch_margin: f64,
    /// Whether the join reorder plans with the history, besides join selection.
    pub join_reorder: bool,
    /// Whether a query plans with the history only while that is not slower than without it.
    pub validate_plans: bool,
}

/// What the history tells planning of a key's rows.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Feedback {
    /// The key's rows, as a query observed them, scaled to the snapshots now read.
    Exact(f64),
    /// At least this many rows: a query observed fewer than the key names.
    AtLeast(f64),
}

impl Feedback {
    /// `estimate` corrected by what the history knows: its rows if exact, else at least them.
    pub fn apply(self, estimate: f64) -> f64 {
        match self {
            Feedback::Exact(rows) => rows,
            Feedback::AtLeast(rows) => estimate.max(rows),
        }
    }
}

/// How often the history was asked and what it answered.
#[derive(Debug, Default)]
pub struct HistoryCounters {
    pub lookups: AtomicU64,
    pub exact: AtomicU64,
    pub lower_bounds: AtomicU64,
    /// Answers from observations of other snapshots, scaled.
    pub scaled: AtomicU64,
    /// Lookups whose observations read snapshots that changed too much.
    pub drifted: AtomicU64,
    pub recorded: AtomicU64,
    pub evicted: AtomicU64,
}

impl HistoryCounters {
    fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }
}

/// The rows observed of a key, with the versions of the tables read.
#[derive(Debug, Clone)]
struct Observed {
    rows: u64,
    tables: Box<[ScanTable]>,
}

impl Observed {
    fn bytes(&self) -> usize {
        self.tables
            .iter()
            .map(|table| size_of::<ScanTable>() + table.table.len())
            .sum()
    }

    /// The rows observed scaled to `current`, the versions of the tables a scan reads now; none
    /// if a table is missing from them or changed by more than `max_drift`.
    fn scaled(&self, current: &[ScanTable], max_drift: f64) -> Result<(f64, bool), ()> {
        let mut scaled = false;
        // The ratio of the rows of the largest table now to those observed.
        let mut largest = (0u64, 1.0f64);
        for observed in self.tables.iter() {
            let now = current
                .iter()
                .find(|table| table.table == observed.table)
                .ok_or(())?;
            let ratio = if now.snapshot == observed.snapshot {
                1.0
            } else {
                scaled = true;
                match (observed.rows, now.rows) {
                    (Some(then), Some(rows)) if then > 0 => {
                        let ratio = rows as f64 / then as f64;
                        if (ratio - 1.0).abs() > max_drift {
                            return Err(());
                        }
                        ratio
                    }
                    (Some(0), Some(0)) => 1.0,
                    _ => return Err(()),
                }
            };
            let rows = now.rows.unwrap_or(0);
            if rows >= largest.0 {
                largest = (rows, ratio);
            }
        }
        Ok((self.rows as f64 * largest.1, scaled))
    }
}

#[derive(Debug, Default)]
struct Entry {
    exact: Option<Observed>,
    lower_bound: Option<Observed>,
    /// The keys of the leaves a join joins, sorted; empty for a leaf.
    leaves: Box<[JoinKey]>,
    /// When the entry was last used, by the history's clock.
    used: u64,
}

impl Entry {
    fn bytes(&self) -> usize {
        // A join's leaves are kept with it, and its key under each of them in the index.
        ENTRY_BYTES
            + self.exact.as_ref().map_or(0, Observed::bytes)
            + self.lower_bound.as_ref().map_or(0, Observed::bytes)
            + self.leaves.len() * 3 * size_of::<JoinKey>()
    }
}

/// What an entry costs beyond its tables: the entry, its key in the map and in the order of
/// use, and their share of the tables' empty slots.
const ENTRY_BYTES: usize =
    2 * (size_of::<JoinKey>() + size_of::<Entry>()) + size_of::<(u64, JoinKey)>() * 3;

/// How many times as many rows a lower bound tells of than the last, to take its place. What a
/// scan reads before its query needs no more of it differs a little from run to run: a bound that
/// crept up with it would tell planning nothing new, but plans that were made with the last bound
/// would be made again.
const LOWER_BOUND_STEP: f64 = 1.05;

#[derive(Debug, Default)]
struct Entries {
    map: HashMap<JoinKey, Entry>,
    /// The keys by when they were last used, oldest first.
    order: BTreeMap<u64, JoinKey>,
    /// The keys of the joins of each leaf.
    joins: HashMap<JoinKey, Vec<JoinKey>>,
    clock: u64,
    bytes: usize,
}

impl Entries {
    fn index(&mut self, key: JoinKey, leaves: &[JoinKey]) {
        for leaf in leaves {
            let joins = self.joins.entry(*leaf).or_default();
            if !joins.contains(&key) {
                joins.push(key);
            }
        }
    }

    fn unindex(&mut self, key: JoinKey, leaves: &[JoinKey]) {
        for leaf in leaves {
            if let hash_map::Entry::Occupied(mut joins) = self.joins.entry(*leaf) {
                joins.get_mut().retain(|join| *join != key);
                if joins.get().is_empty() {
                    joins.remove();
                }
            }
        }
    }

    fn touch(&mut self, key: JoinKey) {
        self.clock += 1;
        let clock = self.clock;
        if let Some(entry) = self.map.get_mut(&key) {
            self.order.remove(&entry.used);
            entry.used = clock;
            self.order.insert(clock, key);
        }
    }
}

/// The row counts that queries observed of their scans and joins, which planning uses in place
/// of its estimates: what Firebolt calls history-based statistics. It is kept in memory, within
/// [`HistoryOptions::size_limit`], and forgotten when the process ends.
#[derive(Debug)]
pub struct CardinalityHistory {
    options: HistoryOptions,
    entries: Mutex<Entries>,
    verdicts: Verdicts,
    pub counters: HistoryCounters,
}

impl CardinalityHistory {
    pub fn new(options: HistoryOptions) -> Self {
        Self {
            options,
            entries: Mutex::default(),
            verdicts: Verdicts::new(options.join_reorder),
            counters: HistoryCounters::default(),
        }
    }

    pub fn options(&self) -> &HistoryOptions {
        &self.options
    }

    /// Whether queries plan with the history only while that is not slower than without it.
    pub fn validates_plans(&self) -> bool {
        self.options.validate_plans
    }

    /// The verdicts of the queries timed with and without the history.
    pub fn verdicts(&self) -> &Verdicts {
        &self.verdicts
    }

    /// The most memory the history holds.
    pub fn memory_limit(&self) -> usize {
        self.options.size_limit
    }

    /// The memory the history holds.
    pub fn memory_used(&self) -> usize {
        self.entries.lock().map_or(0, |entries| entries.bytes)
    }

    pub fn len(&self) -> usize {
        self.entries.lock().map_or(0, |entries| entries.map.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Forgets all it holds.
    pub fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            *entries = Entries::default();
        }
    }

    /// What the history knows of the rows of `key`, read from the tables at `current`.
    pub fn lookup(&self, key: JoinKey, current: &[ScanTable]) -> Option<Feedback> {
        let answer = self.look_up(key, current);
        asked_rows(key, current, answer);
        answer
    }

    fn look_up(&self, key: JoinKey, current: &[ScanTable]) -> Option<Feedback> {
        HistoryCounters::add(&self.counters.lookups, 1);
        let mut entries = self.entries.lock().ok()?;
        let entry = entries.map.get(&key)?;
        let max_drift = self.options.max_drift;
        let mut drifted = false;
        let mut answer = None;
        for (observed, exact) in [(&entry.exact, true), (&entry.lower_bound, false)] {
            let Some(observed) = observed else {
                continue;
            };
            match observed.scaled(current, max_drift) {
                Ok((rows, scaled)) => {
                    answer = Some((rows, exact, scaled));
                    break;
                }
                Err(()) => drifted = true,
            }
        }
        let Some((rows, exact, scaled)) = answer else {
            if drifted {
                HistoryCounters::add(&self.counters.drifted, 1);
            }
            return None;
        };
        entries.touch(key);
        drop(entries);
        let counters = &self.counters;
        HistoryCounters::add(
            if exact {
                &counters.exact
            } else {
                &counters.lower_bounds
            },
            1,
        );
        if scaled {
            HistoryCounters::add(&counters.scaled, 1);
        }
        Some(if exact {
            Feedback::Exact(rows)
        } else {
            Feedback::AtLeast(rows)
        })
    }

    /// The joins the history holds of leaves among `leaves`, each by its key and the keys of
    /// the leaves it joins (sorted): all a planner over these leaves may look up of their
    /// joins, without a lookup of every set of them.
    pub fn joins_of(&self, leaves: &[JoinKey]) -> Vec<(JoinKey, Box<[JoinKey]>)> {
        let Ok(entries) = self.entries.lock() else {
            return vec![];
        };
        let mut found: Vec<(JoinKey, Box<[JoinKey]>)> = vec![];
        for leaf in leaves {
            for key in entries.joins.get(leaf).into_iter().flatten() {
                if found.iter().any(|(found, _)| found == key) {
                    continue;
                }
                if let Some(entry) = entries.map.get(key)
                    && entry.leaves.iter().all(|leaf| leaves.contains(leaf))
                {
                    found.push((*key, entry.leaves.clone()));
                }
            }
        }
        drop(entries);
        asked_joins(leaves, &found);
        found
    }

    /// Keeps what a query observed: an exact observation replaces the key's last; a lower bound
    /// replaces its last lower bound if higher by [`LOWER_BOUND_STEP`] or of other snapshots, and
    /// is dropped once an
    /// exact observation of the same snapshots is known, which it cannot improve on.
    pub fn record(&self, observations: impl IntoIterator<Item = Observation>) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        let mut recorded = 0;
        for observation in observations {
            let observed = Observed {
                rows: observation.rows,
                tables: observation.tables.into_boxed_slice(),
            };
            let key = observation.key;
            let mut leaves = observation.leaves;
            leaves.sort_unstable();
            let joined = leaves.len() >= 2;
            let (before, entry) = match entries.map.entry(key) {
                hash_map::Entry::Occupied(entry) => {
                    let before = entry.get().bytes();
                    (before, entry.into_mut())
                }
                hash_map::Entry::Vacant(entry) => (
                    0,
                    entry.insert(Entry {
                        leaves: if joined {
                            leaves.into()
                        } else {
                            Box::default()
                        },
                        ..Entry::default()
                    }),
                ),
            };
            let index = (before == 0 && joined).then(|| entry.leaves.clone());
            if observation.exact {
                entry.lower_bound = entry
                    .lower_bound
                    .take()
                    .filter(|lower| lower.tables != observed.tables);
                entry.exact = Some(observed);
            } else {
                let keep_exact = entry
                    .exact
                    .as_ref()
                    .is_some_and(|exact| exact.tables == observed.tables);
                let higher = entry.lower_bound.as_ref().is_none_or(|lower| {
                    let least = lower.rows as f64 * LOWER_BOUND_STEP;
                    lower.tables != observed.tables || least < observed.rows as f64
                });
                if !keep_exact && higher {
                    entry.lower_bound = Some(observed);
                }
            }
            let after = entry.bytes();
            entries.bytes = entries.bytes - before + after;
            if let Some(leaves) = index {
                entries.index(key, &leaves);
            }
            entries.touch(key);
            recorded += 1;
        }
        self.evict(&mut entries);
        HistoryCounters::add(&self.counters.recorded, recorded);
    }

    /// Forgets the least recently used entries until the history holds at most its limit.
    fn evict(&self, entries: &mut Entries) {
        let mut evicted = 0;
        while entries.bytes > self.options.size_limit {
            let Some((_, key)) = entries.order.pop_first() else {
                break;
            };
            if let Some(entry) = entries.map.remove(&key) {
                entries.bytes = entries.bytes.saturating_sub(entry.bytes());
                entries.unindex(key, &entry.leaves);
                evicted += 1;
            }
        }
        if entries.map.is_empty() {
            entries.bytes = 0;
        }
        HistoryCounters::add(&self.counters.evicted, evicted);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn table(name: &str, snapshot: i64, rows: u64) -> ScanTable {
        ScanTable {
            table: Arc::from(name),
            snapshot,
            rows: Some(rows),
        }
    }

    fn history(size_limit: usize) -> CardinalityHistory {
        CardinalityHistory::new(HistoryOptions {
            size_limit,
            max_drift: 0.2,
            switch_margin: 0.0,
            join_reorder: true,
            validate_plans: false,
        })
    }

    fn observation(key: u64, rows: u64, exact: bool, tables: &[ScanTable]) -> Observation {
        Observation {
            key: JoinKey(key),
            leaves: vec![JoinKey(key)],
            rows,
            exact,
            tables: tables.to_vec(),
            files: 0,
        }
    }

    #[test]
    fn an_observation_serves_the_snapshots_it_read() {
        let history = history(1 << 20);
        let tables = [table("a", 1, 1000), table("b", 7, 10)];
        history.record([observation(1, 500, true, &tables)]);
        assert_eq!(
            history.lookup(JoinKey(1), &tables),
            Some(Feedback::Exact(500.0))
        );
        assert_eq!(history.lookup(JoinKey(2), &tables), None);
    }

    #[test]
    fn a_lower_bound_that_creeps_up_stays() {
        let history = history(1 << 20);
        let tables = [table("a", 1, 100_000)];
        let bound = |rows| {
            history.record([observation(1, rows, false, &tables)]);
            history.lookup(JoinKey(1), &tables)
        };
        assert_eq!(bound(1000), Some(Feedback::AtLeast(1000.0)));
        // Also in many steps, a bound tells of at most a twentieth more rows before it is taken.
        assert_eq!(bound(1001), Some(Feedback::AtLeast(1000.0)));
        assert_eq!(bound(1050), Some(Feedback::AtLeast(1000.0)));
        assert_eq!(bound(1051), Some(Feedback::AtLeast(1051.0)));
        assert_eq!(bound(900), Some(Feedback::AtLeast(1051.0)));
    }

    #[test]
    fn later_snapshots_scale_by_their_largest_table_within_the_drift() {
        let history = history(1 << 20);
        history.record([observation(
            1,
            500,
            true,
            &[table("a", 1, 1000), table("b", 7, 10)],
        )]);
        // A later snapshot of `a` with a tenth more rows scales the rows by as much.
        let grown = [table("a", 2, 1100), table("b", 7, 10)];
        assert_eq!(
            history.lookup(JoinKey(1), &grown),
            Some(Feedback::Exact(550.0))
        );
        let far = [table("a", 3, 2000), table("b", 7, 10)];
        assert_eq!(history.lookup(JoinKey(1), &far), None);
        assert_eq!(history.counters.drifted.load(Ordering::Relaxed), 1);
        assert_eq!(history.counters.scaled.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_lower_bound_only_raises_an_estimate() {
        let history = history(1 << 20);
        let tables = [table("a", 1, 1000)];
        history.record([observation(1, 300, false, &tables)]);
        let feedback = history.lookup(JoinKey(1), &tables).unwrap();
        assert_eq!(feedback, Feedback::AtLeast(300.0));
        assert_eq!(feedback.apply(100.0), 300.0);
        assert_eq!(feedback.apply(900.0), 900.0);
        // An exact observation of the same snapshots replaces it, and later lower bounds do
        // not displace it.
        history.record([observation(1, 400, true, &tables)]);
        history.record([observation(1, 350, false, &tables)]);
        assert_eq!(
            history.lookup(JoinKey(1), &tables),
            Some(Feedback::Exact(400.0))
        );
    }

    #[test]
    fn the_least_recently_used_entries_go_first_once_full() {
        let tables = [table("a", 1, 1000)];
        let one = history(usize::MAX);
        one.record([observation(1, 1, true, &tables)]);
        let entry = one.memory_used();
        let history = history(entry * 2);
        history.record([observation(1, 1, true, &tables)]);
        history.record([observation(2, 2, true, &tables)]);
        // Using 1 makes 2 the least recently used.
        assert!(history.lookup(JoinKey(1), &tables).is_some());
        history.record([observation(3, 3, true, &tables)]);
        assert!(history.lookup(JoinKey(1), &tables).is_some());
        assert!(history.lookup(JoinKey(2), &tables).is_none());
        assert!(history.lookup(JoinKey(3), &tables).is_some());
        assert!(history.memory_used() <= entry * 2);
        assert_eq!(history.counters.evicted.load(Ordering::Relaxed), 1);
    }

    fn join(key: u64, leaves: &[u64], tables: &[ScanTable]) -> Observation {
        Observation {
            leaves: leaves.iter().copied().map(JoinKey).collect(),
            ..observation(key, 10, true, tables)
        }
    }

    #[test]
    fn the_joins_of_leaves_are_found_without_looking_up_every_set() {
        let tables = [table("a", 1, 1000)];
        let history = history(usize::MAX);
        history.record([
            observation(1, 1, true, &tables),
            join(12, &[2, 1], &tables),
            join(123, &[1, 2, 3], &tables),
            join(14, &[1, 4], &tables),
        ]);
        let mut found = history
            .joins_of(&[JoinKey(1), JoinKey(2), JoinKey(3)])
            .into_iter()
            .map(|(key, leaves)| (key.0, leaves.iter().map(|leaf| leaf.0).collect::<Vec<_>>()))
            .collect::<Vec<_>>();
        found.sort();
        // Not the leaf alone, nor the join of a leaf that is not among them; leaves sorted.
        assert_eq!(found, vec![(12, vec![1, 2]), (123, vec![1, 2, 3])]);
    }

    #[test]
    fn an_evicted_join_is_no_longer_found() {
        let tables = [table("a", 1, 1000)];
        let one = history(usize::MAX);
        one.record([join(12, &[1, 2], &tables)]);
        let history = history(one.memory_used());
        history.record([join(12, &[1, 2], &tables)]);
        history.record([join(34, &[3, 4], &tables)]);
        assert!(history.joins_of(&[JoinKey(1), JoinKey(2)]).is_empty());
        assert_eq!(history.joins_of(&[JoinKey(3), JoinKey(4)]).len(), 1);
    }

    #[test]
    fn memory_used_follows_what_is_held() {
        let history = history(1 << 20);
        let tables = [table("a", 1, 1000)];
        history.record([observation(1, 1, true, &tables)]);
        let one = history.memory_used();
        assert!(one > 0);
        history.record([observation(1, 2, true, &tables)]);
        assert_eq!(history.memory_used(), one);
        history.clear();
        assert_eq!(history.memory_used(), 0);
        assert!(history.is_empty());
    }
}
