//! The runtime filters this worker's writers apply, as their parts arrive.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use datafusion::common::key_summary::KeySummary;
use datafusion::common::{Result, internal_err};
use datafusion::execution::memory_pool::MemoryReservation;
use lakeserve_mesh::proto::RuntimeFilterPart;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::FilterKey;
use super::bloom::{Arriving, Bloom, Chunk};
use super::key_list::{KeyList, ScanKeys};
use crate::shuffle::ExchangeKey;

/// The most intervals of the summary of a filter's keys, which a scan tests the bounds of its row
/// groups and pages against: the exact keys of a build of up to this many runs of them.
pub(crate) const SUMMARY_INTERVALS: usize = 1024;

/// A writer stops applying a filter that kept more than `MAX_KEPT` of the first `SAMPLE_ROWS`
/// rows it checked, since such a filter costs a lookup per row and saves little.
pub(super) const SAMPLE_ROWS: u64 = 1 << 20;
pub(super) const MAX_KEPT: f64 = 0.75;
/// Filters that no writer holds are dropped after this long, and filters that arrive for a writer
/// that finished are ignored for this long.
const UNCLAIMED_TIMEOUT: Duration = Duration::from_secs(120);

/// The filters of which a writer of this process has every part, for the tests that wait for one.
#[cfg(test)]
pub(crate) static READY: std::sync::LazyLock<tokio::sync::watch::Sender<Vec<FilterKey>>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(vec![]).0);

/// One runtime filter of a writer: the parts of all owners of the exchange's partitions.
pub(crate) struct RuntimeFilter {
    owners: usize,
    /// The owner of each partition of the probe exchange, by partition, as its users give it;
    /// unset for partition `p` owned by `p % owners`.
    owner_of: OnceLock<Arc<[u32]>>,
    arrived: Mutex<Arrived>,
    ready: OnceLock<Vec<Bloom>>,
    /// The summaries of all parts' keys, one per key column, set with `ready`.
    summaries: OnceLock<Vec<Option<Arc<KeySummary>>>>,
    /// The keys of all parts, set with `ready`, if every owner listed its own.
    list: OnceLock<KeyList>,
    created: Instant,
    /// Rows checked and kept so far.
    checked: AtomicU64,
    kept: AtomicU64,
    /// Set once the filter proved unselective, or its parts did not fit in the writer's memory.
    stopped: AtomicBool,
    /// Set when the filter will not be complete: its build gave up on it, or its parts did not
    /// fit in the writer's memory.
    abandoned: AtomicBool,
    /// Wakes those waiting for the filter once it is complete or abandoned.
    settled: Notify,
}

/// The summaries of a filter's keys, one per key column, if every owner has them.
type Summaries = [Option<Arc<KeySummary>>];

/// The parts of a filter so far, and the memory they take.
struct Arrived {
    parts: Vec<Option<Arriving>>,
    /// What came with each owner's part for scans.
    of_scans: Vec<ScanKeys>,
    /// The memory of the parts, from the pool of the writer's query once the writer holds the
    /// filter: parts that arrive before it are counted then.
    reservation: Option<MemoryReservation>,
    bytes: usize,
}

impl Arrived {
    /// Whether the parts so far fit in the writer's memory.
    fn fits(&mut self) -> bool {
        self.reservation
            .as_mut()
            .is_none_or(|reservation| reservation.try_resize(self.bytes).is_ok())
    }
}

impl RuntimeFilter {
    fn new(owners: usize) -> Self {
        Self {
            owners,
            owner_of: OnceLock::new(),
            arrived: Mutex::new(Arrived {
                parts: (0..owners).map(|_| None).collect(),
                of_scans: vec![ScanKeys::default(); owners],
                reservation: None,
                bytes: 0,
            }),
            ready: OnceLock::new(),
            summaries: OnceLock::new(),
            list: OnceLock::new(),
            created: Instant::now(),
            checked: AtomicU64::new(0),
            kept: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
            settled: Notify::new(),
        }
    }

    fn arrived(&self) -> MutexGuard<'_, Arrived> {
        self.arrived.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts the parts against `reservation`, from the pool of the query of the writer that
    /// applies the filter; parts that do not fit are dropped, and rows pass unfiltered.
    pub(crate) fn reserve(&self, reservation: MemoryReservation) {
        let mut arrived = self.arrived();
        arrived.reservation = Some(reservation);
        if !arrived.fits() {
            self.stop(&mut arrived);
        }
    }

    /// Stops applying the filter for want of memory, dropping its parts.
    fn stop(&self, arrived: &mut Arrived) {
        if !self.stopped.swap(true, Ordering::Relaxed) {
            log::debug!(
                "a runtime filter of {} bytes does not fit in memory and is not applied",
                arrived.bytes
            );
        }
        arrived.parts.iter_mut().for_each(|part| *part = None);
        arrived.bytes = 0;
        if let Some(reservation) = &mut arrived.reservation {
            reservation.free();
        }
        self.abandon();
    }

    /// Gives up on the filter, which will not be complete: those waiting for it stop.
    fn abandon(&self) {
        self.abandoned.store(true, Ordering::Relaxed);
        self.settled.notify_waiters();
    }

    /// Every part and the summaries of all their keys, once all have arrived and fit in memory,
    /// however selective the writer finds them: a scan that applies the filter leaves the writer
    /// only the rows it kept, which the writer would find unselective.
    pub(crate) fn complete(&self) -> Option<(&[Bloom], &Summaries)> {
        if self.abandoned.load(Ordering::Relaxed) {
            return None;
        }
        Some((
            self.ready.get()?.as_slice(),
            self.summaries.get().map_or(&[][..], Vec::as_slice),
        ))
    }

    /// The keys themselves, once the filter is complete, if they are few.
    pub(super) fn listed(&self) -> Option<&KeyList> {
        self.complete()?;
        self.list.get()
    }

    /// Waits until the filter is complete or abandoned, for at most `timeout`.
    pub(crate) async fn settled_within(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.until_settled()).await;
    }

    /// Waits until the filter is complete or abandoned.
    pub(crate) async fn until_settled(&self) {
        loop {
            let settled = self.settled.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            if self.is_settled() {
                return;
            }
            settled.await;
        }
    }

    /// Whether the filter is complete or abandoned.
    pub(crate) fn is_settled(&self) -> bool {
        self.ready.get().is_some() || self.abandoned.load(Ordering::Relaxed)
    }

    /// Whether one part holds every key, so that rows are checked before they are partitioned.
    pub(crate) fn whole(&self) -> bool {
        self.owners == 1
    }

    /// Notes the owner of each partition of the probe exchange's `partitions`, as a use of the
    /// filter gives it: none for partition `p` owned by `p % owners`. Every use of a filter
    /// gives the same owners.
    pub(crate) fn owned_by(&self, owner_of: &[u32], partitions: usize) -> Result<()> {
        if owner_of.is_empty() {
            return Ok(());
        }
        if owner_of.len() != partitions || owner_of.iter().any(|&o| o as usize >= self.owners) {
            return internal_err!(
                "a runtime filter of {} owners over {partitions} partitions has owners {owner_of:?}",
                self.owners
            );
        }
        let set = self.owner_of.get_or_init(|| owner_of.into());
        if **set != *owner_of {
            return internal_err!("the uses of a runtime filter disagree on its owners");
        }
        Ok(())
    }

    /// The owner of each partition, by partition; `None` for partition `p` owned by `p % owners`.
    pub(crate) fn owner_of(&self) -> Option<&[u32]> {
        self.owner_of.get().map(|owners| &**owners)
    }

    /// The parts of every owner, by owner, once all have arrived, unless they proved unselective
    /// or did not fit in memory.
    pub(crate) fn ready(&self) -> Option<&[Bloom]> {
        if self.stopped.load(Ordering::Relaxed) {
            return None;
        }
        self.ready.get().map(Vec::as_slice)
    }

    /// Records the rows one check kept, and stops applying the filter if it keeps too many.
    pub(crate) fn record(&self, checked: usize, kept: usize) {
        let checked = self.checked.fetch_add(checked as u64, Ordering::Relaxed) + checked as u64;
        let kept = self.kept.fetch_add(kept as u64, Ordering::Relaxed) + kept as u64;
        if checked >= SAMPLE_ROWS
            && kept as f64 > MAX_KEPT * checked as f64
            && !self.stopped.swap(true, Ordering::Relaxed)
        {
            log::debug!("a runtime filter kept {kept} of {checked} rows and is no longer applied");
        }
    }

    /// Adds what arrived of an owner's part.
    fn add(&self, owner: usize, arrival: Arrival<'_>) {
        let mut arrived = self.arrived();
        if self.ready.get().is_some() || self.stopped.load(Ordering::Relaxed) {
            return;
        }
        let arrived = &mut *arrived;
        let Some(part) = arrived.parts.get_mut(owner) else {
            return;
        };
        let (arriving, of_scans) = match arrival {
            Arrival::Whole(bloom, of_scans) => (Err(bloom), of_scans),
            Arrival::Chunk(chunk, of_scans) => (Ok(chunk), of_scans),
        };
        // An owner's summaries and list come whole, with its first chunk.
        if (!of_scans.summaries.is_empty() || of_scans.list.is_some())
            && let Some(of_owner) = arrived.of_scans.get_mut(owner)
        {
            *of_owner = of_scans;
        }
        let added = match (part.as_mut(), arriving) {
            (Some(part), Ok(chunk)) => {
                part.add(chunk);
                0
            }
            (Some(_), Err(_)) => 0,
            (None, Err(bloom)) => part.insert(Arriving::whole(bloom)).bytes(),
            (None, Ok(chunk)) => {
                let mut arriving = Arriving::of(chunk);
                arriving.add(chunk);
                part.insert(arriving).bytes()
            }
        };
        arrived.bytes += added;
        if added > 0 && !arrived.fits() {
            self.stop(arrived);
            return;
        }
        if arrived
            .parts
            .iter()
            .all(|p| p.as_ref().is_some_and(Arriving::complete))
        {
            let parts = arrived
                .parts
                .iter_mut()
                .filter_map(Option::take)
                .map(Arriving::into_bloom)
                .collect();
            let _ = self.summaries.set(union_summaries(&arrived.of_scans));
            let lists = arrived.of_scans.iter().map(|keys| keys.list.as_ref());
            if let Some(Ok(list)) = KeyList::union(lists) {
                let _ = self.list.set(list);
            }
            let _ = self.ready.set(parts);
            self.settled.notify_waiters();
        }
    }
}

/// The summaries of the keys of all owners, one per key column: none for a column whose keys
/// some owner did not summarize.
fn union_summaries(owners: &[ScanKeys]) -> Vec<Option<Arc<KeySummary>>> {
    let columns = owners
        .iter()
        .map(|keys| keys.summaries.len())
        .max()
        .unwrap_or(0);
    (0..columns)
        .map(|column| {
            let summaries = owners
                .iter()
                .map(|keys| keys.summaries.get(column).and_then(Option::as_ref))
                .collect::<Option<Vec<_>>>()?;
            KeySummary::union(&summaries, SUMMARY_INTERVALS).map(Arc::new)
        })
        .collect()
}

/// What arrives of an owner's part of a filter: a chunk of it, or all of it, with what it tells
/// scans of its keys (a part's first chunk carries that).
enum Arrival<'a> {
    Whole(Bloom, ScanKeys),
    Chunk(&'a Chunk, ScanKeys),
}

/// The runtime filters of this worker's writers, by query, attempt, exchange and filter.
#[derive(Default)]
pub(crate) struct RuntimeFilterRegistry {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    filters: HashMap<FilterKey, Arc<RuntimeFilter>>,
    /// Writers that finished, and when: a filter often arrives after its writer ran out of rows.
    finished: HashMap<ExchangeKey, Instant>,
}

impl State {
    fn filter(&mut self, key: &FilterKey, owners: usize) -> Arc<RuntimeFilter> {
        let filter = self
            .filters
            .entry(key.clone())
            .or_insert_with(|| Arc::new(RuntimeFilter::new(owners)));
        if filter.owners != owners {
            *filter = Arc::new(RuntimeFilter::new(owners));
        }
        Arc::clone(filter)
    }
}

impl RuntimeFilterRegistry {
    fn state(&self) -> MutexGuard<'_, State> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // A filter that a writer holds stays however long its build takes.
        state.filters.retain(|_, filter| {
            Arc::strong_count(filter) > 1 || filter.created.elapsed() < UNCLAIMED_TIMEOUT
        });
        state
            .finished
            .retain(|_, finished| finished.elapsed() < UNCLAIMED_TIMEOUT);
        state
    }

    /// The filter a writer applies, with parts from `owners` workers.
    pub(crate) fn filter(&self, key: &FilterKey, owners: usize) -> Arc<RuntimeFilter> {
        self.state().filter(key, owners)
    }

    /// Drops the filters of a writer that finished, and those that arrive for it later.
    pub(crate) fn finish(&self, key: &ExchangeKey) {
        let mut state = self.state();
        state.filters.retain(|filter, _| &filter.exchange != key);
        state.finished.insert(key.clone(), Instant::now());
    }

    /// Gives up on a filter whose build abandoned it: those waiting for it stop.
    pub(super) fn abandon(&self, key: &FilterKey, owners: usize) {
        self.state().filter(key, owners).abandon();
    }

    /// Adds one owner's part of a filter, with what it tells scans of its keys, unless its writer
    /// finished.
    pub(super) fn add(
        &self,
        key: &FilterKey,
        owner: usize,
        owners: usize,
        bloom: Bloom,
        of_scans: impl Into<ScanKeys>,
    ) {
        self.arrive(key, owner, owners, Arrival::Whole(bloom, of_scans.into()));
    }

    /// Adds a chunk of a part that another worker sent.
    pub(crate) fn deliver(&self, part: &RuntimeFilterPart) -> Result<()> {
        let key = FilterKey {
            exchange: ExchangeKey {
                query: part.query_id.clone(),
                attempt: part.attempt,
                exchange: part.exchange,
            },
            filter: part.filter,
        };
        if part.abandoned {
            self.abandon(&key, part.owners as usize);
            return Ok(());
        }
        let chunk = Chunk::try_from(part)?;
        // A summary that cannot be read leaves its column unsummarized, as one the owner did not
        // summarize: the filter's parts test the rows all the same.
        let summaries = part
            .summaries
            .iter()
            .map(|bytes| {
                (!bytes.is_empty())
                    .then(|| KeySummary::try_from_bytes(bytes).ok())
                    .flatten()
            })
            .collect();
        let list = (!part.key_list.is_empty())
            .then(|| KeyList::try_from_bytes(&part.key_list).ok())
            .flatten();
        let arrival = Arrival::Chunk(&chunk, ScanKeys { summaries, list });
        self.arrive(&key, part.owner as usize, part.owners as usize, arrival);
        Ok(())
    }

    fn arrive(&self, key: &FilterKey, owner: usize, owners: usize, arrival: Arrival<'_>) {
        let filter = {
            let mut state = self.state();
            if state.finished.contains_key(&key.exchange) {
                return;
            }
            state.filter(key, owners)
        };
        filter.add(owner, arrival);
        #[cfg(test)]
        if filter.ready.get().is_some() {
            READY.send_modify(|ready| ready.push(key.clone()));
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

    use super::*;

    fn key(exchange: u32, filter: u32) -> FilterKey {
        FilterKey {
            exchange: ExchangeKey {
                query: "q".into(),
                attempt: 0,
                exchange,
            },
            filter,
        }
    }

    fn part(key: &FilterKey, owner: u32, owners: u32) -> RuntimeFilterPart {
        let bloom = Bloom::for_keys(1);
        RuntimeFilterPart {
            query_id: key.exchange.query.clone(),
            attempt: key.exchange.attempt,
            exchange: key.exchange.exchange,
            owner,
            owners,
            bits_log2: bloom.bits_log2(),
            words: bloom.to_bytes(),
            filter: key.filter,
            ..Default::default()
        }
    }

    #[test]
    fn filters_for_a_finished_writer_are_dropped() {
        let filters = RuntimeFilterRegistry::default();
        let key = key(4, 0);
        filters.finish(&key.exchange);
        filters.deliver(&part(&key, 0, 1)).unwrap();
        assert!(filters.state().filters.is_empty());
    }

    #[test]
    fn filter_applies_when_complete_and_selective() {
        let filters = RuntimeFilterRegistry::default();
        let key = key(3, 1);
        let filter = filters.filter(&key, 2);
        filters.deliver(&part(&key, 1, 2)).unwrap();
        assert!(filter.ready().is_none());
        filters.deliver(&part(&key, 0, 2)).unwrap();
        assert_eq!(filter.ready().unwrap().len(), 2);
        filter.record(1000, 900);
        assert!(filter.ready().is_some());
        filter.record(SAMPLE_ROWS as usize, SAMPLE_ROWS as usize);
        assert!(filter.ready().is_none());
    }

    #[test]
    fn a_part_in_chunks_counts_once_all_arrive() {
        let filters = RuntimeFilterRegistry::default();
        let key = key(5, 0);
        let filter = filters.filter(&key, 2);
        filters.deliver(&part(&key, 0, 2)).unwrap();
        let mut bloom = Bloom::for_keys(1);
        bloom.insert(0x1234_5678_9abc_def0);
        let words = bloom.to_bytes();
        let half = words.len() / 2;
        let chunk = |chunk: u32| RuntimeFilterPart {
            words: words.slice(chunk as usize * half..(chunk as usize + 1) * half),
            chunk,
            chunks: 2,
            ..part(&key, 1, 2)
        };
        filters.deliver(&chunk(1)).unwrap();
        filters.deliver(&chunk(1)).unwrap();
        assert!(filter.ready().is_none());
        filters.deliver(&chunk(0)).unwrap();
        assert_eq!(filter.ready().unwrap()[1], bloom);
    }

    #[test]
    fn the_summaries_of_owners_parts_in_chunks_are_united() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};

        let summary = |keys: Vec<i64>| {
            let keys: ArrayRef = Arc::new(Int64Array::from(keys));
            KeySummary::try_new(&[keys], SUMMARY_INTERVALS)
                .unwrap()
                .unwrap()
        };
        let filters = RuntimeFilterRegistry::default();
        let united_key = key(8, 0);
        let filter = filters.filter(&united_key, 3);
        // Owner 0's part comes in two chunks, its summaries with the first, which arrives last.
        let words = Bloom::for_keys(1).to_bytes();
        let half = words.len() / 2;
        let chunk = |chunk: u32| RuntimeFilterPart {
            words: words.slice(chunk as usize * half..(chunk as usize + 1) * half),
            chunk,
            chunks: 2,
            summaries: if chunk == 0 {
                vec![summary(vec![1, 2]).to_bytes()]
            } else {
                vec![]
            },
            ..part(&united_key, 0, 3)
        };
        filters.deliver(&chunk(1)).unwrap();
        filters.deliver(&chunk(0)).unwrap();
        // Owner 1 read keys 40 and 41; owner 2 read none of the build's rows.
        filters
            .deliver(&RuntimeFilterPart {
                summaries: vec![summary(vec![40, 41]).to_bytes()],
                ..part(&united_key, 1, 3)
            })
            .unwrap();
        assert!(filter.complete().is_none());
        let none: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
        let empty = KeySummary::try_new(&[none], SUMMARY_INTERVALS)
            .unwrap()
            .unwrap();
        assert!(empty.is_empty());
        filters
            .deliver(&RuntimeFilterPart {
                summaries: vec![empty.to_bytes()],
                ..part(&united_key, 2, 3)
            })
            .unwrap();
        let (parts, summaries) = filter.complete().unwrap();
        assert_eq!(parts.len(), 3);
        let united = summaries[0].as_ref().unwrap();
        assert!(united.is_exact());
        assert_eq!(united.num_keys(), Some(4));
        // A part whose summary cannot be read leaves the column unsummarized.
        let unreadable = key(9, 0);
        let filter = filters.filter(&unreadable, 2);
        filters
            .deliver(&RuntimeFilterPart {
                summaries: vec![summary(vec![1]).to_bytes()],
                ..part(&unreadable, 0, 2)
            })
            .unwrap();
        filters
            .deliver(&RuntimeFilterPart {
                summaries: vec![vec![7u8, 7]],
                ..part(&unreadable, 1, 2)
            })
            .unwrap();
        assert!(filter.complete().unwrap().1[0].is_none());
    }

    #[test]
    fn parts_are_held_in_the_writers_memory_or_not_at_all() {
        let filters = RuntimeFilterRegistry::default();
        let bytes = Bloom::for_keys(1).to_bytes().len();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(3 * bytes));
        // A part that arrives before the writer holds the filter counts once it does.
        let held = key(6, 0);
        filters.deliver(&part(&held, 0, 2)).unwrap();
        let filter = filters.filter(&held, 2);
        filter.reserve(MemoryConsumer::new("RuntimeFilter").register(&pool));
        assert_eq!(pool.reserved(), bytes);
        filters.deliver(&part(&held, 1, 2)).unwrap();
        assert!(filter.ready().is_some());
        assert_eq!(pool.reserved(), 2 * bytes);
        // The parts of another filter do not fit beside them: the filter is not applied, and
        // gives back what it held.
        let dropped = key(7, 0);
        let other = filters.filter(&dropped, 2);
        other.reserve(MemoryConsumer::new("RuntimeFilter").register(&pool));
        filters.deliver(&part(&dropped, 0, 2)).unwrap();
        assert_eq!(pool.reserved(), 3 * bytes);
        filters.deliver(&part(&dropped, 1, 2)).unwrap();
        assert!(other.ready().is_none());
        assert_eq!(pool.reserved(), 2 * bytes);
        filters.deliver(&part(&dropped, 1, 2)).unwrap();
        assert_eq!(pool.reserved(), 2 * bytes);
        // A writer that finished gives back the memory of its filter.
        drop(filter);
        filters.finish(&held.exchange);
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_filter_ends_when_it_is_complete_abandoned_or_late() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};

        let filters = RuntimeFilterRegistry::default();
        // Complete: the summaries of every part's keys are united.
        let complete = filters.filter(&key(1, 0), 2);
        let summary = |keys: Vec<i64>| {
            let keys: ArrayRef = Arc::new(Int64Array::from(keys));
            KeySummary::try_new(&[keys], SUMMARY_INTERVALS).unwrap()
        };
        filters.add(
            &key(1, 0),
            0,
            2,
            Bloom::for_keys(1),
            vec![summary(vec![1, 2])],
        );
        let waiting = tokio::spawn({
            let complete = Arc::clone(&complete);
            async move { complete.settled_within(Duration::from_secs(60)).await }
        });
        tokio::task::yield_now().await;
        filters.add(&key(1, 0), 1, 2, Bloom::for_keys(1), vec![summary(vec![9])]);
        waiting.await.unwrap();
        let (parts, summaries) = complete.complete().unwrap();
        assert_eq!(parts.len(), 2);
        let united = summaries[0].as_ref().unwrap();
        assert!(united.is_exact());
        assert_eq!(united.num_keys(), Some(3));
        // A part without summaries leaves the column unsummarized.
        let partial = filters.filter(&key(2, 0), 2);
        filters.add(&key(2, 0), 0, 2, Bloom::for_keys(1), vec![summary(vec![1])]);
        filters.add(&key(2, 0), 1, 2, Bloom::for_keys(1), vec![]);
        assert!(partial.complete().unwrap().1[0].is_none());
        // Abandoned: the wait ends at once, and the filter is never complete.
        let abandoned = filters.filter(&key(3, 0), 1);
        filters.abandon(&key(3, 0), 1);
        abandoned.settled_within(Duration::from_secs(60)).await;
        assert!(abandoned.complete().is_none());
        // Abandoned by another worker, whose part will not come: the wait ends at once too.
        let remote = filters.filter(&key(5, 0), 2);
        filters
            .deliver(&RuntimeFilterPart {
                abandoned: true,
                ..part(&key(5, 0), 1, 2)
            })
            .unwrap();
        let started = Instant::now();
        remote.settled_within(Duration::from_secs(60)).await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(remote.complete().is_none());
        // Late: the wait ends at its timeout.
        let late = filters.filter(&key(4, 0), 1);
        let started = Instant::now();
        late.settled_within(Duration::from_millis(500)).await;
        assert_eq!(started.elapsed(), Duration::from_millis(500));
        assert!(late.complete().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn filters_no_writer_holds_expire() {
        let filters = RuntimeFilterRegistry::default();
        let held = filters.filter(&key(1, 0), 1);
        drop(filters.filter(&key(2, 0), 1));
        tokio::time::advance(UNCLAIMED_TIMEOUT).await;
        let state = filters.state();
        assert!(state.filters.contains_key(&key(1, 0)));
        assert!(!state.filters.contains_key(&key(2, 0)));
        drop(held);
    }
}
