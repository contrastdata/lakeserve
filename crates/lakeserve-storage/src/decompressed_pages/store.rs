//! Batches held within a number of bytes, and which of them stay once that is full. There are two
//! rules for that, as no one of them suits all queries (see [`super::duel`]):
//!
//! - By the gaps between reads, as in LIRS (Jiang and Zhang, SIGMETRICS 2002): a batch takes the
//!   place of another only if that one has been idle for longer than the batch was between its
//!   own last reads. A query that is repeated has its batches soon.
//! - By how often batches were read, where a read counts half as much after a while, as in LRFU
//!   (Lee et al., IEEE Transactions on Computers 2001). Of many queries that take turns it keeps
//!   what most of them read. The gaps mislead there: two queries in a row that read the same
//!   columns make for a short one, although the next read is far away.
//!
//! Either way a scan of more than fits, read again and again, keeps a part and reads it every
//! time, where the least recently used batches would always go right before they are read. What
//! nothing reads any more still goes, however often it was read.
//!
//! The victim is the best of a sample, so nothing is reordered on a read.

use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use datafusion_common::HashMap;

const SHARDS: usize = 64;
/// How many batches a victim is chosen from, and how many of one shard.
const SAMPLE: usize = 16;
const SAMPLE_OF_SHARD: usize = 4;
/// Batches read for the first time are kept while all take less than this share of the capacity.
const FIRST_READS_SHARE: u64 = 2;
/// Batches read about equally often do not replace each other: the later one's reads must count
/// for this many times those of the other.
const CLEARLY_MORE: f32 = 1.5;

/// A batch that the last victim would not have yielded to is declined without looking for another
/// victim for this many reads: most reads are declined, and that look is most of what one costs.
const SAMPLE_READS: u32 = 16;

/// Which batches yield to others once the store is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rule {
    /// Those idle for longer than the other was between its last reads.
    Gap,
    /// Those read less often.
    Frequency,
}

/// Batches by their keys. Its time is the number of reads so far, which the caller counts.
pub(super) struct Store<K, V> {
    shards: Box<[RwLock<Shard<K, V>>]>,
    /// The bytes held, and those promised to batches about to be inserted.
    held: AtomicU64,
    capacity: AtomicU64,
    /// Where the next sample starts.
    hand: AtomicU64,
    /// Whether the rule is [`Rule::Frequency`].
    by_frequency: AtomicBool,
    /// When a victim was last looked for, its lower half, and the bits of its
    /// [`Victim::measure`]; zero if the rule has changed since.
    sampled: AtomicU64,
    /// After this time a read counts half as much.
    half_life: u64,
}

struct Shard<K, V> {
    index: HashMap<K, usize>,
    entries: Vec<Entry<K, V>>,
}

struct Entry<K, V> {
    key: K,
    batch: V,
    bytes: u64,
    /// When it was last read.
    last: AtomicU64,
    /// The bits of what its reads counted for then.
    frequency: AtomicU32,
}

impl<K, V: Clone> Entry<K, V> {
    /// The batch and its bytes, read at `now`.
    fn read(&self, now: u64, half_life: u64) -> (V, u64) {
        // Of reads at the same time some can be lost.
        let idle = now.saturating_sub(self.last.load(Ordering::Relaxed));
        self.last.store(now, Ordering::Relaxed);
        let frequency = f32::from_bits(self.frequency.load(Ordering::Relaxed));
        let frequency = faded(frequency, idle, half_life) + 1.0;
        self.frequency.store(frequency.to_bits(), Ordering::Relaxed);
        (self.batch.clone(), self.bytes)
    }
}

struct Victim<K> {
    shard: usize,
    key: K,
    /// How long it has been idle or how often it was read, whichever the rule goes by.
    measure: f32,
}

impl<K: Copy + Eq + Hash, V: Clone> Store<K, V> {
    pub(super) fn new(capacity: u64, rule: Rule, half_life: u64) -> Self {
        let shard = || Shard {
            index: HashMap::new(),
            entries: vec![],
        };
        Self {
            shards: (0..SHARDS).map(|_| RwLock::new(shard())).collect(),
            held: AtomicU64::new(0),
            capacity: AtomicU64::new(capacity),
            hand: AtomicU64::new(0),
            by_frequency: AtomicBool::new(rule == Rule::Frequency),
            sampled: AtomicU64::new(0),
            half_life,
        }
    }

    pub(super) fn rule(&self) -> Rule {
        if self.by_frequency.load(Ordering::Relaxed) {
            Rule::Frequency
        } else {
            Rule::Gap
        }
    }

    /// Follows `rule` from now on.
    pub(super) fn set_rule(&self, rule: Rule) {
        let by_frequency = rule == Rule::Frequency;
        if self.by_frequency.load(Ordering::Relaxed) != by_frequency {
            self.by_frequency.store(by_frequency, Ordering::Relaxed);
            self.sampled.store(0, Ordering::Relaxed);
        }
    }

    pub(super) fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    pub(super) fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// The batch under `key` and its bytes; it counts as read at `now`. A batch is always looked
    /// for with the `hash` it was inserted with.
    pub(super) fn get(&self, key: &K, hash: u64, now: u64) -> Option<(V, u64)> {
        let shard = read(&self.shards[shard_of(hash)]);
        let at = *shard.index.get(key)?;
        Some(shard.entries[at].read(now, self.half_life))
    }

    /// The batches under `keys`, as [`Self::get`] returns them, if all are there. If not, none
    /// counts as read.
    pub(super) fn get_all(&self, keys: &[K], hash: u64, now: u64) -> Option<Vec<(V, u64)>> {
        let shard = read(&self.shards[shard_of(hash)]);
        let mut next = 0;
        let places = keys.iter().map(|key| {
            // Batches that are read together were mostly inserted one after the other.
            let at = match shard.entries.get(next) {
                Some(entry) if entry.key == *key => next,
                _ => *shard.index.get(key)?,
            };
            next = at + 1;
            Some(at)
        });
        let places = places.collect::<Option<Vec<_>>>()?;
        let entries = places.into_iter().map(|at| &shard.entries[at]);
        Some(
            entries
                .map(|entry| entry.read(now, self.half_life))
                .collect(),
        )
    }

    /// Whether a batch of `bytes` with these `earlier` reads may be kept.
    pub(super) fn keeps(&self, bytes: u64, earlier: Option<Reads>, now: u64) -> bool {
        match earlier {
            Some(reads) => self.has_room(bytes, reads, now),
            None => self.has_room_for_first(bytes),
        }
    }

    /// Whether `bytes` more of batches read for the first time may be kept.
    pub(super) fn has_room_for_first(&self, bytes: u64) -> bool {
        self.held().saturating_add(bytes) <= self.capacity() / FIRST_READS_SHARE
    }

    /// Whether `bytes` more fit, or a batch with `reads` may take the place of another.
    pub(super) fn has_room(&self, bytes: u64, reads: Reads, now: u64) -> bool {
        self.held().saturating_add(bytes) <= self.capacity() || self.replaces(reads, now)
    }

    /// Whether a batch with `reads` may take the place of another.
    fn replaces(&self, reads: Reads, now: u64) -> bool {
        let sampled = self.sampled.load(Ordering::Relaxed);
        let age = (now as u32).wrapping_sub((sampled >> 32) as u32);
        let rule = self.rule();
        if sampled != 0
            && age < SAMPLE_READS
            && !yields(rule, f32::from_bits(sampled as u32), reads)
        {
            return false;
        }
        self.victim(now).is_some_and(|victim| {
            let measure = u64::from(victim.measure.to_bits());
            self.sampled
                .store(u64::from(now as u32) << 32 | measure, Ordering::Relaxed);
            yields(rule, victim.measure, reads)
        })
    }

    /// Keeps `batch`, of `bytes`, if there is room or others yield to its `reads`. None yields to
    /// a batch without any, which may never be read again. Batches with the same `hash` can be
    /// looked for together.
    pub(super) fn insert(
        &self,
        key: K,
        hash: u64,
        batch: V,
        bytes: u64,
        reads: Option<Reads>,
        now: u64,
    ) -> bool {
        while !self.reserve(bytes) {
            match (self.victim(now), reads) {
                (Some(victim), Some(reads))
                    if bytes <= self.capacity() && yields(self.rule(), victim.measure, reads) =>
                {
                    self.remove(&victim);
                }
                _ => return false,
            }
        }
        let entry = Entry {
            key,
            batch,
            bytes,
            last: AtomicU64::new(now),
            frequency: AtomicU32::new(reads.map_or(1.0, |reads| reads.frequency).to_bits()),
        };
        let replaced = {
            let mut shard = write(&self.shards[shard_of(hash)]);
            let shard = &mut *shard;
            // Another query can have decoded it at the same time.
            match shard.index.get(&key) {
                Some(&at) => Some(std::mem::replace(&mut shard.entries[at], entry)),
                None => {
                    shard.index.insert(key, shard.entries.len());
                    shard.entries.push(entry);
                    None
                }
            }
        };
        if let Some(replaced) = replaced {
            self.held.fetch_sub(replaced.bytes, Ordering::Relaxed);
        }
        true
    }

    /// Changes the capacity and drops the batches beyond it that are worth the least.
    pub(super) fn set_capacity(&self, capacity: u64, now: u64) {
        self.capacity.store(capacity, Ordering::Relaxed);
        while self.held() > capacity {
            let Some(victim) = self.victim(now) else {
                return;
            };
            self.remove(&victim);
        }
    }

    fn reserve(&self, bytes: u64) -> bool {
        let capacity = self.capacity();
        self.held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(bytes).filter(|held| *held <= capacity)
            })
            .is_ok()
    }

    /// The batch of a sample that is worth the least; `None` if there are no batches.
    fn victim(&self, now: u64) -> Option<Victim<K>> {
        let rule = self.rule();
        let hand = self.hand.fetch_add(1, Ordering::Relaxed) as usize;
        let mut worst: Option<Victim<K>> = None;
        let mut seen = 0;
        // The batches of few columns are in few shards, which it then looks at more closely.
        for most in [SAMPLE_OF_SHARD, SAMPLE] {
            for i in 0..SHARDS {
                let index = (hand + i) % SHARDS;
                let shard = read(&self.shards[index]);
                let count = shard.entries.len().min(most);
                for j in 0..count {
                    // Neighbours were mostly inserted and read together, so it takes them apart.
                    let at = hand + j * shard.entries.len() / count;
                    let entry = &shard.entries[at % shard.entries.len()];
                    let idle = now.saturating_sub(entry.last.load(Ordering::Relaxed));
                    let frequency = f32::from_bits(entry.frequency.load(Ordering::Relaxed));
                    let victim = Victim {
                        shard: index,
                        key: entry.key,
                        measure: match rule {
                            Rule::Gap => idle as f32,
                            Rule::Frequency => faded(frequency, idle, self.half_life),
                        },
                    };
                    let is_worse = |worst: &Victim<K>| match rule {
                        Rule::Gap => victim.measure > worst.measure,
                        Rule::Frequency => victim.measure < worst.measure,
                    };
                    if worst.as_ref().is_none_or(is_worse) {
                        worst = Some(victim);
                    }
                }
                seen += count;
                if seen >= SAMPLE {
                    return worst;
                }
            }
        }
        worst
    }

    fn remove(&self, victim: &Victim<K>) {
        let removed = {
            let mut shard = write(&self.shards[victim.shard]);
            let shard = &mut *shard;
            shard.index.remove(&victim.key).map(|at| {
                let removed = shard.entries.swap_remove(at);
                if let Some(moved) = shard.entries.get(at) {
                    shard.index.insert(moved.key, at);
                }
                removed
            })
        };
        // The batch is freed here, outside the lock.
        if let Some(removed) = removed {
            self.held.fetch_sub(removed.bytes, Ordering::Relaxed);
        }
    }
}

/// Whether a batch that `rule` measures so yields to one with `reads`.
fn yields(rule: Rule, measure: f32, reads: Reads) -> bool {
    match rule {
        // Two passes of a scan read their batches in somewhat different orders, so it must be
        // clearly longer.
        Rule::Gap => measure > reads.gap as f32 * 1.125,
        Rule::Frequency => reads.frequency > measure * CLEARLY_MORE,
    }
}

/// What reads that counted for `frequency` count for after `idle` more time.
fn faded(frequency: f32, idle: u64, half_life: u64) -> f32 {
    frequency * (-(idle as f32) / half_life as f32).exp2()
}

fn shard_of(hash: u64) -> usize {
    (hash >> 32) as usize % SHARDS
}

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

/// The earlier reads of a key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Reads {
    pub(super) count: u64,
    /// How long ago the last one was.
    pub(super) gap: u64,
    /// What they count for now, together with one more: the less, the longer ago they were.
    pub(super) frequency: f32,
}

/// When keys were last read and how often, by their 64-bit hashes, for about as many keys as it
/// is made for. It forgets those read longest ago first.
pub(super) struct History {
    buckets: Box<[Bucket]>,
}

const WAYS: usize = 4;
/// A read counts half as much after this many reads for each key that is remembered: slowly
/// enough that a round of many queries, each with its own columns, changes little.
const HALF_LIFE: u64 = 8;

/// Threads that record a key at the same time can leave the time of one with the frequency of
/// another, which misjudges a read at most.
#[derive(Default)]
#[repr(align(64))]
struct Bucket {
    records: [AtomicU64; WAYS],
    /// The bits of what the reads of each record's key counted for at its last.
    frequencies: [AtomicU32; WAYS],
}

/// A record has the time of the last read, the reads up to 255 and 16 bits of the hash, from the
/// lowest bits on. An empty one has no reads.
const TIME_BITS: u32 = 40;
const TIME: u64 = (1 << TIME_BITS) - 1;
const MAX_READS: u64 = 255;

impl History {
    pub(super) fn new(keys: usize) -> Self {
        let buckets = keys.div_ceil(WAYS).next_power_of_two();
        Self {
            buckets: (0..buckets).map(|_| Default::default()).collect(),
        }
    }

    /// The time after which a read counts half as much.
    pub(super) fn half_life(&self) -> u64 {
        (self.buckets.len() * WAYS) as u64 * HALF_LIFE
    }

    /// The reads of `hash` before `now` that are remembered.
    pub(super) fn reads(&self, hash: u64, now: u64) -> Option<Reads> {
        let bucket = self.bucket(hash);
        let records = bucket.records.iter().zip(&bucket.frequencies);
        records
            .map(|(record, frequency)| (record.load(Ordering::Relaxed), frequency))
            .find(|&(record, _)| is_of(record, hash))
            .map(|(record, frequency)| {
                let gap = gap(record, now);
                let frequency = f32::from_bits(frequency.load(Ordering::Relaxed));
                Reads {
                    count: reads(record),
                    gap,
                    frequency: faded(frequency, gap, self.half_life()) + 1.0,
                }
            })
    }

    /// Counts a read of `hash` at `now`. Of reads at the same time some can be lost.
    pub(super) fn record(&self, hash: u64, now: u64) {
        let known = self.reads(hash, now);
        let bucket = self.bucket(hash);
        let records = bucket.records.each_ref().map(|r| r.load(Ordering::Relaxed));
        let at = records
            .iter()
            .position(|&record| is_of(record, hash))
            .or_else(|| {
                (0..WAYS).max_by_key(|&at| match reads(records[at]) {
                    0 => u64::MAX,
                    _ => gap(records[at], now),
                })
            })
            .unwrap_or(0);
        let count = known.map_or(1, |reads| (reads.count + 1).min(MAX_READS));
        let frequency = known.map_or(1.0, |reads| reads.frequency);
        let record = ((hash >> 48) << 48) | (count << TIME_BITS) | (now & TIME);
        bucket.frequencies[at].store(frequency.to_bits(), Ordering::Relaxed);
        bucket.records[at].store(record, Ordering::Relaxed);
    }

    fn bucket(&self, hash: u64) -> &Bucket {
        &self.buckets[hash as usize & (self.buckets.len() - 1)]
    }
}

fn is_of(record: u64, hash: u64) -> bool {
    reads(record) > 0 && (record >> 48) == (hash >> 48)
}

fn reads(record: u64) -> u64 {
    (record >> TIME_BITS) & MAX_READS
}

fn gap(record: u64, now: u64) -> u64 {
    now.wrapping_sub(record) & TIME
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_history_counts_reads_and_forgets_the_oldest() {
        let history = History::new(WAYS);
        // One bucket, so all keys share it.
        let hash = |key: u64| key << 48;
        let reads = |key: u64, now: u64| {
            let reads = history.reads(hash(key), now);
            reads.map(|reads| (reads.count, reads.gap))
        };
        assert_eq!(reads(1, 10), None);
        history.record(hash(1), 10);
        assert_eq!(reads(1, 15), Some((1, 5)));
        for (key, now) in [(2, 16), (3, 17), (4, 18), (1, 19), (5, 20)] {
            history.record(hash(key), now);
        }
        assert_eq!(reads(1, 21), Some((2, 2)));
        assert_eq!(reads(2, 21), None);
        assert!([3, 4, 5].iter().all(|&key| reads(key, 21).is_some()));
        for now in 0..2 * MAX_READS {
            history.record(hash(0), now);
        }
        assert_eq!(reads(0, 2 * MAX_READS), Some((MAX_READS, 1)));
        // The time wraps around.
        history.record(hash(6), TIME);
        assert_eq!(reads(6, TIME + 3), Some((1, 3)));
    }

    #[test]
    fn reads_count_for_less_the_longer_ago_they_were() {
        let history = History::new(WAYS);
        let half_life = history.half_life();
        let frequency = |now: u64| history.reads(1 << 48, now).map(|reads| reads.frequency);
        history.record(1 << 48, 0);
        assert_eq!(frequency(0), Some(2.0));
        assert_eq!(frequency(half_life), Some(1.5));
        history.record(1 << 48, half_life);
        assert_eq!(frequency(2 * half_life), Some(1.75));
    }

    #[test]
    fn each_rule_picks_the_victim_that_it_values_least() {
        // Room for two, of which the first is read three times and the second once, but later.
        for (rule, kept) in [(Rule::Gap, 2), (Rule::Frequency, 1)] {
            let store = Store::new(2, rule, 1000);
            assert!(store.insert(1, 1, (), 1, None, 1));
            for now in 2..4 {
                assert!(store.get(&1, 1, now).is_some());
            }
            assert!(store.insert(2, 2, (), 1, None, 10));
            // One that may never be read again takes no place.
            assert!(!store.insert(3, 3, (), 1, None, 20));
            let reads = Reads {
                count: 1,
                gap: 5,
                frequency: 2.0,
            };
            // Nor does one that is worth less, which does not keep another from it.
            let rare = Reads {
                gap: 100,
                frequency: 1.1,
                ..reads
            };
            for _ in 0..2 {
                assert!(!store.has_room(1, rare, 20));
            }
            assert!(store.has_room(1, reads, 20));
            assert!(store.insert(3, 3, (), 1, Some(reads), 20));
            assert!(store.get(&3, 3, 21).is_some());
            assert!(store.get(&kept, kept, 21).is_some(), "{rule:?}");
            assert_eq!(store.held(), 2);
        }
    }
}
