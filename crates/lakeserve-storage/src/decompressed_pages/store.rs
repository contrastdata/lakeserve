//! Batches held within a number of bytes, and which of them stay once that is full: those with
//! the shortest gaps between their reads, as in LIRS (Jiang and Zhang, SIGMETRICS 2002).
//!
//! A batch takes the place of another only if that one has been idle for longer than the batch
//! was between its own last reads. A scan of more than fits, read again and again, thus keeps a
//! part and reads it every time, where the least recently used batches would always go right
//! before they are read. What nothing reads any more still goes, however often it was read.
//!
//! The victim is the longest idle of a sample, so nothing is reordered on a read.

use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use datafusion::arrow::array::ArrayRef;
use datafusion_common::HashMap;

const SHARDS: usize = 64;
/// How many batches a victim is chosen from, and how many of one shard.
const SAMPLE: usize = 16;
const SAMPLE_OF_SHARD: usize = 4;

/// Batches by their keys. Its time is the number of reads so far, which the caller counts.
pub(super) struct Store<K> {
    shards: Box<[RwLock<Shard<K>>]>,
    /// The bytes held, and those promised to batches about to be inserted.
    held: AtomicU64,
    capacity: AtomicU64,
    /// Where the next sample starts.
    hand: AtomicU64,
}

struct Shard<K> {
    index: HashMap<K, usize>,
    entries: Vec<Entry<K>>,
}

struct Entry<K> {
    key: K,
    batch: ArrayRef,
    bytes: u64,
    /// When it was last read.
    last: AtomicU64,
}

struct Victim<K> {
    shard: usize,
    key: K,
    idle: u64,
}

impl<K: Copy + Eq + Hash> Store<K> {
    pub(super) fn new(capacity: u64) -> Self {
        let shard = || Shard {
            index: HashMap::new(),
            entries: vec![],
        };
        Self {
            shards: (0..SHARDS).map(|_| RwLock::new(shard())).collect(),
            held: AtomicU64::new(0),
            capacity: AtomicU64::new(capacity),
            hand: AtomicU64::new(0),
        }
    }

    pub(super) fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    pub(super) fn capacity(&self) -> u64 {
        self.capacity.load(Ordering::Relaxed)
    }

    /// Whether there is a batch under `key`, whose hash is `hash`; it does not count as read.
    pub(super) fn contains(&self, key: &K, hash: u64) -> bool {
        read(&self.shards[shard_of(hash)]).index.contains_key(key)
    }

    /// The batch under `key`, whose hash is `hash`, and its bytes; it counts as read at `now`.
    pub(super) fn get(&self, key: &K, hash: u64, now: u64) -> Option<(ArrayRef, u64)> {
        let shard = read(&self.shards[shard_of(hash)]);
        let entry = &shard.entries[*shard.index.get(key)?];
        entry.last.store(now, Ordering::Relaxed);
        Some((entry.batch.clone(), entry.bytes))
    }

    /// Whether `bytes` more fit, or a batch last read `gap` ago may take the place of another.
    pub(super) fn has_room(&self, bytes: u64, gap: u64, now: u64) -> bool {
        self.held().saturating_add(bytes) <= self.capacity()
            || self
                .victim(now)
                .is_some_and(|victim| yields(victim.idle, gap))
    }

    /// Keeps `batch`, of `bytes` and last read `gap` ago, if there is room or others yield to it.
    pub(super) fn insert(
        &self,
        key: K,
        hash: u64,
        batch: ArrayRef,
        bytes: u64,
        gap: u64,
        now: u64,
    ) -> bool {
        while !self.reserve(bytes) {
            match self.victim(now) {
                Some(victim) if bytes <= self.capacity() && yields(victim.idle, gap) => {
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

    /// Changes the capacity and drops the longest idle batches beyond it.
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

    /// The longest idle batch of a sample; `None` if there are no batches.
    fn victim(&self, now: u64) -> Option<Victim<K>> {
        let hand = self.hand.fetch_add(1, Ordering::Relaxed) as usize;
        let mut oldest: Option<Victim<K>> = None;
        let mut seen = 0;
        for i in 0..SHARDS {
            let index = (hand + i) % SHARDS;
            let shard = read(&self.shards[index]);
            let count = shard.entries.len().min(SAMPLE_OF_SHARD);
            let start = hand / SHARDS * SAMPLE_OF_SHARD;
            for j in 0..count {
                let entry = &shard.entries[(start + j) % shard.entries.len()];
                let idle = now.saturating_sub(entry.last.load(Ordering::Relaxed));
                if oldest.as_ref().is_none_or(|oldest| idle > oldest.idle) {
                    oldest = Some(Victim {
                        shard: index,
                        key: entry.key,
                        idle,
                    });
                }
            }
            seen += count;
            if seen >= SAMPLE {
                break;
            }
        }
        oldest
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

/// Whether a batch idle for `idle` yields to one last read `gap` ago. Two passes of a scan read
/// their batches in somewhat different orders, so it must be clearly longer.
fn yields(idle: u64, gap: u64) -> bool {
    idle > gap.saturating_add(gap / 8)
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Reads {
    pub(super) count: u64,
    /// How long ago the last one was.
    pub(super) gap: u64,
}

/// When keys were last read and how often, by their 64-bit hashes, for about as many keys as it
/// is made for. It forgets those read longest ago first.
pub(super) struct History {
    buckets: Box<[[AtomicU64; WAYS]]>,
}

const WAYS: usize = 4;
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

    /// The reads of `hash` before `now` that are remembered.
    pub(super) fn reads(&self, hash: u64, now: u64) -> Option<Reads> {
        self.bucket(hash)
            .iter()
            .map(|record| record.load(Ordering::Relaxed))
            .find(|&record| is_of(record, hash))
            .map(|record| Reads {
                count: reads(record),
                gap: gap(record, now),
            })
    }

    /// Counts a read of `hash` at `now`. Of reads at the same time some can be lost.
    pub(super) fn record(&self, hash: u64, now: u64) {
        let bucket = self.bucket(hash);
        let records = bucket.each_ref().map(|r| r.load(Ordering::Relaxed));
        let (at, count) = match records.iter().position(|&record| is_of(record, hash)) {
            Some(at) => (at, (reads(records[at]) + 1).min(MAX_READS)),
            None => {
                let forgotten = (0..WAYS)
                    .max_by_key(|&at| match reads(records[at]) {
                        0 => u64::MAX,
                        _ => gap(records[at], now),
                    })
                    .unwrap_or(0);
                (forgotten, 1)
            }
        };
        let record = ((hash >> 48) << 48) | (count << TIME_BITS) | (now & TIME);
        bucket[at].store(record, Ordering::Relaxed);
    }

    fn bucket(&self, hash: u64) -> &[AtomicU64; WAYS] {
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
        assert_eq!(history.reads(hash(1), 10), None);
        history.record(hash(1), 10);
        assert_eq!(history.reads(hash(1), 15), Some(Reads { count: 1, gap: 5 }));
        for (key, now) in [(2, 16), (3, 17), (4, 18), (1, 19), (5, 20)] {
            history.record(hash(key), now);
        }
        assert_eq!(history.reads(hash(1), 21), Some(Reads { count: 2, gap: 2 }));
        assert_eq!(history.reads(hash(2), 21), None);
        assert!(
            [3, 4, 5]
                .iter()
                .all(|&key| history.reads(hash(key), 21).is_some())
        );
        for now in 0..2 * MAX_READS {
            history.record(hash(0), now);
        }
        assert_eq!(
            history.reads(hash(0), 2 * MAX_READS),
            Some(Reads {
                count: MAX_READS,
                gap: 1
            })
        );
        // The time wraps around.
        history.record(hash(6), TIME);
        assert_eq!(
            history.reads(hash(6), TIME + 3),
            Some(Reads { count: 1, gap: 3 })
        );
    }
}
