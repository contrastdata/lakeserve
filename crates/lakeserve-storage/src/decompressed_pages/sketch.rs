//! How often pages were read recently: TinyLFU's frequency sketch (Einziger et al.), a count-min
//! sketch of 4-bit counters that halves every counter after a sample of reads, so that old reads
//! count for less.

use std::sync::atomic::{AtomicU64, Ordering};

/// Hashes per key: each reads one counter, and the least of them is the estimate.
const DEPTH: u64 = 4;
/// The most a counter holds.
const MAX_COUNT: u64 = 15;
/// The low three bits of every 4-bit counter in a word, which halving keeps.
const HALF_MASK: u64 = 0x7777_7777_7777_7777;

/// Estimated recent reads of keys, by their 64-bit hashes.
pub(super) struct FrequencySketch {
    /// 16 counters per word.
    words: Box<[AtomicU64]>,
    mask: u64,
    /// Reads since the counters were last halved, and how many halve them.
    reads: AtomicU64,
    sample: u64,
}

impl FrequencySketch {
    /// A sketch sized for about `keys` distinct keys.
    pub(super) fn new(keys: usize) -> Self {
        let words = (keys.max(64) / 4).next_power_of_two();
        Self {
            words: (0..words).map(|_| AtomicU64::new(0)).collect(),
            mask: words as u64 - 1,
            reads: AtomicU64::new(0),
            sample: 10 * 16 * words as u64 / DEPTH,
        }
    }

    /// Forgets every read, as a new sketch knows none.
    pub(super) fn reset(&self) {
        for word in &self.words {
            word.store(0, Ordering::Relaxed);
        }
        self.reads.store(0, Ordering::Relaxed);
    }

    /// Counts a read of `hash`, and returns how often it was read recently, this read included.
    pub(super) fn increment(&self, hash: u64) -> u64 {
        let mut least = MAX_COUNT;
        for i in 0..DEPTH {
            let (word, shift) = self.slot(hash, i);
            let mut current = word.load(Ordering::Relaxed);
            loop {
                let count = (current >> shift) & MAX_COUNT;
                if count == MAX_COUNT {
                    break;
                }
                match word.compare_exchange_weak(
                    current,
                    current + (1 << shift),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        current += 1 << shift;
                        break;
                    }
                    Err(actual) => current = actual,
                }
            }
            least = least.min((current >> shift) & MAX_COUNT);
        }
        if self.reads.fetch_add(1, Ordering::Relaxed) + 1 == self.sample {
            self.halve();
        }
        least
    }

    /// How often `hash` was read recently.
    #[cfg(test)]
    pub(super) fn frequency(&self, hash: u64) -> u64 {
        (0..DEPTH)
            .map(|i| {
                let (word, shift) = self.slot(hash, i);
                (word.load(Ordering::Relaxed) >> shift) & MAX_COUNT
            })
            .min()
            .unwrap_or(0)
    }

    /// Halves every counter, so that reads before count half as much as reads after.
    fn halve(&self) {
        self.reads.store(0, Ordering::Relaxed);
        for word in &self.words {
            let _ = word.try_update(Ordering::Relaxed, Ordering::Relaxed, |w| {
                Some((w >> 1) & HALF_MASK)
            });
        }
    }

    /// The word and bit offset of the counter that the `i`th hash of `hash` reads.
    fn slot(&self, hash: u64, i: u64) -> (&AtomicU64, u64) {
        let h = mix(hash.wrapping_add(i.wrapping_mul(0x9e37_79b9_7f4a_7c15)));
        (&self.words[(h & self.mask) as usize], (h >> 60) * 4)
    }
}

/// The finalizer of SplitMix64.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_are_counted_up_to_fifteen() {
        let sketch = FrequencySketch::new(1024);
        assert_eq!(sketch.frequency(7), 0);
        assert_eq!(sketch.increment(7), 1);
        assert_eq!(sketch.increment(7), 2);
        for _ in 0..20 {
            sketch.increment(7);
        }
        assert_eq!(sketch.frequency(7), 15);
    }

    #[test]
    fn keys_read_once_rarely_look_read_twice() {
        let sketch = FrequencySketch::new(4096);
        let twice = (0..1024u64)
            .filter(|&k| sketch.increment(mix(k)) >= 2)
            .count();
        assert!(
            twice < 10,
            "{twice} of 1024 keys read once looked read twice"
        );
    }

    #[test]
    fn counters_halve_after_a_sample_of_reads() {
        let sketch = FrequencySketch::new(64);
        for _ in 0..sketch.sample - 1 {
            sketch.increment(1);
        }
        assert_eq!(sketch.frequency(1), 15);
        sketch.increment(1);
        assert_eq!(sketch.frequency(1), 7);
        assert_eq!(sketch.reads.load(Ordering::Relaxed), 0);
    }
}
