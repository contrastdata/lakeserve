//! The decompression time a cache of each size would save, measured by miniature simulations
//! (Waldspurger et al., "Cache Modeling and Optimization using Miniature Simulations"): copies of
//! the cache's own policy, scaled down by the sampling rate, read a hash-sampled subset of pages.
//!
//! Simulating the policy itself, rather than modeling LRU, counts what a scan-resistant cache
//! keeps of a working set larger than itself, which LRU would not.

use quick_cache::sync::Cache;
use quick_cache::{OptionsBuilder, Weighter};

use super::{HOT_SHARE, PageKey};

/// One page in this many is sampled.
const SAMPLING: u64 = 32;
/// Simulated sizes: the limit, then halving this many times.
const SIZES: usize = 7;
/// The weight each interval keeps of the reads before it: earlier reads count less.
const DECAY: f64 = 0.95;

/// The weight of a sampled page in a simulation: its bytes.
#[derive(Clone)]
struct SampledBytes;

impl Weighter<PageKey, u64> for SampledBytes {
    fn weight(&self, _: &PageKey, bytes: &u64) -> u64 {
        (*bytes).max(1)
    }
}

/// A simulated cache of one size, and the decompression time its hits saved.
struct Simulation {
    size: u64,
    pages: Cache<PageKey, u64, SampledBytes>,
    saved: f64,
}

/// Simulations of the cache at sizes from its limit down.
pub(super) struct Curve {
    simulations: Vec<Simulation>,
}

impl Curve {
    pub(super) fn new(limit: u64) -> Self {
        let simulations = (0..SIZES)
            .filter_map(|halvings| {
                let size = limit >> halvings;
                let options = OptionsBuilder::new()
                    .estimated_items_capacity(1024)
                    .weight_capacity((size / SAMPLING).max(1))
                    .hot_allocation(HOT_SHARE)
                    .shards(1)
                    .build()
                    .ok()?;
                Some(Simulation {
                    size,
                    pages: Cache::with_options(
                        options,
                        SampledBytes,
                        Default::default(),
                        Default::default(),
                    ),
                    saved: 0.0,
                })
            })
            .collect();
        Self { simulations }
    }

    /// Whether reads of the page with `hash` are sampled.
    pub(super) fn samples(hash: u64) -> bool {
        mix(hash).is_multiple_of(SAMPLING)
    }

    /// A sampled read of the page under `key`, of `bytes` decompressed, which takes `nanos` to
    /// decompress with the same admission policy as the real cache.
    pub(super) fn read(&mut self, key: PageKey, bytes: u64, nanos: u64, admit: bool) {
        for simulation in &mut self.simulations {
            if simulation.pages.get(&key).is_some() {
                simulation.saved += (nanos * SAMPLING) as f64;
            } else if admit {
                simulation.pages.insert(key, bytes);
            }
        }
    }

    /// The decompression time, in nanoseconds per interval, that the largest simulated cache no
    /// larger than `capacity` saves, averaged over recent intervals.
    pub(super) fn saved_by(&self, capacity: u64) -> f64 {
        self.simulations
            .iter()
            .find(|simulation| simulation.size <= capacity)
            .map_or(0.0, |simulation| simulation.saved * (1.0 - DECAY))
    }

    /// The smallest simulated size that saves `share` of what the best one does; zero if none
    /// saves anything.
    pub(super) fn knee(&self, share: f64) -> u64 {
        let best = self
            .simulations
            .iter()
            .map(|simulation| simulation.saved)
            .fold(0.0, f64::max);
        if best <= 0.0 {
            return 0;
        }
        self.simulations
            .iter()
            .rev()
            .find(|simulation| simulation.saved >= best * share)
            .map_or(0, |simulation| simulation.size)
    }

    /// Ends an interval: earlier reads weigh less.
    pub(super) fn age(&mut self) {
        for simulation in &mut self.simulations {
            simulation.saved *= DECAY;
        }
    }
}

/// The finalizer of MurmurHash3, so that sampling does not follow the key's own bits.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    z = (z ^ (z >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    z ^ (z >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    /// Reads the sampled pages among `pages` pages of 1 MiB of `file`, each read `reads` times
    /// recently with this read.
    fn scan(curve: &mut Curve, file: u128, pages: u64, reads: u64) {
        for offset in 0..pages {
            let key = PageKey { file, offset };
            if Curve::samples(key.hash64()) {
                curve.read(key, MIB, 1_000_000, reads >= super::super::ADMIT_READS);
            }
        }
    }

    #[test]
    fn a_repeated_scan_is_saved_by_a_cache_about_as_large_as_it() {
        let mut curve = Curve::new(16 << 30);
        for reads in 1..=4 {
            scan(&mut curve, 1, 4096, reads);
        }
        // 4 GiB read again: 16 GiB and 8 GiB keep it all, 1 GiB little of it.
        assert!(curve.saved_by(8 << 30) > 0.0);
        assert!(curve.saved_by(1 << 30) < curve.saved_by(8 << 30) / 2.0);
        let knee = curve.knee(0.9);
        assert!((4 << 30..=8 << 30).contains(&knee), "{knee}");
    }

    #[test]
    fn a_hot_set_beside_pages_read_once_needs_a_cache_of_the_hot_set() {
        let mut curve = Curve::new(16 << 30);
        // 256 MiB read again and again, between pages read once: admission keeps them out.
        for round in 0..20 {
            scan(&mut curve, 1, 256, round + 1);
            scan(&mut curve, 2 + u128::from(round), 2048, 1);
        }
        let knee = curve.knee(0.9);
        assert!((256 * MIB..=1024 * MIB).contains(&knee), "{knee}");
    }

    #[test]
    fn pages_read_once_save_nothing_and_old_reads_fade() {
        let mut curve = Curve::new(16 << 30);
        scan(&mut curve, 1, 100_000, 1);
        assert_eq!(curve.saved_by(u64::MAX), 0.0);
        assert_eq!(curve.knee(0.9), 0);
        for reads in 1..=3 {
            scan(&mut curve, 2, 640, reads);
        }
        let saved = curve.saved_by(u64::MAX);
        assert!(saved > 0.0);
        curve.age();
        assert!((curve.saved_by(u64::MAX) - saved * DECAY).abs() < 1.0);
    }
}
