//! Which rule the decoded batches follow once they no longer fit: the one that has saved more
//! lately in a miniature simulation of the cache (Waldspurger et al., "Cache Modeling and
//! Optimization using Miniature Simulations", USENIX ATC 2017; see also [`super::curve`]).
//!
//! No rule suits all queries. That of the gaps between reads keeps the batches of a query that is
//! repeated soon, but lets queries that take turns replace each other's again and again, and each
//! time copies batches that are gone before they are read. That of how often batches were read
//! does the opposite. So each keeps a cache of its own for a few of the batches, of which it only
//! notes the sizes, and the real one follows the rule whose cache does better.

use std::sync::{Mutex, PoisonError};

use super::store::{Reads, Rule, Store};

/// One batch in this many is simulated, in caches as much smaller.
const SAMPLING: u64 = 32;
const RULES: [Rule; 2] = [Rule::Gap, Rule::Frequency];
/// A copy of a batch costs about this share of what a read of it saves.
const COPY_COST: f64 = 1.0;
/// What a read saved counts half as much after this many reads for each batch that fits: long
/// enough for a round of many queries, and short enough that a query repeated from then on has
/// its batches after some runs.
const MEMORY: u64 = 8;
/// The bytes of 8192 values of 8 bytes.
const TYPICAL_BATCH_BYTES: u64 = 64 << 10;
/// The other rule takes over once it has saved more by this share, so that they do not alternate.
const CLEARLY_BETTER: f64 = 0.05;

pub(super) struct Duel {
    caches: [Store<u64, ()>; 2],
    scores: Mutex<Scores>,
    /// After this time what a read saved counts half as much.
    half_life: f64,
}

struct Scores {
    /// What the cache of each of [`RULES`] saved lately, in bytes that need no decoding.
    saved: [f64; 2],
    last: u64,
    /// The one of [`RULES`] to follow.
    best: usize,
}

/// A read of a batch that a cache may have.
#[derive(Debug, Clone, Copy)]
pub(super) struct Read {
    pub(super) hash: u64,
    /// What the batch takes in a cache.
    pub(super) bytes: u64,
    /// What it takes as a query reads it, which a cache that has it saves decoding.
    pub(super) decoded: u64,
    /// The earlier reads of the batch, if they are remembered.
    pub(super) earlier: Option<Reads>,
    /// Whether a cache with room for the batch keeps it.
    pub(super) keep: bool,
    pub(super) now: u64,
}

impl Duel {
    /// Simulates a cache of `capacity` bytes, in which a read counts half as much for how often
    /// a batch was read after `half_life`.
    pub(super) fn new(capacity: u64, half_life: u64) -> Self {
        let memory = (capacity / TYPICAL_BATCH_BYTES).max(1) * MEMORY;
        Self {
            caches: RULES.map(|rule| Store::new(capacity / SAMPLING, rule, half_life)),
            scores: Mutex::new(Scores {
                saved: [0.0; 2],
                last: 0,
                best: 0,
            }),
            half_life: memory as f64,
        }
    }

    pub(super) fn set_capacity(&self, capacity: u64, now: u64) {
        for cache in &self.caches {
            cache.set_capacity(capacity / SAMPLING, now);
        }
    }

    /// Whether reads of the batch with `hash` are simulated.
    pub(super) fn samples(hash: u64) -> bool {
        // The store takes its shards from other bits.
        (hash >> 48).is_multiple_of(SAMPLING)
    }

    /// Takes note of a read of the real cache, of a batch that is simulated; returns the rule to
    /// follow.
    pub(super) fn read(&self, read: &Read) -> Rule {
        let saved = self.caches.each_ref().map(|cache| {
            if cache.get(&read.hash, read.hash, read.now).is_some() {
                read.decoded as f64
            } else if read.keep && cache.keeps(read.bytes, read.earlier, read.now) {
                let Read { hash, bytes, .. } = *read;
                let kept = cache.insert(hash, hash, (), bytes, read.earlier, read.now);
                f64::from(u8::from(kept)) * bytes as f64 * -COPY_COST
            } else {
                0.0
            }
        });
        let mut scores = self.scores.lock().unwrap_or_else(PoisonError::into_inner);
        let elapsed = read.now.saturating_sub(scores.last) as f64;
        let fade = (-elapsed / self.half_life).exp2();
        scores.last = scores.last.max(read.now);
        for (score, saved) in scores.saved.iter_mut().zip(saved) {
            *score = *score * fade + saved;
        }
        let (best, other) = (scores.best, 1 - scores.best);
        let current = scores.saved[best];
        if scores.saved[other] > current + current.abs() * CLEARLY_BETTER {
            scores.best = other;
        }
        RULES[scores.best]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decompressed_pages::store::History;

    const BATCH: u64 = 64 << 10;

    /// Simulates reads of batches of 64 KiB in a cache for 4096 of them.
    struct Reads {
        duel: Duel,
        history: History,
        now: u64,
        rule: Rule,
    }

    impl Reads {
        fn new() -> Self {
            let history = History::new(64 << 10);
            Self {
                duel: Duel::new(4096 * BATCH, history.half_life()),
                history,
                now: 0,
                rule: Rule::Gap,
            }
        }

        /// Reads the batches of `column`, 2048 of them.
        fn scan(&mut self, column: u64) {
            for batch in 0..2048 {
                self.now += 1;
                let hash = (column << 32 | batch).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                let hash = hash ^ (hash >> 32);
                let earlier = self.history.reads(hash, self.now);
                self.history.record(hash, self.now);
                if Duel::samples(hash) {
                    self.rule = self.duel.read(&Read {
                        hash,
                        bytes: BATCH,
                        decoded: BATCH,
                        earlier,
                        keep: true,
                        now: self.now,
                    });
                }
            }
        }
    }

    #[test]
    fn queries_that_take_turns_go_by_frequency_and_a_repeated_one_by_gaps() {
        let mut reads = Reads::new();
        assert_eq!(reads.rule, Rule::Gap);
        // Six queries, each two of which follow each other and read a column of their own, and
        // all of which read the first column.
        for _ in 0..12 {
            for query in 0..6 {
                reads.scan(0);
                reads.scan(1 + query / 2);
            }
        }
        assert_eq!(reads.rule, Rule::Frequency);
        // One that is new is repeated.
        for _ in 0..16 {
            for column in 10..12 {
                reads.scan(column);
            }
        }
        assert_eq!(reads.rule, Rule::Gap);
    }

    #[test]
    fn the_rule_stays_while_everything_fits() {
        let mut reads = Reads::new();
        for _ in 0..20 {
            reads.scan(0);
            assert_eq!(reads.rule, Rule::Gap);
        }
    }
}
