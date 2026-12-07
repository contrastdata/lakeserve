//! What the queries of the keys of group limits found that took their limits out, so that the
//! next query that groups the same rows the same way takes its limit out without asking again.
//!
//! A group limit on a cluster asks a query for the keys of its groups first (see the runner's
//! `group_limits`), and is taken out when that query finds fewer than it looks for, or gives no
//! answer in its time: aggregating every group then costs about what the query did. The query
//! reads much of its input for few keys when a selective filter keeps few rows, so asking again
//! costs as much again. What is remembered can only take a limit out that would have admitted
//! groups, which costs time and never changes an answer: entries expire, so that a table that
//! grew more groups is asked again.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The entries kept at most; the oldest leaves first.
const MAX_ENTRIES: usize = 4096;

/// What a query of keys found that took its limit out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyOutcome {
    /// Fewer keys than it looked for: `found` of them.
    TooFew { found: usize },
    /// No answer in its time.
    NoAnswer,
}

impl KeyOutcome {
    /// Whether a limit whose query would look for `wanted` keys is taken out by this outcome.
    pub(crate) fn takes_out(self, wanted: usize) -> bool {
        match self {
            KeyOutcome::TooFew { found } => found < wanted,
            KeyOutcome::NoAnswer => true,
        }
    }
}

/// The outcomes of queries of keys by what they grouped (see the runner's `outcome_key`), with
/// when each was found.
#[derive(Debug, Default)]
pub(crate) struct KeyOutcomes {
    entries: Mutex<Entries>,
}

#[derive(Debug, Default)]
struct Entries {
    /// Each outcome, when it was found, and the order it was recorded in.
    by_key: HashMap<u64, (KeyOutcome, Instant, u64)>,
    recorded: u64,
}

impl KeyOutcomes {
    /// Remembers `outcome` for `key`, as of now.
    pub(crate) fn record(&self, key: u64, outcome: KeyOutcome) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        entries.recorded += 1;
        let order = entries.recorded;
        entries.by_key.insert(key, (outcome, Instant::now(), order));
        if entries.by_key.len() > MAX_ENTRIES
            && let Some(oldest) = entries
                .by_key
                .iter()
                .min_by_key(|(_, (_, _, order))| *order)
                .map(|(key, _)| *key)
        {
            entries.by_key.remove(&oldest);
        }
    }

    /// Forgets `key`: its query found keys enough.
    pub(crate) fn forget(&self, key: u64) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.by_key.remove(&key);
        }
    }

    /// Forgets every outcome, as a coordinator that starts knows none.
    pub(crate) fn clear(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.by_key.clear();
        }
    }

    /// The outcome remembered for `key`, if it is younger than `ttl`.
    pub(crate) fn recent(&self, key: u64, ttl: Duration) -> Option<KeyOutcome> {
        let mut entries = self.entries.lock().ok()?;
        let (outcome, at, _) = *entries.by_key.get(&key)?;
        if at.elapsed() > ttl {
            entries.by_key.remove(&key);
            return None;
        }
        Some(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_are_remembered_until_they_expire_or_are_forgotten() {
        let outcomes = KeyOutcomes::default();
        let hour = Duration::from_secs(3600);
        assert_eq!(outcomes.recent(1, hour), None);
        outcomes.record(1, KeyOutcome::TooFew { found: 4 });
        outcomes.record(2, KeyOutcome::NoAnswer);
        assert_eq!(
            outcomes.recent(1, hour),
            Some(KeyOutcome::TooFew { found: 4 })
        );
        assert_eq!(outcomes.recent(2, hour), Some(KeyOutcome::NoAnswer));
        // An outcome older than its time to live is gone.
        assert_eq!(outcomes.recent(1, Duration::ZERO), None);
        assert_eq!(outcomes.recent(1, hour), None);
        outcomes.forget(2);
        assert_eq!(outcomes.recent(2, hour), None);
    }

    #[test]
    fn the_oldest_outcome_leaves_once_they_are_too_many() {
        let outcomes = KeyOutcomes::default();
        let hour = Duration::from_secs(3600);
        for key in 0..=MAX_ENTRIES as u64 {
            outcomes.record(key, KeyOutcome::NoAnswer);
        }
        assert_eq!(outcomes.recent(0, hour), None);
        assert_eq!(
            outcomes.recent(MAX_ENTRIES as u64, hour),
            Some(KeyOutcome::NoAnswer)
        );
    }

    #[test]
    fn an_outcome_takes_out_the_limits_that_would_look_for_more_keys_than_it_found() {
        assert!(KeyOutcome::TooFew { found: 4 }.takes_out(1024));
        assert!(!KeyOutcome::TooFew { found: 2000 }.takes_out(1024));
        assert!(KeyOutcome::NoAnswer.takes_out(4000));
    }
}
