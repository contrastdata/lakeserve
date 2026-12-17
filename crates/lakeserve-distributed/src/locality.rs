//! Where file ranges were read: the coordinator's record of the workers whose block caches likely
//! hold each column of each range.
//!
//! The coordinator places every read of its queries: a stage reads each of its ranges on a known
//! worker, a query run whole on one worker reads all its ranges there, and warming after a write
//! puts each written range in its owner's cache. Keeping the readers of each column of each range
//! lets placement weigh where a query's data is cached instead of assuming it. A cache holds the
//! column chunks that were read, not whole ranges, so a worker holds of a range, for a query, the
//! columns of it that the worker read: all of the range for a query whose columns it read every one
//! of, and part of it for one whose columns other queries read only some of there. A worker that
//! read a range keeps holding it when another reads it too: caches hold far more than one query
//! reads.
//!
//! The record is a hint, bounded in memory. Reads are kept by a hash of their file, range and
//! column, with the set of workers that read it as bits of a word, a worker's bit chosen by a hash
//! of its id (on clusters of tens of workers, two may share one and stand for each other). Entries
//! live in two generations of at most [`GENERATION`] each: when the newer fills, the older is
//! dropped, so that what is read again stays and the rest ages out, as a two-generation
//! approximation of least-recently-used order. A worker may have evicted a column since, or
//! restarted with an empty cache, and the reads that other coordinators place are not seen: their
//! ranges count as read by no worker, which keeps a query whole as before.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use twox_hash::XxHash3_64;

/// The most reads one generation keeps: two generations of 512Ki take some 40 MiB, and cover
/// tens of columns of tens of thousands of ranges.
const GENERATION: usize = 1 << 19;

/// The column of a read of every column of a range, as warming a written range is.
const ALL_COLUMNS: &str = "";

/// What a stage reads of a file range: the file's location, the range's index in it, and the
/// columns it reads; none for all of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RangeRead {
    pub(crate) location: String,
    pub(crate) range: u64,
    pub(crate) columns: Arc<[Arc<str>]>,
}

#[derive(Debug, Default)]
pub(crate) struct ReadLocality {
    generations: Mutex<Generations>,
}

/// The workers that read each key, as [`worker_bit`]s.
#[derive(Debug, Default)]
struct Generations {
    current: HashMap<u64, u64>,
    previous: HashMap<u64, u64>,
}

impl Generations {
    fn get(&self, key: u64) -> u64 {
        self.current.get(&key).copied().unwrap_or(0) | self.previous.get(&key).copied().unwrap_or(0)
    }
}

impl ReadLocality {
    fn generations(&self) -> MutexGuard<'_, Generations> {
        self.generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Records `worker` as a reader of what `reads` read.
    pub(crate) fn record<'a>(&self, worker: &str, reads: impl IntoIterator<Item = &'a RangeRead>) {
        self.record_keys(worker, reads.into_iter().flat_map(read_keys).collect());
    }

    /// Workers that opened a file can have its footer even when they ran
    /// the scan through a different worker's data cache. Serving columns
    /// alone does not imply the owner ever opened the Parquet file.
    pub(crate) fn opened(&self, worker: &str, reads: &[RangeRead]) {
        self.record_keys(
            worker,
            reads.iter().map(|read| file_key(&read.location)).collect(),
        );
    }

    pub(crate) fn openers(&self, location: &str) -> u64 {
        self.generations().get(file_key(location))
    }

    fn record_keys(&self, worker: &str, keys: Vec<u64>) {
        let bit = worker_bit(worker);
        let mut generations = self.generations();
        for key in keys {
            if generations.current.len() >= GENERATION {
                let full =
                    std::mem::replace(&mut generations.current, HashMap::with_capacity(GENERATION));
                generations.previous = full;
            }
            // A read carries what the older generation knew of its key into the newer.
            let known = generations.previous.get(&key).copied().unwrap_or(0);
            *generations.current.entry(key).or_insert(known) |= bit;
        }
    }

    /// The workers that hold each of `reads`, as [`worker_bit`]s: those that read every one of its
    /// columns, or every column of its range.
    pub(crate) fn holders<'a>(
        &self,
        reads: impl IntoIterator<Item = (&'a str, u64, &'a [Arc<str>])>,
    ) -> Vec<u64> {
        self.readers(reads)
            .into_iter()
            .map(|columns| columns.into_iter().fold(u64::MAX, |held, read| held & read))
            .collect()
    }

    /// The workers that read each column of each of `reads`, as [`worker_bit`]s, or every column of
    /// its range; for a read of no columns named, a single entry of those that read its range whole.
    pub(crate) fn readers<'a>(
        &self,
        reads: impl IntoIterator<Item = (&'a str, u64, &'a [Arc<str>])>,
    ) -> Vec<Vec<u64>> {
        let reads: Vec<(u64, Vec<u64>)> = reads
            .into_iter()
            .map(|(location, range, columns)| {
                let columns = columns
                    .iter()
                    .map(|column| key(location, range, column))
                    .collect();
                (key(location, range, ALL_COLUMNS), columns)
            })
            .collect();
        let generations = self.generations();
        reads
            .into_iter()
            .map(|(whole, columns)| {
                let whole = generations.get(whole);
                match columns.is_empty() {
                    true => vec![whole],
                    false => columns
                        .into_iter()
                        .map(|column| generations.get(column) | whole)
                        .collect(),
                }
            })
            .collect()
    }
}

/// The bit of a worker in the record's sets of readers.
pub(crate) fn worker_bit(worker: &str) -> u64 {
    1 << (XxHash3_64::oneshot(worker.as_bytes()) % 64)
}

fn file_key(location: &str) -> u64 {
    // A file range index never reaches the maximum byte offset.
    key(location, u64::MAX, ALL_COLUMNS)
}

fn read_keys(read: &RangeRead) -> Vec<u64> {
    match read.columns.is_empty() {
        true => vec![key(&read.location, read.range, ALL_COLUMNS)],
        false => read
            .columns
            .iter()
            .map(|column| key(&read.location, read.range, column))
            .collect(),
    }
}

fn key(location: &str, range: u64, column: &str) -> u64 {
    let mut key = Vec::with_capacity(location.len() + column.len() + 9);
    key.extend_from_slice(location.as_bytes());
    key.extend_from_slice(&range.to_le_bytes());
    key.push(0);
    key.extend_from_slice(column.as_bytes());
    XxHash3_64::oneshot(&key)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(location: &str, range: u64, columns: &[&str]) -> RangeRead {
        RangeRead {
            location: location.to_string(),
            range,
            columns: columns.iter().map(|&c| Arc::from(c)).collect(),
        }
    }

    fn columns(names: &[&str]) -> Arc<[Arc<str>]> {
        names.iter().map(|&c| Arc::from(c)).collect()
    }

    #[test]
    fn the_workers_that_read_every_column_of_a_range_hold_it() {
        let locality = ReadLocality::default();
        let (a, b) = (worker_bit("a"), worker_bit("b"));
        locality.record("a", &[read("t/0", 0, &["x", "y"]), read("t/0", 1, &["x"])]);
        locality.record("b", &[read("t/0", 1, &["y"]), read("t/0", 0, &["x"])]);
        let (xy, x, z) = (columns(&["x", "y"]), columns(&["x"]), columns(&["z"]));
        assert_eq!(
            locality.holders([
                ("t/0", 0, &xy[..]),
                // Both read it: both hold it.
                ("t/0", 0, &x[..]),
                // Its columns were read by two workers: neither holds the whole of it.
                ("t/0", 1, &xy[..]),
                // A column no worker read.
                ("t/0", 0, &z[..]),
                ("t/1", 0, &x[..]),
            ]),
            [a, a | b, 0, 0, 0]
        );
    }

    #[test]
    fn the_readers_of_each_column_are_known_apart() {
        let locality = ReadLocality::default();
        let (a, b) = (worker_bit("a"), worker_bit("b"));
        locality.record("a", &[read("t/0", 0, &["x", "y"])]);
        locality.record("b", &[read("t/0", 0, &["y"]), read("t/1", 0, &[])]);
        let (xyz, none) = (columns(&["x", "y", "z"]), columns(&[]));
        assert_eq!(
            locality.readers([
                ("t/0", 0, &xyz[..]),
                ("t/1", 0, &xyz[..]),
                ("t/1", 0, &none[..]),
                ("t/2", 0, &none[..]),
            ]),
            [vec![a, a | b, 0], vec![b, b, b], vec![b], vec![0]]
        );
    }

    #[test]
    fn a_range_read_whole_holds_every_column() {
        let locality = ReadLocality::default();
        locality.record("a", &[read("t/0", 0, &[])]);
        locality.record("b", &[read("t/0", 0, &["x"])]);
        let (x, y, none) = (columns(&["x"]), columns(&["y"]), columns(&[]));
        assert_eq!(
            locality.holders([
                ("t/0", 0, &x[..]),
                ("t/0", 0, &y[..]),
                ("t/0", 0, &none[..])
            ]),
            [
                worker_bit("a") | worker_bit("b"),
                worker_bit("a"),
                worker_bit("a")
            ]
        );
    }

    #[test]
    fn reads_age_out_two_generations_on() {
        let locality = ReadLocality::default();
        let reads: Vec<RangeRead> = (0..2 * GENERATION + 1)
            .map(|i| read(&format!("t/{i}"), 0, &[]))
            .collect();
        let none = columns(&[]);
        locality.record("a", &reads[..1]);
        // A generation later the first read is still known; two later, it is gone.
        locality.record("a", &reads[1..GENERATION + 1]);
        assert_eq!(locality.holders([("t/0", 0, &none[..])]), [worker_bit("a")]);
        locality.record("a", &reads[GENERATION + 1..]);
        assert_eq!(locality.holders([("t/0", 0, &none[..])]), [0]);
    }
}
