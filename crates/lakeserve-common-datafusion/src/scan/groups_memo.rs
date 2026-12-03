//! What is computed of the file groups of large scans, kept by the groups' files: the scan of a
//! selection of files that a cache keeps (see the Iceberg scan's planned files) shares the
//! selection's groups with every scan of it, so what is computed of the groups only once, such
//! as their fingerprint, is taken by the next query's scan instead of computed again over every
//! file.
//!
//! An entry holds its groups' files weakly: it serves only scans of those files, and goes once
//! nothing else holds them.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;

/// The fewest files whose groups a memo keeps what is computed of: computing it for fewer
/// costs less than looking it up.
pub(crate) const MIN_MEMO_FILES: usize = 1024;

/// What `V` was computed of file groups with what else it depends on (`K`), for the last few
/// groups it was computed of.
pub(crate) struct GroupsMemo<K, V> {
    entries: Mutex<Vec<Entry<K, V>>>,
    capacity: usize,
}

struct Entry<K, V> {
    files: Vec<Weak<Vec<PartitionedFile>>>,
    key: K,
    value: V,
}

impl<K: PartialEq, V: Clone> GroupsMemo<K, V> {
    /// A memo of the values of at most `capacity` groups.
    pub const fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(Vec::new()),
            capacity,
        }
    }

    /// The value of `groups` with `key`, computed by `compute` unless kept: kept for groups of
    /// at least [`MIN_MEMO_FILES`] files.
    pub fn get_or_compute(&self, groups: &[FileGroup], key: K, compute: impl FnOnce() -> V) -> V {
        if groups.iter().map(FileGroup::len).sum::<usize>() < MIN_MEMO_FILES {
            return compute();
        }
        if let Some(value) = self.get(groups, &key) {
            return value;
        }
        let value = compute();
        self.put(groups, key, value.clone());
        value
    }

    fn get(&self, groups: &[FileGroup], key: &K) -> Option<V> {
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        entries
            .iter()
            .find(|entry| entry.key == *key && holds(&entry.files, groups))
            .map(|entry| entry.value.clone())
    }

    fn put(&self, groups: &[FileGroup], key: K, value: V) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        // Entries of files that nothing holds any longer serve no scan.
        entries.retain(|entry| entry.files.iter().all(|files| files.strong_count() > 0));
        if entries.len() >= self.capacity {
            entries.remove(0);
        }
        entries.push(Entry {
            files: groups
                .iter()
                .map(|group| Arc::downgrade(group.shared_files()))
                .collect(),
            key,
            value,
        });
    }
}

/// Whether `files` are the files of `groups`, in their order. A weak reference keeps its
/// allocation, so no other files than those it was taken of are ever where it points.
fn holds(files: &[Weak<Vec<PartitionedFile>>], groups: &[FileGroup]) -> bool {
    files.len() == groups.len()
        && files
            .iter()
            .zip(groups)
            .all(|(files, group)| std::ptr::eq(files.as_ptr(), Arc::as_ptr(group.shared_files())))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn groups(files: usize) -> Vec<FileGroup> {
        (0..4)
            .map(|group| {
                FileGroup::new(
                    (0..files)
                        .map(|file| PartitionedFile::new(format!("{group}/{file}"), 10))
                        .collect(),
                )
            })
            .collect()
    }

    #[test]
    fn a_memo_serves_the_groups_it_was_computed_of_while_they_live() {
        let memo = GroupsMemo::<u8, usize>::new(4);
        let kept = groups(MIN_MEMO_FILES);
        let mut computed = 0;
        let mut value = |memo: &GroupsMemo<u8, usize>, groups: &[FileGroup], key| {
            memo.get_or_compute(groups, key, || {
                computed += 1;
                computed
            })
        };
        assert_eq!(value(&memo, &kept, 0), 1);
        // Copies of the groups share their files.
        assert_eq!(value(&memo, &kept.clone(), 0), 1);
        // Another key, or other groups of equal files, are computed of themselves.
        assert_eq!(value(&memo, &kept, 1), 2);
        assert_eq!(value(&memo, &groups(MIN_MEMO_FILES), 0), 3);
        // A copy that changes its files no longer shares them.
        let mut changed = kept.clone();
        changed[0].push(PartitionedFile::new("more", 10));
        assert_eq!(value(&memo, &changed, 0), 4);
        // Groups that nothing holds are forgotten.
        drop(changed);
        assert_eq!(value(&memo, &kept, 0), 1);
        // Small groups are computed every time.
        let small = groups(2);
        assert_eq!(value(&memo, &small, 0), 5);
        assert_eq!(value(&memo, &small, 0), 6);
    }
}
