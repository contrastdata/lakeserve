//! How a scan of a kept plan is read in parts, kept with the plan. Each run is a copy of one
//! plan over the same files, so what splits its scans, which reads the footer of every file,
//! gives the same parts each time.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::execution::cache::condition_cache::ConditionKey;
use datafusion::parquet::file::metadata::ParquetMetaData;

/// What a scan's parts depend on besides the scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartsFor {
    pub cores: usize,
    pub largest_part: Option<u128>,
    /// The parts of each range that a scan below a top-N is read in; `None` for any other scan.
    pub top_n: Option<usize>,
}

/// The file groups of a scan read in parts.
#[derive(Debug, Clone)]
pub struct Parts {
    /// None if the scan is read as planned.
    pub groups: Option<Vec<FileGroup>>,
    /// Whether the parts' plans leave out the pages that the scan's predicate rules out.
    pub pruned: bool,
    /// The column chunks whose pages were located in this process by then
    /// ([`ParquetMetaData::learned_column_chunks`]), if those of a chunk of the scan were not, but
    /// may be once it is read: the scan may then be read in more parts.
    pub located: Option<u64>,
    /// What the condition cache knows the scan's filter on one of its files by, if it knew
    /// nothing of it: once it does, the scan may be read in fewer parts.
    pub unrecorded: Option<ConditionKey>,
}

/// The parts that the last run of a kept plan read one of its scans in. The scan's first file
/// carries it, so that every copy of the plan has the same one; it changes no row.
#[derive(Clone, Default)]
pub struct KeptParts(Arc<Mutex<Option<Entry>>>);

struct Entry {
    /// The files of the scan's groups. No others can take their place in memory while it holds
    /// them, if weakly.
    of: Vec<Weak<Vec<PartitionedFile>>>,
    made_for: PartsFor,
    parts: Parts,
}

impl fmt::Debug for KeptParts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeptParts").finish_non_exhaustive()
    }
}

impl KeptParts {
    /// The kept parts of the scan of `config`, if its plan is kept.
    pub fn of(config: &FileScanConfig) -> Option<&Self> {
        let file = config.file_groups.iter().flat_map(FileGroup::iter).next()?;
        file.extensions.get::<Self>()
    }

    /// `groups` of a scan whose plan is to be kept, the first file with a place for its parts.
    pub fn attach(groups: &[FileGroup]) -> Vec<FileGroup> {
        let mut groups = groups.to_vec();
        if let Some(group) = groups.iter_mut().find(|group| !group.is_empty()) {
            *group = with_places(group, |index, _| index == 0);
        }
        groups
    }

    /// The parts of a scan of `groups`, if they were kept for `made_for`.
    pub fn get(&self, groups: &[FileGroup], made_for: PartsFor) -> Option<Parts> {
        let entry = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = entry.as_ref()?;
        let same = |(files, group): (&Weak<_>, &FileGroup)| {
            std::ptr::eq(files.as_ptr(), Arc::as_ptr(group.shared_files()))
        };
        let located = entry.parts.located;
        (entry.made_for == made_for
            && located.is_none_or(|chunks| chunks == ParquetMetaData::learned_column_chunks())
            && entry.of.len() == groups.len()
            && entry.of.iter().zip(groups).all(same))
        .then(|| entry.parts.clone())
    }

    /// Keeps `parts` of a scan of `groups`.
    pub fn put(&self, groups: &[FileGroup], made_for: PartsFor, parts: &Parts) {
        let has_place = |file: &PartitionedFile| file.extensions.contains::<Self>();
        let mut parts = parts.clone();
        for group in parts.groups.iter_mut().flatten() {
            if group.iter().any(has_place) {
                // This holds the parts, whose files must not hold this in turn.
                *group = with_places(group, |_, file| has_place(file));
            }
        }
        let entry = Entry {
            of: groups
                .iter()
                .map(|group| Arc::downgrade(group.shared_files()))
                .collect(),
            made_for,
            parts,
        };
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(entry);
    }
}

/// `group` with an empty place in the files that `chosen` picks, by their index.
fn with_places(group: &FileGroup, chosen: impl Fn(usize, &PartitionedFile) -> bool) -> FileGroup {
    let files = group.iter().enumerate().map(|(index, file)| {
        let file = file.clone();
        match chosen(index, &file) {
            true => file.with_extension(KeptParts::default()),
            false => file,
        }
    });
    let files = FileGroup::new(files.collect());
    match group.statistics() {
        Some(statistics) => files.with_statistics(Arc::clone(statistics)),
        None => files,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MADE_FOR: PartsFor = PartsFor {
        cores: 8,
        largest_part: None,
        top_n: None,
    };

    fn group(names: &[&str]) -> FileGroup {
        let files = names.iter().map(|name| PartitionedFile::new(*name, 1));
        FileGroup::new(files.collect())
    }

    fn place(groups: &[FileGroup]) -> Option<&KeptParts> {
        let mut files = groups.iter().flat_map(FileGroup::iter);
        files.next()?.extensions.get::<KeptParts>()
    }

    #[test]
    fn parts_are_those_of_the_same_files_and_cores() {
        let groups = KeptParts::attach(&[group(&[]), group(&["a", "b"]), group(&["c"])]);
        let copy = groups.clone();
        let kept = place(&groups).cloned().unwrap_or_default();
        assert!(kept.get(&groups, MADE_FOR).is_none());
        let parts = Parts {
            groups: Some(vec![groups[2].clone(), groups[1].clone()]),
            pruned: true,
            located: None,
            unrecorded: None,
        };
        kept.put(&groups, MADE_FOR, &parts);

        // A copy of the plan finds them by its own files.
        let of_copy = place(&copy).and_then(|kept| kept.get(&copy, MADE_FOR));
        let found = of_copy.and_then(|parts| parts.groups).unwrap_or_default();
        let names = |group: &FileGroup| group.iter().map(|f| f.path().to_string()).collect();
        let names: Vec<Vec<String>> = found.iter().map(names).collect();
        assert_eq!(names, [vec!["c"], vec!["a", "b"]]);

        let fewer = PartsFor {
            cores: 4,
            ..MADE_FOR
        };
        assert!(kept.get(&groups, fewer).is_none());
        assert!(kept.get(&groups[..2], MADE_FOR).is_none());
        // Equal files that another listing found.
        let others = [group(&[]), group(&["a", "b"]), group(&["c"])];
        assert!(kept.get(&others, MADE_FOR).is_none());
    }

    #[test]
    fn kept_parts_do_not_keep_themselves() {
        let groups = KeptParts::attach(&[group(&["a", "b"])]);
        let kept = place(&groups).cloned().unwrap_or_default();
        let parts = Parts {
            groups: Some(groups.clone()),
            pruned: false,
            located: None,
            unrecorded: None,
        };
        kept.put(&groups, MADE_FOR, &parts);
        let held = Arc::downgrade(&kept.0);
        drop((kept, parts, groups));
        assert!(held.upgrade().is_none());
    }
}
