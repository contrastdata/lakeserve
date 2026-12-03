//! The distinct combinations of groups of a table's columns, which planning attaches to the files
//! of a scan of the table for the estimates of joins and aggregations on several of its columns,
//! as PostgreSQL's extended statistics (`CREATE STATISTICS ... (ndistinct)`) keep them, and the
//! groups that planning estimated without a count of exactly them, which statistics computed
//! later count.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

/// The distinct combinations of a group of a table's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnGroupCount {
    /// The group's columns, by their names in the table's schema, sorted.
    pub columns: Vec<String>,
    /// The distinct combinations of the columns' values, nulls counted as values.
    pub distinct: u64,
}

/// What a table's statistics count of groups of its columns, and the groups that planning
/// estimated without a count.
#[derive(Debug, Default)]
pub struct ColumnGroupStatistics {
    /// The table, by its location, as the wanted groups name it.
    pub table: String,
    pub groups: Vec<ColumnGroupCount>,
    /// Whether planning logs the groups it estimated without a count of exactly them.
    pub log_wanted: bool,
    /// The scan the files are planned for, among those of the queries that share them: see
    /// [`Self::begin_scan`].
    scan: AtomicU64,
    /// The groups noted wanted in a scan, and which.
    reported: Mutex<(u64, HashSet<Wanted>)>,
}

/// A group of columns noted wanted, sorted, with its use.
type Wanted = (Vec<String>, &'static str);

impl ColumnGroupStatistics {
    pub fn new(table: String, groups: Vec<ColumnGroupCount>, log_wanted: bool) -> Self {
        Self {
            table,
            groups,
            log_wanted,
            scan: AtomicU64::new(0),
            reported: Mutex::default(),
        }
    }

    /// Notes that the files that carry these counts are planned for another scan, of another
    /// query that shares them: the groups it wants count again. Scans that share the files at
    /// once note the groups they want once among them: the counts rank groups, so a group
    /// wanted by queries planned together counts less, not wrongly.
    pub fn begin_scan(&self) {
        self.scan.fetch_add(1, Ordering::Relaxed);
    }

    /// The count of exactly `columns`, sorted.
    pub fn exact(&self, columns: &[String]) -> Option<&ColumnGroupCount> {
        self.groups.iter().find(|group| group.columns == columns)
    }

    /// Notes that planning estimated `columns`, sorted, for `usage`, without a count of exactly
    /// them: the first time in this scan (see [`Self::begin_scan`]), they count once more in
    /// [`wanted_column_groups`], and are logged if planning logs wanted groups.
    pub fn want(&self, columns: &[String], usage: &'static str) {
        if columns.len() < 2 || self.exact(columns).is_some() {
            return;
        }
        let first = match self.reported.lock() {
            Ok(mut reported) => {
                // Read under the lock, the scan is never older than the one noted.
                let scan = self.scan.load(Ordering::Relaxed);
                if scan > reported.0 {
                    *reported = (scan, HashSet::new());
                }
                reported.1.insert((columns.to_vec(), usage))
            }
            Err(_) => false,
        };
        if !first {
            return;
        }
        wanted_column_groups().record(&self.table, columns);
        if self.log_wanted {
            log::info!(
                "wanted column group: table={} columns={} use={usage}",
                self.table,
                columns.join(",")
            );
        }
    }
}

/// The most tables whose wanted groups the process keeps; past it, the table whose groups were
/// last wanted longest ago is forgotten.
const MAX_WANTED_TABLES: usize = 1024;
/// The most wanted groups kept per table; past it, the least wanted is forgotten.
const MAX_WANTED_GROUPS: usize = 32;

/// The groups of columns that planning estimated without a count of exactly them, by table, with
/// how many scans wanted each: the groups that `compute_table_stats` adopts. It is the process's
/// own and bounded ([`MAX_WANTED_TABLES`], [`MAX_WANTED_GROUPS`]); a restart forgets it.
#[derive(Debug, Default)]
pub struct WantedColumnGroups {
    tables: Mutex<WantedTables>,
}

#[derive(Debug, Default)]
struct WantedTables {
    tables: HashMap<String, WantedTable>,
    /// The tick of the latest record, which orders the tables by when they were last wanted.
    tick: u64,
}

#[derive(Debug, Default)]
struct WantedTable {
    groups: HashMap<Vec<String>, u64>,
    last: u64,
}

/// The process's [`WantedColumnGroups`].
pub fn wanted_column_groups() -> &'static WantedColumnGroups {
    static WANTED: LazyLock<WantedColumnGroups> = LazyLock::new(WantedColumnGroups::default);
    &WANTED
}

/// A table's location as the registry keys it: without a trailing slash.
fn table_key(table: &str) -> &str {
    table.trim_end_matches('/')
}

impl WantedColumnGroups {
    /// Counts one more want of `columns`, sorted, of `table`.
    pub fn record(&self, table: &str, columns: &[String]) {
        let Ok(mut wanted) = self.tables.lock() else {
            return;
        };
        wanted.tick += 1;
        let tick = wanted.tick;
        let key = table_key(table);
        if !wanted.tables.contains_key(key) && wanted.tables.len() >= MAX_WANTED_TABLES {
            let oldest = wanted
                .tables
                .iter()
                .min_by_key(|(_, table)| table.last)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                wanted.tables.remove(&oldest);
            }
        }
        let entry = wanted.tables.entry(key.to_string()).or_default();
        entry.last = tick;
        if let Some(count) = entry.groups.get_mut(columns) {
            *count += 1;
            return;
        }
        if entry.groups.len() >= MAX_WANTED_GROUPS {
            let least = entry
                .groups
                .iter()
                .min_by(|(a, x), (b, y)| x.cmp(y).then_with(|| b.cmp(a)))
                .map(|(columns, _)| columns.clone());
            if let Some(least) = least {
                entry.groups.remove(&least);
            }
        }
        entry.groups.insert(columns.to_vec(), 1);
    }

    /// The groups wanted of `table`, the most wanted first, and of as many, by their columns.
    pub fn most_wanted(&self, table: &str) -> Vec<(Vec<String>, u64)> {
        let Ok(wanted) = self.tables.lock() else {
            return vec![];
        };
        let mut groups = wanted
            .tables
            .get(table_key(table))
            .map(|table| {
                table
                    .groups
                    .iter()
                    .map(|(columns, count)| (columns.clone(), *count))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        groups.sort_by(|(a, x), (b, y)| y.cmp(x).then_with(|| a.cmp(b)));
        groups
    }

    /// Forgets the wanted `groups` of `table`, which its statistics now count.
    pub fn forget(&self, table: &str, groups: &[Vec<String>]) {
        let Ok(mut wanted) = self.tables.lock() else {
            return;
        };
        let key = table_key(table);
        if let Some(entry) = wanted.tables.get_mut(key) {
            for group in groups {
                entry.groups.remove(group);
            }
            if entry.groups.is_empty() {
                wanted.tables.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|c| c.to_string()).collect()
    }

    #[test]
    fn wanted_groups_count_once_per_scan_and_rank_by_their_wants() {
        // `want` records into the process's registry: a table no other test names.
        let table = "test:///column-groups/want-once-per-scan";
        let scan = ColumnGroupStatistics::new(
            table.to_string(),
            vec![ColumnGroupCount {
                columns: group(&["e", "f"]),
                distinct: 3,
            }],
            false,
        );
        scan.want(&group(&["a", "b"]), "join");
        scan.want(&group(&["a", "b"]), "join");
        scan.want(&group(&["c", "d"]), "join");
        // A group the scan counts, and a single column, are not wanted.
        scan.want(&group(&["e", "f"]), "join");
        scan.want(&group(&["a"]), "join");
        assert_eq!(
            wanted_column_groups().most_wanted(table),
            vec![(group(&["a", "b"]), 1), (group(&["c", "d"]), 1)]
        );
        let other = ColumnGroupStatistics::new(table.to_string(), vec![], false);
        other.want(&group(&["a", "b"]), "join");
        assert_eq!(
            wanted_column_groups().most_wanted(table),
            vec![(group(&["a", "b"]), 2), (group(&["c", "d"]), 1)]
        );
        wanted_column_groups().forget(table, &[group(&["a", "b"])]);
        assert_eq!(
            wanted_column_groups().most_wanted(table),
            vec![(group(&["c", "d"]), 1)]
        );
        wanted_column_groups().forget(table, &[group(&["c", "d"])]);
        assert!(wanted_column_groups().most_wanted(table).is_empty());
    }

    #[test]
    fn counts_that_scans_share_note_each_scan_once() {
        // `want` records into the process's registry: a table no other test names.
        let table = "test:///column-groups/shared-by-scans";
        let shared = ColumnGroupStatistics::new(table.to_string(), vec![], false);
        shared.want(&group(&["a", "b"]), "join");
        shared.want(&group(&["a", "b"]), "join");
        // The files that carry the counts are planned for another query's scan.
        shared.begin_scan();
        shared.want(&group(&["a", "b"]), "join");
        shared.want(&group(&["a", "b"]), "join");
        assert_eq!(
            wanted_column_groups().most_wanted(table),
            vec![(group(&["a", "b"]), 2)]
        );
    }

    #[test]
    fn wanted_groups_key_tables_without_a_trailing_slash() {
        let registry = WantedColumnGroups::default();
        registry.record("file:///t/", &group(&["a", "b"]));
        registry.record("file:///t", &group(&["a", "b"]));
        assert_eq!(
            registry.most_wanted("file:///t/"),
            vec![(group(&["a", "b"]), 2)]
        );
        registry.forget("file:///t/", &[group(&["a", "b"])]);
        assert!(registry.most_wanted("file:///t").is_empty());
        assert!(registry.most_wanted("file:///u").is_empty());
    }

    #[test]
    fn wanted_groups_are_bounded() {
        let registry = WantedColumnGroups::default();
        for _ in 0..2 {
            registry.record("t", &group(&["kept", "x"]));
        }
        for index in 0..MAX_WANTED_GROUPS + 5 {
            registry.record("t", &[format!("c{index:03}"), "z".to_string()]);
        }
        let wanted = registry.most_wanted("t");
        assert_eq!(wanted.len(), MAX_WANTED_GROUPS);
        assert_eq!(wanted[0], (group(&["kept", "x"]), 2));
        for index in 0..MAX_WANTED_TABLES + 1 {
            registry.record(&format!("table{index}"), &group(&["a", "b"]));
        }
        // The table wanted longest ago went first.
        assert!(registry.most_wanted("t").is_empty());
        assert_eq!(
            registry
                .most_wanted(&format!("table{MAX_WANTED_TABLES}"))
                .len(),
            1
        );
    }
}
