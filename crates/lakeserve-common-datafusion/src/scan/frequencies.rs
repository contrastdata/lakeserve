//! How often a table's columns hold the values that a scan's filters compare them with, which
//! planning attaches to the scan's files for filter estimates, as PostgreSQL keeps the most common
//! values of a column and their frequencies.

use datafusion_common::ScalarValue;

/// The frequencies of the values of some of a table's columns, by column name.
#[derive(Debug, Default)]
pub struct ValueFrequencies(pub Vec<(String, ColumnFrequencies)>);

impl ValueFrequencies {
    pub fn get(&self, column: &str) -> Option<&ColumnFrequencies> {
        self.0
            .iter()
            .find_map(|(name, frequencies)| (name == column).then_some(frequencies))
    }
}

/// What a table's statistics tell of a column's values, and how the table's files hold the values
/// that filters compare the column with.
#[derive(Debug, Clone, Default)]
pub struct ColumnFrequencies {
    /// The rows of the table when its values were counted.
    pub rows: u64,
    /// The values counted then: of the column's values that are not null, nor too long to count,
    /// every `stride`-th.
    pub counted: u64,
    /// The values held most often, each with the rows that held it at least.
    pub frequent: Vec<(ScalarValue, u64)>,
    /// How many more values than counted any value may have been; 0 if every value counted was
    /// counted exactly.
    pub max_error: u64,
    /// Every how many values one was counted: 1 if all were, so that with no error a value not
    /// among the frequent ones was not held.
    pub stride: u64,
    /// The rows of the table now.
    pub table_rows: u64,
    /// For each value that the scan's filters compare the column with, the rows of the table's
    /// files that may hold it.
    pub files: Vec<(ScalarValue, FileRows)>,
}

/// The rows of a table's files that may hold a value in a column, and of those that hold no other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileRows {
    pub may_hold: u64,
    pub hold_only: u64,
}
