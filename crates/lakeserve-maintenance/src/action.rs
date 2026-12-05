//! The work the policy asks for, and its rendering as the arguments of an Iceberg procedure.
//!
//! Every [`Action`] is one call of `rewrite_data_files`, `expire_snapshots` or
//! `rewrite_manifests`. [`Action::procedure_call`] gives the call's name and named arguments in
//! a form with no SQL in it; the backend adds the `table` argument and spells literals for its
//! dialect.

use crate::table::{PartitionField, PartitionKey, PartitionValue, Transform};

/// One unit of maintenance on one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    RewriteDataFiles(RewriteDataFiles),
    ExpireSnapshots(ExpireSnapshots),
    RewriteManifests,
}

/// How a rewrite arranges the rows it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewriteStrategy {
    Binpack,
    /// By the table's sort order.
    Sort,
}

impl RewriteStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Binpack => "binpack",
            Self::Sort => "sort",
        }
    }
}

/// Data file sizes in `[min, max)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SizeRange {
    pub min: u64,
    pub max: u64,
}

impl SizeRange {
    pub const ALL: Self = Self {
        min: 0,
        max: u64::MAX,
    };

    pub fn contains(&self, size: u64) -> bool {
        self.min <= size && size < self.max
    }
}

/// Restricts a rewrite to files that deletes have hollowed out: a file is rewritten when its
/// deleted rows reach `ratio_percent` of its rows or `delete_files` delete files apply to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteThresholds {
    pub ratio_percent: u8,
    pub delete_files: u32,
}

/// Rewrite the data files of one partition whose size is in a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RewriteDataFiles {
    pub partition: PartitionFilter,
    pub input_size: SizeRange,
    /// The fewest candidate files a partition needs for the rewrite to happen.
    pub min_input_files: u32,
    pub target_file_size_bytes: u64,
    /// The most input bytes read as one group.
    pub max_group_bytes: u64,
    pub strategy: RewriteStrategy,
    /// `None` rewrites every file in the size range. `Some` rewrites only files past a
    /// delete threshold, whatever their size.
    pub deletes: Option<DeleteThresholds>,
}

/// Expire snapshots older than a time, keeping the newest `retain_last`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpireSnapshots {
    pub older_than_ms: i64,
    pub retain_last: u32,
}

/// The partition a rewrite is limited to: the partition's key and the fields of its spec.
///
/// `fields` is empty when the table is unpartitioned or the backend did not report the spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionFilter {
    pub key: PartitionKey,
    pub fields: Vec<PartitionField>,
}

/// One comparison of a table column in a [`Predicate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnPredicate {
    IsNull {
        column: String,
    },
    Equals {
        column: String,
        value: PartitionValue,
    },
    /// `lower <= column AND column < upper`. A [`PartitionValue::Date`] bound on a timestamp
    /// column means midnight UTC of that day.
    Range {
        column: String,
        lower: PartitionValue,
        upper: PartitionValue,
    },
}

/// A conjunction over table columns that selects a partition's rows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Predicate {
    pub terms: Vec<ColumnPredicate>,
    /// False when some partition field could not be written as a column comparison (a bucket,
    /// a truncated string, an unknown transform): the terms then select more partitions than
    /// the one asked for.
    pub exact: bool,
}

const MICROS_PER_HOUR: i64 = 3_600_000_000;

/// Days from 1970-01-01 to the first day of a month, counted in months since 1970-01.
fn month_start(months_since_epoch: i64) -> Option<i32> {
    let year = 1970i64.checked_add(months_since_epoch.div_euclid(12))?;
    let month = months_since_epoch.rem_euclid(12) + 1;
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let shifted_month = (month + 9) % 12;
    let day_of_year = (153 * shifted_month + 2) / 5;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era
        .checked_mul(146_097)?
        .checked_add(day_of_era - 719_468)?;
    i32::try_from(days).ok()
}

fn half_open(column: &str, lower: PartitionValue, upper: PartitionValue) -> ColumnPredicate {
    ColumnPredicate::Range {
        column: column.to_string(),
        lower,
        upper,
    }
}

fn month_range(column: &str, first: i64, months: i64) -> Option<ColumnPredicate> {
    let lower = month_start(first)?;
    let upper = month_start(first.checked_add(months)?)?;
    Some(half_open(
        column,
        PartitionValue::Date(lower),
        PartitionValue::Date(upper),
    ))
}

fn field_predicate(field: &PartitionField, value: &PartitionValue) -> Option<ColumnPredicate> {
    let column = field.source_column.as_str();
    if matches!(value, PartitionValue::Null) {
        return match field.transform {
            Transform::Void | Transform::Other(_) => None,
            _ => Some(ColumnPredicate::IsNull {
                column: column.to_string(),
            }),
        };
    }
    match (&field.transform, value) {
        (Transform::Identity, value) => Some(ColumnPredicate::Equals {
            column: column.to_string(),
            value: value.clone(),
        }),
        (Transform::Year, PartitionValue::Int(years)) => {
            month_range(column, years.checked_mul(12)?, 12)
        }
        (Transform::Month, PartitionValue::Int(months)) => month_range(column, *months, 1),
        (Transform::Day, PartitionValue::Date(day)) => Some(half_open(
            column,
            PartitionValue::Date(*day),
            PartitionValue::Date(day.checked_add(1)?),
        )),
        (Transform::Day, PartitionValue::Int(day)) => {
            let day = i32::try_from(*day).ok()?;
            Some(half_open(
                column,
                PartitionValue::Date(day),
                PartitionValue::Date(day.checked_add(1)?),
            ))
        }
        (Transform::Hour, PartitionValue::Int(hours)) => Some(half_open(
            column,
            PartitionValue::Timestamp(hours.checked_mul(MICROS_PER_HOUR)?),
            PartitionValue::Timestamp(hours.checked_add(1)?.checked_mul(MICROS_PER_HOUR)?),
        )),
        (Transform::Truncate(width), PartitionValue::Int(start)) => Some(half_open(
            column,
            PartitionValue::Int(*start),
            PartitionValue::Int(start.checked_add(i64::from(*width))?),
        )),
        _ => None,
    }
}

impl PartitionFilter {
    /// The filter over table columns. Identity and time transforms and integer truncation
    /// become comparisons; a field that cannot leaves the predicate wider and not
    /// [`Predicate::exact`]. An unpartitioned table gives no terms.
    pub fn predicate(&self) -> Predicate {
        let mut terms = Vec::new();
        let mut exact = self.fields.len() == self.key.values.len();
        for (field, value) in self.fields.iter().zip(&self.key.values) {
            match field_predicate(field, value) {
                Some(term) => terms.push(term),
                None => exact &= field.transform == Transform::Void,
            }
        }
        Predicate { terms, exact }
    }
}

/// The value of one procedure argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Argument {
    Text(String),
    Int(i64),
    /// A point in time, in milliseconds since the epoch.
    TimestampMillis(i64),
    /// A string-to-string map, in order.
    Map(Vec<(String, String)>),
    Predicate(Predicate),
}

/// A procedure and its named arguments, without the `table` argument.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcedureCall {
    pub procedure: &'static str,
    pub arguments: Vec<(&'static str, Argument)>,
}

impl ProcedureCall {
    pub fn argument(&self, name: &str) -> Option<&Argument> {
        self.arguments
            .iter()
            .find(|(argument, _)| *argument == name)
            .map(|(_, value)| value)
    }

    /// The value of one entry of the `options` map.
    pub fn option(&self, name: &str) -> Option<&str> {
        match self.argument("options") {
            Some(Argument::Map(options)) => options
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str()),
            _ => None,
        }
    }
}

pub const REWRITE_DATA_FILES: &str = "rewrite_data_files";
pub const EXPIRE_SNAPSHOTS: &str = "expire_snapshots";
pub const REWRITE_MANIFESTS: &str = "rewrite_manifests";

pub const OPTION_TARGET_FILE_SIZE: &str = "target-file-size-bytes";
pub const OPTION_MIN_FILE_SIZE: &str = "min-file-size-bytes";
pub const OPTION_MAX_FILE_SIZE: &str = "max-file-size-bytes";
pub const OPTION_MIN_INPUT_FILES: &str = "min-input-files";
pub const OPTION_MAX_GROUP_SIZE: &str = "max-file-group-size-bytes";
pub const OPTION_DELETE_FILE_THRESHOLD: &str = "delete-file-threshold";
pub const OPTION_DELETE_RATIO_THRESHOLD: &str = "delete-ratio-threshold";
pub const OPTION_INPUT_MIN_FILE_SIZE: &str = "lakeserve.input-min-file-size-bytes";
pub const OPTION_INPUT_MAX_FILE_SIZE: &str = "lakeserve.input-max-file-size-bytes";

impl RewriteDataFiles {
    /// The `options` map. A file is a candidate when its size is in the input range and
    /// Iceberg's own rule picks it, so both are always spelled out:
    ///
    /// - a size pass sets `min-file-size-bytes` to the top of the range, which makes every
    ///   file in the range too small in Iceberg's eyes;
    /// - a delete pass sets `min-file-size-bytes` to 0 and `max-file-size-bytes` to the
    ///   largest value, so that no file is picked for its size and only the two delete
    ///   thresholds pick files.
    fn options(&self) -> Vec<(String, String)> {
        let mut options = vec![
            (
                OPTION_TARGET_FILE_SIZE,
                self.target_file_size_bytes.to_string(),
            ),
            (OPTION_MIN_INPUT_FILES, self.min_input_files.to_string()),
            (OPTION_MAX_GROUP_SIZE, self.max_group_bytes.to_string()),
        ];
        match self.deletes {
            None => {
                let ceiling = self.input_size.max.min(self.target_file_size_bytes);
                options.push((OPTION_MIN_FILE_SIZE, ceiling.to_string()));
            }
            Some(deletes) => {
                options.push((OPTION_MIN_FILE_SIZE, "0".to_string()));
                options.push((OPTION_MAX_FILE_SIZE, i64::MAX.to_string()));
                let ratio = format!("{:.2}", f64::from(deletes.ratio_percent) / 100.0);
                options.push((OPTION_DELETE_RATIO_THRESHOLD, ratio));
                options.push((
                    OPTION_DELETE_FILE_THRESHOLD,
                    deletes.delete_files.to_string(),
                ));
            }
        }
        if self.input_size.min > 0 {
            options.push((OPTION_INPUT_MIN_FILE_SIZE, self.input_size.min.to_string()));
        }
        if self.input_size.max < u64::MAX {
            options.push((OPTION_INPUT_MAX_FILE_SIZE, self.input_size.max.to_string()));
        }
        options
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect()
    }
}

impl Action {
    /// The procedure this action calls.
    pub fn procedure(&self) -> &'static str {
        match self {
            Self::RewriteDataFiles(_) => REWRITE_DATA_FILES,
            Self::ExpireSnapshots(_) => EXPIRE_SNAPSHOTS,
            Self::RewriteManifests => REWRITE_MANIFESTS,
        }
    }

    /// The procedure call that carries out this action: every argument but `table`, by name.
    /// `where` is absent when the partition filter has no terms.
    pub fn procedure_call(&self) -> ProcedureCall {
        let arguments = match self {
            Self::RewriteDataFiles(rewrite) => {
                let mut arguments = vec![
                    (
                        "strategy",
                        Argument::Text(rewrite.strategy.as_str().to_string()),
                    ),
                    ("options", Argument::Map(rewrite.options())),
                ];
                let predicate = rewrite.partition.predicate();
                if !predicate.terms.is_empty() {
                    arguments.push(("where", Argument::Predicate(predicate)));
                }
                arguments
            }
            Self::ExpireSnapshots(expire) => vec![
                (
                    "older_than",
                    Argument::TimestampMillis(expire.older_than_ms),
                ),
                ("retain_last", Argument::Int(i64::from(expire.retain_last))),
            ],
            Self::RewriteManifests => Vec::new(),
        };
        ProcedureCall {
            procedure: self.procedure(),
            arguments,
        }
    }
}

/// What a procedure reported, in the columns Iceberg's procedures return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    RewriteDataFiles {
        rewritten_data_files: u64,
        added_data_files: u64,
        rewritten_bytes: u64,
        failed_data_files: u64,
        removed_delete_files: u64,
    },
    /// `deleted_delete_files` is position and equality delete files together. Every expired
    /// snapshot gives up its manifest list, so `deleted_manifest_lists` counts them.
    ExpireSnapshots {
        deleted_data_files: u64,
        deleted_delete_files: u64,
        deleted_manifests: u64,
        deleted_manifest_lists: u64,
        deleted_statistics_files: u64,
    },
    RewriteManifests {
        rewritten_manifests: u64,
        added_manifests: u64,
    },
}

impl Outcome {
    /// Whether the action left the table with less debt than it found. A rewrite must end
    /// with fewer data files than it read, unless it was after deletes; an expiry must have
    /// removed a snapshot; a manifest rewrite must end with fewer manifests. The scheduler
    /// stops repeating an action that reports no progress.
    pub fn made_progress(&self, action: &Action) -> bool {
        match (self, action) {
            (
                Self::RewriteDataFiles {
                    rewritten_data_files,
                    added_data_files,
                    removed_delete_files,
                    ..
                },
                Action::RewriteDataFiles(rewrite),
            ) => {
                if rewrite.deletes.is_some() {
                    *rewritten_data_files > 0 || *removed_delete_files > 0
                } else {
                    rewritten_data_files > added_data_files
                }
            }
            (
                Self::ExpireSnapshots {
                    deleted_manifest_lists,
                    ..
                },
                Action::ExpireSnapshots(_),
            ) => *deleted_manifest_lists > 0,
            (
                Self::RewriteManifests {
                    rewritten_manifests,
                    added_manifests,
                },
                Action::RewriteManifests,
            ) => rewritten_manifests > added_manifests,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, transform: Transform) -> PartitionField {
        PartitionField {
            name: format!("{name}_part"),
            source_column: name.to_string(),
            transform,
        }
    }

    fn filter(fields: Vec<PartitionField>, values: Vec<PartitionValue>) -> PartitionFilter {
        PartitionFilter {
            key: PartitionKey { spec_id: 0, values },
            fields,
        }
    }

    fn date(text: &str) -> PartitionValue {
        let mut parts = text.split('-').map(|part| part.parse::<i64>().unwrap_or(0));
        let (year, month, day) = (
            parts.next().unwrap_or(0),
            parts.next().unwrap_or(0),
            parts.next().unwrap_or(0),
        );
        let start = month_start((year - 1970) * 12 + month - 1).unwrap_or(0);
        PartitionValue::Date(start + day as i32 - 1)
    }

    #[test]
    fn month_starts_match_the_calendar() {
        assert_eq!(month_start(0), Some(0));
        assert_eq!(month_start(1), Some(31));
        assert_eq!(month_start(12), Some(365));
        assert_eq!(month_start(-1), Some(-31));
        assert_eq!(month_start(-12), Some(-365));
        assert_eq!(month_start((2000 - 1970) * 12 + 2), Some(11_017));
        assert_eq!(month_start((2024 - 1970) * 12 + 2), Some(19_783));
        assert_eq!(month_start(i64::MAX), None);
    }

    #[test]
    fn identity_and_null_fields_compare_the_column() {
        let predicate = filter(
            vec![
                field("tenant", Transform::Identity),
                field("region", Transform::Identity),
            ],
            vec![PartitionValue::String("acme".into()), PartitionValue::Null],
        )
        .predicate();
        assert!(predicate.exact);
        assert_eq!(
            predicate.terms,
            vec![
                ColumnPredicate::Equals {
                    column: "tenant".into(),
                    value: PartitionValue::String("acme".into()),
                },
                ColumnPredicate::IsNull {
                    column: "region".into()
                },
            ]
        );
    }

    #[test]
    fn time_transforms_become_half_open_ranges() {
        let range = |transform, value| {
            let predicate = filter(vec![field("ts", transform)], vec![value]).predicate();
            assert!(predicate.exact);
            match predicate.terms.as_slice() {
                [ColumnPredicate::Range { lower, upper, .. }] => (lower.clone(), upper.clone()),
                other => (
                    PartitionValue::String(format!("{other:?}")),
                    PartitionValue::Null,
                ),
            }
        };
        assert_eq!(
            range(Transform::Year, PartitionValue::Int(56)),
            (date("2026-01-01"), date("2027-01-01"))
        );
        assert_eq!(
            range(Transform::Month, PartitionValue::Int(56 * 12 + 11)),
            (date("2026-12-01"), date("2027-01-01"))
        );
        assert_eq!(
            range(Transform::Month, PartitionValue::Int(-1)),
            (date("1969-12-01"), date("1970-01-01"))
        );
        assert_eq!(
            range(Transform::Day, PartitionValue::Date(20_000)),
            (PartitionValue::Date(20_000), PartitionValue::Date(20_001))
        );
        assert_eq!(
            range(Transform::Day, PartitionValue::Int(20_000)),
            (PartitionValue::Date(20_000), PartitionValue::Date(20_001))
        );
        assert_eq!(
            range(Transform::Hour, PartitionValue::Int(2)),
            (
                PartitionValue::Timestamp(2 * MICROS_PER_HOUR),
                PartitionValue::Timestamp(3 * MICROS_PER_HOUR)
            )
        );
        assert_eq!(
            range(Transform::Truncate(10), PartitionValue::Int(40)),
            (PartitionValue::Int(40), PartitionValue::Int(50))
        );
    }

    #[test]
    fn fields_without_a_column_form_widen_the_predicate() {
        let predicate = filter(
            vec![
                field("day", Transform::Identity),
                field("id", Transform::Bucket(16)),
                field("name", Transform::Truncate(4)),
                field("gone", Transform::Void),
            ],
            vec![
                PartitionValue::Date(3),
                PartitionValue::Int(7),
                PartitionValue::String("abcd".into()),
                PartitionValue::Null,
            ],
        )
        .predicate();
        assert!(!predicate.exact);
        assert_eq!(predicate.terms.len(), 1);

        let void_only = filter(
            vec![field("gone", Transform::Void)],
            vec![PartitionValue::Null],
        )
        .predicate();
        assert!(void_only.exact);
        assert!(void_only.terms.is_empty());

        let unknown_spec = filter(Vec::new(), vec![PartitionValue::Int(1)]).predicate();
        assert!(!unknown_spec.exact);

        let unpartitioned = filter(Vec::new(), Vec::new()).predicate();
        assert!(unpartitioned.exact);
        assert!(unpartitioned.terms.is_empty());

        let overflow = filter(
            vec![field("ts", Transform::Hour)],
            vec![PartitionValue::Int(i64::MAX)],
        )
        .predicate();
        assert!(!overflow.exact);
    }

    fn rewrite(deletes: Option<DeleteThresholds>, input_size: SizeRange) -> RewriteDataFiles {
        RewriteDataFiles {
            partition: filter(
                vec![field("tenant", Transform::Identity)],
                vec![PartitionValue::Int(7)],
            ),
            input_size,
            min_input_files: 2,
            target_file_size_bytes: 1000,
            max_group_bytes: 5000,
            strategy: RewriteStrategy::Binpack,
            deletes,
        }
    }

    #[test]
    fn a_size_pass_renders_its_range_and_filter() {
        let action = Action::RewriteDataFiles(rewrite(None, SizeRange { min: 60, max: 750 }));
        let call = action.procedure_call();
        assert_eq!(call.procedure, "rewrite_data_files");
        assert_eq!(
            call.argument("strategy"),
            Some(&Argument::Text("binpack".into()))
        );
        assert_eq!(call.option("target-file-size-bytes"), Some("1000"));
        assert_eq!(call.option("min-input-files"), Some("2"));
        assert_eq!(call.option("max-file-group-size-bytes"), Some("5000"));
        assert_eq!(call.option("min-file-size-bytes"), Some("750"));
        assert_eq!(call.option("max-file-size-bytes"), None);
        assert_eq!(
            call.option("lakeserve.input-min-file-size-bytes"),
            Some("60")
        );
        assert_eq!(
            call.option("lakeserve.input-max-file-size-bytes"),
            Some("750")
        );
        assert_eq!(call.option("delete-ratio-threshold"), None);
        match call.argument("where") {
            Some(Argument::Predicate(predicate)) => assert_eq!(predicate.terms.len(), 1),
            other => assert_eq!(format!("{other:?}"), "a predicate"),
        }
    }

    #[test]
    fn a_delete_pass_renders_thresholds_and_no_size_rule() {
        let deletes = DeleteThresholds {
            ratio_percent: 30,
            delete_files: 8,
        };
        let mut rewrite = rewrite(Some(deletes), SizeRange::ALL);
        rewrite.partition = filter(Vec::new(), Vec::new());
        rewrite.strategy = RewriteStrategy::Sort;
        let call = Action::RewriteDataFiles(rewrite).procedure_call();
        assert_eq!(
            call.argument("strategy"),
            Some(&Argument::Text("sort".into()))
        );
        assert_eq!(call.option("min-file-size-bytes"), Some("0"));
        assert_eq!(
            call.option("max-file-size-bytes"),
            Some("9223372036854775807")
        );
        assert_eq!(call.option("delete-ratio-threshold"), Some("0.30"));
        assert_eq!(call.option("delete-file-threshold"), Some("8"));
        assert_eq!(call.option("lakeserve.input-min-file-size-bytes"), None);
        assert_eq!(call.option("lakeserve.input-max-file-size-bytes"), None);
        assert_eq!(call.argument("where"), None);
    }

    #[test]
    fn metadata_actions_render_their_arguments() {
        let expire = Action::ExpireSnapshots(ExpireSnapshots {
            older_than_ms: 1_700_000_000_000,
            retain_last: 3,
        })
        .procedure_call();
        assert_eq!(expire.procedure, "expire_snapshots");
        assert_eq!(
            expire.arguments,
            vec![
                ("older_than", Argument::TimestampMillis(1_700_000_000_000)),
                ("retain_last", Argument::Int(3)),
            ]
        );
        let manifests = Action::RewriteManifests.procedure_call();
        assert_eq!(manifests.procedure, "rewrite_manifests");
        assert!(manifests.arguments.is_empty());
    }

    #[test]
    fn progress_is_read_from_the_outcome() {
        let size_pass = Action::RewriteDataFiles(rewrite(None, SizeRange { min: 0, max: 750 }));
        let outcome = |rewritten, added| Outcome::RewriteDataFiles {
            rewritten_data_files: rewritten,
            added_data_files: added,
            rewritten_bytes: 10,
            failed_data_files: 0,
            removed_delete_files: 0,
        };
        assert!(outcome(4, 1).made_progress(&size_pass));
        assert!(!outcome(4, 4).made_progress(&size_pass));
        assert!(!outcome(0, 0).made_progress(&size_pass));

        let delete_pass = Action::RewriteDataFiles(rewrite(
            Some(DeleteThresholds {
                ratio_percent: 30,
                delete_files: 8,
            }),
            SizeRange::ALL,
        ));
        assert!(outcome(1, 1).made_progress(&delete_pass));
        assert!(!outcome(0, 0).made_progress(&delete_pass));

        let expired = |lists| Outcome::ExpireSnapshots {
            deleted_data_files: 0,
            deleted_delete_files: 0,
            deleted_manifests: 0,
            deleted_manifest_lists: lists,
            deleted_statistics_files: 0,
        };
        let expire = Action::ExpireSnapshots(ExpireSnapshots {
            older_than_ms: 0,
            retain_last: 1,
        });
        assert!(expired(1).made_progress(&expire));
        assert!(!expired(0).made_progress(&expire));
        assert!(!expired(1).made_progress(&Action::RewriteManifests));

        let manifests = |rewritten, added| Outcome::RewriteManifests {
            rewritten_manifests: rewritten,
            added_manifests: added,
        };
        assert!(manifests(10, 2).made_progress(&Action::RewriteManifests));
        assert!(!manifests(3, 3).made_progress(&Action::RewriteManifests));
    }
}
