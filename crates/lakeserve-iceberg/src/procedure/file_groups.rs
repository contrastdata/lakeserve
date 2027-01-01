// SPDX-License-Identifier: Apache-2.0
//
// The options, the selection of files and their grouping are ported from Sail
// (https://github.com/lakehq/sail, crates/sail-iceberg/src/procedure/rewrite_data_files.rs at
// commit 7fa0aa0), licensed under the Apache License, Version 2.0, and modified for Lakeserve.

//! Which files a rewrite procedure replaces, and which of them together: what Iceberg's
//! `SizeBasedFileRewritePlanner` decides for the rewrites of data files and of position delete
//! files alike.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;

use datafusion::common::{Result, not_impl_err, plan_datafusion_err, plan_err};

use crate::spec::PartitionKey;

pub(super) const REWRITE_ALL: &str = "rewrite-all";
pub(super) const TARGET_FILE_SIZE: &str = "target-file-size-bytes";
pub(super) const MIN_FILE_SIZE: &str = "min-file-size-bytes";
pub(super) const MAX_FILE_SIZE: &str = "max-file-size-bytes";
pub(super) const MIN_INPUT_FILES: &str = "min-input-files";
pub(super) const MAX_FILE_GROUP_SIZE: &str = "max-file-group-size-bytes";
pub(super) const MAX_CONCURRENT_FILE_GROUPS: &str = "max-concurrent-file-group-rewrites";

/// The options that every rewrite takes.
const COMMON_OPTIONS: &[&str] = &[
    REWRITE_ALL,
    TARGET_FILE_SIZE,
    MIN_FILE_SIZE,
    MAX_FILE_SIZE,
    MIN_INPUT_FILES,
    MAX_FILE_GROUP_SIZE,
    MAX_CONCURRENT_FILE_GROUPS,
];

/// The options of Iceberg's rewrites that Lakeserve does not have.
const MISSING_OPTIONS: &[&str] = &[
    "partial-progress.enabled",
    "partial-progress.max-commits",
    "partial-progress.max-failed-commits",
    "rewrite-job-order",
    "use-starting-sequence-number",
    "output-spec-id",
    "compression-factor",
    "shuffle-partitions-per-file",
    "max-files-to-rewrite",
];

const DEFAULT_MIN_INPUT_FILES: usize = 5;
pub(super) const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;

/// The `options` of a call to a rewrite procedure, by their names in lower case.
pub(super) struct RewriteOptionMap {
    procedure: &'static str,
    options: BTreeMap<String, String>,
}

impl RewriteOptionMap {
    /// The options `given` to `procedure`, which takes those of `own` beside those that every
    /// rewrite takes.
    pub(super) fn new(
        procedure: &'static str,
        given: BTreeMap<String, String>,
        own: &[&str],
    ) -> Result<Self> {
        let mut options = BTreeMap::new();
        for (name, value) in given {
            let name = name.to_ascii_lowercase();
            if options.insert(name.clone(), value).is_some() {
                return plan_err!("Duplicate {procedure} option '{name}'");
            }
        }
        let known = |name: &&String| {
            COMMON_OPTIONS.contains(&name.as_str()) || own.contains(&name.as_str())
        };
        let (missing, unknown): (Vec<_>, Vec<_>) = (options.keys())
            .filter(|name| !known(name))
            .map(String::as_str)
            .partition(|name| MISSING_OPTIONS.contains(name));
        if !unknown.is_empty() {
            return plan_err!(
                "Cannot use options [{}], they are not supported by the action or the rewriter \
                 BIN-PACK",
                unknown.join(", ")
            );
        }
        if let Some(name) = missing.first() {
            return not_impl_err!("{procedure} option '{name}' is not implemented");
        }
        Ok(Self { procedure, options })
    }

    pub(super) fn text(&self, name: &str) -> Option<&str> {
        self.options.get(name).map(String::as_str)
    }

    pub(super) fn number<T: FromStr<Err: std::fmt::Display>>(
        &self,
        name: &str,
    ) -> Result<Option<T>> {
        let parse = |value: &str| {
            value.parse().map_err(|error| {
                plan_datafusion_err!(
                    "Invalid {} option '{name}={value}': {error}",
                    self.procedure
                )
            })
        };
        self.text(name).map(parse).transpose()
    }

    pub(super) fn flag(&self, name: &str) -> Result<Option<bool>> {
        let parse = |value: &str| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!(
                "Invalid {} option '{name}={value}': expected boolean",
                self.procedure
            ),
        };
        self.text(name).map(parse).transpose()
    }
}

/// The sizes of the files that a rewrite leaves alone, and of those that it writes.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct FileSizes {
    /// Whether files of any size are rewritten.
    pub(super) rewrite_all: bool,
    pub(super) target_file_size: u64,
    pub(super) min_file_size: u64,
    pub(super) max_file_size: u64,
    pub(super) min_input_files: usize,
    pub(super) max_file_group_size: u64,
    pub(super) max_concurrent_file_groups: usize,
}

impl FileSizes {
    /// The sizes of a table whose files should have `target_file_size` bytes.
    pub(super) fn of_target(target_file_size: u64) -> Self {
        let percent = |percent: u64| target_file_size.saturating_mul(percent) / 100;
        Self {
            rewrite_all: false,
            target_file_size,
            min_file_size: percent(75),
            max_file_size: percent(180),
            min_input_files: DEFAULT_MIN_INPUT_FILES,
            max_file_group_size: DEFAULT_MAX_FILE_GROUP_SIZE,
            max_concurrent_file_groups: DEFAULT_MAX_CONCURRENT_FILE_GROUPS,
        }
    }

    /// The sizes that `options` ask for, of a table whose files should have `target_file_size`
    /// bytes.
    pub(super) fn new(options: &RewriteOptionMap, target_file_size: u64) -> Result<Self> {
        let default = Self::of_target(
            options
                .number(TARGET_FILE_SIZE)?
                .unwrap_or(target_file_size),
        );
        let sizes = Self {
            rewrite_all: options.flag(REWRITE_ALL)?.unwrap_or(default.rewrite_all),
            target_file_size: default.target_file_size,
            min_file_size: (options.number(MIN_FILE_SIZE)?).unwrap_or(default.min_file_size),
            max_file_size: (options.number(MAX_FILE_SIZE)?).unwrap_or(default.max_file_size),
            min_input_files: (options.number(MIN_INPUT_FILES)?).unwrap_or(default.min_input_files),
            max_file_group_size: (options.number(MAX_FILE_GROUP_SIZE)?)
                .unwrap_or(default.max_file_group_size),
            max_concurrent_file_groups: (options.number(MAX_CONCURRENT_FILE_GROUPS)?)
                .unwrap_or(default.max_concurrent_file_groups),
        };
        sizes.check()?;
        Ok(sizes)
    }

    fn check(&self) -> Result<()> {
        let (target, min, max) = (
            self.target_file_size,
            self.min_file_size,
            self.max_file_size,
        );
        for (name, zero) in [
            (TARGET_FILE_SIZE, target == 0),
            (MIN_INPUT_FILES, self.min_input_files == 0),
            (MAX_FILE_GROUP_SIZE, self.max_file_group_size == 0),
            (
                MAX_CONCURRENT_FILE_GROUPS,
                self.max_concurrent_file_groups == 0,
            ),
        ] {
            if zero {
                return plan_err!("'{name}' is set to 0 but must be > 0");
            }
        }
        if target <= min {
            return plan_err!(
                "'{TARGET_FILE_SIZE}' ({target}) must be > '{MIN_FILE_SIZE}' ({min}), all new \
                 files will be smaller than the min threshold"
            );
        }
        if target >= max {
            return plan_err!(
                "'{TARGET_FILE_SIZE}' ({target}) must be < '{MAX_FILE_SIZE}' ({max}), all new \
                 files will be larger than the max threshold"
            );
        }
        Ok(())
    }

    /// Whether a file of `size` bytes is one to rewrite.
    pub(super) fn selects(&self, size: u64) -> bool {
        self.rewrite_all || size < self.min_file_size || size > self.max_file_size
    }

    /// Whether files of these `sizes` are worth rewriting into one another.
    pub(super) fn selects_group(&self, sizes: impl ExactSizeIterator<Item = u64>) -> bool {
        let files = sizes.len();
        let bytes = sizes.fold(0u64, u64::saturating_add);
        self.rewrite_all
            || files > 1 && (files >= self.min_input_files || bytes > self.target_file_size)
            || bytes > self.max_file_size
    }
}

/// A file that a rewrite may replace.
pub(super) trait RewriteInput {
    fn path(&self) -> &str;

    fn size(&self) -> u64;

    /// The partition whose files it may be rewritten with.
    fn partition(&self) -> PartitionKey;
}

/// The files of each partition packed into groups of at most `max_group_size` bytes, a larger
/// file in a group of its own.
pub(super) fn rewrite_groups<F: RewriteInput>(files: Vec<F>, max_group_size: u64) -> Vec<Vec<F>> {
    let mut partitions = HashMap::<_, Vec<_>>::new();
    for file in files {
        partitions.entry(file.partition()).or_default().push(file);
    }
    let mut groups: Vec<Vec<F>> = Vec::new();
    for mut files in partitions.into_values() {
        files.sort_by(|left, right| {
            (right.size().cmp(&left.size())).then_with(|| left.path().cmp(right.path()))
        });
        let mut capacity = BTreeSet::new();
        for file in files {
            let size = file.size();
            if let Some((remaining, index)) = capacity.range((size, 0)..).next().copied() {
                capacity.remove(&(remaining, index));
                capacity.insert((remaining - size, index));
                groups[index].push(file);
            } else {
                // A file is rewritten whole.
                if size < max_group_size {
                    capacity.insert((max_group_size - size, groups.len()));
                }
                groups.push(vec![file]);
            }
        }
    }
    for group in &mut groups {
        group.sort_by(|left, right| left.path().cmp(right.path()));
    }
    groups.sort_by(|left, right| {
        let first = |group: &Vec<F>| group.first().map(|file| file.path().to_string());
        first(left).cmp(&first(right))
    });
    groups
}
