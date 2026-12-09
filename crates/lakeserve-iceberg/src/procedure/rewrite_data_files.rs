// SPDX-License-Identifier: Apache-2.0
//
// The options, the selection of files and their grouping are ported from Sail
// (https://github.com/lakehq/sail, crates/sail-iceberg/src/procedure/rewrite_data_files.rs at
// commit 7fa0aa0), licensed under the Apache License, Version 2.0, and modified for Lakeserve.

//! `rewrite_data_files`: replaces data files of the current snapshot with files of the same
//! rows, as Iceberg's Spark procedure does: small files packed into files of the target size
//! (`binpack`), or their rows sorted as well (`sort`).
//!
//! Files are selected and grouped as Iceberg's `BinPackRewriteFilePlanner` selects and groups
//! them: the files outside the wanted sizes or with too many deletes, grouped by partition up to
//! `max-file-group-size-bytes`, of which the groups worth rewriting are kept. The call is then a
//! write like any other: a scan of the groups, which applies the deletes of the snapshot, under
//! the table's writer, and one commit that replaces the files. The files it writes keep the data
//! sequence number of the snapshot it read, so that deletes committed meanwhile still apply to
//! their rows, and in format version 3 the rows keep their lineage.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{Int32Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::Session;
use datafusion::common::{
    DFSchema, DFSchemaRef, Result, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion_expr::{EmptyRelation, Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use lakeserve_common_datafusion::catalog::LakehouseExecutionContext;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_source::datasource::{OptionLayer, SourceInfo};
use lakeserve_source::lakeprocedure::{LakeProcedureCall, LakeProcedurePredicate};
use serde::{Deserialize, Serialize};

use super::arguments::{optional_string, optional_string_list, optional_string_map};
use super::table::{ProcedureTable, load_current_metadata};
use crate::datasource::scan::{IcebergFileScanTask, IcebergScan};
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table};
use crate::spec::{
    DataFileFormat, Literal, NullOrder, PartitionKey, SortDirection, SortField, SortOrder,
    TableMetadata, Transform,
};
use crate::table::files::balance_by_size;

const DEFAULT_TARGET_FILE_SIZE: u64 = 512 * 1024 * 1024;
const DEFAULT_MIN_INPUT_FILES: usize = 5;
const DEFAULT_MAX_FILE_GROUP_SIZE: u64 = 100 * 1024 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENT_FILE_GROUPS: usize = 5;
const DEFAULT_DELETE_RATIO_THRESHOLD: f64 = 0.3;

/// What the procedure reports of a rewrite once its commit has run.
#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct RewriteDataFilesOutput {
    /// The snapshot the rewrite commits, if it found anything to do.
    snapshot_id: Option<i64>,
    rewritten_data_files_count: i32,
    rewritten_bytes_count: i64,
}

/// How the rewrite writes and commits the files it read.
#[derive(Clone, Debug)]
pub(crate) struct RewriteWrite {
    pub path: String,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub metadata_location: String,
    pub target_file_size: u64,
    /// Files below this size are rewritten: the rewrite's own files should not be.
    pub min_file_size: u64,
    /// The order the `sort` strategy sorts rows by: its ID is that of the table's sort order
    /// with the same fields, or 0 if the table has none.
    pub sort_order: Option<SortOrder>,
    /// The snapshot the rewrite commits.
    pub snapshot_id: i64,
    /// The snapshot the rewrite read.
    pub starting_snapshot_id: i64,
    pub removed_data_file_paths: Vec<String>,
    pub remove_dangling_deletes: bool,
}

/// The rewrite of the file groups of one call: their scan, the writer over it and the commit.
#[derive(Clone, Debug)]
pub(crate) struct RewriteDataFilesNode {
    scan: Arc<IcebergScan>,
    /// The files each writer reads, whole groups one after another.
    groups: Vec<Vec<IcebergFileScanTask>>,
    write: RewriteWrite,
    schema: DFSchemaRef,
}

impl RewriteDataFilesNode {
    pub(crate) fn new(
        scan: Arc<IcebergScan>,
        groups: Vec<Vec<IcebergFileScanTask>>,
        write: RewriteWrite,
    ) -> Result<Self> {
        Ok(Self {
            scan,
            groups,
            write,
            schema: Arc::new(DFSchema::try_from(CommandOutput::Count.schema())?),
        })
    }

    pub(crate) fn scan(&self) -> &IcebergScan {
        &self.scan
    }

    pub(crate) fn groups(&self) -> &[Vec<IcebergFileScanTask>] {
        &self.groups
    }

    pub(crate) fn write(&self) -> &RewriteWrite {
        &self.write
    }

    /// What tells one planned rewrite from another: the table and the snapshot it commits.
    fn key(&self) -> (&str, i64) {
        (self.write.path.as_str(), self.write.snapshot_id)
    }
}

impl PartialEq for RewriteDataFilesNode {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for RewriteDataFilesNode {}

impl std::hash::Hash for RewriteDataFilesNode {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl PartialOrd for RewriteDataFilesNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.key().partial_cmp(&other.key())
    }
}

impl UserDefinedLogicalNodeCore for RewriteDataFilesNode {
    fn name(&self) -> &str {
        "RewriteDataFiles"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "RewriteDataFiles: table={}, files={}, writers={}",
            self.write.path,
            self.write.removed_data_file_paths.len(),
            self.groups.len()
        )
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return plan_err!("RewriteDataFiles takes no expressions and no inputs");
        }
        Ok(self.clone())
    }
}

/// The input that rewrites the files the call selects, and what the procedure reports of it.
pub(super) async fn plan_rewrite_data_files(
    session: &dyn Session,
    info: SourceInfo,
    predicates: &[LakeProcedurePredicate],
    call: &LakeProcedureCall,
) -> Result<(LogicalPlan, RewriteDataFilesOutput)> {
    let invocation = &call.invocation;
    let strategy = Strategy::of(
        optional_string(invocation, "strategy")?.as_deref(),
        optional_string(invocation, "sort_order")?.as_deref(),
    )?;
    let [path] = info.paths.as_slice() else {
        return plan_err!(
            "Iceberg table requires exactly one path, got {}",
            info.paths.len()
        );
    };
    let path = path.clone();
    let lakehouse_table = info.lakehouse_table.clone();
    let write_options = info.options.clone();
    let (table, read_options) =
        load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let options = RewriteOptions::new(
        optional_string_map(invocation, "options")?.unwrap_or_default(),
        &metadata.properties,
    )?;
    let sort_order = strategy.sort_order(metadata)?;
    let nothing = || {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });
        let output = RewriteDataFilesOutput {
            snapshot_id: None,
            rewritten_data_files_count: 0,
            rewritten_bytes_count: 0,
        };
        Ok((empty, output))
    };
    let Some(snapshot) = metadata.current_snapshot() else {
        return nothing();
    };
    let string_views = session
        .config()
        .options()
        .execution
        .parquet
        .schema_force_view_types;
    let scan = table
        .new_scan(&read_options)?
        .with_string_views(string_views);
    // The filter arrives analyzed, its literals under casts to the types of their columns,
    // which the selection of files reads once they are folded.
    let mut filters = vec![];
    for predicate in predicates
        .iter()
        .filter(|predicate| predicate.name.eq_ignore_ascii_case("where"))
    {
        let schema = DFSchema::try_from(predicate.schema.as_ref().clone())?;
        let context = SimplifyContextBuilder::default()
            .with_schema(Arc::new(schema))
            .build();
        filters.push(
            ExprSimplifier::new(context)
                .with_max_cycles(10)
                .simplify(predicate.expr.clone())?,
        );
    }
    let filters = unnormalize_cols(filters);
    let tasks = scan.rewrite_candidates(session, &filters).await?;
    let files = tasks
        .iter()
        .enumerate()
        .map(|(index, task)| RewriteFile::of(index, task))
        .collect::<Vec<_>>();
    let groups = match optional_string_list(invocation, "files")? {
        Some(paths) => listed_file_groups(&files, &paths, &options)?,
        None => select_file_groups(&files, &options)?,
    };
    if groups.is_empty() && !options.remove_dangling_deletes {
        return nothing();
    }
    let selected = groups.iter().flatten().collect::<Vec<_>>();
    let rewritten_bytes = selected
        .iter()
        .try_fold(0u64, |total, file| total.checked_add(file.size))
        .and_then(|bytes| i64::try_from(bytes).ok())
        .ok_or_else(|| plan_datafusion_err!("rewrite_data_files byte count overflow"))?;
    let rewritten_files = i32::try_from(selected.len())
        .map_err(|error| plan_datafusion_err!("rewrite_data_files file count overflow: {error}"))?;
    let removed_data_file_paths = selected.iter().map(|file| file.path.clone()).collect();
    let snapshot_id = crate::utils::snapshot_id::generate_session_snapshot_id(session.config());

    // Each writer rewrites whole groups, those of one partition one after another.
    let mut writers = balance_by_size(groups, options.max_concurrent_file_groups, |group| {
        group.iter().map(|file| file.size).sum()
    });
    for groups in &mut writers {
        groups.sort_by_cached_key(|group| {
            group.first().map(|file| {
                (
                    file.spec_id,
                    PartitionKey::new(file.spec_id, &file.partition).bytes,
                    file.path.clone(),
                )
            })
        });
    }
    let groups = writers
        .into_iter()
        .map(|groups| {
            groups
                .into_iter()
                .flatten()
                .map(|file| tasks[file.index].clone())
                .collect::<Vec<_>>()
        })
        .filter(|tasks| !tasks.is_empty())
        .collect();
    let node = RewriteDataFilesNode {
        scan: Arc::new(scan),
        groups,
        write: RewriteWrite {
            path,
            options: write_options,
            lakehouse_table,
            metadata_location: table.metadata_location().to_string(),
            target_file_size: options.target_file_size,
            min_file_size: options.min_file_size,
            sort_order,
            snapshot_id,
            starting_snapshot_id: snapshot.snapshot_id(),
            removed_data_file_paths,
            remove_dangling_deletes: options.remove_dangling_deletes,
        },
        schema: Arc::new(DFSchema::try_from(CommandOutput::Count.schema())?),
    };
    Ok((
        LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }),
        RewriteDataFilesOutput {
            snapshot_id: Some(snapshot_id),
            rewritten_data_files_count: rewritten_files,
            rewritten_bytes_count: rewritten_bytes,
        },
    ))
}

/// The row the procedure returns once its input, the rewrite and its commit, has run: the
/// files it planned to replace, and what the summary of the snapshot it committed counts.
pub(crate) async fn rewrite_data_files_output(
    ctx: &TaskContext,
    table: &ProcedureTable,
    output: &RewriteDataFilesOutput,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let mut added_data_files = 0;
    let mut removed_delete_files = 0;
    if let Some(snapshot_id) = output.snapshot_id {
        let table_url = table.table_url().await?;
        let metadata = load_current_metadata(
            ctx,
            &table_url,
            &table.table_properties,
            table.lakehouse_table(),
        )
        .await?;
        // A rewrite that found nothing to replace and no delete file to remove commits nothing.
        if let Some(snapshot) = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id() == snapshot_id)
        {
            let count = |key: &str| {
                snapshot
                    .summary()
                    .additional_properties
                    .get(key)
                    .and_then(|value| value.parse::<i32>().ok())
                    .unwrap_or(0)
            };
            added_data_files = count("added-data-files");
            removed_delete_files = count("removed-delete-files");
        }
    }
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![output.rewritten_data_files_count])),
            Arc::new(Int32Array::from(vec![added_data_files])),
            Arc::new(Int64Array::from(vec![output.rewritten_bytes_count])),
            Arc::new(Int32Array::from(vec![0])),
            Arc::new(Int32Array::from(vec![removed_delete_files])),
        ],
    )?)
}

/// How the rewritten rows are laid out.
#[derive(Debug, PartialEq, Eq)]
enum Strategy {
    /// As the table writes them: in its sort order, if it has one.
    BinPack,
    /// Sorted by the table's sort order, or by the order the call gives.
    Sort(Option<String>),
}

impl Strategy {
    fn of(strategy: Option<&str>, sort_order: Option<&str>) -> Result<Self> {
        let zorder = sort_order.is_some_and(|order| {
            order
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("zorder")
        });
        match strategy.map(str::to_ascii_lowercase).as_deref() {
            Some("zorder") => {
                not_impl_err!("rewrite_data_files strategy 'zorder' is not implemented")
            }
            _ if zorder => {
                not_impl_err!("rewrite_data_files zorder sort orders are not implemented")
            }
            Some("binpack") if sort_order.is_some() => {
                plan_err!("rewrite_data_files cannot take a sort_order with the binpack strategy")
            }
            None if sort_order.is_none() => Ok(Self::BinPack),
            Some("binpack") => Ok(Self::BinPack),
            None | Some("sort") => Ok(Self::Sort(sort_order.map(str::to_string))),
            Some(other) => {
                plan_err!("Unknown rewrite_data_files strategy '{other}': expected binpack or sort")
            }
        }
    }

    /// The order the strategy sorts by, if it sorts.
    fn sort_order(&self, metadata: &TableMetadata) -> Result<Option<SortOrder>> {
        let Self::Sort(order) = self else {
            return Ok(None);
        };
        match order {
            Some(order) => parse_sort_order(order, metadata).map(Some),
            None => match metadata
                .sort_orders
                .iter()
                .find(|order| Some(order.order_id) == metadata.default_sort_order_id.map(i64::from))
                .filter(|order| !order.is_unsorted())
            {
                Some(order) => Ok(Some(order.clone())),
                None => plan_err!(
                    "rewrite_data_files cannot sort a table that has no sort order: set the \
                     table's sort order or pass sort_order"
                ),
            },
        }
    }
}

/// The sort order that `order` names, as Spark's procedure writes it: columns separated by
/// commas, each with an optional direction and null order (`id DESC NULLS LAST, name`).
fn parse_sort_order(order: &str, metadata: &TableMetadata) -> Result<SortOrder> {
    let schema = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Iceberg table metadata has no current schema"))?;
    let mut fields = vec![];
    for term in order.split(',') {
        if term.contains('(') {
            return not_impl_err!(
                "rewrite_data_files sorts by columns only, not by transforms: '{}'",
                term.trim()
            );
        }
        let words = term.split_whitespace().collect::<Vec<_>>();
        let Some((column, modifiers)) = words.split_first() else {
            return plan_err!("Invalid rewrite_data_files sort_order '{order}'");
        };
        let modifiers = modifiers
            .iter()
            .map(|word| word.to_ascii_uppercase())
            .collect::<Vec<_>>();
        let modifiers = modifiers.iter().map(String::as_str).collect::<Vec<_>>();
        let (direction, nulls) = match modifiers.as_slice() {
            [] | ["ASC"] => (SortDirection::Ascending, None),
            ["DESC"] => (SortDirection::Descending, None),
            ["NULLS", nulls] | ["ASC", "NULLS", nulls] => (SortDirection::Ascending, Some(*nulls)),
            ["DESC", "NULLS", nulls] => (SortDirection::Descending, Some(*nulls)),
            _ => {
                return plan_err!(
                    "Invalid rewrite_data_files sort_order term '{}'",
                    term.trim()
                );
            }
        };
        let null_order = match (nulls, direction) {
            (Some("FIRST"), _) | (None, SortDirection::Ascending) => NullOrder::First,
            (Some("LAST"), _) | (None, SortDirection::Descending) => NullOrder::Last,
            _ => {
                return plan_err!(
                    "Invalid rewrite_data_files sort_order term '{}'",
                    term.trim()
                );
            }
        };
        let name = column.trim_matches('\u{60}');
        let field = schema
            .field_by_name(name)
            .or_else(|| {
                schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|field| field.name.eq_ignore_ascii_case(name))
            })
            .ok_or_else(|| {
                plan_datafusion_err!("rewrite_data_files sort_order column '{name}' does not exist")
            })?;
        fields.push(SortField {
            source_id: field.id,
            source_ids: vec![],
            transform: Transform::Identity,
            direction,
            null_order,
        });
    }
    let order_id = metadata
        .sort_orders
        .iter()
        .find(|order| order.fields == fields)
        .map_or(0, |order| order.order_id);
    Ok(SortOrder { order_id, fields })
}

#[derive(Debug, PartialEq)]
struct RewriteOptions {
    rewrite_all: bool,
    target_file_size: u64,
    min_file_size: u64,
    max_file_size: u64,
    min_input_files: usize,
    max_file_group_size: u64,
    max_concurrent_file_groups: usize,
    /// The delete files applying to a data file from which it is rewritten.
    delete_file_threshold: usize,
    /// The share of a data file's rows that deletes of the file remove from which it is
    /// rewritten.
    delete_ratio_threshold: f64,
    remove_dangling_deletes: bool,
}

impl RewriteOptions {
    fn new(
        provided: BTreeMap<String, String>,
        table_properties: &HashMap<String, String>,
    ) -> Result<Self> {
        let mut options = BTreeMap::new();
        for (key, value) in provided {
            let normalized = key.to_ascii_lowercase();
            if options.insert(normalized.clone(), value).is_some() {
                return plan_err!("Duplicate rewrite_data_files option '{normalized}'");
            }
        }
        const SUPPORTED: &[&str] = &[
            "rewrite-all",
            "target-file-size-bytes",
            "min-file-size-bytes",
            "max-file-size-bytes",
            "min-input-files",
            "max-file-group-size-bytes",
            "max-concurrent-file-group-rewrites",
            "delete-file-threshold",
            "delete-ratio-threshold",
            "remove-dangling-deletes",
        ];
        if let Some(unsupported) = options
            .keys()
            .find(|key| !SUPPORTED.contains(&key.as_str()))
        {
            return not_impl_err!("rewrite_data_files option '{unsupported}' is not implemented");
        }

        let target_file_size = option_u64(&options, "target-file-size-bytes")?
            .or_else(|| {
                table_properties
                    .get("write.target-file-size-bytes")
                    .and_then(|value| value.parse().ok())
            })
            .unwrap_or(DEFAULT_TARGET_FILE_SIZE);
        let min_file_size = option_u64(&options, "min-file-size-bytes")?
            .unwrap_or_else(|| target_file_size.saturating_mul(75) / 100);
        let max_file_size = option_u64(&options, "max-file-size-bytes")?
            .unwrap_or_else(|| target_file_size.saturating_mul(180) / 100);
        let min_input_files =
            option_usize(&options, "min-input-files")?.unwrap_or(DEFAULT_MIN_INPUT_FILES);
        let rewrite_all = option_bool(&options, "rewrite-all")?.unwrap_or(false);
        let max_file_group_size = option_u64(&options, "max-file-group-size-bytes")?
            .unwrap_or(DEFAULT_MAX_FILE_GROUP_SIZE);
        let max_concurrent_file_groups =
            option_usize(&options, "max-concurrent-file-group-rewrites")?
                .unwrap_or(DEFAULT_MAX_CONCURRENT_FILE_GROUPS);
        let delete_file_threshold =
            option_usize(&options, "delete-file-threshold")?.unwrap_or(usize::MAX);
        let delete_ratio_threshold = options
            .get("delete-ratio-threshold")
            .map(|value| {
                value
                    .parse::<f64>()
                    .ok()
                    .filter(|ratio| *ratio > 0.0 && *ratio <= 1.0)
                    .ok_or_else(|| {
                        plan_datafusion_err!(
                            "Invalid rewrite_data_files option 'delete-ratio-threshold={value}': \
                             expected a number above 0 and at most 1"
                        )
                    })
            })
            .transpose()?
            .unwrap_or(DEFAULT_DELETE_RATIO_THRESHOLD);
        let remove_dangling_deletes =
            option_bool(&options, "remove-dangling-deletes")?.unwrap_or(false);
        if max_file_group_size == 0 || max_concurrent_file_groups == 0 {
            return plan_err!(
                "rewrite_data_files max-file-group-size-bytes and \
                 max-concurrent-file-group-rewrites must be positive"
            );
        }
        if target_file_size == 0
            || min_input_files == 0
            || delete_file_threshold == 0
            || min_file_size >= target_file_size
            || target_file_size >= max_file_size
        {
            return plan_err!(
                "Invalid rewrite_data_files sizing options: min-file-size-bytes must be less than \
                 the positive target-file-size-bytes, target-file-size-bytes must be less than \
                 max-file-size-bytes, and min-input-files and delete-file-threshold must be \
                 positive"
            );
        }
        Ok(Self {
            rewrite_all,
            target_file_size,
            min_file_size,
            max_file_size,
            min_input_files,
            max_file_group_size,
            max_concurrent_file_groups,
            delete_file_threshold,
            delete_ratio_threshold,
            remove_dangling_deletes,
        })
    }

    fn too_many_deletes(&self, file: &RewriteFile) -> bool {
        file.delete_files >= self.delete_file_threshold
    }

    /// As Iceberg counts it: of the rows that the deletes of this file alone remove.
    fn too_high_delete_ratio(&self, file: &RewriteFile) -> bool {
        file.records > 0
            && file.deleted_records.min(file.records) as f64 / file.records as f64
                >= self.delete_ratio_threshold
    }
}

/// What selecting and grouping needs of a data file; its metrics stay with its scan task.
#[derive(Debug, Clone, PartialEq)]
struct RewriteFile {
    /// The file's place among the scan tasks.
    index: usize,
    path: String,
    size: u64,
    records: u64,
    spec_id: i32,
    partition: Vec<Option<Literal>>,
    parquet: bool,
    /// The delete files that apply to the file.
    delete_files: usize,
    /// The rows that the deletion vector or the position delete files of this file alone
    /// remove; a delete file of a whole partition counts for none.
    deleted_records: u64,
}

impl RewriteFile {
    fn of(index: usize, task: &IcebergFileScanTask) -> Self {
        let file = &task.data_file;
        Self {
            index,
            path: file.file_path.clone(),
            size: file.file_size_in_bytes,
            records: file.record_count,
            spec_id: file.partition_spec_id,
            partition: file.partition.clone(),
            parquet: file.file_format == DataFileFormat::Parquet,
            delete_files: task.delete_files(),
            deleted_records: task.deleted_records(),
        }
    }
}

/// The groups of `files` to rewrite, as Iceberg's `BinPackRewriteFilePlanner` selects them.
fn select_file_groups<'a>(
    files: &'a [RewriteFile],
    options: &RewriteOptions,
) -> Result<Vec<Vec<&'a RewriteFile>>> {
    let candidates = files
        .iter()
        .filter(|file| {
            options.rewrite_all
                || file.size < options.min_file_size
                || file.size > options.max_file_size
                || options.too_many_deletes(file)
                || options.too_high_delete_ratio(file)
        })
        .collect::<Vec<_>>();
    let mut selected = Vec::new();
    for group in rewrite_groups(&candidates, options.max_file_group_size)? {
        let input_size = group
            .iter()
            .try_fold(0u64, |total, file| total.checked_add(file.size))
            .ok_or_else(|| plan_datafusion_err!("rewrite_data_files group byte count overflow"))?;
        let enough_input_files = group.len() > 1 && group.len() >= options.min_input_files;
        let enough_content = group.len() > 1 && input_size > options.target_file_size;
        let too_much_content = input_size > options.max_file_size;
        let deletes = group
            .iter()
            .any(|file| options.too_many_deletes(file) || options.too_high_delete_ratio(file));
        if options.rewrite_all
            || enough_input_files
            || enough_content
            || too_much_content
            || deletes
        {
            // A file of another format in a group that is left alone is no error.
            if group.iter().any(|file| !file.parquet) {
                return not_impl_err!("rewrite_data_files supports only Parquet data files");
            }
            selected.push(group);
        }
    }
    Ok(selected)
}

/// The groups of the files of `files` that `paths` names, whatever their sizes: the files that a
/// caller chose itself, such as table maintenance. A named file that is no longer a data file of
/// the current snapshot is left out, and a partition left with one file and no deletes to apply
/// is not rewritten.
fn listed_file_groups<'a>(
    files: &'a [RewriteFile],
    paths: &[String],
    options: &RewriteOptions,
) -> Result<Vec<Vec<&'a RewriteFile>>> {
    let paths: BTreeSet<&str> = paths.iter().map(String::as_str).collect();
    let candidates = files
        .iter()
        .filter(|file| paths.contains(file.path.as_str()))
        .collect::<Vec<_>>();
    if candidates.iter().any(|file| !file.parquet) {
        return not_impl_err!("rewrite_data_files supports only Parquet data files");
    }
    Ok(rewrite_groups(&candidates, options.max_file_group_size)?
        .into_iter()
        .filter(|group| {
            group.len() > 1
                || group.iter().any(|file| {
                    options.too_many_deletes(file) || options.too_high_delete_ratio(file)
                })
        })
        .collect())
}

/// The files of each partition packed into groups of at most `max_group_size` bytes, a larger
/// file in a group of its own.
fn rewrite_groups<'a>(
    files: &[&'a RewriteFile],
    max_group_size: u64,
) -> Result<Vec<Vec<&'a RewriteFile>>> {
    if max_group_size == 0 {
        return plan_err!("Iceberg rewrite group size must be positive");
    }
    let mut partitions = HashMap::new();
    for file in files {
        partitions
            .entry(PartitionKey::new(file.spec_id, &file.partition))
            .or_insert_with(Vec::new)
            .push(*file);
    }
    let mut groups: Vec<Vec<&RewriteFile>> = Vec::new();
    for mut files in partitions.into_values() {
        files.sort_by(|left, right| right.size.cmp(&left.size).then(left.path.cmp(&right.path)));
        let mut capacity = BTreeSet::new();
        for file in files {
            if let Some((remaining, index)) = capacity.range((file.size, 0)..).next().copied() {
                capacity.remove(&(remaining, index));
                capacity.insert((remaining - file.size, index));
                groups[index].push(file);
            } else {
                // A file is rewritten whole.
                if file.size < max_group_size {
                    capacity.insert((max_group_size - file.size, groups.len()));
                }
                groups.push(vec![file]);
            }
        }
    }
    for group in &mut groups {
        group.sort_by(|left, right| left.path.cmp(&right.path));
    }
    groups.sort_by(|left, right| {
        left.first()
            .map(|file| &file.path)
            .cmp(&right.first().map(|file| &file.path))
    });
    Ok(groups)
}

fn option_u64(options: &BTreeMap<String, String>, name: &str) -> Result<Option<u64>> {
    options
        .get(name)
        .map(|value| {
            value.parse::<u64>().map_err(|error| {
                plan_datafusion_err!("Invalid rewrite_data_files option '{name}={value}': {error}")
            })
        })
        .transpose()
}

fn option_usize(options: &BTreeMap<String, String>, name: &str) -> Result<Option<usize>> {
    option_u64(options, name)?
        .map(|value| {
            usize::try_from(value).map_err(|error| {
                plan_datafusion_err!("Invalid rewrite_data_files option '{name}={value}': {error}")
            })
        })
        .transpose()
}

fn option_bool(options: &BTreeMap<String, String>, name: &str) -> Result<Option<bool>> {
    options
        .get(name)
        .map(|value| match value.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!("Invalid rewrite_data_files option '{name}={value}': expected boolean"),
        })
        .transpose()
}

#[cfg(test)]
mod tests;
