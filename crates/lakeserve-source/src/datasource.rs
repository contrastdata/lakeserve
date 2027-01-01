use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::plan_datafusion_err;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::{LogicalPlan, TableScan};
use datafusion::physical_expr::{
    LexOrdering, LexRequirement, PhysicalSortRequirement, create_physical_sort_exprs,
};
use datafusion::prelude::SessionConfig;
use datafusion_common::{
    Constraints, DFSchema, DFSchemaRef, Result, not_impl_datafusion_err, plan_err,
};
use datafusion_expr::expr::Sort;
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{Expr, TableSource};
use lakeserve_common::error_condition::condition_message;
use lakeserve_common_datafusion::catalog::{
    BucketBy, CatalogPartitionField, LakehouseExecutionContext,
};
use lakeserve_common_datafusion::extension::SessionExtension;
use lakeserve_common_datafusion::logical_expr::ExprWithSource;

use crate::lakesource::LakeSource;

/// File path metadata column for row-level modifications (MERGE, UPDATE, DELETE).
pub const MERGE_FILE_COLUMN: &str = "__lakeserve_file_path";

/// File-local row index metadata column for row-level modifications that write deletion vectors.
pub const MERGE_ROW_INDEX_COLUMN: &str = "__lakeserve_file_row_index";

/// Row-level operation type column appended to expanded row-level write output.
///
/// This is internal Lakeserve metadata. Source writers may use it to route rows,
/// collect operation metrics, or produce low-level delete artifacts, but must
/// remove it before persisting user data.
/// Value is one of the [`RowLevelOperationType`] integer constants.
pub const OPERATION_COLUMN: &str = "__lakeserve_operation_type";

/// Reserved private write option name. User-visible option layers must reject this key.
pub const CATALOG_TABLE_OPTION: &str = "__lakeserve.catalog.table";

/// Internal column carrying pre-aggregated MERGE source row counts on
/// [`RowLevelOperationType::SourceMetric`] rows.
pub const MERGE_SOURCE_METRIC_COLUMN: &str = "__lakeserve_merge_source_metric";

/// A layer of options that can be applied to a data source.
/// Multiple layers are used to represent different sources of options,
/// applied in order so that later layers override earlier ones.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum OptionLayer {
    /// Options stored as table properties in a catalog.
    TablePropertyList { items: Vec<(String, String)> },
    /// Options provided by the data source operation.
    OptionList { items: Vec<(String, String)> },
    /// The location of the data source.
    TableLocation { value: String },
    /// Time travel: read data as of a specific timestamp.
    AsOfTimestamp { value: DateTime<Utc> },
    /// Time travel: read data as of a specific integer version.
    AsOfIntegerVersion { value: i64 },
    /// Time travel: read data as of a specific string version (e.g. a branch or tag name).
    AsOfStringVersion { value: String },
}

/// Internal row intent tag for row-level write plans.
///
/// The numeric values are not storage protocol values. They are stable within
/// Lakeserve physical plans so logical expansion and source writers can share
/// a compact representation of per-row intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum RowLevelOperationType {
    /// Existing target row is rewritten unchanged.
    Copy = 0,
    /// Existing target row is deleted.
    Delete = 1,
    /// Existing target row is rewritten with updated values.
    Update = 2,
    /// Source row is inserted as a new target row.
    Insert = 3,
    /// Source row participates in metrics or checks but is not written.
    Noop = 4,
    /// Matched target row is deleted by a MERGE clause.
    MatchedDelete = 5,
    /// Matched target row is updated by a MERGE clause.
    MatchedUpdate = 6,
    /// Target-only row is deleted by a MERGE clause.
    NotMatchedBySourceDelete = 7,
    /// Target-only row is updated by a MERGE clause.
    NotMatchedBySourceUpdate = 8,
    /// Metric-only row carrying a MERGE source row count.
    SourceMetric = 9,
}

impl RowLevelOperationType {
    pub const fn as_i32(self) -> i32 {
        self as i32
    }
}

impl TryFrom<i32> for RowLevelOperationType {
    type Error = i32;

    fn try_from(value: i32) -> std::result::Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Copy),
            1 => Ok(Self::Delete),
            2 => Ok(Self::Update),
            3 => Ok(Self::Insert),
            4 => Ok(Self::Noop),
            5 => Ok(Self::MatchedDelete),
            6 => Ok(Self::MatchedUpdate),
            7 => Ok(Self::NotMatchedBySourceDelete),
            8 => Ok(Self::NotMatchedBySourceUpdate),
            9 => Ok(Self::SourceMetric),
            value => Err(value),
        }
    }
}

impl TryFrom<i64> for RowLevelOperationType {
    type Error = i64;

    fn try_from(value: i64) -> std::result::Result<Self, Self::Error> {
        let value_i32 = i32::try_from(value).map_err(|_| value)?;
        Self::try_from(value_i32).map_err(i64::from)
    }
}

/// Storage mode selected by a lake source for a row-level write.
///
/// Metadata-only optimizations may bypass row materialization in either mode.
/// When rows must be materialized, `CopyOnWrite` rewrites affected data files,
/// while `MergeOnRead` writes row-level delete artifacts alongside new data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum RowLevelWriteMode {
    CopyOnWrite,
    MergeOnRead,
}

/// Returns true for lakehouse formats that support row-level modifications.
pub fn is_lakehouse_format(format: &str) -> bool {
    format.eq_ignore_ascii_case("iceberg")
}

/// Implemented by [`TableSource`]s that can expose a per-row file path column
/// for row-level modifications (MERGE targeted rewrite).
pub trait MergeCapableSource: Send + Sync {
    /// Returns the file column name if already configured.
    fn file_column_name(&self) -> Option<&str>;

    /// Returns a reconfigured source with the file column enabled.
    fn with_file_column(&self, name: &str) -> Result<Arc<dyn TableSource>>;

    /// Returns the file-local row index column name if already configured.
    fn row_index_column_name(&self) -> Option<&str>;

    /// Returns a reconfigured source with the file-local row index column enabled.
    fn with_row_index_column(&self, name: &str) -> Result<Arc<dyn TableSource>>;
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum SinkMode {
    ErrorIfExists,
    IgnoreIfExists,
    Append,
    Overwrite,
    /// Replaces the table, with its schema, partitioning and properties, by the written data.
    Replace,
    OverwriteIf {
        condition: Box<ExprWithSource>,
    },
    OverwritePartitions,
    /// Appends, unless the table has a partition for which the condition holds.
    AppendUnless {
        condition: Box<ExprWithSource>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum PhysicalSinkMode {
    ErrorIfExists,
    IgnoreIfExists,
    Append,
    Overwrite,
    OverwriteIf {
        /// Coordinator-side logical predicate. Omitted on remote workers.
        condition: Option<Box<ExprWithSource>>,
        /// SQL source string used by commit metadata.
        source: Option<String>,
    },
    OverwritePartitions,
}

/// Information required to create a data source.
#[derive(Debug, Clone)]
pub struct SourceInfo {
    pub paths: Vec<String>,
    /// Unified lakehouse catalog context for catalog-coordinated reads.
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    /// The (optional) schema of the data source including partitioning columns.
    pub schema: Option<Schema>,
    pub constraints: Constraints,
    pub partition_by: Vec<String>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    /// The layers of options for the data source.
    /// A later layer can override earlier ones.
    pub options: Vec<OptionLayer>,
    pub settings: ReadSettings,
}

/// What the settings of a session say of its reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadSettings {
    /// Whether reads match the requested columns case-sensitively against the
    /// physical file schema. Spark defaults to case-insensitive matching
    /// (`spark.sql.caseSensitive=false`). This only affects formats that
    /// reconcile a requested schema against files on read (e.g. Parquet); it is
    /// inert for formats that resolve their schema from metadata.
    pub case_sensitive: bool,
    /// Whether a partition column that only directories name, such as `p=1`, gets a type that
    /// all its values have (`spark.sql.sources.partitionColumnTypeInference.enabled`). It is a
    /// string otherwise.
    pub infer_partition_types: bool,
    /// Whether the text of a timestamp without a time zone stands for one of that type
    /// (`spark.sql.timestampType=TIMESTAMP_NTZ`), and not for one in the session's time zone.
    pub infer_timestamp_ntz: bool,
}

impl Default for ReadSettings {
    fn default() -> Self {
        Self {
            case_sensitive: false,
            infer_partition_types: true,
            infer_timestamp_ntz: false,
        }
    }
}

impl SourceInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Information required to create a data writer.
#[derive(Debug, Clone)]
pub struct SinkInfo {
    pub input: LogicalPlan,
    /// SQL INSERT has a format-selected result, unlike CTAS and internal writes.
    pub sql_insert: bool,
    pub mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    /// The sets of options for the data sink.
    /// A later set of options can override earlier ones.
    /// The path for the sink is stored under the `"path"` key in options.
    pub options: Vec<OptionLayer>,
    /// Unified lakehouse catalog context for catalog-coordinated writes.
    pub lakehouse_table: Option<LakehouseExecutionContext>,
}

impl SinkInfo {
    pub fn catalog_table(&self) -> Option<&[String]> {
        self.lakehouse_table
            .as_ref()
            .map(|context| context.catalog_table())
    }
}

/// Information required to create a logical DELETE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct DeleteInfo {
    pub target_plan: Arc<LogicalPlan>,
    pub target: RowLevelTarget,
    pub condition: Option<ExprWithSource>,
    pub input_schema: DFSchemaRef,
    pub resolved_target_field_names: Vec<String>,
    pub case_sensitive: bool,
}

/// Information required to create a logical UPDATE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct UpdateInfo {
    pub target_plan: Arc<LogicalPlan>,
    pub target: RowLevelTarget,
    pub condition: Option<ExprWithSource>,
    pub assignments: Vec<UpdateAssignment>,
    pub input_schema: DFSchemaRef,
    pub resolved_target_field_names: Vec<String>,
    pub case_sensitive: bool,
    pub generated_column_exprs: Vec<(String, Expr)>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct UpdateAssignment {
    pub column: String,
    pub value: Expr,
}

/// Information required to create a logical MERGE plan for a lake source.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MergeInfo {
    pub target: Arc<LogicalPlan>,
    pub source: Arc<LogicalPlan>,
    pub options: MergeIntoOptions,
    pub input_schema: DFSchemaRef,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeIntoOptions {
    pub target_alias: Option<String>,
    pub source_alias: Option<String>,
    pub target: RowLevelTarget,
    pub with_schema_evolution: bool,
    pub case_sensitive: bool,
    /// The time zone of the session, in which TIMESTAMP values cast to TIMESTAMP_NTZ.
    pub session_timezone: Arc<str>,
    /// Resolved logical schemas from analysis time (before any rewrites)
    pub resolved_target_schema: DFSchemaRef,
    pub resolved_source_schema: DFSchemaRef,
    /// User-facing field names for target and source, resolved from opaque IDs
    /// at plan resolution time. Used by MERGE expansion to map opaque IDs back
    /// to real column names without the fragile recover-field-names heuristic.
    pub resolved_target_field_names: Vec<String>,
    pub resolved_source_field_names: Vec<String>,
    /// User-facing source column name and its collision-free internal alias.
    pub source_column_aliases: Vec<(String, String)>,
    pub on_condition: ExprWithSource,
    pub matched_clauses: Vec<MergeMatchedClause>,
    pub not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    pub not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    /// Pre-analyzed join equality keys extracted from the ON condition (target, source)
    pub join_key_pairs: Vec<(Expr, Expr)>,
    /// Residual predicates from the ON condition that are not equality join keys
    pub residual_predicates: Vec<Expr>,
    /// Predicates from ON that only touch target columns (useful for early pruning)
    pub target_only_predicates: Vec<Expr>,
    /// Generation expressions for generated columns in the target table.
    /// Each entry is `(column_name, resolved_expr)` where `resolved_expr` initially
    /// references target schema field IDs and is rewritten to actual column names
    /// by MERGE expansion before being applied as a post-processing projection.
    pub generated_column_exprs: Vec<(String, Expr)>,
    /// Resolved target column defaults used by explicit MERGE inserts.
    pub default_column_exprs: Vec<(String, Expr)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct RowLevelTarget {
    pub table_name: Vec<String>,
    pub format: String,
    pub location: String,
    pub partition_by: Vec<String>,
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeMatchedClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeMatchedAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeMatchedAction {
    Delete,
    UpdateAll,
    UpdateSet(Vec<MergeAssignment>),
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeNotMatchedBySourceClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedBySourceAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeNotMatchedBySourceAction {
    Delete,
    UpdateSet(Vec<MergeAssignment>),
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeNotMatchedByTargetClause {
    pub condition: Option<ExprWithSource>,
    pub action: MergeNotMatchedByTargetAction,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum MergeNotMatchedByTargetAction {
    InsertAll,
    InsertColumns {
        columns: Vec<String>,
        values: Vec<Expr>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MergeAssignment {
    pub column: String,
    pub value: Expr,
}

/// Whether the option of the name `key` has the path of the data.
pub fn is_path_option(key: &str) -> bool {
    key.eq_ignore_ascii_case("path") || key.eq_ignore_ascii_case("location")
}

/// Whether `a` and `b` name the same local directory or the same URL.
pub fn is_same_location(a: &str, b: &str) -> bool {
    fn path(location: &str) -> &str {
        let path = location.strip_prefix("file:").unwrap_or(location);
        let path = path.strip_prefix("//").unwrap_or(path);
        path.trim_end_matches('/')
    }
    path(a) == path(b)
}

/// Returns the path from options, or `None` if not set.
/// Checks the `"path"` key first, then `"location"`.
/// Key comparison is case-insensitive.
pub fn find_path_in_options(options: &[OptionLayer]) -> Option<String> {
    let find = |key: &str| -> Option<String> {
        for layer in options.iter().rev() {
            let items = match layer {
                OptionLayer::OptionList { items } => items,
                OptionLayer::TablePropertyList { items } => items,
                _ => continue,
            };
            if let Some(v) = items.iter().find_map(|(k, v)| {
                if k.eq_ignore_ascii_case(key) {
                    Some(v.clone())
                } else {
                    None
                }
            }) {
                return Some(v);
            }
        }
        None
    };
    find("path")
        .filter(|v| !v.trim().is_empty())
        .or_else(|| find("location").filter(|v| !v.trim().is_empty()))
}

/// The kind of row-level DML command being executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RowLevelCommand {
    Truncate,
    Delete,
    Update,
    Merge,
}

/// A named data source that plans logical reads and writes.
#[async_trait]
pub trait DataSource: Send + Sync {
    /// Returns the name of the data source.
    fn name(&self) -> &str;

    /// The name of this data source in an error message.
    fn title(&self) -> &str {
        self.name()
    }

    /// Returns this data source's lake capability, if supported.
    ///
    /// The owned receiver keeps the source alive while callers use the
    /// capability across asynchronous operations.
    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        None
    }

    /// Creates a logical [`TableSource`] for read.
    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>>;

    /// Fails if the files of this data source cannot have a column of the type of one of `columns`.
    /// The columns in `partition_by` are not in the files.
    fn check_columns(
        &self,
        _columns: &[FieldRef],
        _partition_by: &[CatalogPartitionField],
    ) -> Result<()> {
        Ok(())
    }

    /// Whether the values of type `from` in the files of a table can be read as values of type `to`,
    /// so that `ALTER TABLE` can change the type of their column.
    fn can_read_as(&self, _from: &DataType, _to: &DataType) -> bool {
        false
    }

    /// The `source` that this data source created, reading only the files that `sample` keeps,
    /// for `TABLESAMPLE SYSTEM`; `None` if its reads are not of files it can sample.
    fn sample_files(
        &self,
        _source: &Arc<dyn TableSource>,
        _sample: FileSample,
    ) -> Option<Arc<dyn TableSource>> {
        None
    }

    /// The `source` that this data source created with those of its metadata columns that `names`
    /// has, in lower case, after the columns of its schema. Such a column says something of a
    /// row that is not in its data, such as where it is stored; a query reads it by its name,
    /// which begins with an underscore, and `*` leaves it out.
    fn with_metadata_columns(
        &self,
        source: &Arc<dyn TableSource>,
        _names: &HashSet<String>,
    ) -> Result<Arc<dyn TableSource>> {
        Ok(Arc::clone(source))
    }

    /// Whether a logical plan over the source `a` that this data source created is the plan over
    /// `b` as well: they agree in everything that planning can read of them. A data source that
    /// cannot tell says no, and no plan of its reads is kept for later queries.
    fn plans_alike(&self, _a: &Arc<dyn TableSource>, _b: &Arc<dyn TableSource>) -> bool {
        false
    }

    /// The partitions of `source` that this data source created: the distinct values of its
    /// partition columns, as it has them in directories, one row for each. A table without
    /// partition columns gives no column. `None` if the data source does not manage its tables'
    /// partitions in this way.
    async fn partitions(
        &self,
        _source: &Arc<dyn TableSource>,
        _ctx: &dyn Session,
    ) -> Result<Option<RecordBatch>> {
        Ok(None)
    }

    /// What tells whether `scan`, of a source that this data source created, would be planned as
    /// before: the same `Arc` in every session for as long as the scan finds the same files with
    /// the same statistics, and is read from the same store. `None` if the data source cannot
    /// tell, and then no physical plan of its scans is kept for later queries.
    async fn planned_files(
        &self,
        _scan: &TableScan,
        _ctx: &dyn Session,
    ) -> Result<Option<Arc<dyn Any + Send + Sync>>> {
        Ok(None)
    }

    /// Makes a session with `runtime` and `config` the reader of whatever the files of `groups`
    /// hold that is read when a scan opens them. A copy of a physical plan that another session
    /// made scans them; they may be of another data source's tables.
    fn read_files_by(
        &self,
        _runtime: &RuntimeEnv,
        _config: &SessionConfig,
        _groups: &mut [FileGroup],
    ) -> Result<()> {
        Ok(())
    }

    /// Infers the logical schema for planning without requiring callers to construct a read source.
    async fn infer_schema(&self, ctx: &dyn Session, info: SourceInfo) -> Result<SchemaRef> {
        Ok(self.create_source(ctx, info).await?.schema())
    }

    /// Creates a logical plan for write.
    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan>;
}

/// `TABLESAMPLE SYSTEM`: a sample of a table's data files, each kept with the same probability,
/// like Snowflake's block sampling of micro-partitions. A file's choice is a hash of the seed and
/// its path, so planning the scan again, in any listing order, keeps the same files.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FileSample {
    fraction: f64,
    seed: u64,
}

impl FileSample {
    pub fn new(fraction: f64, seed: u64) -> Self {
        Self { fraction, seed }
    }

    /// The probability that a file is kept.
    pub fn fraction(&self) -> f64 {
        self.fraction
    }

    /// Whether the sample keeps the file at `path`.
    pub fn keeps(&self, path: &str) -> bool {
        let mut hasher = DefaultHasher::new();
        self.seed.hash(&mut hasher);
        path.hash(&mut hasher);
        // The top 53 bits as a uniform value in [0, 1).
        let unit = (hasher.finish() >> 11) as f64 / (1u64 << 53) as f64;
        unit < self.fraction
    }
}

/// Thread-safe registry of named data and lake sources.
#[derive(Default)]
pub struct DataSourceRegistry {
    sources: RwLock<HashMap<String, Arc<dyn DataSource>>>,
}

impl DataSourceRegistry {
    pub fn new() -> Self {
        Self {
            sources: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_data_source(&self, source: Arc<dyn DataSource>) -> Result<()> {
        let mut sources = self
            .sources
            .write()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let name = source.name().to_lowercase();
        sources.insert(name, source);
        Ok(())
    }

    pub fn get_data_source(&self, name: &str) -> Result<Arc<dyn DataSource>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let normalized = name.to_lowercase();
        // Spark's legacy provider names still occur in saved client configurations.
        let canonical = match normalized.as_str() {
            "org.apache.spark.sql.json"
            | "org.apache.spark.sql.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json"
            | "org.apache.spark.sql.execution.datasources.json.defaultsource"
            | "org.apache.spark.sql.execution.datasources.json.jsonfileformat" => "json",
            "org.apache.spark.sql.avro"
            | "org.apache.spark.sql.avro.avrofileformat"
            | "com.databricks.spark.avro" => "avro",
            "com.databricks.spark.xml" => "xml",
            _ => &normalized,
        };
        sources.get(canonical).cloned().ok_or_else(|| {
            let message = condition_message("DATA_SOURCE_NOT_FOUND", &[("provider", name)]);
            plan_datafusion_err!("{message}")
        })
    }

    /// [`DataSource::read_files_by`] of every data source.
    pub fn read_files_by(
        &self,
        runtime: &RuntimeEnv,
        config: &SessionConfig,
        groups: &mut [FileGroup],
    ) -> Result<()> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        sources
            .values()
            .try_for_each(|source| source.read_files_by(runtime, config, groups))
    }

    pub fn get_lake_source(&self, name: &str) -> Result<Arc<dyn LakeSource>> {
        let source = {
            let sources = self
                .sources
                .read()
                .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
            sources
                .get(&name.to_lowercase())
                .cloned()
                .ok_or_else(|| missing_lake_source_error(name))?
        };
        source.as_lake_source().ok_or_else(|| {
            not_impl_datafusion_err!("Data source '{name}' does not support lake operations")
        })
    }

    /// Returns the optional lakehouse capability for a registered data source.
    pub fn get_lake_source_if_supported(&self, name: &str) -> Result<Option<Arc<dyn LakeSource>>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        Ok(sources
            .get(&name.to_lowercase())
            .cloned()
            .and_then(|source| source.as_lake_source()))
    }

    pub fn lake_sources(&self) -> Result<Vec<(String, Arc<dyn LakeSource>)>> {
        let sources = self
            .sources
            .read()
            .map_err(|_| plan_datafusion_err!("data source registry poisoned"))?;
        let mut lake_sources = sources
            .iter()
            .filter_map(|(name, source)| {
                source
                    .clone()
                    .as_lake_source()
                    .map(|source| (name.clone(), source))
            })
            .collect::<Vec<_>>();
        lake_sources.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(lake_sources)
    }
}

fn missing_lake_source_error(name: &str) -> datafusion::common::DataFusionError {
    plan_datafusion_err!("No lake source found for: {name}")
}

impl SessionExtension for DataSourceRegistry {
    fn name() -> &'static str {
        "DataSourceRegistry"
    }
}

pub fn create_sort_order(
    session: &dyn Session,
    sort_by: Vec<Sort>,
    schema: &DFSchema,
) -> Result<Option<LexRequirement>> {
    let expr = create_physical_sort_exprs(
        sort_by.as_slice(),
        schema,
        session.execution_props(),
        &PhysicalPlanningContext::default(),
    )?;
    let ordering = LexOrdering::new(expr);
    if let Some(ordering) = ordering {
        Ok(LexRequirement::new(
            ordering
                .into_iter()
                .map(PhysicalSortRequirement::from)
                .collect::<Vec<_>>(),
        ))
    } else {
        Ok(None)
    }
}

/// Given a schema and a list of partition column names, returns the partition fields
/// and a schema with the partition columns removed.
pub fn get_partition_columns_and_file_schema(
    schema: &Schema,
    partition_by: Vec<String>,
) -> Result<(Vec<FieldRef>, Schema)> {
    let partition_fields = partition_by
        .into_iter()
        .map(|col| {
            let mut candidates = schema
                .fields()
                .iter()
                .filter(|f| f.name().eq_ignore_ascii_case(&col));
            match (candidates.next(), candidates.next()) {
                (Some(field), None) => Ok(field.clone()),
                _ => {
                    plan_err!("missing or ambiguous partition column: {col}")
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let file_schema_fields = schema
        .fields()
        .iter()
        .filter(|f| {
            !partition_fields
                .iter()
                .any(|p| f.name().eq_ignore_ascii_case(p.name()))
        })
        .cloned()
        .collect::<Vec<_>>();
    let file_schema = Schema::new(file_schema_fields);
    Ok((partition_fields, file_schema))
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::*;

    fn kept(sample: FileSample, paths: &[String]) -> Vec<&String> {
        paths.iter().filter(|path| sample.keeps(path)).collect()
    }

    #[test]
    fn file_sample_keeps_each_file_with_its_fraction() {
        let paths = (0..10_000)
            .map(|i| format!("s3://bucket/table/data/part-{i:05}.parquet"))
            .collect::<Vec<_>>();
        assert!(kept(FileSample::new(0.0, 7), &paths).is_empty());
        assert_eq!(kept(FileSample::new(1.0, 7), &paths).len(), paths.len());
        for fraction in [0.01, 0.1, 0.5, 0.9] {
            let count = kept(FileSample::new(fraction, 7), &paths).len() as f64;
            let expected = fraction * paths.len() as f64;
            // Three standard deviations of a binomial count.
            let tolerance = 3.0 * (expected * (1.0 - fraction)).sqrt();
            assert!(
                (count - expected).abs() <= tolerance,
                "kept {count} of {} files at {fraction}",
                paths.len()
            );
        }
    }

    #[test]
    fn file_sample_choice_depends_on_the_seed_only() {
        let paths = (0..1_000)
            .map(|i| format!("file:///tmp/t/{i}.parquet"))
            .collect::<Vec<_>>();
        let reversed = paths.iter().rev().cloned().collect::<Vec<_>>();
        let first = kept(FileSample::new(0.3, 1), &paths);
        let mut again = kept(FileSample::new(0.3, 1), &reversed);
        again.reverse();
        assert_eq!(first, again);
        assert_ne!(first, kept(FileSample::new(0.3, 2), &paths));
        // A larger fraction with the same seed keeps a superset.
        let larger = kept(FileSample::new(0.6, 1), &paths);
        assert!(first.iter().all(|path| larger.contains(path)));
    }

    #[test]
    fn row_level_operation_type_decodes_typed_values() {
        let operations = [
            RowLevelOperationType::Copy,
            RowLevelOperationType::Delete,
            RowLevelOperationType::Update,
            RowLevelOperationType::Insert,
            RowLevelOperationType::Noop,
            RowLevelOperationType::MatchedDelete,
            RowLevelOperationType::MatchedUpdate,
            RowLevelOperationType::NotMatchedBySourceDelete,
            RowLevelOperationType::NotMatchedBySourceUpdate,
            RowLevelOperationType::SourceMetric,
        ];

        for operation in operations {
            assert_eq!(
                RowLevelOperationType::try_from(operation.as_i32()),
                Ok(operation)
            );
            assert_eq!(
                RowLevelOperationType::try_from(i64::from(operation.as_i32())),
                Ok(operation)
            );
        }
        assert_eq!(RowLevelOperationType::try_from(10_i32), Err(10));
        assert_eq!(RowLevelOperationType::try_from(i64::MAX), Err(i64::MAX));
    }

    struct TestDataSource;

    #[async_trait]
    impl DataSource for TestDataSource {
        fn name(&self) -> &str {
            "test"
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> Result<Arc<dyn TableSource>> {
            plan_err!("test source does not create tables")
        }

        async fn create_writer(&self, _ctx: &dyn Session, _info: SinkInfo) -> Result<LogicalPlan> {
            plan_err!("test source does not create writers")
        }
    }

    struct TestLakeSource;

    #[async_trait]
    impl DataSource for TestLakeSource {
        fn name(&self) -> &str {
            "test"
        }

        fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
            Some(self)
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> Result<Arc<dyn TableSource>> {
            plan_err!("test source does not create tables")
        }

        async fn create_writer(&self, _ctx: &dyn Session, _info: SinkInfo) -> Result<LogicalPlan> {
            plan_err!("test source does not create writers")
        }
    }

    impl LakeSource for TestLakeSource {}

    #[test]
    fn lake_source_registration_replaces_an_ordinary_source() -> Result<()> {
        let registry = DataSourceRegistry::new();

        registry.register_data_source(Arc::new(TestDataSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_err());

        registry.register_data_source(Arc::new(TestLakeSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_ok());
        Ok(())
    }

    #[test]
    fn ordinary_data_source_registration_replaces_a_lake_source() -> Result<()> {
        let registry = DataSourceRegistry::new();
        registry.register_data_source(Arc::new(TestLakeSource))?;
        assert!(registry.get_lake_source("test").is_ok());

        registry.register_data_source(Arc::new(TestDataSource))?;
        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source("test").is_err());
        Ok(())
    }

    #[test]
    fn ordinary_data_source_has_no_lake_capability() -> Result<()> {
        let registry = DataSourceRegistry::new();
        registry.register_data_source(Arc::new(TestDataSource))?;

        assert!(registry.get_data_source("test").is_ok());
        assert!(registry.get_lake_source_if_supported("test")?.is_none());
        assert!(matches!(
            registry.get_lake_source("test"),
            Err(datafusion_common::DataFusionError::NotImplemented(_))
        ));
        Ok(())
    }

    #[test]
    fn missing_data_source_error_names_the_source() -> std::result::Result<(), String> {
        let registry = DataSourceRegistry::new();
        let error = match registry.get_data_source("unknown") {
            Ok(_) => return Err("expected missing unknown data source error".to_string()),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "Error during planning: [DATA_SOURCE_NOT_FOUND] Failed to find the data source: unknown. \
             Make sure the provider name is correct and the package is properly registered and \
             compatible with your Spark version."
        );
        Ok(())
    }

    #[test]
    fn missing_lake_source_error_stays_generic() -> std::result::Result<(), String> {
        let registry = DataSourceRegistry::new();
        let error = match registry.get_lake_source("unknown") {
            Ok(_) => return Err("expected missing unknown lake source error".to_string()),
            Err(error) => error.to_string(),
        };

        assert_eq!(
            error,
            "Error during planning: No lake source found for: unknown"
        );
        Ok(())
    }
}
