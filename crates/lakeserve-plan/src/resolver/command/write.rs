use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::expr::NullTreatment;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::expr::{self, FieldMetadata, Sort, WindowFunctionParams};
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, ScalarUDF, WindowFrame, WindowFunctionDefinition, col, lit, when,
};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::error::{CatalogError, CatalogObject};
use lakeserve_catalog::lakehouse::{LakehouseCreateRequest, TableAccessPurpose};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::{
    CatalogPartitionField, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
    CreateTablePhase, PartitionTransform,
};
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common::spec::{self, DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID};
use lakeserve_common_datafusion::catalog::{
    BucketBy, CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableSort, CommitAuthority,
    LakehouseExecutionContext, LakehouseOperation, TableColumnStatus, TableKind,
};
use lakeserve_common_datafusion::column_features::{
    ColumnFeatures, ColumnFeaturesBuilder, WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use lakeserve_common_datafusion::column_metadata::{column_comment, output_fields};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::logical_expr::ExprWithSource;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;
use lakeserve_common_datafusion::rename::schema::rename_schema;
use lakeserve_common_datafusion::schema::with_nullable_values;
use lakeserve_common_datafusion::type_metadata::TypeMetadata;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::math::spark_try_arithmetic::{SparkTryArithmetic, TryOperation};
use lakeserve_function::scalar::misc::raise_error::RaiseError;
use lakeserve_logical_plan::barrier::BarrierNode;
use lakeserve_source::datasource::{
    DataSourceRegistry, OptionLayer, SinkInfo, SinkMode, SourceInfo, find_path_in_options,
    is_path_option, is_same_location,
};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::store_assignment::{
    FieldMatch, arity_mismatch, cannot_find_data, extra_columns,
};
use crate::resolver::state::PlanResolverState;

/// The write modes for all targets.
///
/// The modes are classified based on the action to take when the target exists or
/// does not exist. More modes can be added if additional actions are required.
/// If the target does not exist, the action is usually either "creating the target
/// and writing the data" or "returning an error". If the target exists, the actions
/// are more diverse.
///
/// We avoid using terms such as "overwrite" since it has different semantics
/// in different APIs, so we introduce more specific terms such as "replace"
/// and "truncate" instead.
pub(super) enum WriteMode {
    /// If the target exists, return an error.
    /// If the target does not exist, create the target and write the data.
    ErrorIfExists,
    /// If the target exists, skip the write operation.
    /// If the target does not exist, create the target and write the data.
    IgnoreIfExists,
    /// If the target exists, add the data to the target.
    /// If the target does not exist, return an error if `error_if_absent` is true,
    /// or create the target and write the data if `error_if_absent` is false.
    ///
    /// The data must have compatible schema if the target exists.
    Append { error_if_absent: bool },
    /// If the target exists, remove and recreate the target and write the data.
    /// If the target does not exist, return an error if `error_if_absent` is true,
    /// or create the target and write the data if `error_if_absent` is false.
    ///
    /// The data can have incompatible schema even if the target exists.
    Replace { error_if_absent: bool },
    /// If the target exists, remove all data and write the data.
    /// If the target does not exist, return an error.
    ///
    /// This is different from [`Self::Replace`] since the existing target is not removed and
    /// recreated.
    /// The data must have compatible schema if the target exists.
    Truncate,
    /// If the target exists, remove all data matching the condition and add the data.
    /// If the target does not exist, return an error.
    ///
    /// The data must have compatible schema if the target exists.
    TruncateIf {
        condition: Box<spec::ExprWithSource>,
    },
    /// As [`Self::TruncateIf`], with a condition over the names of the target's columns.
    TruncateWhere { condition: Expr },
    /// If the target exists, remove all data from partitions that overlap with the data to write,
    /// and then add the data.
    /// If the target does not exist, return an error.
    ///
    /// The data must have compatible schema if the target exists.
    TruncatePartitions,
}

pub(super) enum WriteTarget {
    DataSource,
    Table {
        table: spec::ObjectName,
        column_match: WriteColumnMatch,
    },
}

#[expect(clippy::enum_variant_names)]
pub(super) enum WriteColumnMatch {
    ByPosition,
    ByName,
    ByColumns { columns: Vec<spec::Identifier> },
}

/// The write option that goes before `spark.sql.sources.partitionOverwriteMode`.
const OVERWRITE_MODE: &str = "partitionOverwriteMode";

/// A unified logical plan builder for all write or insert operations.
pub(super) struct WritePlanBuilder {
    target: Option<WriteTarget>,
    mode: Option<WriteMode>,
    format: Option<String>,
    partition_by: Vec<CatalogPartitionField>,
    insert_partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
    /// Whether the write is skipped if its `insert_partition` exists.
    unless_partition_exists: bool,
    bucket_by: Option<spec::SaveBucketBy>,
    sort_by: Vec<spec::SortOrder>,
    cluster_by: Vec<spec::ObjectName>,
    options: Vec<Vec<(String, String)>>,
    table_properties: Vec<(String, String)>,
    table_is_external: bool,
    sql_insert: bool,
}

impl WritePlanBuilder {
    /// Creates an empty write plan builder.
    pub fn new() -> Self {
        Self {
            target: None,
            mode: None,
            format: None,
            partition_by: vec![],
            insert_partition: vec![],
            unless_partition_exists: false,
            bucket_by: None,
            sort_by: vec![],
            cluster_by: vec![],
            options: vec![],
            table_properties: vec![],
            table_is_external: false,
            sql_insert: false,
        }
    }

    pub fn with_sql_insert(mut self) -> Self {
        self.sql_insert = true;
        self
    }

    /// Sets the write target for the builder.
    pub fn with_target(mut self, target: WriteTarget) -> Self {
        self.target = Some(target);
        self
    }

    /// Sets the write mode for the builder.
    pub fn with_mode(mut self, mode: WriteMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Sets the output format for the builder.
    pub fn with_format(mut self, format: String) -> Self {
        self.format = Some(format);
        self
    }

    /// Sets the partitioning fields for the builder.
    pub fn with_partition_by(mut self, partition_by: Vec<CatalogPartitionField>) -> Self {
        self.partition_by = partition_by;
        self
    }

    pub fn unless_partition_exists(mut self, unless: bool) -> Self {
        self.unless_partition_exists = unless;
        self
    }

    pub fn with_insert_partition(
        mut self,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
    ) -> Self {
        self.insert_partition = partition;
        self
    }

    pub fn with_bucket_by(mut self, bucket_by: Option<spec::SaveBucketBy>) -> Self {
        self.bucket_by = bucket_by;
        self
    }

    pub fn with_sort_by(mut self, sort_by: Vec<spec::SortOrder>) -> Self {
        self.sort_by = sort_by;
        self
    }

    pub fn with_cluster_by(mut self, cluster_by: Vec<spec::ObjectName>) -> Self {
        self.cluster_by = cluster_by;
        self
    }

    /// Appends a set of write options to the builder.
    pub fn with_options(mut self, options: Vec<(String, String)>) -> Self {
        self.options.push(options);
        self
    }

    /// Sets the table properties to apply when creating the target table.
    pub fn with_table_properties(mut self, properties: Vec<(String, String)>) -> Self {
        self.table_properties = properties;
        self
    }

    pub fn with_table_is_external(mut self, is_external: bool) -> Self {
        self.table_is_external = is_external;
        self
    }
}

impl PlanResolver<'_> {
    /// Builds a write logical plan and any catalog preconditions needed before executing it.
    pub(super) async fn resolve_write_with_builder(
        &self,
        mut input: LogicalPlan,
        builder: WritePlanBuilder,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let WritePlanBuilder {
            mode,
            target,
            format,
            partition_by,
            insert_partition,
            unless_partition_exists,
            bucket_by,
            sort_by,
            cluster_by,
            options,
            table_properties,
            table_is_external,
            sql_insert,
        } = builder;

        let Some(mode) = mode else {
            return Err(PlanError::internal("mode is required for write builder"));
        };
        let Some(target) = target else {
            return Err(PlanError::internal("target is required for write builder"));
        };
        if !cluster_by.is_empty() {
            return Err(PlanError::todo("CLUSTER BY for write"));
        }
        let input_schema = input.schema().inner().clone();
        let dynamic_by_option = partition_overwrite_option(&options)?;
        let overwrites_rows = matches!(mode, WriteMode::Truncate)
            || matches!(
                (&target, &mode),
                (WriteTarget::DataSource, WriteMode::Replace { .. })
            );
        let use_session_overwrite_mode = overwrites_rows && self.config.dynamic_partition_overwrite;
        // Iceberg reads an option of its own.
        let overwrites_written_partitions =
            overwrites_rows && dynamic_by_option.unwrap_or(self.config.dynamic_partition_overwrite);
        let mut write_format = format.unwrap_or_default();
        let mut sink_info = SinkInfo {
            input: input.clone(),
            sql_insert,
            // The mode is set later, so this value is a placeholder.
            mode: SinkMode::ErrorIfExists,
            partition_by: partition_by.clone(),
            sort_order: self
                .resolve_sort_orders(sort_by.clone(), true, input.schema(), state)
                .await?,
            bucket_by: self.resolve_write_bucket_by(bucket_by.clone())?,
            options: options
                .into_iter()
                .map(|items| OptionLayer::OptionList { items })
                .collect(),
            lakehouse_table: None,
        };
        let mut preconditions = vec![];
        let mut completions = vec![];
        match target {
            WriteTarget::DataSource => {
                if !table_properties.is_empty() {
                    return Err(PlanError::invalid(
                        "table properties are not supported for writing to a data source",
                    ));
                }
                if write_format.is_empty() {
                    write_format = self.config.default_table_file_format.clone();
                }
                let schema_for_cond =
                    matches!(mode, WriteMode::TruncateIf { .. }).then_some(input_schema.as_ref());
                sink_info.mode = self
                    .resolve_write_mode(mode, schema_for_cond, state)
                    .await?;
            }
            WriteTarget::Table {
                table,
                column_match,
            } => {
                // Use the existing table metadata when the table exists and the mode is
                // "append or truncate" (as opposed to "replace or create").
                let use_existing = matches!(
                    mode,
                    WriteMode::Append { .. }
                        | WriteMode::Truncate
                        | WriteMode::TruncateIf { .. }
                        | WriteMode::TruncateWhere { .. }
                        | WriteMode::TruncatePartitions
                );
                let found = self.resolve_table_info(&table).await;
                let (table, mut info) = match found {
                    found @ Ok(Some(_)) => (table, found?),
                    found if !use_existing => (table, found?),
                    missing => match self.selected_write_table(&table).await? {
                        Some((base, options)) => {
                            sink_info
                                .options
                                .push(OptionLayer::OptionList { items: options });
                            let info = self.resolve_table_info(&base).await?;
                            (base, info)
                        }
                        None => (table, missing?),
                    },
                };
                if let Some(version) = self.buffered_target {
                    let current = info
                        .as_mut()
                        .and_then(|i| i.lakehouse_table.as_mut())
                        .and_then(|context| context.schema_version.as_mut());
                    let Some(current) = current.filter(|v| v.0 == version.0) else {
                        return Err(PlanError::analysis(format!(
                            "[TABLE_OR_VIEW_NOT_FOUND] The table {} was dropped or replaced",
                            quoted_name(table.parts())
                        )));
                    };
                    *current = version;
                }
                if !insert_partition.is_empty()
                    && let Some(context) = info.as_mut().and_then(|i| i.lakehouse_table.as_mut())
                {
                    context.schema_version = None;
                }

                // Return early if the target exists and the mode says to skip
                if matches!(mode, WriteMode::IgnoreIfExists) && info.is_some() {
                    return Ok(LogicalPlanBuilder::empty(false).build()?);
                }
                if matches!(mode, WriteMode::ErrorIfExists) && info.is_some() {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        quoted_name(table.parts()),
                    )
                    .into());
                }

                // Error if the mode requires an existing target but it does not exist
                let requires_existing = matches!(
                    mode,
                    WriteMode::Append {
                        error_if_absent: true
                    } | WriteMode::Replace {
                        error_if_absent: true
                    } | WriteMode::Truncate
                        | WriteMode::TruncateIf { .. }
                        | WriteMode::TruncateWhere { .. }
                        | WriteMode::TruncatePartitions
                );
                if requires_existing && info.is_none() {
                    return Err(table_not_found(&table));
                }

                // Compute the schema for conditional truncation before potentially consuming info
                let schema_for_cond = if matches!(mode, WriteMode::TruncateIf { .. }) {
                    info.as_ref().map(|i| i.schema())
                } else {
                    None
                };

                let mut static_partition = None;

                if let Some(info) = info.as_ref().filter(|_| use_existing) {
                    let (partition_input, column_match, partition) = self
                        .rewrite_insert_partition(
                            input,
                            column_match,
                            insert_partition,
                            info,
                            state,
                        )
                        .await?;
                    input = partition_input;
                    // A partition that the statement names whole is overwritten in either mode, as
                    // in Spark. Iceberg's dynamic mode goes by the rows alone.
                    let by_rows = match info.format.eq_ignore_ascii_case("iceberg") {
                        true => use_session_overwrite_mode,
                        false => {
                            overwrites_written_partitions
                                && !partition.as_ref().is_some_and(|partition| partition.whole)
                        }
                    };
                    if matches!(mode, WriteMode::Truncate) && !by_rows || unless_partition_exists {
                        static_partition = partition;
                    }
                    if !table_properties.is_empty() {
                        return Err(PlanError::invalid(
                            "cannot specify table properties when writing to an existing table",
                        ));
                    }
                    info.validate_write_info(&table, &write_format, &sink_info)?;
                    let lake_source_merge_schema = info.format.eq_ignore_ascii_case("iceberg")
                        && Self::has_truthy_option(
                            &sink_info.options,
                            &["mergeSchema", "merge_schema"],
                        );
                    if !lake_source_merge_schema {
                        input = self
                            .rewrite_write_input(input, column_match, info, state)
                            .await?;
                    }
                    if sink_info.partition_by.is_empty()
                        || !info.format.eq_ignore_ascii_case("iceberg")
                    {
                        sink_info.partition_by = info.partition_by.clone();
                    }
                    sink_info.sort_order = info.sort_by.iter().cloned().map(|x| x.into()).collect();
                    sink_info.bucket_by = info.bucket_by.clone().map(|x| x.into());
                    let location = info.location.clone().ok_or_else(|| {
                        PlanError::invalid(format!("table does not have a location: {table:?}"))
                    })?;
                    sink_info.options.push(OptionLayer::OptionList {
                        items: vec![("path".to_string(), location)],
                    });
                    write_format = info.format.clone();
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: info.properties.clone(),
                        },
                    );
                } else {
                    let write_options_had_location =
                        find_path_in_options(&sink_info.options).is_some();
                    sink_info.options.insert(
                        0,
                        OptionLayer::TablePropertyList {
                            items: table_properties,
                        },
                    );
                    let defaults = self
                        .ctx
                        .extension::<CatalogManager>()?
                        .table_creation_defaults(table.parts())?;
                    if write_format.is_empty() {
                        if let Some(format) = info.as_ref().map(|x| &x.format) {
                            write_format = format.clone();
                        } else if let Some(format) = &defaults.format {
                            write_format = format.clone();
                        } else {
                            write_format = self.config.default_table_file_format.clone();
                        }
                    }
                    if let Some(OptionLayer::TablePropertyList { items }) = sink_info
                        .options
                        .iter_mut()
                        .find(|layer| matches!(layer, OptionLayer::TablePropertyList { .. }))
                    {
                        *items = super::catalog::table::with_default_owner(
                            &write_format,
                            defaults.table_properties(&write_format, std::mem::take(items)),
                        );
                    }
                    if let Some(location) = info.as_ref().and_then(|x| x.location.as_ref()) {
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), location.clone())],
                        });
                    } else if !defaults.assigns_location {
                        let default_location = self.resolve_default_table_location(&table).await?;
                        sink_info.options.insert(
                            0,
                            OptionLayer::OptionList {
                                items: vec![("path".to_string(), default_location)],
                            },
                        );
                    };
                    if sink_info
                        .partition_by
                        .iter()
                        .any(|field| field.transform.is_some())
                        && !write_format.eq_ignore_ascii_case("iceberg")
                    {
                        return Err(PlanError::unsupported(
                            "partition transforms are only supported for Iceberg tables",
                        ));
                    }
                    let table_location = find_path_in_options(&sink_info.options);
                    let create_mode = match &mode {
                        WriteMode::Append { .. } => CreateTableMode::CreateIfNotExists,
                        WriteMode::Replace {
                            error_if_absent: true,
                        } => CreateTableMode::Replace,
                        WriteMode::Replace {
                            error_if_absent: false,
                        } => CreateTableMode::CreateOrReplace,
                        // ErrorIfExists or IgnoreIfExists
                        _ => CreateTableMode::Create,
                    };
                    // As in Spark, a later insert can write NULL to any column, even if the
                    // values of this query never are.
                    let columns = output_fields(&input)
                        .into_iter()
                        .map(|f| CreateTableColumnOptions {
                            name: f.name().clone(),
                            data_type: with_nullable_values(f.data_type()),
                            type_metadata: TypeMetadata::of(&f),
                            nullable: true,
                            comment: column_comment(&f),
                            default: None,
                            generated_always_as: None,
                            identity: None,
                        })
                        .collect();
                    let properties: Vec<(String, String)> = sink_info
                        .options
                        .clone()
                        .into_iter()
                        .flat_map(|layer| match layer {
                            OptionLayer::OptionList { items } => items
                                .into_iter()
                                .filter_map(|(k, v)| {
                                    (!is_path_option(&k)).then(|| (format!("option.{k}"), v))
                                })
                                .collect(),
                            OptionLayer::TablePropertyList { items } => items,
                            _ => vec![],
                        })
                        .collect();
                    let sort_by = self.resolve_catalog_table_sort(sort_by)?;
                    let bucket_by = self.resolve_catalog_table_bucket_by(bucket_by)?;
                    let catalog_table = table
                        .parts()
                        .iter()
                        .map(|part| part.as_ref().to_string())
                        .collect::<Vec<_>>();
                    let mut create_options = CreateTableOptions {
                        columns,
                        comment: None,
                        constraints: vec![],
                        location: table_location,
                        format: write_format.clone(),
                        partition_by,
                        sort_by,
                        bucket_by,
                        mode: create_mode,
                        properties,
                        is_external: table_is_external || write_options_had_location,
                        phase: CreateTablePhase::BeforeCommit,
                        publish_deadline: None,
                    };
                    let create_plan = self
                        .ctx
                        .extension::<CatalogManager>()?
                        .plan_lakehouse_create(
                            &catalog_table,
                            LakehouseCreateRequest {
                                catalog_table: catalog_table.clone(),
                                options: create_options.clone(),
                            },
                        )
                        .await?;
                    if let Some(location) = create_plan.table.status.location.clone()
                        && create_options.location.as_deref() != Some(location.as_str())
                    {
                        create_options.location = Some(location.clone());
                        sink_info.options.push(OptionLayer::OptionList {
                            items: vec![("path".to_string(), location)],
                        });
                    }
                    sink_info.lakehouse_table = Some(
                        create_plan
                            .table
                            .execution
                            .for_operation(LakehouseOperation::Write),
                    );
                    // A commit that only reaches the files leaves the catalog to register them,
                    // once they are written.
                    if create_plan.table.execution.commit == CommitAuthority::Filesystem {
                        create_options.phase = CreateTablePhase::BeforeWrite;
                        let command = CatalogCommand::CreateTable {
                            table: table.clone().into(),
                            options: CreateTableOptions {
                                phase: CreateTablePhase::AfterWrite,
                                ..create_options.clone()
                            },
                        };
                        completions.push(Arc::new(self.resolve_catalog_command(command)?));
                    }
                    let command = CatalogCommand::CreateTable {
                        table: table.clone().into(),
                        options: create_options,
                    };
                    preconditions.push(Arc::new(self.resolve_catalog_command(command)?));
                }

                if sink_info.lakehouse_table.is_none() {
                    sink_info.lakehouse_table = info
                        .as_ref()
                        .and_then(|info| info.lakehouse_table.as_ref())
                        .map(|context| context.for_operation(LakehouseOperation::Write));
                }

                sink_info.mode = if let Some(partition) = static_partition {
                    let condition = Box::new(ExprWithSource::new(partition.condition, None));
                    match unless_partition_exists {
                        true => SinkMode::AppendUnless { condition },
                        false => SinkMode::OverwriteIf { condition },
                    }
                } else {
                    self.resolve_write_mode(mode, schema_for_cond.as_ref(), state)
                        .await?
                };
            }
        };
        if matches!(sink_info.mode, SinkMode::Overwrite | SinkMode::Replace) {
            if write_format.eq_ignore_ascii_case("iceberg") {
                if use_session_overwrite_mode {
                    sink_info.options.insert(
                        0,
                        OptionLayer::OptionList {
                            items: vec![("overwrite-mode".into(), "dynamic".into())],
                        },
                    );
                }
            } else if overwrites_written_partitions {
                sink_info.mode = SinkMode::OverwritePartitions;
            }
        }
        if let Some(options) = self.session_options(&write_format) {
            sink_info.options.insert(0, options);
        }
        sink_info.input = input;
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let plan = registry
            .get_data_source(&write_format)?
            .create_writer(&self.ctx.state(), sink_info)
            .await?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(
                BarrierNode::new(preconditions, Arc::new(plan)).with_completions(completions),
            ),
        }))
    }

    pub(super) fn resolve_write_cluster_by_columns(
        &self,
        cluster_by: Vec<spec::Identifier>,
    ) -> PlanResult<Vec<spec::ObjectName>> {
        Ok(cluster_by.into_iter().map(spec::ObjectName::bare).collect())
    }

    pub(super) async fn resolve_write_input(
        &self,
        input: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let fields = Self::get_field_names(input.schema(), state)?;
        Ok(rename_logical_plan(input, &fields)?)
    }

    /// Resolves the write mode against an optional table schema.
    /// If the table schema is not specified, conditional overwrite is not allowed.
    async fn resolve_write_mode(
        &self,
        mode: WriteMode,
        schema: Option<&Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<SinkMode> {
        match mode {
            WriteMode::ErrorIfExists => Ok(SinkMode::ErrorIfExists),
            WriteMode::IgnoreIfExists => Ok(SinkMode::IgnoreIfExists),
            WriteMode::Append { .. } => Ok(SinkMode::Append),
            WriteMode::Replace { .. } => Ok(SinkMode::Replace),
            WriteMode::Truncate => Ok(SinkMode::Overwrite),
            WriteMode::TruncateIf { condition } => {
                let Some(schema) = schema else {
                    return Err(PlanError::internal(
                        "conditional overwrite is not allowed without a table schema",
                    ));
                };
                let names = state.register_fields(schema.fields());
                let schema = rename_schema(schema, &names)?;
                let schema = Arc::new(DFSchema::try_from(schema)?);
                let expr = self
                    .resolve_expression(condition.expr, &schema, state)
                    .await?;
                let expr = self.rewrite_expression_for_external_schema(expr, state)?;
                Ok(SinkMode::OverwriteIf {
                    condition: Box::new(ExprWithSource::new(expr, condition.source)),
                })
            }
            WriteMode::TruncateWhere { condition } => Ok(SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(condition, None)),
            }),
            WriteMode::TruncatePartitions => Ok(SinkMode::OverwritePartitions),
        }
    }

    pub(super) async fn resolve_table_info(
        &self,
        table: &spec::ObjectName,
    ) -> PlanResult<Option<TableInfo>> {
        let status = match self
            .ctx
            .extension::<CatalogManager>()?
            .get_table_for_commit(table.parts())
            .await
        {
            Ok(x) => x,
            Err(CatalogError::NotFound(_, _)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        // Bind Iceberg writes to the same current catalog status as the schema
        // and UUID. A second read lookup can give us an older cached table (and
        // copies the full list of statistics files into the display properties).
        // Access sessions must still be acquired for this operation.
        let lakehouse_table = match &status.kind {
            TableKind::Table { format, .. } if format.eq_ignore_ascii_case("iceberg") => {
                let resolved = self
                    .ctx
                    .extension::<CatalogManager>()?
                    .resolve_lakehouse_table_status(
                        table.parts(),
                        &status,
                        LakehouseOperation::Read,
                    )
                    .await?;
                self.begin_table_access(
                    &resolved.execution.catalog_table,
                    &resolved.execution,
                    TableAccessPurpose::DataRead,
                )
                .await?
            }
            TableKind::Table { format, .. } => {
                let catalog_table = table
                    .parts()
                    .iter()
                    .map(|part| part.as_ref().to_string())
                    .collect::<Vec<_>>();
                self.resolve_lakehouse_table_context(
                    &catalog_table,
                    LakehouseOperation::Read,
                    Some(format),
                    vec![],
                )
                .await?
            }
            _ => return Ok(None),
        };
        match status.kind {
            TableKind::Table {
                mut columns,
                comment: _,
                constraints: _,
                location,
                format,
                mut partition_by,
                mut sort_by,
                mut bucket_by,
                mut properties,
                is_external: _,
            } => {
                let mut lakehouse_table = lakehouse_table;
                let write_precondition_lakehouse_table =
                    Some(lakehouse_table.for_operation(LakehouseOperation::WritePrecondition));
                let mut default_values = HashMap::new();
                // When a table is created without column definitions
                // (e.g. `CREATE TABLE t USING fmt`), the catalog stores an empty column list.
                // Discover the schema from the data source so that write operations
                // (INSERT INTO) can validate the input schema.
                // A format that owns its schema is always asked.
                let registry = self.ctx.extension::<DataSourceRegistry>();
                let owns_schema = registry
                    .as_ref()
                    .ok()
                    .and_then(|r| r.get_lake_source_if_supported(&format).ok().flatten())
                    .is_some_and(|source| source.owns_schema());
                if columns.is_empty() || owns_schema {
                    let registry = registry.map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to access source registry for table `{table:?}`: {e}",
                        ))
                    })?;
                    let data_source = registry.get_data_source(&format).map_err(|e| {
                        PlanError::invalid(format!(
                            "failed to resolve data source `{format}` for table `{table:?}`: {e}",
                        ))
                    })?;
                    let info = SourceInfo {
                        paths: location.iter().cloned().collect(),
                        lakehouse_table: write_precondition_lakehouse_table,
                        schema: None,
                        constraints: Default::default(),
                        partition_by: vec![],
                        bucket_by: None,
                        sort_order: vec![],
                        options: vec![OptionLayer::TablePropertyList {
                            items: properties.to_vec(),
                        }],
                        settings: self.read_settings(),
                    };
                    if let Some(lake_source) = registry
                        .get_lake_source_if_supported(&format)
                        .map_err(PlanError::from)?
                    {
                        let metadata = lake_source
                            .infer_metadata(&self.ctx.state(), info)
                            .await
                            .map_err(|e| {
                                PlanError::invalid(format!(
                                    "failed to infer metadata for table `{table:?}` from format `{format}`: {e}",
                                ))
                            })?;
                        columns = Self::merge_format_columns(columns, metadata.schema.as_ref());
                        lakehouse_table.schema_version = metadata.schema_version;
                        Self::use_column_names(
                            &columns,
                            &mut partition_by,
                            &mut sort_by,
                            bucket_by.as_mut(),
                        );
                        for field in metadata.schema.fields() {
                            if let Some(value) =
                                ColumnFeatures::from_field(field).current_default_value()?
                            {
                                default_values.insert(field.name().clone(), value);
                            }
                        }
                        if !metadata.properties.is_empty() {
                            let mut merged_properties = metadata.properties;
                            merged_properties.extend(properties);
                            properties = merged_properties;
                        }
                    } else {
                        let schema = data_source
                            .infer_schema(&self.ctx.state(), info)
                            .await
                            .map_err(|e| {
                                PlanError::invalid(format!(
                                    "failed to infer schema for table `{table:?}` from data source `{format}`: {e}",
                                ))
                            })?;
                        columns = Self::table_columns_from_format_schema(schema.as_ref());
                    }
                }
                Ok(Some(TableInfo {
                    name: quoted_name(table.parts()),
                    lakehouse_table: Some(lakehouse_table),
                    columns,
                    default_values,
                    location,
                    format,
                    partition_by,
                    sort_by,
                    bucket_by,
                    properties,
                }))
            }
            _ => Ok(None),
        }
    }

    fn table_columns_from_format_schema(schema: &Schema) -> Vec<TableColumnStatus> {
        schema
            .fields()
            .iter()
            .map(|field| Self::table_column_from_format_field(field.as_ref()))
            .collect()
    }

    fn table_column_from_format_field(field: &Field) -> TableColumnStatus {
        // Read column features from Arrow field metadata. `ColumnFeatures`
        // transparently JSON-unwraps generation expressions when external
        // writers store them as JSON-encoded strings.
        let features = ColumnFeatures::from_field(field);
        TableColumnStatus {
            name: field.name().clone(),
            data_type: field.data_type().clone(),
            type_metadata: TypeMetadata::of(field),
            nullable: field.is_nullable(),
            comment: None,
            default: features.current_default(),
            generated_always_as: features.generation_expression(),
            identity: features.identity(),
            is_partition: false,
            is_bucket: false,
            is_cluster: false,
        }
    }

    /// Returns the format schema's fields as table columns, in the format's order and with its
    /// names, keeping the catalog's comments and layout flags; catalogs such as Glue report
    /// column names in lower case.
    fn merge_format_columns(
        columns: Vec<TableColumnStatus>,
        schema: &Schema,
    ) -> Vec<TableColumnStatus> {
        let mut catalog_columns = columns
            .into_iter()
            .map(|column| (column.name.to_lowercase(), column))
            .collect::<HashMap<_, _>>();
        schema
            .fields()
            .iter()
            .map(|field| {
                let mut column = Self::table_column_from_format_field(field.as_ref());
                if let Some(catalog) = catalog_columns.remove(&field.name().to_lowercase()) {
                    column.comment = catalog.comment;
                    column.is_partition = catalog.is_partition;
                    column.is_bucket = catalog.is_bucket;
                    column.is_cluster = catalog.is_cluster;
                }
                column
            })
            .collect()
    }

    /// Spells the columns of a table's partitioning, sort order and bucketing as its columns are
    /// spelled.
    fn use_column_names(
        columns: &[TableColumnStatus],
        partition_by: &mut [CatalogPartitionField],
        sort_by: &mut [CatalogTableSort],
        bucket_by: Option<&mut CatalogTableBucketBy>,
    ) {
        let names = columns
            .iter()
            .map(|column| (column.name.to_lowercase(), column.name.as_str()))
            .collect::<HashMap<_, _>>();
        let rename = |name: &mut String| {
            if let Some(column) = names.get(&name.to_lowercase()) {
                *name = (*column).to_string();
            }
        };
        partition_by
            .iter_mut()
            .for_each(|field| rename(&mut field.column));
        sort_by.iter_mut().for_each(|sort| rename(&mut sort.column));
        if let Some(bucket_by) = bucket_by {
            bucket_by.columns.iter_mut().for_each(rename);
        }
    }

    pub(super) async fn rewrite_write_input(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let has_column_expressions = info.columns.iter().any(|c| {
            c.generated_always_as.is_some() || info.has_column_default(c) || c.identity.is_some()
        });
        let has_default_values = Self::plan_has_default_column_value(&input)?;
        // Iceberg fills the columns that a write by name or by column list omits.
        let omits_lakehouse_columns = info.format.eq_ignore_ascii_case("iceberg")
            && !matches!(&column_match, WriteColumnMatch::ByPosition);
        if has_column_expressions || has_default_values || omits_lakehouse_columns {
            self.rewrite_write_input_with_column_expressions(input, column_match, info, state)
                .await
        } else {
            self.rewrite_standard_write_input(input, column_match, info, state)
        }
    }

    /// The names a write's input columns have in its query.
    pub(super) fn input_column_names(
        input: &LogicalPlan,
        state: &PlanResolverState,
    ) -> Vec<String> {
        input
            .schema()
            .fields()
            .iter()
            .map(|field| {
                state
                    .get_field_info(field.name())
                    .map(|info| info.name().to_string())
                    .unwrap_or_else(|_| field.name().clone())
            })
            .collect()
    }

    pub(super) fn arity_mismatch(
        info: &TableInfo,
        table_columns: Vec<String>,
        input: &LogicalPlan,
        state: &PlanResolverState,
    ) -> PlanError {
        arity_mismatch(
            &info.name,
            &table_columns,
            &Self::input_column_names(input, state),
        )
    }

    /// Fast path for tables without column-level expressions (no generated columns,
    /// no defaults, no identity). Pure schema coercion with alias/cast.
    fn rewrite_standard_write_input(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table_schema = Schema::new(info.columns.iter().map(|x| x.field()).collect::<Vec<_>>());
        match column_match {
            WriteColumnMatch::ByPosition => {
                if input.schema().fields().len() != table_schema.fields().len() {
                    let columns = info.columns.iter().map(|c| c.name.clone()).collect();
                    return Err(Self::arity_mismatch(info, columns, &input, state));
                }
                let expr = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(table_schema.fields().iter())
                    .map(|(column, field)| {
                        let expr = self.store_assign(
                            col(column),
                            field,
                            FieldMatch::Position,
                            &info.name,
                            input.schema(),
                        )?;
                        Ok(Self::make_nullable_if_needed(expr, field, input.schema())?
                            .alias(field.name()))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
            }
            WriteColumnMatch::ByName => {
                self.project_by_name(input, &table_schema, FieldMatch::Name, info, state)
            }
            WriteColumnMatch::ByColumns { columns } => {
                if input.schema().fields().len() != columns.len() {
                    let columns = columns.iter().map(|c| c.as_ref().to_string()).collect();
                    return Err(Self::arity_mismatch(info, columns, &input, state));
                }
                let expr = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(columns)
                    .map(|(column, name)| col(column).alias(name))
                    .collect::<Vec<_>>();
                let plan = LogicalPlanBuilder::new(input).project(expr)?.build()?;
                self.project_by_name(
                    plan,
                    &table_schema,
                    FieldMatch::PositionInColumnList,
                    info,
                    state,
                )
            }
        }
    }

    pub(super) fn write_names_equal(&self, left: &str, right: &str) -> bool {
        if self.config.case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    }

    /// Projects the input columns named like the table's columns, in the table's order.
    fn project_by_name(
        &self,
        input: LogicalPlan,
        table_schema: &Schema,
        fields: FieldMatch,
        info: &TableInfo,
        state: &PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let names = Self::input_column_names(&input, state);
        if let Some(extra) = names.iter().find(|name| {
            !table_schema
                .fields()
                .iter()
                .any(|field| self.write_names_equal(field.name(), name))
        }) {
            return Err(extra_columns(&info.name, std::slice::from_ref(extra)));
        }
        let expr = table_schema
            .fields()
            .iter()
            .map(|field| {
                let name = field.name();
                let mut matches = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(&names)
                    .filter(|(_, input_name)| self.write_names_equal(input_name, name));
                let Some((column, _)) = matches.next() else {
                    return Err(cannot_find_data(&info.name, name));
                };
                if matches.next().is_some() {
                    return Err(PlanError::invalid(format!("ambiguous column: {name}")));
                }
                let expr =
                    self.store_assign(col(column), field, fields, &info.name, input.schema())?;
                Ok(Self::make_nullable_if_needed(expr, field, input.schema())?.alias(name))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Ok(LogicalPlanBuilder::new(input).project(expr)?.build()?)
    }

    /// Rewrite the write input when the target table has column-level expressions
    /// (generated columns). It covers:
    ///
    /// - Column matching: `ByPosition` / `ByName` / `ByColumns` are all normalized
    ///   to a per-table-column provenance map of `input_provided | generated_only`.
    /// - Expression resolution: generation expressions are parsed, analyzed, and
    ///   resolved against an intermediate projection whose fields carry the
    ///   non-generated input values (keyed by registered field IDs).
    /// - Value enforcement: when the user provides a value for a generated column,
    ///   the value must satisfy `value IS NULL OR value <=> expr IS TRUE`. This is
    ///   enforced with `CASE WHEN cond THEN gen_expr ELSE raise_error(msg) END`, so
    ///   mismatches fail at runtime instead of being silently overwritten.
    /// - Metadata propagation: the generation expression is attached via
    ///   `Alias::with_metadata` so the final arrow schema reaching the writer
    ///   carries it, as Arrow field metadata is the carrier for column-level metadata.
    ///
    /// Identity columns and default columns can be added here with the same
    /// column-expression plumbing.
    async fn rewrite_write_input_with_column_expressions(
        &self,
        input: LogicalPlan,
        column_match: WriteColumnMatch,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table_field_count = info.columns.len();
        let optional_count = info
            .columns
            .iter()
            .filter(|c| info.column_is_omittable(c, &column_match))
            .count();
        let identity_count = info.columns.iter().filter(|c| c.identity.is_some()).count();
        let required_count = table_field_count - optional_count;
        let input_field_count = input.schema().fields().len();
        let fields = match column_match {
            WriteColumnMatch::ByName => FieldMatch::Name,
            WriteColumnMatch::ByPosition => FieldMatch::Position,
            WriteColumnMatch::ByColumns { .. } => FieldMatch::PositionInColumnList,
        };

        // Determine, for each table column, whether the user provided a value (`Some(expr)`
        // where `expr` is taken from the input plan) or not (`None`, generated cols only).
        // This produces a deterministic mapping regardless of the column-match strategy.
        let provided_by_input = self.classify_input_to_table_columns(
            &input,
            &column_match,
            info,
            input_field_count,
            table_field_count,
            required_count,
            state,
        )?;
        let default_input_exprs = self.resolve_default_input_expressions(info, state).await?;
        let input = self.rewrite_default_column_values_in_input(
            input,
            &provided_by_input,
            &default_input_exprs,
        )?;

        // Register field IDs for each table column. Non-generated cols get their input
        // aliased to this field ID in the intermediate plan; generated cols are computed
        // against the intermediate plan in the final projection.
        let field_ids: Vec<String> = info
            .columns
            .iter()
            .map(|c| state.register_field_name(c.name.clone()))
            .collect();

        // Field IDs for user-provided values of generated columns, set only when the user
        // supplied a value, so the final projection can reach the value via the
        // intermediate plan to enforce the check.
        let mut gen_check_field_ids: Vec<Option<String>> = vec![None; table_field_count];

        // Build intermediate plan: one alias expression per non-generated/non-identity table column,
        // plus one extra alias per user-provided generated-column value.
        // Cast each expression to the target column type (e.g. INT -> BIGINT, string ->
        // timestamp) so that generation expressions are resolved against values of the
        // column types and the mismatch check compares type-compatible values.
        let mut intermediate_aliases: Vec<Expr> = Vec::new();
        for (idx, provided) in provided_by_input.iter().enumerate() {
            let col = &info.columns[idx];
            if col.generated_always_as.is_some() {
                if let Some(user_expr) = provided {
                    let check_id = state.register_hidden_field_name(format!("{}__user", col.name));
                    let cast_expr = self.store_assign(
                        user_expr.clone(),
                        &col.field(),
                        fields,
                        &info.name,
                        input.schema(),
                    )?;
                    intermediate_aliases.push(cast_expr.alias(check_id.clone()));
                    gen_check_field_ids[idx] = Some(check_id);
                }
                continue;
            }
            if let Some(identity) = &col.identity {
                if let Some(user_expr) = provided {
                    if !identity.allow_explicit_insert {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            col.name
                        )));
                    }
                    let cast_expr = self.store_assign(
                        user_expr.clone(),
                        &col.field(),
                        fields,
                        &info.name,
                        input.schema(),
                    )?;
                    intermediate_aliases.push(cast_expr.alias(field_ids[idx].clone()));
                }
                continue;
            }
            let input_expr = if let Some(input_expr) = provided {
                input_expr.clone()
            } else if info.column_is_omittable(col, &column_match) {
                default_input_exprs[idx].clone()
            } else {
                return Err(PlanError::invalid(format!(
                    "INSERT is missing value for non-generated column `{}`",
                    col.name
                )));
            };
            let cast_expr =
                self.store_assign(input_expr, &col.field(), fields, &info.name, input.schema())?;
            intermediate_aliases.push(cast_expr.alias(field_ids[idx].clone()));
        }
        let intermediate = LogicalPlanBuilder::new(input)
            .project(intermediate_aliases)?
            .build()?;
        let identity_row_number = if identity_count > 0 {
            Some(state.register_hidden_field_name("__identity_row_number"))
        } else {
            None
        };
        let plan_for_final_projection = if let Some(alias) = identity_row_number.as_deref() {
            let row_number_window = Expr::WindowFunction(Box::new(expr::WindowFunction {
                fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                params: WindowFunctionParams {
                    args: vec![],
                    partition_by: vec![],
                    order_by: vec![],
                    window_frame: WindowFrame::new(None),
                    filter: None,
                    null_treatment: Some(NullTreatment::RespectNulls),
                    distinct: false,
                },
            }))
            .alias(alias);
            LogicalPlanBuilder::from(intermediate)
                .window(vec![row_number_window])?
                .build()?
        } else {
            intermediate
        };
        let intermediate_schema = plan_for_final_projection.schema().clone();

        // Resolve each generation expression against the intermediate schema.
        let mut gen_exprs: HashMap<String, Expr> = HashMap::new();
        for col in &info.columns {
            let Some(gen_expr_str) = col.generated_always_as.as_deref() else {
                continue;
            };
            let spec_expr = parse_generation_expr(gen_expr_str)?;
            let resolved = self
                .resolve_expression(spec_expr, &intermediate_schema, state)
                .await?;
            gen_exprs.insert(col.name.clone(), resolved);
        }

        // Build the final projection (one expression per table column, in table order).
        // The output alias is the human-readable column name so the arrow schema reaching
        // the writer matches the catalog's table schema by name.
        let mut final_exprs: Vec<Expr> = Vec::with_capacity(info.columns.len());
        for (idx, table_col) in info.columns.iter().enumerate() {
            let out_name = table_col.name.clone();
            let field = table_col.field();
            let expr = if let Some(gen_expr_str) = table_col.generated_always_as.as_deref() {
                let gen_expr = gen_exprs.get(&table_col.name).cloned().ok_or_else(|| {
                    PlanError::internal(format!(
                        "expected resolved generation expression for `{}`",
                        table_col.name
                    ))
                })?;
                let final_expr = if let Some(check_id) = &gen_check_field_ids[idx] {
                    // The user provided a value. Enforce
                    //     value IS NULL OR value <=> generation_expression IS TRUE
                    // Use `<=>` (null-safe equal) so NULL on either side is handled
                    // without spurious "IS TRUE" wrapping.
                    // Cast both sides to the target column type so that type-compatible
                    // values (e.g. INT 2024 vs BIGINT 2024) are not treated as mismatches.
                    let user_value = col(Column::from_name(check_id));
                    let user_value_cast = user_value
                        .clone()
                        .cast_to(field.data_type(), &intermediate_schema)?;
                    let gen_expr_cast = gen_expr
                        .clone()
                        .cast_to(field.data_type(), &intermediate_schema)?;
                    let check = user_value
                        .clone()
                        .is_null()
                        .or(Expr::BinaryExpr(BinaryExpr::new(
                            Box::new(user_value_cast),
                            Operator::IsNotDistinctFrom,
                            Box::new(gen_expr_cast),
                        )));
                    let err_msg = format!(
                        "[GENERATED_COLUMN_VALUE_MISMATCH] \
                         CHECK constraint for generated column `{}` \
                         (expression: {}) violated: user-provided value does not match.",
                        table_col.name, gen_expr_str
                    );
                    let raise = ScalarUDF::from(RaiseError::new()).call(vec![lit(err_msg)]);
                    when(check, gen_expr).otherwise(raise)?
                } else {
                    gen_expr
                };
                final_expr.cast_to(field.data_type(), &intermediate_schema)?
            } else if let Some(identity) = &table_col.identity {
                if provided_by_input[idx].is_some() {
                    col(Column::from_name(&field_ids[idx]))
                        .cast_to(field.data_type(), &intermediate_schema)?
                } else {
                    let row_number_alias = identity_row_number.as_deref().ok_or_else(|| {
                        PlanError::internal(format!(
                            "expected row number for identity column `{}`",
                            table_col.name
                        ))
                    })?;
                    Self::make_identity_value_expr(
                        &table_col.name,
                        identity,
                        row_number_alias,
                        &intermediate_schema,
                    )?
                    .cast_to(field.data_type(), &intermediate_schema)?
                }
            } else {
                // Regular column: reference the aliased field in intermediate plan.
                col(Column::from_name(&field_ids[idx]))
                    .cast_to(field.data_type(), &intermediate_schema)?
            };
            let expr = Self::make_nullable_if_needed(expr, &field, &intermediate_schema)?;
            let field_meta = Self::make_column_field_metadata(table_col);
            let alias = if let Some(meta) = field_meta {
                expr.alias_with_metadata(out_name, Some(meta))
            } else {
                expr.alias(out_name)
            };
            final_exprs.push(alias);
        }
        Ok(LogicalPlanBuilder::new(plan_for_final_projection)
            .project(final_exprs)?
            .build()?)
    }

    /// Build an `Expr` for each table column that references a user-provided input
    /// value (if any). `None` indicates the user did not supply a value for that
    /// table column (only valid for generated columns and identity columns).
    ///
    /// Rules per `column_match`:
    ///
    /// - `ByPosition`:
    ///   - If input has `table_field_count` fields: column `i` maps to input `i`.
    ///   - If input has `required_count` fields: the input lines up with the
    ///     required table columns in table order; generated/default/identity columns get `None`.
    ///   - Otherwise: error.
    /// - `ByName`: each table column looks up (case-insensitive) in the input schema.
    ///   Columns not found map to `None` (allowed only for generated/default/identity cols).
    /// - `ByColumns { columns }`: `columns` enumerates the table columns being
    ///   provided. Input field `i` binds to the table column whose name matches
    ///   `columns[i]` (case-insensitive). Anything not listed maps to `None`.
    fn classify_input_to_table_columns(
        &self,
        input: &LogicalPlan,
        column_match: &WriteColumnMatch,
        info: &TableInfo,
        input_field_count: usize,
        table_field_count: usize,
        required_count: usize,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<Option<Expr>>> {
        let input_cols = input.schema().columns();
        let mut out: Vec<Option<Expr>> = vec![None; table_field_count];
        match column_match {
            WriteColumnMatch::ByPosition => {
                if input_field_count == table_field_count {
                    if let Some(column) = info.columns.iter().find(|c| {
                        c.identity
                            .as_ref()
                            .is_some_and(|i| !i.allow_explicit_insert)
                    }) {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            column.name
                        )));
                    }
                    for (i, input_col) in input_cols.iter().enumerate() {
                        out[i] = Some(col(input_col.clone()));
                    }
                } else if input_field_count == required_count {
                    let mut required_idx = 0usize;
                    for (i, table_col) in info.columns.iter().enumerate() {
                        if info.column_is_omittable(table_col, column_match) {
                            continue;
                        }
                        out[i] = Some(col(input_cols[required_idx].clone()));
                        required_idx += 1;
                    }
                } else {
                    let columns = info.columns.iter().map(|c| c.name.clone()).collect();
                    return Err(Self::arity_mismatch(info, columns, input, state));
                }
            }
            WriteColumnMatch::ByName => {
                if let Some(extra) = input.schema().fields().iter().find(|f| {
                    !info
                        .columns
                        .iter()
                        .any(|c| self.write_names_equal(&c.name, f.name()))
                }) {
                    return Err(extra_columns(&info.name, &[extra.name().clone()]));
                }
                for (i, table_col) in info.columns.iter().enumerate() {
                    let mut matches = input
                        .schema()
                        .fields()
                        .iter()
                        .filter(|f| self.write_names_equal(f.name(), &table_col.name));
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(PlanError::invalid(format!(
                            "ambiguous column for INSERT by name: {}",
                            table_col.name
                        )));
                    }
                    if let Some(f) = first {
                        out[i] = Some(col(Column::from_name(f.name())));
                        if table_col
                            .identity
                            .as_ref()
                            .is_some_and(|identity| !identity.allow_explicit_insert)
                        {
                            return Err(PlanError::invalid(format!(
                                "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                                table_col.name
                            )));
                        }
                    } else if !info.column_is_omittable(table_col, column_match) {
                        return Err(cannot_find_data(&info.name, &table_col.name));
                    }
                }
            }
            WriteColumnMatch::ByColumns { columns } => {
                if columns.len() != input_field_count {
                    let columns = columns.iter().map(|c| c.as_ref().to_string()).collect();
                    return Err(Self::arity_mismatch(info, columns, input, state));
                }
                let name_to_pos: HashMap<String, usize> = info
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| (c.name.to_lowercase(), i))
                    .collect();
                for (input_col, user_col) in input_cols.iter().zip(columns.iter()) {
                    let key = user_col.as_ref().to_lowercase();
                    let Some(&pos) = name_to_pos.get(&key) else {
                        return Err(PlanError::invalid(format!(
                            "column not found in target table: {}",
                            user_col.as_ref()
                        )));
                    };
                    if out[pos].is_some() {
                        return Err(PlanError::invalid(format!(
                            "column `{}` specified more than once in INSERT column list",
                            user_col.as_ref()
                        )));
                    }
                    if info.columns[pos]
                        .identity
                        .as_ref()
                        .is_some_and(|identity| !identity.allow_explicit_insert)
                    {
                        return Err(PlanError::invalid(format!(
                            "Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                            info.columns[pos].name
                        )));
                    }
                    out[pos] = Some(col(input_col.clone()));
                }
                for table_col in &info.columns {
                    if !info.column_is_omittable(table_col, column_match)
                        && !columns
                            .iter()
                            .any(|name| name.as_ref().eq_ignore_ascii_case(&table_col.name))
                    {
                        return Err(PlanError::invalid(format!(
                            "INSERT is missing value for non-generated column `{}`",
                            table_col.name
                        )));
                    }
                }
            }
        }
        Ok(out)
    }

    async fn resolve_default_input_expressions(
        &self,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let empty_schema = Arc::new(DFSchema::empty());
        let mut out = Vec::with_capacity(info.columns.len());
        for column in &info.columns {
            let expr = if let Some(value) = info.default_values.get(&column.name) {
                lit(value.clone())
            } else if let Some(default) = column.default.as_deref() {
                self.resolve_column_default_expression(default, &empty_schema, state)
                    .await?
            } else {
                lit(ScalarValue::try_from(column.field().data_type())?)
            };
            out.push(expr);
        }
        Ok(out)
    }

    pub(super) async fn resolve_column_default_expression(
        &self,
        default: &str,
        empty_schema: &datafusion_common::DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        let ast_expr =
            lakeserve_sql_analyzer::parser::parse_expression(default).map_err(|error| {
                PlanError::invalid(format!(
                    "failed to parse default expression `{default}`: {error}"
                ))
            })?;
        let spec_expr =
            lakeserve_sql_analyzer::expression::from_ast_expression(ast_expr).map_err(|error| {
                PlanError::invalid(format!(
                    "failed to analyze default expression `{default}`: {error}"
                ))
            })?;
        // A column reference cannot be a default value. Raw string defaults in
        // format metadata parse as unresolved attributes, so treat them as literals.
        let spec_expr = if matches!(spec_expr, spec::Expr::UnresolvedAttribute { .. }) {
            spec::Expr::Literal(spec::Literal::Utf8 {
                value: Some(default.to_string()),
            })
        } else {
            spec_expr
        };
        self.resolve_expression(spec_expr, empty_schema, state)
            .await
    }

    fn rewrite_default_column_values_in_input(
        &self,
        input: LogicalPlan,
        provided_by_input: &[Option<Expr>],
        default_input_exprs: &[Expr],
    ) -> PlanResult<LogicalPlan> {
        if !Self::plan_has_default_column_value(&input)? {
            return Ok(input);
        }

        let input_cols = input.schema().columns();
        let mut target_by_input = vec![None; input_cols.len()];
        for (target_idx, provided) in provided_by_input.iter().enumerate() {
            let Some(Expr::Column(column)) = provided else {
                continue;
            };
            let Some(input_idx) = input_cols.iter().position(|input_col| input_col == column)
            else {
                continue;
            };
            target_by_input[input_idx] = Some(target_idx);
        }

        let input = Self::rewrite_values_default_column_values(
            input,
            &target_by_input,
            default_input_exprs,
        )?;
        if Self::plan_has_default_column_value(&input)? {
            return Err(PlanError::invalid(
                "DEFAULT is only supported as a standalone VALUES item in INSERT",
            ));
        }
        Ok(input)
    }

    fn rewrite_values_default_column_values(
        input: LogicalPlan,
        target_by_input: &[Option<usize>],
        default_input_exprs: &[Expr],
    ) -> PlanResult<LogicalPlan> {
        match input {
            LogicalPlan::Values(values) => {
                let rows = values
                    .values
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .enumerate()
                            .map(|(idx, expr)| {
                                if Self::is_standalone_default_column_value_expr(&expr) {
                                    let Some(target_idx) =
                                        target_by_input.get(idx).and_then(|x| *x)
                                    else {
                                        return Err(PlanError::invalid(
                                            "DEFAULT could not be matched to a target column",
                                        ));
                                    };
                                    Ok(default_input_exprs[target_idx].clone())
                                } else if Self::expr_contains_default_column_value(&expr)? {
                                    Err(PlanError::invalid(
                                        "DEFAULT must be a standalone INSERT value",
                                    ))
                                } else {
                                    Ok(expr)
                                }
                            })
                            .collect::<PlanResult<Vec<_>>>()
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(LogicalPlanBuilder::values(rows)?.build()?)
            }
            LogicalPlan::Projection(projection) => {
                let mut child_targets = vec![None; projection.input.schema().fields().len()];
                let child_cols = projection.input.schema().columns();
                for (output_idx, target_idx) in target_by_input.iter().enumerate() {
                    let Some(target_idx) = target_idx else {
                        continue;
                    };
                    let Some(expr) = projection.expr.get(output_idx) else {
                        continue;
                    };
                    let child_column = match expr {
                        Expr::Column(column) => Some(column),
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(column) => Some(column),
                            _ => None,
                        },
                        _ => None,
                    };
                    let Some(child_column) = child_column else {
                        continue;
                    };
                    let Some(child_idx) =
                        child_cols.iter().position(|column| column == child_column)
                    else {
                        continue;
                    };
                    child_targets[child_idx] = Some(*target_idx);
                }
                let input = Self::rewrite_values_default_column_values(
                    projection.input.as_ref().clone(),
                    &child_targets,
                    default_input_exprs,
                )?;
                Ok(LogicalPlan::Projection(Projection::try_new(
                    projection.expr,
                    Arc::new(input),
                )?))
            }
            other => Ok(other),
        }
    }

    pub(super) fn plan_has_default_column_value(plan: &LogicalPlan) -> PlanResult<bool> {
        let mut found = false;
        plan.apply(|node| {
            node.apply_expressions(|expr| {
                if Self::expr_contains_default_column_value(expr)? {
                    found = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(found)
    }

    pub(super) fn make_nullable_if_needed(
        expr: Expr,
        field: &Field,
        schema: &DFSchema,
    ) -> PlanResult<Expr> {
        if field.is_nullable() && !expr.nullable(schema)? {
            let null = lit(ScalarValue::try_from(field.data_type())?);
            Ok(when(lit(true), expr).otherwise(null)?)
        } else {
            Ok(expr)
        }
    }

    pub(super) fn expr_contains_default_column_value(
        expr: &Expr,
    ) -> datafusion_common::Result<bool> {
        let mut found = false;
        expr.apply(|expr| {
            if Self::is_default_column_value_expr(expr) {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(found)
    }

    pub(super) fn is_standalone_default_column_value_expr(expr: &Expr) -> bool {
        if Self::is_default_column_value_expr(expr) {
            return true;
        }
        match expr {
            Expr::Cast(cast) => Self::is_default_column_value_expr(cast.expr.as_ref()),
            Expr::TryCast(cast) => Self::is_default_column_value_expr(cast.expr.as_ref()),
            _ => false,
        }
    }

    pub(super) fn is_default_column_value_expr(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Placeholder(placeholder)
                if placeholder.id == DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID
        )
    }

    fn make_column_field_metadata(column: &TableColumnStatus) -> Option<FieldMetadata> {
        let mut builder = ColumnFeaturesBuilder::new();
        if let Some(gen_expr) = column.generated_always_as.as_deref() {
            builder = builder.with_generation_expression(gen_expr);
        }
        if let Some(default) = column.default.as_deref() {
            builder = builder.with_current_default(default);
        }
        if let Some(identity) = column.identity.as_ref() {
            builder = builder.with_identity(identity);
        }
        let mut metadata = builder.build();
        metadata.insert(
            WRITE_TARGET_NULLABLE_METADATA_KEY.to_string(),
            column.nullable.to_string(),
        );
        Some(FieldMetadata::from(metadata))
    }

    fn make_identity_value_expr(
        column_name: &str,
        identity: &CatalogTableColumnIdentity,
        row_number_alias: &str,
        schema: &DFSchema,
    ) -> PlanResult<Expr> {
        let base = match identity.high_water_mark {
            Some(high_water_mark) => high_water_mark.checked_add(identity.step).ok_or_else(|| {
                PlanError::invalid(format!(
                    "identity column `{column_name}` cannot generate a next value without overflowing BIGINT"
                ))
            })?,
            None => identity.start,
        };
        let row_number = col(Column::from_name(row_number_alias))
            .cast_to(&datafusion::arrow::datatypes::DataType::Int64, schema)?;
        let row_offset = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(row_number),
            Operator::Minus,
            Box::new(lit(1_i64)),
        ));
        let product = ScalarUDF::from(SparkTryArithmetic::new(TryOperation::Multiply))
            .call(vec![row_offset, lit(identity.step)]);
        let value = ScalarUDF::from(SparkTryArithmetic::new(TryOperation::Add))
            .call(vec![lit(base), product.clone()]);
        let err_msg = format!(
            "[IDENTITY_COLUMN_VALUE_OVERFLOW] identity column `{column_name}` overflowed BIGINT while generating values"
        );
        let raise = ScalarUDF::from(RaiseError::new()).call(vec![lit(err_msg)]);
        Ok(when(product.is_null().or(value.clone().is_null()), raise).otherwise(value)?)
    }

    pub(super) fn resolve_partition_by_expression(
        &self,
        expr: spec::Expr,
    ) -> PlanResult<CatalogPartitionField> {
        match expr {
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: None,
                is_metadata_column: false,
            } => {
                let name: Vec<String> = name.into();
                Ok(CatalogPartitionField {
                    column: name.join("."),
                    transform: None,
                })
            }
            spec::Expr::UnresolvedFunction(f) => resolve_partition_transform_function(f),
            _ => Err(PlanError::invalid(
                "partitioning column must be a column reference or transform function",
            )),
        }
    }

    /// Resolves partition expressions into catalog partition fields for a write.
    pub(super) fn resolve_write_partition_by_expressions(
        &self,
        partition_by: Vec<spec::Expr>,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        partition_by
            .into_iter()
            .map(|x| self.resolve_partition_by_expression(x))
            .collect()
    }

    fn resolve_write_bucket_by(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
    ) -> PlanResult<Option<BucketBy>> {
        Ok(bucket_by.map(|x| {
            let spec::SaveBucketBy {
                bucket_column_names,
                num_buckets,
            } = x;
            BucketBy {
                columns: bucket_column_names.into_iter().map(|x| x.into()).collect(),
                num_buckets,
            }
        }))
    }

    fn has_truthy_option(options: &[OptionLayer], keys: &[&str]) -> bool {
        options.iter().rev().any(|layer| match layer {
            OptionLayer::OptionList { items } | OptionLayer::TablePropertyList { items } => {
                items.iter().any(|(key, value)| {
                    keys.iter().any(|k| key.eq_ignore_ascii_case(k))
                        && value.eq_ignore_ascii_case("true")
                })
            }
            _ => false,
        })
    }
}

/// Whether an option of the write, which goes before the session's setting, says to overwrite only
/// the partitions that it has rows for.
fn partition_overwrite_option(options: &[Vec<(String, String)>]) -> PlanResult<Option<bool>> {
    let mut items = options.iter().rev().flatten();
    let Some((key, mode)) = items.find(|(key, _)| key.eq_ignore_ascii_case(OVERWRITE_MODE)) else {
        return Ok(None);
    };
    match mode.to_ascii_lowercase().as_str() {
        "dynamic" => Ok(Some(true)),
        "static" => Ok(Some(false)),
        _ => Err(PlanError::invalid(format!(
            "invalid {key}: {mode}, expected static or dynamic"
        ))),
    }
}

fn resolve_partition_transform_function(
    func: spec::UnresolvedFunction,
) -> PlanResult<CatalogPartitionField> {
    let function_name: Vec<String> = func.function_name.into();
    let function_name = function_name.one()?;
    let function_name_lower = function_name.to_lowercase();

    match function_name_lower.as_str() {
        "years" | "months" | "days" | "hours" => {
            let transform = match function_name_lower.as_str() {
                "years" => PartitionTransform::Year,
                "months" => PartitionTransform::Month,
                "days" => PartitionTransform::Day,
                "hours" => PartitionTransform::Hour,
                _ => unreachable!(),
            };
            let column = extract_partition_column_from_args(&func.arguments, 0)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(transform),
            })
        }
        "bucket" => {
            let num_buckets = extract_partition_int_arg(&func.arguments, 0, "bucket count")?;
            let column = extract_partition_column_from_args(&func.arguments, 1)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(PartitionTransform::Bucket(num_buckets)),
            })
        }
        "truncate" => {
            let (column, width) = extract_partition_truncate_args(&func.arguments)?;
            Ok(CatalogPartitionField {
                column,
                transform: Some(PartitionTransform::Truncate(width)),
            })
        }
        _ => Err(PlanError::invalid(format!(
            "unsupported partition transform function: {function_name}"
        ))),
    }
}

fn extract_partition_truncate_args(args: &[spec::Expr]) -> PlanResult<(String, u32)> {
    if let (Ok(column), Ok(width)) = (
        extract_partition_column_from_args(args, 0),
        extract_partition_int_arg(args, 1, "truncate width"),
    ) {
        return Ok((column, width));
    }
    if let (Ok(width), Ok(column)) = (
        extract_partition_int_arg(args, 0, "truncate width"),
        extract_partition_column_from_args(args, 1),
    ) {
        return Ok((column, width));
    }
    Err(PlanError::invalid(
        "truncate() expects a column reference and an integer literal width",
    ))
}

fn extract_partition_column_from_args(args: &[spec::Expr], index: usize) -> PlanResult<String> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "partition transform function requires argument at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            let name: Vec<String> = name.clone().into();
            Ok(name.join("."))
        }
        _ => Err(PlanError::invalid(
            "partition transform function argument must be a column reference",
        )),
    }
}

fn extract_partition_int_arg(
    args: &[spec::Expr],
    index: usize,
    description: &str,
) -> PlanResult<u32> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "partition transform function requires {description} at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::Literal(lit) => match lit {
            spec::Literal::Int8 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int16 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int32 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::UInt8 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt16 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt32 { value: Some(v) } => Ok(*v),
            spec::Literal::UInt64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must fit in a 32-bit integer"))
            }),
            _ => Err(PlanError::invalid(format!(
                "{description} must be an integer literal"
            ))),
        },
        _ => Err(PlanError::invalid(format!(
            "{description} must be an integer literal"
        ))),
    }
}

pub(super) struct TableInfo {
    /// The table's name, quoted as in Spark's error messages.
    pub(super) name: String,
    pub(super) lakehouse_table: Option<LakehouseExecutionContext>,
    pub(super) columns: Vec<TableColumnStatus>,
    pub(super) default_values: HashMap<String, ScalarValue>,
    pub(super) location: Option<String>,
    pub(super) format: String,
    pub(super) partition_by: Vec<CatalogPartitionField>,
    pub(super) sort_by: Vec<CatalogTableSort>,
    pub(super) bucket_by: Option<CatalogTableBucketBy>,
    pub(super) properties: Vec<(String, String)>,
}

impl TableInfo {
    fn has_column_default(&self, column: &TableColumnStatus) -> bool {
        column.default.is_some() || self.default_values.contains_key(&column.name)
    }

    fn column_is_omittable(
        &self,
        column: &TableColumnStatus,
        column_match: &WriteColumnMatch,
    ) -> bool {
        column.generated_always_as.is_some()
            || self.has_column_default(column)
            || column.identity.is_some()
            || (self.format.eq_ignore_ascii_case("iceberg")
                && column.nullable
                && !matches!(column_match, WriteColumnMatch::ByPosition))
    }

    pub(super) fn schema(&self) -> Schema {
        let fields = self
            .columns
            .iter()
            .map(|col| col.field())
            .collect::<Vec<_>>();
        Schema::new(fields)
    }

    fn validate_write_info(
        &self,
        table: &spec::ObjectName,
        format: &str,
        info: &SinkInfo,
    ) -> PlanResult<()> {
        if let Some(location) = &self.location
            && let Some(path) = find_path_in_options(&info.options)
            && !self.format.eq_ignore_ascii_case("iceberg")
            && !is_same_location(location, &path)
        {
            return Err(PlanError::analysis(format!(
                "The location of the existing table {} is `{location}`. It doesn't match the \
                 specified location `{path}`.",
                quoted_name(table.parts())
            )));
        }
        if !self.format.eq_ignore_ascii_case("iceberg")
            && !self.is_empty_or_equivalent_partitioning(&info.partition_by)
        {
            return Err(PlanError::invalid(
                "cannot specify a different partitioning when writing to an existing table",
            ));
        }
        if !self.is_empty_or_equivalent_bucketing(&info.bucket_by, &info.sort_order) {
            return Err(PlanError::invalid(
                "cannot specify a different bucketing when writing to an existing table",
            ));
        }
        if !format.is_empty() && !format.eq_ignore_ascii_case(&self.format) {
            return Err(PlanError::invalid(format!(
                "the format '{}' does not match the table data source format '{}'",
                format, self.format
            )));
        }
        Ok(())
    }

    fn is_empty_or_equivalent_partitioning(&self, partition_by: &[CatalogPartitionField]) -> bool {
        partition_by.is_empty()
            || (partition_by.len() == self.partition_by.len()
                && partition_by
                    .iter()
                    .zip(self.partition_by.iter())
                    .all(|(a, b)| Self::partition_fields_match(a, b)))
    }

    fn partition_fields_match(a: &CatalogPartitionField, b: &CatalogPartitionField) -> bool {
        fn normalize_transform(
            transform: Option<PartitionTransform>,
        ) -> Option<PartitionTransform> {
            match transform {
                None | Some(PartitionTransform::Identity) => None,
                Some(transform) => Some(transform),
            }
        }

        a.column.eq_ignore_ascii_case(&b.column)
            && normalize_transform(a.transform) == normalize_transform(b.transform)
    }

    fn is_empty_or_equivalent_bucketing(
        &self,
        bucket_by: &Option<BucketBy>,
        sort_by: &[Sort],
    ) -> bool {
        let bucket_by_match = match (bucket_by, &self.bucket_by) {
            (None, _) => true,
            (Some(b1), Some(b2)) => {
                b1.num_buckets == b2.num_buckets
                    && b1.columns.len() == b2.columns.len()
                    && b1
                        .columns
                        .iter()
                        .zip(&b2.columns)
                        .all(|(a, b)| a.eq_ignore_ascii_case(b))
            }
            (Some(_), None) => false,
        };
        let sort_by_match = match (sort_by, self.sort_by.as_slice()) {
            ([], _) => true,
            (_, []) => false,
            (s1, s2) => {
                s1.len() == s2.len()
                    && s1.iter().zip(s2.iter()).all(|(a, b)| {
                        let Sort {
                            expr:
                                Expr::Column(Column {
                                    relation: _,
                                    name,
                                    spans: _,
                                }),
                            asc,
                            nulls_first,
                        } = a
                        else {
                            return false;
                        };
                        name.eq_ignore_ascii_case(&b.column)
                            && *asc == b.ascending
                            && *nulls_first == b.nulls_first
                    })
            }
        };
        bucket_by_match && sort_by_match
    }
}

/// Parses the SQL text of a generated column's expression.
pub(super) fn parse_generation_expr(gen_expr_str: &str) -> PlanResult<spec::Expr> {
    let ast_expr = lakeserve_sql_analyzer::parser::parse_expression(gen_expr_str).map_err(|e| {
        PlanError::invalid(format!(
            "failed to parse generation expression `{gen_expr_str}`: {e}"
        ))
    })?;
    lakeserve_sql_analyzer::expression::from_ast_expression(ast_expr).map_err(|e| {
        PlanError::invalid(format!(
            "failed to analyze generation expression `{gen_expr_str}`: {e}"
        ))
    })
}

/// The error of a command on a table that is not there.
pub(super) fn table_not_found(table: &spec::ObjectName) -> PlanError {
    PlanError::analysis(condition_message(
        "TABLE_OR_VIEW_NOT_FOUND",
        &[("relationName", &quoted_name(table.parts()))],
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;

    use super::*;

    fn catalog_column(name: &str) -> TableColumnStatus {
        TableColumnStatus {
            name: name.to_string(),
            data_type: DataType::Int64,
            type_metadata: Default::default(),
            nullable: true,
            comment: Some(format!("{name} comment")),
            default: None,
            generated_always_as: None,
            identity: None,
            is_partition: name == "orderdate",
            is_bucket: false,
            is_cluster: false,
        }
    }

    #[test]
    fn format_columns_keep_the_format_order_and_names() {
        let columns = ["shopid", "orderdate", "visits", "dropped"].map(catalog_column);
        let schema = Schema::new(
            ["ShopID", "OrderDate", "visits", "added"]
                .map(|name| Field::new(name, DataType::Int64, true))
                .to_vec(),
        );
        let columns = PlanResolver::merge_format_columns(Vec::from(columns), &schema);
        let names = columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>();
        assert_eq!(names, ["ShopID", "OrderDate", "visits", "added"]);
        assert_eq!(columns[0].comment.as_deref(), Some("shopid comment"));
        assert!(columns[1].is_partition);
        assert_eq!(columns[3].comment, None);
    }

    #[test]
    fn layout_columns_take_the_column_names() {
        let columns = ["ShopID", "OrderDate", "visits"].map(catalog_column);
        let mut partition_by = vec![CatalogPartitionField {
            column: "orderdate".to_string(),
            transform: Some(PartitionTransform::Day),
        }];
        let mut sort_by = vec![CatalogTableSort {
            column: "shopid".to_string(),
            ascending: true,
            nulls_first: true,
        }];
        let mut bucket_by = CatalogTableBucketBy {
            columns: vec!["shopid".to_string(), "visits".to_string()],
            num_buckets: 4,
        };
        PlanResolver::use_column_names(
            &columns,
            &mut partition_by,
            &mut sort_by,
            Some(&mut bucket_by),
        );
        assert_eq!(partition_by[0].column, "OrderDate");
        assert_eq!(sort_by[0].column, "ShopID");
        assert_eq!(bucket_by.columns, ["ShopID", "visits"]);
    }
}
