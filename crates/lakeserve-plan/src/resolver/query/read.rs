use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::catalog::TableFunctionArgs;
use datafusion::datasource::{TableProvider, provider_as_source, source_as_provider};
use datafusion_common::{DFSchema, ScalarValue, TableReference};
use datafusion_expr::{
    Expr, LogicalPlan, SubqueryAlias, TableScanBuilder, TableSource, UNNAMED_TABLE,
};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::lakehouse::TableAccessPurpose;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common::spec;
use lakeserve_common::storage_credentials::is_storage_option_key;
use lakeserve_common_datafusion::catalog::{LakehouseOperation, TableColumnStatus, TableKind};
use lakeserve_common_datafusion::column_metadata::with_column_comments;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::nesting::make_room_to_resolve;
use lakeserve_common_datafusion::rename::logical_plan::{
    rename_logical_plan, rename_logical_plan_reusing_projection,
};
use lakeserve_common_datafusion::rename::table_provider::RenameTableProvider;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_source::datasource::{
    DataSource, DataSourceRegistry, FileSample, OptionLayer, SourceInfo,
};
use lakeserve_source::lakerelation::{
    LakeRelationAccess, LakeRelationResolution, LakeRelationTimeTravel,
};
use lakeserve_sql_analyzer::data_type::from_ast_data_type;
use lakeserve_sql_analyzer::parser::parse_data_type;
use rand::{RngExt, rng};

use super::lookahead::Mentions;
use super::recursion::invalid_recursive_cte;
use super::sample::SAMPLE_ROUNDING_EPSILON;
use crate::error::{PlanError, PlanResult};
use crate::function::argument_count::check_argument_count;
use crate::function::{get_built_in_table_function, is_built_in_generator_function};
use crate::resolver::PlanResolver;
use crate::resolver::inputs::{FileRead, TableRead};
use crate::resolver::state::PlanResolverState;

/// The table functions that read files, as DuckDB names them, and the data source each reads;
/// `read_files` reads the one its `format` argument or its files' extension names.
const FILE_READ_FUNCTIONS: [(&str, Option<&str>); 7] = [
    ("read_files", None),
    ("read_parquet", Some("parquet")),
    ("read_csv", Some("csv")),
    ("read_json", Some("json")),
    ("read_avro", Some("avro")),
    ("read_xml", Some("xml")),
    ("read_iceberg", Some("iceberg")),
];

/// A table to read, whose schema has `own` columns of its own and then its metadata columns.
pub(super) struct TableColumns {
    source: Arc<dyn TableSource>,
    own: usize,
}

impl From<Arc<dyn TableSource>> for TableColumns {
    fn from(source: Arc<dyn TableSource>) -> Self {
        let own = source.schema().fields().len();
        Self { source, own }
    }
}

impl TableColumns {
    pub(super) fn source(&self) -> &Arc<dyn TableSource> {
        &self.source
    }

    pub(super) fn own(&self) -> usize {
        self.own
    }
}

/// Whether `name` is that of a table function that reads files.
pub(crate) fn is_file_read_function(name: &spec::ObjectName) -> bool {
    matches!(name.parts(), [name] if FILE_READ_FUNCTIONS
        .iter()
        .any(|(function, _)| name.as_ref().eq_ignore_ascii_case(function)))
}

/// The data source that the extension of `path`, a file or a glob, names, and whether it is
/// `.tsv`, which CSV reads with tabs; a compression suffix such as `.gz` is passed over.
fn file_format_of_path(path: &str) -> Option<(&'static str, bool)> {
    // A URL's query and fragment, as in `https://host/data.csv?raw=true`, are not its name.
    let path = match path.contains("://") {
        true => path.split(['?', '#']).next()?,
        false => path,
    };
    let name = path.trim_end_matches('/').rsplit('/').next()?;
    let mut parts = name.rsplit('.');
    let mut extension = parts.next()?.to_ascii_lowercase();
    if matches!(
        extension.as_str(),
        "gz" | "gzip" | "bz2" | "xz" | "zst" | "zstd" | "lz4" | "snappy"
    ) {
        extension = parts.next()?.to_ascii_lowercase();
    }
    // A name without a dot has no extension.
    parts.next()?;
    Some(match extension.as_str() {
        "parquet" | "pq" => ("parquet", false),
        "csv" => ("csv", false),
        "tsv" => ("csv", true),
        "json" | "jsonl" | "ndjson" => ("json", false),
        "avro" => ("avro", false),
        "xml" => ("xml", false),
        "arrow" | "feather" | "ipc" => ("arrow", false),
        "txt" | "text" | "log" => ("text", false),
        _ => return None,
    })
}

/// Whether `path`, on the local file system, names nothing: a file or directory that does not
/// exist, or a glob whose directory before its first pattern does not. A file read takes a
/// missing path for an empty directory, as an S3 prefix may be; a misspelled local path is
/// better told.
fn is_missing_local_path(path: &str) -> bool {
    let local = match path.strip_prefix("file://") {
        Some(local) => local,
        None if path.contains("://") => return false,
        None => path,
    };
    let fixed = match local.find(['*', '?', '[', '{']) {
        Some(glob) => match local[..glob].rfind('/') {
            Some(slash) => &local[..=slash],
            None => ".",
        },
        None => local,
    };
    !std::path::Path::new(fixed).exists()
}

impl PlanResolver<'_> {
    // Catalog and data-source reads can suspend on metadata I/O. A boxed read
    // keeps its state out of the recursive frames for the nodes above it.
    #[async_recursion::async_recursion]
    pub(super) async fn resolve_query_read(
        &self,
        read_type: spec::ReadType,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        match read_type {
            spec::ReadType::NamedTable(table) => {
                self.resolve_query_read_named_table(*table, state).await
            }
            spec::ReadType::Udtf(udtf) => self.resolve_query_read_udtf(*udtf, state).await,
            spec::ReadType::DataSource(source) => {
                self.resolve_query_read_data_source(*source, state).await
            }
            spec::ReadType::DynamicTable(table) => {
                self.resolve_query_read_dynamic_table(*table, state).await
            }
        }
    }

    /// Resolves a named table or view reference into a logical plan node.
    /// Looks up the name in the catalog and produces the appropriate plan
    /// depending on whether it's a table, view, or temporary view.
    pub(in crate::resolver) async fn resolve_query_read_named_table(
        &self,
        table: spec::ReadNamedTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadNamedTable {
            name,
            temporal,
            mut sample,
            options,
        } = table;

        // Check if the name is in the form `<format>.<path>` where `<format>` is a
        // registered data source. In that case, treat it as a direct data source read.
        if let [format, path] = name.parts() {
            let format = format.as_ref().to_ascii_lowercase();
            let registry = self.ctx.extension::<DataSourceRegistry>()?;
            if registry.get_data_source(&format).is_ok() {
                let temporal_options = self
                    .resolve_time_travel_options(&format, temporal, state)
                    .await?;
                let source = spec::ReadDataSource {
                    format: Some(format),
                    schema: None,
                    options: options.into_iter().chain(temporal_options).collect(),
                    paths: vec![path.as_ref().to_string()],
                    predicates: vec![],
                };
                let file_sample = match sample.take_if(|sample| sample.system) {
                    Some(sample) => Some(self.resolve_file_sample(sample, state).await?),
                    None => None,
                };
                let plan = self
                    .resolve_query_read_data_source_sampled(source, file_sample, state)
                    .await?;
                return if let Some(table_sample) = sample {
                    self.apply_table_sample(plan, table_sample, state).await
                } else {
                    Ok(plan)
                };
            }
        }

        let table_reference = self.resolve_table_reference(&name);
        if let Ok(table_reference) = &table_reference
            && let Some(cte) = state.get_cte(&self.cte_name(table_reference))
        {
            if temporal.is_some() {
                return Err(PlanError::unsupported(
                    "SQL time travel is not supported for CTEs",
                ));
            }
            if cte.is_undefined() {
                return Err(invalid_recursive_cte());
            }
            let mut plan = cte.reference_plan();
            if let Some(names) = cte.renew_reference(state)? {
                plan = rename_logical_plan_reusing_projection(plan, &names)?;
                state.register_missing_input_boundary(&plan);
            }
            return if let Some(table_sample) = sample {
                self.apply_table_sample(plan, table_sample, state).await
            } else {
                Ok(plan)
            };
        }

        let reference: Vec<String> = name.clone().into();
        // A sample of rows is taken of what the read gives, one of files is a part of it.
        let view_read = state.view_reads.is_some().then(|| {
            let sample = sample.clone().filter(|sample| sample.system);
            (temporal.clone(), sample, options.clone())
        });
        let manager = self.ctx.extension::<CatalogManager>()?;
        let data_source_registry = self.ctx.extension::<DataSourceRegistry>()?;
        // A read that names the snapshot it reads says what data it reads: the session reads
        // the table as its catalog has it, which may have snapshots that a state held of the
        // table lacks.
        let max_staleness = match temporal {
            Some(_) => state.max_staleness().map(|_| std::time::Duration::ZERO),
            None => state.max_staleness(),
        };
        let version = match &temporal {
            Some(spec::TableTemporal::Version { value }) => Some(
                self.evaluate_time_travel_version_for_iceberg(value.clone(), state)
                    .await?,
            ),
            _ => None,
        };
        let snapshot_id = match &version {
            Some(super::time_travel::IcebergVersionAsOf::SnapshotId(id)) => Some(*id),
            _ => None,
        };
        // A format-owned relation and its base table must use the same catalog entry,
        // whichever is read first. Explicit time travel selects its own version.
        let lookup = async |state: &mut PlanResolverState, name: &[String]| {
            if temporal.is_some() {
                return manager
                    .get_table_or_view_for_snapshot(name, snapshot_id, max_staleness)
                    .await
                    .map(Arc::new);
            }
            if let Some(status) = state.pinned_table_status(name) {
                return Ok(status);
            }
            let status = match state.catalog_entries.remove(name) {
                Some(status) => status?,
                None => {
                    manager
                        .get_table_or_view_for_snapshot(name, None, max_staleness)
                        .await?
                }
            };
            Ok(state.pin_table_status(name, status))
        };
        let status = lookup(state, &reference).await;
        let mut selected = vec![];
        let (status, catalog_reference, lake_relation) = match status {
            Ok(status) => (status, reference.clone(), None),
            // A catalog without nested namespaces may fail the request for
            // `database.table.relation` instead of finding no such table.
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_))
            | Err(error @ CatalogError::External(_)) => {
                let Some((candidate_name, base_reference)) = reference.split_last() else {
                    return Err(error.into());
                };
                if base_reference.is_empty() {
                    return Err(error.into());
                }
                // A base that names no table, such as `catalog.database` left by
                // `catalog.database.table`, is not a lake relation either: the error of the
                // full name is the one to report.
                let Ok(base_status) = lookup(state, base_reference).await else {
                    return Err(error.into());
                };
                let TableKind::Table { format, .. } = &base_status.kind else {
                    return Err(error.into());
                };
                let Some(lake_source) =
                    data_source_registry.get_lake_source_if_supported(format)?
                else {
                    return Err(error.into());
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return Err(error.into());
                };
                match relation_provider.resolve_relation(candidate_name) {
                    LakeRelationResolution::Unrecognized => return Err(error.into()),
                    LakeRelationResolution::Unsupported { reason } => {
                        return Err(PlanError::unsupported(reason));
                    }
                    LakeRelationResolution::Selected(_) if temporal.is_some() => {
                        return Err(PlanError::analysis(format!(
                            "Cannot do time-travel based on both table identifier and AS OF: {candidate_name}"
                        )));
                    }
                    LakeRelationResolution::Selected(selection) => {
                        selected = selection.read_options;
                        (base_status, base_reference.to_vec(), None)
                    }
                    LakeRelationResolution::Supported(relation) => (
                        base_status,
                        base_reference.to_vec(),
                        Some((relation_provider, relation)),
                    ),
                }
            }
            Err(error) => return Err(error.into()),
        };
        let table_reference = match table_reference {
            Ok(table_reference) => table_reference,
            Err(_) if lake_relation.is_some() || !selected.is_empty() => {
                state.register_relation_name(reference.clone())
            }
            Err(error) => return Err(error),
        };
        // What a catalog has under a name may change at any time: a read of a table is recorded
        // where its source is made, to be asked again. Nothing else is.
        let recorded = matches!(status.kind, TableKind::Table { .. })
            && lake_relation.is_none()
            && selected.is_empty()
            && temporal.is_none()
            && sample.is_none();
        if let Some(inputs) = &mut state.inputs {
            inputs.others |= !recorded;
        }
        let plan = match &status.kind {
            TableKind::Table {
                columns,
                comment: _,
                constraints,
                format,
                location,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                is_external: _,
            } => {
                if let Some((_, relation)) = lake_relation.as_ref()
                    && relation.time_travel() == LakeRelationTimeTravel::Unsupported
                    && temporal.is_some()
                {
                    return Err(PlanError::unsupported(format!(
                        "SQL time travel is not supported for lake relation '{}'",
                        relation.name()
                    )));
                }
                let schema = Schema::new(columns.iter().map(|x| x.field()).collect::<Vec<_>>());
                let constraints =
                    self.resolve_catalog_table_constraints(constraints.clone(), &schema)?;
                let temporal_options = match version {
                    Some(version) if format.eq_ignore_ascii_case("iceberg") => version.options(),
                    _ => {
                        self.resolve_time_travel_options(format, temporal, state)
                            .await?
                    }
                };
                let asked = state.inputs.is_some().then(|| spec::ReadNamedTable {
                    name,
                    temporal: None,
                    sample: None,
                    options: options.clone(),
                });
                // TODO: detect duplicated keys in each set of options
                let options = (self.session_options(format).into_iter())
                    .chain([
                        OptionLayer::TablePropertyList {
                            items: properties.clone(),
                        },
                        OptionLayer::OptionList { items: options },
                        OptionLayer::OptionList {
                            items: temporal_options,
                        },
                        OptionLayer::OptionList { items: selected },
                    ])
                    .collect::<Vec<_>>();
                let source_key = (catalog_reference.clone(), options.clone());
                let reads_lake_relation = lake_relation.is_some();
                let cached = match lake_relation {
                    None => state.get_table_source(&source_key),
                    Some(_) => None,
                };
                let table_source = match cached {
                    Some(table_source) => table_source,
                    None => {
                        // Derive the scan context from the bound version. Access is still
                        // authorized separately for each relation and its access purpose.
                        let resolved = manager
                            .resolve_lakehouse_table_status(
                                &catalog_reference,
                                &status,
                                LakehouseOperation::Read,
                            )
                            .await?;
                        let purpose = match &lake_relation {
                            Some((_, relation)) => lake_relation_access_purpose(relation.access()),
                            None => TableAccessPurpose::DataRead,
                        };
                        let lakehouse_table = self
                            .begin_table_access(&catalog_reference, &resolved.execution, purpose)
                            .await?;
                        let info = SourceInfo {
                            paths: location.iter().cloned().collect(),
                            lakehouse_table: Some(lakehouse_table),
                            schema: Some(schema),
                            constraints,
                            partition_by: partition_by
                                .iter()
                                .map(|field| field.column.clone())
                                .collect(),
                            bucket_by: bucket_by.clone().map(|x| x.into()),
                            sort_order: sort_by.iter().cloned().map(|x| x.into()).collect(),
                            options,
                            settings: self.read_settings(),
                        };
                        match lake_relation {
                            Some((relation_provider, relation)) => {
                                relation_provider
                                    .create_relation(&self.ctx.state(), info, relation)
                                    .await?
                            }
                            None => {
                                let table_source = data_source_registry
                                    .get_data_source(format)?
                                    .create_source(&self.ctx.state(), info)
                                    .await?;
                                state.insert_table_source(source_key, Arc::clone(&table_source));
                                if let (Some(inputs), Some(asked)) = (&mut state.inputs, asked) {
                                    let source = Arc::clone(&table_source);
                                    inputs.tables.push(TableRead::new(
                                        format.clone(),
                                        asked,
                                        location.as_deref(),
                                        source,
                                    ));
                                }
                                table_source
                            }
                        }
                    }
                };
                // `TABLESAMPLE SYSTEM` samples the table's files where the scan lists them.
                let table_source = match sample.take_if(|sample| sample.system) {
                    Some(sample) if !reads_lake_relation => {
                        let file_sample = self.resolve_file_sample(sample, state).await?;
                        data_source_registry
                            .get_data_source(format)?
                            .sample_files(&table_source, file_sample)
                            .ok_or_else(table_sample_system_no_scan)?
                    }
                    Some(_) => return Err(table_sample_system_no_scan()),
                    None => table_source,
                };
                let data_source = data_source_registry.get_data_source(format)?;
                let table_source =
                    self.with_metadata_columns(data_source.as_ref(), table_source, state)?;
                if let Some((temporal, sample, options)) = view_read {
                    let base = manager.resolve_fully_qualified_object_name(&catalog_reference)?;
                    let relation = reference.iter().skip(catalog_reference.len());
                    let name = base
                        .into_iter()
                        .chain(relation.cloned())
                        .collect::<Vec<_>>();
                    let read = || {
                        spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                            name: name.into(),
                            temporal,
                            sample,
                            options,
                        }))
                    };
                    let table = Some(catalog_reference.as_slice());
                    self.record_view_read(read, table, &table_source, state)?;
                }
                self.resolve_table_source_with_rename(
                    table_source,
                    table_reference,
                    None,
                    vec![],
                    None,
                    state,
                )?
            }
            TableKind::View {
                definition,
                columns,
                comment: _,
                properties: _,
            } => {
                if temporal.is_some() {
                    return Err(PlanError::unsupported(
                        "SQL time travel is not supported for views",
                    ));
                }
                self.resolve_table_view(
                    definition.clone(),
                    columns.clone(),
                    table_reference.clone(),
                    state,
                )
                .await?
            }
            TableKind::TemporaryView { plan: view, .. }
            | TableKind::GlobalTemporaryView { plan: view, .. } => {
                if temporal.is_some() {
                    return Err(PlanError::unsupported(
                        "SQL time travel is not supported for temporary views",
                    ));
                }
                make_room_to_resolve(view.plan()).await?;
                let plan = self.resolve_stored_view(&status, view, state).await?;
                let names = state.register_fields(plan.schema().inner().fields());
                for (name, columns) in names.iter().zip(view.plan_columns()) {
                    state.add_plan_columns(name, columns.clone())?;
                }
                let plan = rename_logical_plan(plan, &names)?;
                // The stored plan's internal field IDs belong to another resolver
                // state. Missing-reference recovery must see only the fresh output.
                state.register_missing_input_boundary(&plan);
                plan
            }
        };

        if let Some(table_sample) = sample {
            self.apply_table_sample(plan, table_sample, state).await
        } else {
            Ok(plan)
        }
    }

    pub(super) async fn resolve_query_read_dynamic_table(
        &self,
        table: spec::ReadDynamicTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDynamicTable {
            name,
            sample,
            options,
        } = table;
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(name, &schema, state).await?;
        let name_str = self.evaluate_identifier_expr(resolved)?;
        let name = lakeserve_sql_analyzer::expression::from_ast_object_name(
            lakeserve_sql_analyzer::parser::parse_object_name(&name_str)?,
        )?;
        self.resolve_query_read_named_table(
            spec::ReadNamedTable {
                name,
                temporal: None,
                sample,
                options,
            },
            state,
        )
        .await
    }

    /// Resolves a persistent view by re-parsing its SQL definition into a logical plan.
    async fn resolve_table_view(
        &self,
        definition: String,
        columns: Vec<TableColumnStatus>,
        table_reference: TableReference,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let ast = lakeserve_sql_analyzer::parser::parse_one_statement(&definition)?;
        let spec_plan = lakeserve_sql_analyzer::statement::from_ast_statement(ast)?;
        let plan = match spec_plan {
            spec::Plan::Query(query_plan) => {
                let mut scope = state.enter_own_scope();
                self.resolve_stored_query(query_plan, scope.state()).await?
            }
            _ => {
                return Err(PlanError::invalid("view definition must be a query"));
            }
        };
        let plan =
            LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(plan), table_reference)?);
        if columns.is_empty() {
            Ok(plan)
        } else {
            let names = state.register_field_names(columns.iter().map(|c| &c.name));
            let plan = rename_logical_plan(plan, &names)?;
            let comments = columns.into_iter().map(|column| column.comment);
            let plan = with_column_comments(plan, &comments.collect::<Vec<_>>())?;
            // Spark renames view columns below the view's alias, so missing-reference
            // recovery must not see the definition's column names under this output.
            state.register_missing_input_boundary(&plan);
            Ok(plan)
        }
    }

    /// Resolves the query of a view or a function, which the statement does not show.
    pub(in crate::resolver) async fn resolve_stored_query(
        &self,
        query: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mentions = Mentions::of(&query);
        state.mention_metadata_columns(mentions.metadata_columns());
        self.look_up_tables_ahead(mentions, state).await;
        self.resolve_query_plan(query, state).await
    }

    /// Apply TABLESAMPLE clause to a LogicalPlan
    pub(super) async fn apply_table_sample(
        &self,
        plan: LogicalPlan,
        table_sample: spec::TableSample,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableSample {
            method,
            seed,
            system,
        } = table_sample;
        // A `TABLESAMPLE SYSTEM` of a table's files is resolved where the table's source is.
        if system {
            return Err(table_sample_system_no_scan());
        }

        let (lower_bound, upper_bound) = match method {
            spec::TableSampleMethod::Percent { value } => {
                (0.0, self.resolve_sample_percent(*value, state).await?)
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            } => {
                let fraction = numerator as f64 / denominator as f64;
                if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
                    return Err(PlanError::invalid(format!(
                        "Sampling fraction ({fraction}) must be on interval [0, 1]"
                    )));
                }
                (0.0, fraction)
            }
        };

        let seed: i64 = seed.unwrap_or_else(|| {
            let mut r = rng();
            r.random::<i64>()
        });

        // TABLESAMPLE is without replacement
        Self::apply_sample_to_plan(plan, lower_bound, upper_bound, false, seed, state)
    }

    /// The file sample of a `TABLESAMPLE SYSTEM (p PERCENT)`, with a seed of its own: SYSTEM
    /// takes no `REPEATABLE` clause.
    async fn resolve_file_sample(
        &self,
        sample: spec::TableSample,
        state: &mut PlanResolverState,
    ) -> PlanResult<FileSample> {
        let spec::TableSampleMethod::Percent { value } = sample.method else {
            return Err(PlanError::internal(
                "TABLESAMPLE SYSTEM expects a percentage",
            ));
        };
        let fraction = self.resolve_sample_percent(*value, state).await?;
        Ok(FileSample::new(fraction.clamp(0.0, 1.0), rng().random()))
    }

    /// The fraction of a `TABLESAMPLE (p PERCENT)`, on [0, 1].
    async fn resolve_sample_percent(
        &self,
        value: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<f64> {
        let percent = self.evaluate_sample_expr_to_f64(value, state).await?;
        let fraction = percent / 100.0;
        if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
            return Err(PlanError::invalid(format!(
                "Sampling fraction ({fraction}) must be on interval [0, 1]"
            )));
        }
        Ok(fraction)
    }

    /// Evaluate a sample expression to get a float value.
    /// Resolves the spec expression using an empty schema and uses [LiteralEvaluator]
    /// to support constant expressions beyond literals.
    async fn evaluate_sample_expr_to_f64(
        &self,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<f64> {
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(expr, &schema, state).await?;
        let cast_expr = Expr::Cast(datafusion_expr::expr::Cast::new(
            Box::new(resolved),
            DataType::Float64,
        ));
        let evaluator = LiteralEvaluator::new();
        let scalar = evaluator
            .evaluate(&cast_expr)
            .map_err(|e| PlanError::invalid(e.to_string()))?;
        match scalar {
            ScalarValue::Float64(Some(v)) => Ok(v),
            _ => Err(PlanError::invalid(
                "TABLESAMPLE requires a numeric expression",
            )),
        }
    }

    pub(super) async fn resolve_query_read_udtf(
        &self,
        udtf: spec::ReadUdtf,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;
        let spec::ReadUdtf {
            name,
            arguments,
            named_arguments,
            options,
        } = udtf;
        if !options.is_empty() {
            return Err(PlanError::todo("ReadType::UDTF options"));
        }
        let Ok(function_name) = <Vec<String>>::from(name).one() else {
            return Err(PlanError::unsupported("qualified table function name"));
        };
        let manager = self.ctx.extension::<CatalogManager>()?;
        if let Some(function) = manager.sql_function(&function_name)? {
            let named = (named_arguments.into_iter())
                .map(|(name, argument)| (name.into(), argument))
                .collect();
            return self
                .resolve_sql_table_function(&function, arguments, named, state)
                .await;
        }
        let canonical_function_name = function_name.to_ascii_lowercase();
        // A table function that the session registered, such as a Python UDTF, keeps its name.
        if let Some((_, format)) = FILE_READ_FUNCTIONS
            .iter()
            .find(|(name, _)| *name == canonical_function_name)
            && self.ctx.table_function(&canonical_function_name).is_err()
        {
            return self
                .resolve_query_read_files(
                    &function_name,
                    *format,
                    arguments,
                    named_arguments,
                    state,
                )
                .await;
        }
        if is_built_in_generator_function(&canonical_function_name) {
            let expr = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(function_name),
                arguments,
                named_arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            self.resolve_query_project(None, vec![expr], None, state)
                .await
        } else if !named_arguments.is_empty() {
            Err(PlanError::analysis(format!(
                "[NAMED_PARAMETERS_NOT_SUPPORTED] Named parameters are not supported for function `{function_name}`; please retry the query with positional arguments to the function call instead."
            )))
        } else {
            let schema = Arc::new(DFSchema::empty());
            let arguments = self.resolve_expressions(arguments, &schema, state).await?;
            check_argument_count(&canonical_function_name, arguments.len())?;
            let table_function = match self.ctx.table_function(&canonical_function_name) {
                Ok(f) => f,
                _ => match get_built_in_table_function(&canonical_function_name) {
                    Ok(f) => f,
                    _ => {
                        return Err(PlanError::condition(
                            "UNRESOLVABLE_TABLE_VALUED_FUNCTION",
                            &[("name", &quoted_name(&[&function_name]))],
                        ));
                    }
                },
            };
            let session_state = self.ctx.state();
            let table_provider = table_function.create_table_provider_with_args(
                TableFunctionArgs::new(&arguments, &session_state),
            )?;
            self.resolve_table_provider_with_rename(
                table_provider,
                function_name,
                None,
                vec![],
                None,
                state,
            )
        }
    }

    /// A read of the files that the string arguments of the table function `function_name` name,
    /// such as `read_parquet('data/*.parquet')`, in `format`, or else the format that the
    /// `format` argument or the first path's extension names. The `schema` argument has the columns,
    /// such as `'a INT, b STRING'`. The other named arguments are the data source's options; CSV reads the first line as the header and infers the column types
    /// unless they say otherwise, and a `.tsv` file is read as CSV separated by tabs.
    async fn resolve_query_read_files(
        &self,
        function_name: &str,
        format: Option<&str>,
        arguments: Vec<spec::Expr>,
        named_arguments: Vec<(spec::Identifier, spec::Expr)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut paths = Vec::with_capacity(arguments.len());
        for argument in arguments {
            paths.push(
                self.evaluate_string_argument(function_name, argument, state)
                    .await?,
            );
        }
        let Some(first) = paths.first() else {
            return Err(PlanError::invalid(format!(
                "{function_name} takes the paths of the files to read"
            )));
        };
        if let Some(missing) = paths.iter().find(|path| is_missing_local_path(path)) {
            return Err(PlanError::analysis(condition_message(
                "PATH_NOT_FOUND",
                &[("path", missing)],
            )));
        }
        let extension = file_format_of_path(first);
        let mut format = format.map(str::to_string);
        let mut schema = None;
        let mut options: Vec<(String, String)> = Vec::new();
        for (name, value) in named_arguments {
            let name = String::from(name);
            let value = self
                .evaluate_string_argument(function_name, value, state)
                .await?;
            if name.eq_ignore_ascii_case("format") {
                if format.is_some() {
                    return Err(PlanError::invalid(format!(
                        "{function_name} reads one format; use read_files to name another"
                    )));
                }
                format = Some(value.to_ascii_lowercase());
            } else if name.eq_ignore_ascii_case("schema") {
                // The names and types of columns, or a struct of them.
                let columns = parse_data_type(&value)
                    .or_else(|_| parse_data_type(&format!("STRUCT<{value}>")))?;
                schema = Some(from_ast_data_type(columns)?.into_schema("value", true));
            } else {
                options.push((name, value));
            }
        }
        let format = match format.or_else(|| extension.map(|(format, _)| format.to_string())) {
            Some(format) => format,
            None => {
                return Err(PlanError::invalid(format!(
                    "cannot tell the format of '{first}' from its name: pass it, as in \
                     read_files('{first}', format => 'parquet')"
                )));
            }
        };
        let has = |options: &[(String, String)], keys: &[&str]| {
            options
                .iter()
                .any(|(key, _)| keys.iter().any(|k| key.eq_ignore_ascii_case(k)))
        };
        if format == "csv" {
            if !has(&options, &["header"]) {
                options.push(("header".to_string(), "true".to_string()));
            }
            if !has(&options, &["inferSchema", "infer_schema"]) {
                options.push(("inferSchema".to_string(), "true".to_string()));
            }
            if extension.is_some_and(|(_, tsv)| tsv) && !has(&options, &["sep", "delimiter"]) {
                options.push(("sep".to_string(), "\t".to_string()));
            }
        }
        let source = spec::ReadDataSource {
            format: Some(format),
            schema,
            options,
            paths,
            predicates: vec![],
        };
        self.resolve_query_read_data_source(source, state).await
    }

    /// The value of the argument `expr` of `function_name` as text: a constant, such as a string,
    /// a number or a boolean.
    async fn evaluate_string_argument(
        &self,
        function_name: &str,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<String> {
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(expr, &schema, state).await?;
        let cast = Expr::Cast(datafusion_expr::expr::Cast::new(
            Box::new(resolved),
            DataType::Utf8,
        ));
        match LiteralEvaluator::new().evaluate(&cast) {
            Ok(ScalarValue::Utf8(Some(value))) => Ok(value),
            _ => Err(PlanError::invalid(format!(
                "the arguments of {function_name} must be constants, such as strings"
            ))),
        }
    }

    pub(super) async fn resolve_query_read_data_source(
        &self,
        source: spec::ReadDataSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.resolve_query_read_data_source_sampled(source, None, state)
            .await
    }

    /// A read of a data source, of only the files that `file_sample` keeps if there is one.
    async fn resolve_query_read_data_source_sampled(
        &self,
        source: spec::ReadDataSource,
        file_sample: Option<FileSample>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDataSource {
            format,
            schema,
            options,
            paths,
            predicates,
        } = source;
        if !predicates.is_empty() {
            return Err(PlanError::todo("data source predicates"));
        }
        let format = format.unwrap_or_else(|| self.config.default_table_file_format.clone());
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        // A read of files lists them when it runs, while one of a table format reads the state of
        // the table that its source found. A source with storage credentials of its own stays, as
        // it has the only connection that uses them.
        let view_read = (state.view_reads.is_some()
            && file_sample.is_none()
            && !options.iter().any(|(key, _)| is_storage_option_key(key))
            && registry.get_lake_source_if_supported(&format)?.is_some())
        .then(|| spec::ReadDataSource {
            format: Some(format.clone()),
            schema: schema.clone(),
            options: options.clone(),
            paths: paths.clone(),
            predicates: vec![],
        });
        // Only Iceberg reads use storage credentials; any other source would ignore them and
        // read with the server's own.
        if !format.eq_ignore_ascii_case("iceberg")
            && let Some((key, _)) = options.iter().find(|(key, _)| is_storage_option_key(key))
        {
            return Err(PlanError::invalid(format!(
                "storage option '{key}' is supported only for Iceberg reads, not {format}"
            )));
        }
        let schema = match schema {
            Some(schema) => Some(self.resolve_schema(schema, state)?),
            None => None,
        };
        let info = SourceInfo {
            paths,
            lakehouse_table: None,
            schema,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            // TODO: detect duplicated keys in the set of options
            options: (self.session_options(&format).into_iter())
                .chain([OptionLayer::OptionList {
                    items: options.into_iter().collect(),
                }])
                .collect(),
            settings: self.read_settings(),
        };
        let data_source = registry.get_data_source(&format)?;
        let recorded = state.inputs.is_some().then(|| info.clone());
        let table_source = data_source.create_source(&self.ctx.state(), info).await?;
        if let (Some(inputs), Some(info)) = (&mut state.inputs, recorded) {
            inputs.others |= file_sample.is_some();
            let source = Arc::clone(&table_source);
            inputs.files.push(FileRead::new(format, info, source));
        }
        let table_source = match file_sample {
            Some(sample) => data_source
                .sample_files(&table_source, sample)
                .ok_or_else(table_sample_system_no_scan)?,
            None => table_source,
        };
        let table_source = self.with_metadata_columns(data_source.as_ref(), table_source, state)?;
        if let Some(read) = view_read {
            let read = || spec::ReadType::DataSource(Box::new(read));
            self.record_view_read(read, None, &table_source, state)?;
        }
        self.resolve_table_source_with_rename(
            table_source,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            state,
        )
    }

    pub(in crate::resolver) fn resolve_table_provider_with_rename(
        &self,
        table_provider: Arc<dyn TableProvider>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.resolve_table_source_with_rename(
            provider_as_source(table_provider),
            table_reference,
            projection,
            filters,
            fetch,
            state,
        )
    }

    /// The table of `data_source` with those of its metadata columns that the statement names.
    fn with_metadata_columns(
        &self,
        data_source: &dyn DataSource,
        table_source: Arc<dyn TableSource>,
        state: &mut PlanResolverState,
    ) -> PlanResult<TableColumns> {
        let names = state.metadata_columns();
        if names.is_empty() {
            return Ok(table_source.into());
        }
        let own = table_source.schema().fields().len();
        let source = data_source.with_metadata_columns(&table_source, names)?;
        // A kept plan is compared with the table as a read of its name gives it, without them.
        if source.schema().fields().len() > own
            && let Some(inputs) = &mut state.inputs
        {
            inputs.others = true;
        }
        Ok(TableColumns { source, own })
    }

    pub(super) fn resolve_table_source_with_rename(
        &self,
        table_source: impl Into<TableColumns>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let TableColumns {
            source: table_source,
            own,
        } = table_source.into();
        let schema = table_source.schema();

        let has_duplicates = {
            let mut seen = HashSet::new();
            schema.fields().iter().any(|f| !seen.insert(f.name()))
        };

        let table_source: Arc<dyn TableSource> = if has_duplicates {
            // Preserve existing behavior by wrapping the underlying TableProvider with renaming,
            // but only if this TableSource is DataFusion's DefaultTableSource.
            // TODO: support duplicate column names for other `TableSource` implementations
            let provider = source_as_provider(&table_source).map_err(|e| {
                PlanError::unsupported(format!(
                    "duplicate column names require DefaultTableSource-backed TableProvider: {e}"
                ))
            })?;
            let names = state.register_fields(schema.fields());
            provider_as_source(Arc::new(RenameTableProvider::try_new(provider, names)?))
        } else {
            table_source
        };

        let table_scan = LogicalPlan::TableScan(
            TableScanBuilder::new(table_reference, table_source)
                .with_projection(projection)
                .with_filters(filters)
                .with_fetch(fetch)
                .build()?,
        );

        if !has_duplicates {
            let names = (table_scan.schema().fields().iter().enumerate())
                .map(|(index, field)| match index < own {
                    true => state.register_field(field),
                    false => state.register_metadata_field_name(field.name()),
                })
                .collect::<Vec<_>>();
            let plan = rename_logical_plan(table_scan, &names)?;
            // Physical column names (including names such as "#0") are not
            // resolver field IDs. Only the renamed output is a resolution input.
            state.register_missing_input_boundary(&plan);
            Ok(plan)
        } else {
            Ok(table_scan)
        }
    }
}

fn lake_relation_access_purpose(access: LakeRelationAccess) -> TableAccessPurpose {
    match access {
        LakeRelationAccess::MetadataRead => TableAccessPurpose::MetadataRead,
        LakeRelationAccess::DataRead => TableAccessPurpose::DataRead,
    }
}

/// Spark's error for a `TABLESAMPLE SYSTEM` of anything but a table whose files can be sampled.
fn table_sample_system_no_scan() -> PlanError {
    PlanError::unsupported(
        "[UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN] The feature is not supported: TABLESAMPLE SYSTEM requires a direct reference to a data source table that supports block-level sampling. It cannot be applied to subqueries, views, or tables with intervening operations.",
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use lakeserve_common::spec;

    use crate::config::PlanConfig;
    use crate::error::{PlanError, PlanResult};
    use crate::resolver::PlanResolver;
    use crate::resolver::state::PlanResolverState;
    use crate::testing::create_session;

    #[test]
    fn missing_local_paths_are_told() {
        use super::is_missing_local_path;
        let manifest = env!("CARGO_MANIFEST_DIR");
        assert!(!is_missing_local_path(&format!("{manifest}/Cargo.toml")));
        assert!(!is_missing_local_path(&format!("file://{manifest}/src/")));
        assert!(!is_missing_local_path(&format!("{manifest}/src/*.rs")));
        assert!(is_missing_local_path(&format!(
            "{manifest}/no-such-file.parquet"
        )));
        assert!(is_missing_local_path(&format!(
            "{manifest}/no-such-dir/*.parquet"
        )));
        assert!(!is_missing_local_path("s3://bucket/no-such-prefix/"));
    }

    #[test]
    fn file_formats_are_told_by_extension() {
        use super::file_format_of_path;
        for (path, format) in [
            ("trips.parquet", Some(("parquet", false))),
            ("s3://bucket/dir/*.PARQUET", Some(("parquet", false))),
            ("data/{a,b}.csv", Some(("csv", false))),
            ("logs/2024-*.csv.gz", Some(("csv", false))),
            ("export.tsv", Some(("csv", true))),
            ("events.jsonl", Some(("json", false))),
            ("events.ndjson.zst", Some(("json", false))),
            ("dir/", None),
            ("warehouse/db/table", None),
            ("archive.gz", None),
            ("notes.unknown", None),
            (
                "https://host/dir/data.csv?raw=true#top",
                Some(("csv", false)),
            ),
            ("https://host/download?file=data.csv", None),
        ] {
            assert_eq!(file_format_of_path(path), format, "{path}");
        }
    }

    #[tokio::test]
    async fn table_functions_reject_named_arguments() -> PlanResult<()> {
        let ctx = create_session()?;
        let resolver = PlanResolver::new(&ctx, Arc::new(PlanConfig::new()?));
        let int = |value| spec::Expr::Literal(spec::Literal::Int32 { value: Some(value) });
        let udtf = spec::ReadUdtf {
            name: spec::ObjectName::bare("range"),
            arguments: vec![int(0), int(10)],
            named_arguments: vec![("step".into(), int(3))],
            options: vec![],
        };
        let result = resolver
            .resolve_query_read_udtf(udtf, &mut PlanResolverState::new())
            .await;
        assert!(matches!(
            result,
            Err(PlanError::AnalysisError(message))
                if message.starts_with("[NAMED_PARAMETERS_NOT_SUPPORTED]")
        ));
        Ok(())
    }
}
