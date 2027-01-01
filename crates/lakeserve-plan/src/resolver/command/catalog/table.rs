use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, FieldRef};
use datafusion_expr::LogicalPlan;
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::{
    AlterTableOptions, CatalogPartitionField, CreateTableColumnOptions, CreateTableOptions,
    CreateTablePhase, TableCreationDefaults,
};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    TableKind,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;
use lakeserve_common_datafusion::type_metadata::TypeMetadata;
use lakeserve_common_datafusion::type_name::{is_calendar_interval, spark_sql_type};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_source::datasource::{DataSourceRegistry, is_lakehouse_format, is_path_option};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

/// The columns of a table, and how they are spread over its files.
#[derive(Default)]
struct TableLayout {
    columns: Vec<CreateTableColumnOptions>,
    constraints: Vec<CatalogTableConstraint>,
    partition_by: Vec<CatalogPartitionField>,
    sort_by: Vec<CatalogTableSort>,
    bucket_by: Option<CatalogTableBucketBy>,
}

impl TableLayout {
    fn fields(&self) -> Vec<FieldRef> {
        let fields = self.columns.iter().map(|column| {
            Arc::new(Field::new(
                &column.name,
                column.data_type.clone(),
                column.nullable,
            ))
        });
        fields.collect()
    }
}

impl PlanResolver<'_> {
    pub(in super::super) async fn resolve_catalog_create_table(
        &self,
        table: spec::ObjectName,
        mut definition: spec::TableDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableDefinition {
            columns,
            constraints,
            partition_by,
            sort_by,
            bucket_by,
            ..
        } = &mut definition;
        let mut columns = self.resolve_table_columns(std::mem::take(columns), state)?;
        let constraints = self.resolve_table_constraints(std::mem::take(constraints))?;
        let partition_by = self.resolve_catalog_table_partition_by(
            std::mem::take(partition_by),
            &mut columns,
            state,
        )?;
        for partition in &partition_by {
            if columns.iter().any(|column| {
                column.identity.is_some() && column.name.eq_ignore_ascii_case(&partition.column)
            }) {
                return Err(PlanError::invalid(format!(
                    "PARTITIONED BY IDENTITY column `{}` is not supported",
                    partition.column
                )));
            }
        }
        let layout = TableLayout {
            columns,
            constraints,
            partition_by,
            sort_by: self.resolve_catalog_table_sort(std::mem::take(sort_by))?,
            bucket_by: self.resolve_catalog_table_bucket_by(bucket_by.take())?,
        };
        self.create_table(table, layout, definition).await
    }

    /// `CREATE TABLE ... LIKE`: a table with the columns and the layout of `source`, which can be a
    /// view. As in Spark, its comment, its properties and its rows stay behind.
    pub(in super::super) async fn resolve_catalog_create_table_like(
        &self,
        table: spec::ObjectName,
        source: spec::ObjectName,
        mut definition: spec::TableDefinition,
    ) -> PlanResult<LogicalPlan> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let source = manager.get_table_or_view(source.parts()).await?;
        let columns = source.kind.columns().into_iter().map(|column| {
            let identity = column.identity.map(|identity| CatalogTableColumnIdentity {
                high_water_mark: None,
                ..identity
            });
            CreateTableColumnOptions {
                name: column.name,
                data_type: column.data_type,
                type_metadata: column.type_metadata,
                nullable: column.nullable,
                comment: column.comment,
                default: column.default,
                generated_always_as: column.generated_always_as,
                identity,
            }
        });
        let mut layout = TableLayout {
            columns: columns.collect(),
            ..Default::default()
        };
        if let TableKind::Table {
            format,
            constraints,
            partition_by,
            sort_by,
            bucket_by,
            ..
        } = source.kind
        {
            layout.constraints = constraints;
            layout.partition_by = partition_by;
            layout.sort_by = sort_by;
            layout.bucket_by = bucket_by;
            definition
                .file_format
                .get_or_insert(spec::TableFileFormat::General { format });
        }
        self.create_table(table, layout, definition).await
    }

    /// Creates a table with the columns and the layout, and with what else `definition` says.
    async fn create_table(
        &self,
        table: spec::ObjectName,
        mut layout: TableLayout,
        mut definition: spec::TableDefinition,
    ) -> PlanResult<LogicalPlan> {
        take_path_as_location(&mut definition)?;
        let spec::TableDefinition {
            external,
            comment,
            location,
            file_format,
            row_format,
            cluster_by,
            mode,
            options,
            properties,
            ..
        } = definition;
        check_properties(&properties)?;
        self.check_distinct_columns(layout.columns.iter().map(|column| column.name.as_str()))?;
        let is_external = external || location.is_some();
        if row_format.is_some() {
            return Err(PlanError::todo("ROW FORMAT in CREATE TABLE statement"));
        }
        if !cluster_by.is_empty() {
            return Err(PlanError::todo("CLUSTER BY in CREATE TABLE statement"));
        }
        let defaults = self
            .ctx
            .extension::<CatalogManager>()?
            .table_creation_defaults(table.parts())?;
        let format = self.resolve_catalog_data_source_format(file_format, &defaults)?;
        if layout.columns.is_empty() && location.is_none() && !is_lakehouse_format(&format) {
            // There are no files that would tell which columns the table has.
            let sources = self.ctx.extension::<DataSourceRegistry>()?;
            return Err(PlanError::condition(
                "UNABLE_TO_INFER_SCHEMA",
                &[("format", sources.get_data_source(&format)?.title())],
            ));
        }
        let location = match location {
            Some(location) => Some(location),
            None if defaults.assigns_location => None,
            None => Some(self.resolve_default_table_location(&table).await?),
        };
        self.check_layout(
            &table,
            &format,
            &layout.fields(),
            &mut layout.partition_by,
            layout.bucket_by.as_mut(),
        )?;
        let properties = with_default_owner(
            &format,
            defaults.table_properties(
                &format,
                properties
                    .into_iter()
                    .chain(options.into_iter().map(|(k, v)| (format!("option.{k}"), v)))
                    .collect(),
            ),
        );
        let TableLayout {
            columns,
            constraints,
            partition_by,
            sort_by,
            bucket_by,
        } = layout;
        let command = CatalogCommand::CreateTable {
            table: table.into(),
            options: CreateTableOptions {
                columns,
                comment,
                constraints,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                mode,
                properties,
                is_external,
                phase: CreateTablePhase::Statement,
                publish_deadline: None,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_create_table_as_select(
        &self,
        table: spec::ObjectName,
        mut definition: spec::TableDefinition,
        query: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use super::super::write::{WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget};
        take_path_as_location(&mut definition)?;
        let spec::TableDefinition {
            external,
            columns,
            comment,
            constraints,
            location,
            file_format,
            row_format,
            partition_by,
            sort_by,
            bucket_by,
            cluster_by,
            mode,
            options,
            properties,
        } = definition;
        check_properties(&properties)?;

        let is_external = external || location.is_some();
        if row_format.is_some() {
            return Err(PlanError::todo(
                "ROW FORMAT in CREATE TABLE AS SELECT statement",
            ));
        }
        if !cluster_by.is_empty() {
            return Err(PlanError::todo(
                "CLUSTER BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if !sort_by.is_empty() {
            return Err(PlanError::todo(
                "SORT_BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if bucket_by.is_some() {
            return Err(PlanError::todo(
                "BUCKET_BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if !constraints.is_empty() {
            return Err(PlanError::todo(
                "CONSTRAINTS in CREATE TABLE AS SELECT statement",
            ));
        }

        if !columns.is_empty() {
            // Follow Spark's semantics here, do not allow columns in CTAS
            return Err(PlanError::invalid(
                "Schema may not be specified in a Create Table As Select (CTAS) statement.",
            ));
        }

        // Column definitions are not allowed in PARTITIONED BY for CTAS.
        let partition_by_exprs = partition_by
            .into_iter()
            .map(|item| match item {
                spec::PartitionColumn::Definition(_) => Err(PlanError::invalid(
                    "column definitions are not allowed in PARTITIONED BY \
                     for CREATE TABLE AS SELECT statement",
                )),
                spec::PartitionColumn::Expression(expr) => Ok(expr),
            })
            .collect::<PlanResult<Vec<_>>>()?;

        // Rename the input using names in the PlanResolverState, opaque field ID -> fieldInfo.name
        let input = self.resolve_query_plan(query, state).await?;
        let column_names = PlanResolver::get_field_names(input.schema(), state)?;
        self.check_distinct_columns(column_names.iter().map(String::as_str))?;
        let input = rename_logical_plan(input, &column_names)?;
        let defaults = self
            .ctx
            .extension::<CatalogManager>()?
            .table_creation_defaults(table.parts())?;
        let format = self.resolve_catalog_data_source_format(file_format, &defaults)?;
        let properties = properties
            .into_iter()
            .chain(comment.map(|comment| ("comment".to_string(), comment)))
            .collect();
        let mut write_options = options;
        if let Some(location) = location {
            write_options.push(("path".to_string(), location));
        }

        // Set write mode based on create-or-replace / if-not-exists semantics.
        let write_mode = match mode {
            spec::CreateTableMode::Create => WriteMode::ErrorIfExists,
            spec::CreateTableMode::CreateIfNotExists => WriteMode::IgnoreIfExists,
            spec::CreateTableMode::CreateOrReplace => WriteMode::Replace {
                error_if_absent: false,
            },
            spec::CreateTableMode::Replace => WriteMode::Replace {
                error_if_absent: true,
            },
        };
        let mut partition_by = self.resolve_write_partition_by_expressions(partition_by_exprs)?;
        let columns = input.schema().fields();
        self.check_layout(&table, &format, columns, &mut partition_by, None)?;
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByName,
            })
            .with_mode(write_mode)
            .with_format(format)
            .with_partition_by(partition_by)
            .with_table_properties(properties)
            .with_table_is_external(is_external)
            .with_options(write_options);

        self.resolve_write_with_builder(input, builder, state).await
    }

    pub(in super::super) async fn resolve_default_table_location(
        &self,
        table: &spec::ObjectName,
    ) -> PlanResult<String> {
        let [qualifier @ .., last] = table.parts() else {
            return Err(PlanError::invalid("missing table name"));
        };
        let name: String = last.clone().into();
        // For characters in the table name that are not alphanumeric, `-`, or `_`,
        // replace with a fixed-width hex encoding of the Unicode code point:
        // `u+XXXX` for U+0000..U+FFFF and `U+XXXXXXXX` for U+10000..U+10FFFF.
        let name: String = name
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '-' || c == '_' {
                    c.to_string()
                } else {
                    let v = c as u32;
                    if v <= 0xFFFF {
                        format!("u+{v:04X}")
                    } else {
                        format!("U+{v:08X}")
                    }
                }
            })
            .collect();
        // We use our own logic to map tables to locations. This avoids conflicts
        // and avoids issues with special characters in table names.
        // This differs from how Spark handles table locations
        // for the default catalog.
        let catalog_manager = self.ctx.extension::<CatalogManager>()?;
        let location = catalog_manager
            .get_database_by_qualifier(qualifier)
            .await?
            .location;
        let warehouse = absolute_location(&self.config.default_warehouse_directory)?;
        // FIXME: Avoid reusing a renamed table's directory when recreating its
        // old name, while preserving the default location naming scheme.
        let (base, suffix) = match &location {
            Some(loc) => (
                loc.trim_end_matches(object_store::path::DELIMITER),
                String::new(),
            ),
            None => (
                warehouse.trim_end_matches(object_store::path::DELIMITER),
                format!("-{}", uuid::Uuid::new_v4()),
            ),
        };
        Ok(format!(
            "{}{}{}{}",
            base,
            object_store::path::DELIMITER,
            name,
            suffix,
        ))
    }

    fn resolve_catalog_table_partition_by(
        &self,
        partition_by: Vec<spec::PartitionColumn>,
        columns: &mut Vec<CreateTableColumnOptions>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let mut result = Vec::with_capacity(partition_by.len());
        for item in partition_by {
            match item {
                spec::PartitionColumn::Expression(expr) => {
                    result.push(self.resolve_partition_by_expression(expr)?);
                }
                spec::PartitionColumn::Definition(column) => {
                    let resolved = self.resolve_table_columns(vec![column], state)?.one()?;
                    if let Some(existing) = columns
                        .iter()
                        .find(|c| c.name.eq_ignore_ascii_case(&resolved.name))
                    {
                        if existing.data_type != resolved.data_type {
                            return Err(PlanError::invalid(format!(
                                "partition column '{}' has incompatible type: \
                                 column definition has {:?} but PARTITIONED BY clause has {:?}",
                                resolved.name, existing.data_type, resolved.data_type
                            )));
                        }
                    } else {
                        columns.push(resolved.clone());
                    }
                    result.push(CatalogPartitionField {
                        column: resolved.name,
                        transform: None,
                    });
                }
            }
        }
        Ok(result)
    }

    /// Fails if files in `format` cannot have the columns of a table, or if it cannot be partitioned
    /// or bucketed as it says: by columns that it does not have or whose type has no text for a
    /// directory, by one of them twice, or by all of them. Otherwise names these columns as the
    /// table does, which can be in another case. Lakehouse formats have rules of their own.
    fn check_layout(
        &self,
        table: &spec::ObjectName,
        format: &str,
        columns: &[FieldRef],
        partition_by: &mut [CatalogPartitionField],
        bucket_by: Option<&mut CatalogTableBucketBy>,
    ) -> PlanResult<()> {
        if is_lakehouse_format(format) {
            return Ok(());
        }
        let partition_names = partition_by.iter_mut().map(|field| &mut field.column);
        let bucket_names = bucket_by.into_iter().flat_map(|by| &mut by.columns);
        for (kind, names) in [
            ("partition", partition_names.collect::<Vec<_>>()),
            ("bucket", bucket_names.collect()),
        ] {
            self.check_distinct_columns(names.iter().map(|name| name.as_str()))?;
            for name in names {
                let key = self.merge_name_key(name);
                let column = columns
                    .iter()
                    .find(|column| self.merge_name_key(column.name()) == key);
                if let Some(column) = column {
                    if kind == "partition" && !names_a_directory(column) {
                        let data_type = format!("\"{}\"", spark_sql_type(column));
                        return Err(PlanError::condition(
                            "INVALID_PARTITION_COLUMN_DATA_TYPE",
                            &[("type", &data_type)],
                        ));
                    }
                    *name = column.name().clone();
                    continue;
                }
                let manager = self.ctx.extension::<CatalogManager>()?;
                let table = manager.resolve_fully_qualified_object_name(table.parts())?;
                let columns = columns.iter().map(|column| quoted_name(&[column.name()]));
                return Err(PlanError::condition(
                    "COLUMN_NOT_DEFINED_IN_TABLE",
                    &[
                        ("colType", kind),
                        ("colName", &quoted_name(&[name])),
                        ("tableName", &quoted_name(&table)),
                        ("tableCols", &columns.collect::<Vec<_>>().join(", ")),
                    ],
                ));
            }
        }
        if !columns.is_empty() && partition_by.len() == columns.len() {
            return Err(PlanError::condition(
                "ALL_PARTITION_COLUMNS_NOT_ALLOWED",
                &[],
            ));
        }
        let sources = self.ctx.extension::<DataSourceRegistry>()?;
        sources
            .get_data_source(format)?
            .check_columns(columns, partition_by)?;
        Ok(())
    }

    /// Resolves a table file format clause to the concrete format name to write.
    fn resolve_catalog_data_source_format(
        &self,
        file_format: Option<spec::TableFileFormat>,
        defaults: &TableCreationDefaults,
    ) -> PlanResult<String> {
        use spec::TableFileFormat;

        if let Some(file_format) = file_format {
            match file_format {
                TableFileFormat::General { format } => {
                    let sources = self.ctx.extension::<DataSourceRegistry>()?;
                    sources.get_data_source(&format)?;
                    Ok(format)
                }
                TableFileFormat::Table { .. } => Err(PlanError::todo(
                    "STORED AS INPUTFORMAT ... OUTPUTFORMAT ... in CREATE TABLE statement",
                )),
            }
        } else if let Some(format) = &defaults.format {
            Ok(format.clone())
        } else {
            Ok(self.config.default_table_file_format.clone())
        }
    }

    fn resolve_table_columns(
        &self,
        columns: Vec<spec::TableColumnDefinition>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<CreateTableColumnOptions>> {
        columns
            .into_iter()
            .map(|x| {
                let spec::TableColumnDefinition {
                    name,
                    data_type,
                    nullable,
                    default,
                    comment,
                    generated_always_as,
                    identity,
                } = x;
                let field = spec::Field {
                    name: name.to_string(),
                    data_type,
                    nullable,
                    metadata: vec![],
                };
                let field = self.resolve_field(&field, state)?;
                let data_type = field.data_type().clone();
                let identity = Self::resolve_table_column_identity(&name, identity)?;
                if identity.is_some() && data_type != datafusion::arrow::datatypes::DataType::Int64
                {
                    return Err(PlanError::invalid(format!(
                        "identity column `{name}` must be BIGINT"
                    )));
                }
                Ok(CreateTableColumnOptions {
                    name,
                    data_type,
                    type_metadata: TypeMetadata::of(&field),
                    nullable,
                    comment,
                    default,
                    generated_always_as,
                    identity,
                })
            })
            .collect()
    }

    fn resolve_table_column_identity(
        _name: &str,
        identity: Option<spec::TableColumnIdentity>,
    ) -> PlanResult<Option<CatalogTableColumnIdentity>> {
        identity
            .map(|identity| {
                let step = identity.step.unwrap_or(1);
                if step == 0 {
                    return Err(PlanError::invalid(
                        "INCREMENT BY value for identity column cannot be 0",
                    ));
                }
                Ok(CatalogTableColumnIdentity {
                    start: identity.start.unwrap_or(1),
                    step,
                    allow_explicit_insert: identity.allow_explicit_insert,
                    high_water_mark: None,
                })
            })
            .transpose()
    }

    fn resolve_table_constraints(
        &self,
        constraints: Vec<spec::TableConstraint>,
    ) -> PlanResult<Vec<CatalogTableConstraint>> {
        Ok(constraints
            .into_iter()
            .map(|x| match x {
                spec::TableConstraint::PrimaryKey { name, columns } => {
                    let name = name.map(|x| x.into());
                    let columns = columns.into_iter().map(|x| x.into()).collect();
                    CatalogTableConstraint::PrimaryKey { name, columns }
                }
                spec::TableConstraint::Unique { name, columns } => {
                    let name = name.map(|x| x.into());
                    let columns = columns.into_iter().map(|x| x.into()).collect();
                    CatalogTableConstraint::Unique { name, columns }
                }
            })
            .collect())
    }

    pub(in super::super) fn resolve_catalog_table_sort(
        &self,
        sort: Vec<spec::SortOrder>,
    ) -> PlanResult<Vec<CatalogTableSort>> {
        sort.into_iter()
            .map(|x| {
                let spec::SortOrder {
                    child,
                    direction,
                    null_ordering,
                } = x;
                let column = match *child {
                    spec::Expr::UnresolvedAttribute {
                        name,
                        plan_id: None,
                        is_metadata_column: false,
                    } => {
                        let name: Vec<String> = name.into();
                        name.one()?
                    }
                    spec::Expr::UnresolvedFunction(function) => {
                        resolve_catalog_sort_transform_function(function)?
                    }
                    _ => {
                        return Err(PlanError::unsupported(
                            "sort column must be a column reference or transform function in CREATE TABLE statement",
                        ));
                    }
                };
                let ascending = match direction {
                    spec::SortDirection::Ascending | spec::SortDirection::Unspecified => true,
                    spec::SortDirection::Descending => false,
                };
                // Unspecified null ordering follows Iceberg: nulls first when ascending.
                let nulls_first = match null_ordering {
                    spec::NullOrdering::NullsFirst => true,
                    spec::NullOrdering::NullsLast => false,
                    spec::NullOrdering::Unspecified => ascending,
                };
                Ok(CatalogTableSort {
                    column,
                    ascending,
                    nulls_first,
                })
            })
            .collect()
    }

    pub(in super::super) fn resolve_catalog_table_bucket_by(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
    ) -> PlanResult<Option<CatalogTableBucketBy>> {
        Ok(bucket_by.map(|x| {
            let spec::SaveBucketBy {
                bucket_column_names,
                num_buckets,
            } = x;
            CatalogTableBucketBy {
                columns: bucket_column_names.into_iter().map(|x| x.into()).collect(),
                num_buckets,
            }
        }))
    }

    pub(in super::super) fn resolve_catalog_alter_table(
        &self,
        table: spec::ObjectName,
        if_exists: bool,
        operation: spec::AlterTableOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let options = match operation {
            spec::AlterTableOperation::AlterIdentifierFields { names, drop } => {
                AlterTableOptions::AlterIdentifierFields {
                    names: names.into_iter().map(|name| name.into()).collect(),
                    drop,
                }
            }
            spec::AlterTableOperation::AlterPartitionSpec { add, drop } => {
                AlterTableOptions::AlterPartitionSpec {
                    add: add
                        .map(|(field, name)| {
                            self.resolve_partition_by_expression(field)
                                .map(|field| (field, name))
                        })
                        .transpose()?,
                    drop: drop
                        .map(|field| self.resolve_partition_by_expression(field))
                        .transpose()?,
                }
            }
            spec::AlterTableOperation::SetWriteOrder {
                order,
                distribution,
            } => AlterTableOptions::SetWriteOrder {
                order: order
                    .into_iter()
                    .map(|order| {
                        let ascending = order.direction != spec::SortDirection::Descending;
                        let nulls_first = match order.null_ordering {
                            spec::NullOrdering::NullsFirst => true,
                            spec::NullOrdering::NullsLast => false,
                            spec::NullOrdering::Unspecified => ascending,
                        };
                        Ok(lakeserve_common_datafusion::catalog::CatalogSortField {
                            field: self.resolve_partition_by_expression(*order.child)?,
                            ascending,
                            nulls_first,
                        })
                    })
                    .collect::<PlanResult<Vec<_>>>()?,
                distribution,
                case_sensitive: self.config.case_sensitive,
            },
            spec::AlterTableOperation::SetLocation { location } => {
                AlterTableOptions::SetLocation { location }
            }
            spec::AlterTableOperation::AlterSnapshotReference { operation } => {
                AlterTableOptions::AlterSnapshotReference { operation }
            }
            spec::AlterTableOperation::RenameTable { name } => {
                return self.resolve_catalog_command(CatalogCommand::RenameTable {
                    table: table.into(),
                    destination: name.into(),
                    if_exists,
                });
            }
            spec::AlterTableOperation::ReplaceColumns { columns } => {
                let columns = columns
                    .into_iter()
                    .map(|column| column.try_map_type(|ty| self.resolve_column_type(ty, state)))
                    .collect::<PlanResult<Vec<_>>>()?;
                let schema =
                    lakeserve_common_datafusion::column_change::replacement_schema(&columns)?;
                AlterTableOptions::ReplaceColumns {
                    fields: schema.fields().clone(),
                    case_sensitive: self.config.case_sensitive,
                }
            }
            spec::AlterTableOperation::AlterColumns { changes } => {
                AlterTableOptions::AlterColumns {
                    case_sensitive: self.config.case_sensitive,
                    changes: changes
                        .into_iter()
                        .map(|change| change.try_map_type(|ty| self.resolve_column_type(ty, state)))
                        .collect::<PlanResult<Vec<_>>>()?,
                }
            }
            spec::AlterTableOperation::SetTableProperties { properties } => {
                check_properties(&properties)?;
                AlterTableOptions::SetTableProperties { properties }
            }
            spec::AlterTableOperation::UnsetTableProperties { keys } => {
                AlterTableOptions::UnsetTableProperties { keys }
            }
            spec::AlterTableOperation::AlterColumnDefault { name, default } => {
                AlterTableOptions::AlterColumnDefault {
                    name: name.into(),
                    default,
                }
            }
            spec::AlterTableOperation::AddCheckConstraint { .. }
            | spec::AlterTableOperation::DropCheckConstraint { .. } => {
                return Err(PlanError::unsupported(
                    "CHECK constraints are not supported",
                ));
            }
            spec::AlterTableOperation::Unknown => {
                return Err(PlanError::todo("unsupported ALTER TABLE operation"));
            }
        };
        self.resolve_catalog_command(CatalogCommand::AlterTable {
            table: table.into(),
            if_exists,
            options,
        })
    }
}

/// Resolves a CREATE TABLE sort transform into the string format consumed by catalogs.
///
/// Supported transforms are year/month/day/hour (singular or plural), bucket(count, column),
/// and truncate(width, column) or truncate(column, width).
fn resolve_catalog_sort_transform_function(func: spec::UnresolvedFunction) -> PlanResult<String> {
    let function_name: Vec<String> = func.function_name.into();
    let function_name = function_name.one()?;
    let function_name_lower = function_name.to_lowercase();

    match function_name_lower.as_str() {
        "year" | "years" | "month" | "months" | "day" | "days" | "hour" | "hours" => {
            if func.arguments.len() != 1 {
                return Err(PlanError::invalid(format!(
                    "{function_name} sort transform expects a single column"
                )));
            }
            let column = extract_sort_column_from_args(&func.arguments, 0)?;
            Ok(format!("{function_name_lower}({column})"))
        }
        "bucket" => {
            let num_buckets = extract_sort_int_arg(&func.arguments, 0, "bucket count")?;
            let column = extract_sort_column_from_args(&func.arguments, 1)?;
            Ok(format!("bucket({num_buckets}, {column})"))
        }
        "truncate" => {
            let (column, width) = extract_sort_truncate_args(&func.arguments)?;
            Ok(format!("truncate({width}, {column})"))
        }
        _ => Err(PlanError::invalid(format!(
            "unsupported sort transform function: {function_name}"
        ))),
    }
}

fn extract_sort_truncate_args(args: &[spec::Expr]) -> PlanResult<(String, u32)> {
    if let (Ok(column), Ok(width)) = (
        extract_sort_column_from_args(args, 0),
        extract_sort_int_arg(args, 1, "truncate width"),
    ) {
        return Ok((column, width));
    }
    if let (Ok(width), Ok(column)) = (
        extract_sort_int_arg(args, 0, "truncate width"),
        extract_sort_column_from_args(args, 1),
    ) {
        return Ok((column, width));
    }
    Err(PlanError::invalid(
        "truncate sort transform expects a column reference and an integer literal width",
    ))
}

fn extract_sort_column_from_args(args: &[spec::Expr], index: usize) -> PlanResult<String> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "sort transform function requires argument at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            let name: Vec<String> = name.clone().into();
            Ok(name.one()?)
        }
        _ => Err(PlanError::invalid(
            "sort transform function argument must be a column reference",
        )),
    }
}

fn extract_sort_int_arg(args: &[spec::Expr], index: usize, description: &str) -> PlanResult<u32> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "sort transform function requires {description} at index {index}"
        ))
    })?;
    let value = match arg {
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
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            _ => Err(PlanError::invalid(format!(
                "{description} must be an integer literal"
            ))),
        },
        _ => Err(PlanError::invalid(format!(
            "{description} must be an integer literal"
        ))),
    }?;
    if value == 0 {
        return Err(PlanError::invalid(format!(
            "{description} must be a positive integer"
        )));
    }
    Ok(value)
}

/// The table property naming who created a table.
const OWNER_PROPERTY: &str = "owner";

/// `properties` with the creating user as the `owner` unless they name one, as Spark records
/// it on the Iceberg tables it creates or replaces: `SPARK_USER`, or else the server's user.
pub(in super::super) fn with_default_owner(
    format: &str,
    mut properties: Vec<(String, String)>,
) -> Vec<(String, String)> {
    if !format.eq_ignore_ascii_case("iceberg")
        || properties
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case(OWNER_PROPERTY))
    {
        return properties;
    }
    let owner = ["SPARK_USER", "USER", "LOGNAME"]
        .iter()
        .find_map(|key| std::env::var(key).ok().filter(|value| !value.is_empty()));
    if let Some(owner) = owner {
        properties.push((OWNER_PROPERTY.to_string(), owner));
    }
    properties
}

/// Fails for a property of `TBLPROPERTIES` that only another clause can set.
fn check_properties(properties: &[(String, String)]) -> PlanResult<()> {
    for (property, _) in properties {
        let message = match property.as_str() {
            "provider" => "please use the USING clause to specify it",
            "location" => "please use the LOCATION clause to specify it",
            "owner" => "it will be set to the current user",
            "external" => "please use CREATE EXTERNAL TABLE",
            "is_managed_location" => "please remove it from the TBLPROPERTIES list.",
            _ => continue,
        };
        return Err(PlanError::condition(
            "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
            &[("property", property), ("msg", message)],
        ));
    }
    check_collation(properties)
}

/// The default collation of a table's string columns (`DEFAULT COLLATION`, Spark's reserved
/// `collation` property) can only be Spark's default, `UTF8_BINARY`: string comparison here is by
/// bytes, so any other collation would answer differently from Spark.
fn check_collation(properties: &[(String, String)]) -> PlanResult<()> {
    for (key, value) in properties {
        if key.eq_ignore_ascii_case("collation") && !value.eq_ignore_ascii_case("UTF8_BINARY") {
            return Err(PlanError::unsupported(format!(
                "collation {value}: only UTF8_BINARY is supported"
            )));
        }
    }
    Ok(())
}

/// Whether the values of a partition column are the names of directories: a nested value, an
/// INTERVAL of months, days and microseconds and a column of NULL are not.
fn names_a_directory(column: &Field) -> bool {
    is_variant_storage_field(column)
        || !(column.data_type().is_nested()
            || column.data_type().is_null()
            || is_calendar_interval(column))
}

/// Takes the path that the options of a table can give as its location: it is not an option of the
/// table's format.
fn take_path_as_location(definition: &mut spec::TableDefinition) -> PlanResult<()> {
    let (paths, options) = std::mem::take(&mut definition.options)
        .into_iter()
        .partition::<Vec<_>, _>(|(key, _)| is_path_option(key));
    definition.options = options;
    for (_, path) in paths {
        if path.trim().is_empty() {
            continue;
        }
        if let Some(location) = &definition.location {
            return Err(PlanError::analysis(format!(
                "Duplicated table paths found: '{location}' and '{path}'. LOCATION and the case \
                 insensitive key 'path' in OPTIONS are all used to indicate the custom table path, \
                 you can only specify one of them."
            )));
        }
        definition.location = Some(path);
    }
    Ok(())
}

/// A location as it stays valid in another working directory. That of a URL does already.
fn absolute_location(location: &str) -> PlanResult<String> {
    if location.contains("://") || location.starts_with("file:") {
        return Ok(location.to_string());
    }
    let path = std::path::absolute(location)
        .map_err(|error| PlanError::invalid(format!("warehouse directory {location}: {error}")))?;
    Ok(path.to_string_lossy().into_owned())
}
