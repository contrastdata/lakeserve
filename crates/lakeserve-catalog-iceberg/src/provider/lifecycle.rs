// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Creating and replacing tables through an Iceberg REST catalog.
//!

use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::provider::{CatalogProvider, CreateTableOptions, Namespace};
use lakeserve_catalog::utils::{quote_name_if_needed, quote_namespace_if_needed};
use lakeserve_common_datafusion::catalog::{
    CatalogTableConstraint, PublishDeadline, TableColumnStatus, TableKind, TableStatus,
};
use lakeserve_iceberg::StructType;
use lakeserve_iceberg::operations::helpers::{SchemaFor, check_schema_format_version};
use lakeserve_iceberg::operations::staged::{StagedTable, TableDefinition};

use super::{
    IcebergRestCatalogProvider, build_partition_spec, build_sort_order, columns_to_nested_fields,
    partition_fields, requested_iceberg_format_version, sort_order, to_rest,
};
use crate::r#gen::{self, ApiError};

/// The status of a table that a write creates, which the catalog learns of at commit.
pub(crate) fn planned_table_status(
    catalog: &str,
    database: &Namespace,
    table: &str,
    options: CreateTableOptions,
) -> TableStatus {
    let CreateTableOptions {
        columns,
        comment,
        constraints,
        location,
        format,
        partition_by,
        sort_by,
        bucket_by,
        mode: _,
        properties,
        is_external,
        is_write_precondition: _,
        publish_deadline: _,
    } = options;
    let columns = columns
        .into_iter()
        .map(|column| TableColumnStatus {
            is_partition: partition_by.iter().any(|p| p.column == column.name),
            is_bucket: bucket_by
                .as_ref()
                .is_some_and(|b| b.columns.contains(&column.name)),
            is_cluster: false,
            name: column.name,
            data_type: column.data_type,
            nullable: column.nullable,
            comment: column.comment,
            default: column.default,
            generated_always_as: column.generated_always_as,
            identity: column.identity,
        })
        .collect();
    TableStatus {
        catalog: Some(catalog.to_string()),
        database: database.clone().into(),
        name: table.to_string(),
        kind: TableKind::Table {
            columns,
            comment,
            constraints,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            properties,
            is_external,
        },
    }
}

impl IcebergRestCatalogProvider {
    /// The location of a new table that the statement gives none for, as Iceberg's catalogs
    /// name it: the namespace location joined with the table name, or else
    /// `<warehouse>/<namespace>.db/<table>` with a configured warehouse location, or else none,
    /// which leaves the choice to the catalog.
    pub(super) async fn default_table_location(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<Option<String>> {
        if let Some(location) = self.get_database(database).await?.location {
            return Ok(Some(format!("{}/{table}", location.trim_end_matches('/'))));
        }
        Ok(self.options.warehouse_location.as_ref().map(|warehouse| {
            let namespace = Vec::<String>::from(database.clone()).join(".");
            format!("{}/{namespace}.db/{table}", warehouse.trim_end_matches('/'))
        }))
    }

    /// The location a write creates a table at, which its files are written under before the
    /// catalog commits the table: the default location, or else the one the catalog stages.
    pub(super) async fn new_table_location(
        &self,
        database: &Namespace,
        table: &str,
        options: &CreateTableOptions,
    ) -> CatalogResult<String> {
        if let Some(location) = self.default_table_location(database, table).await? {
            return Ok(location);
        }
        let mut request = create_table_request(table, options.clone())?;
        request.stage_create = Some(true);
        let staged = self.send_create_table(database, &request, None).await;
        match staged.map(|result| result.metadata.location) {
            Ok(Some(location)) => Ok(location),
            Ok(None) => Err(CatalogError::External(format!(
                "the catalog staged {} without a location",
                quote_name_if_needed(table)
            ))),
            Err(e) => Err(CatalogError::InvalidArgument(format!(
                "cannot choose a location for {}.{}: the database has no location and the \
                 catalog does not stage tables ({e}); give the table a LOCATION",
                quote_namespace_if_needed(database),
                quote_name_if_needed(table)
            ))),
        }
    }

    pub(super) async fn send_create_table(
        &self,
        database: &Namespace,
        request: &r#gen::CreateTableRequest,
        publish_deadline: Option<PublishDeadline>,
    ) -> CatalogResult<r#gen::LoadTableResult> {
        self.validate_glue_schema(&request.schema)?;
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        self.with_publication_auth_retry(publish_deadline, |client| {
            let prefix = prefix.clone();
            let namespace = namespace.clone();
            let request = request.clone();
            async move { client.create_table(prefix, namespace, None, request).await }
        })
        .await?
        .map(|response| response.inner)
        .map_err(|e| match e.status() {
            _ if request.stage_create != Some(true) && Self::commit_state_is_unknown(&e) => {
                CatalogError::CommitStateUnknown(
                    format!("creation of {} may have succeeded: {e}", request.name).into(),
                )
            }
            Some(reqwest::StatusCode::CONFLICT) => CatalogError::AlreadyExists(
                CatalogObject::Table,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(&request.name)
                ),
            ),
            _ => CatalogError::External(format!("Failed to create table: {e}")),
        })
    }

    /// Replaces `base` with the table that `options` define, keeping its uuid and history.
    pub(super) async fn replace_table(
        &self,
        database: &Namespace,
        table: &str,
        base: &r#gen::LoadTableResult,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let base_metadata = serde_json::to_vec(&base.metadata)
            .map_err(|e| CatalogError::External(format!("Invalid Iceberg table metadata: {e}")))
            .and_then(|bytes| {
                lakeserve_iceberg::spec::TableMetadata::from_json(&bytes).map_err(|e| {
                    CatalogError::External(format!("Invalid Iceberg table metadata: {e}"))
                })
            })?;
        let location = options
            .location
            .clone()
            .unwrap_or_else(|| base_metadata.location.clone());
        let staged = StagedTable::replace(&base_metadata, table_definition(&options, location)?)
            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
        let requirements = staged
            .requirements
            .iter()
            .map(to_rest)
            .collect::<CatalogResult<Vec<r#gen::TableRequirement>>>()?;
        let updates = staged
            .updates
            .iter()
            .map(to_rest)
            .collect::<CatalogResult<Vec<r#gen::TableUpdate>>>()?;
        let response = self
            .update_table(
                database,
                table,
                requirements,
                updates,
                options.publish_deadline,
            )
            .await?
            .map_err(|e| commit_error(database, table, e))?;
        self.forget_table_state(database, table).await?;
        let result = r#gen::LoadTableResult {
            config: None,
            metadata: response.metadata,
            metadata_location: Some(response.metadata_location),
            storage_credentials: None,
        };
        Self::load_table_result_to_status(&self.name, database, table, &result)
    }

    async fn update_table(
        &self,
        database: &Namespace,
        table: &str,
        requirements: Vec<r#gen::TableRequirement>,
        updates: Vec<r#gen::TableUpdate>,
        publish_deadline: Option<PublishDeadline>,
    ) -> CatalogResult<Result<r#gen::CommitTableResponse, CommitError>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        let mut request = r#gen::CommitTableRequest {
            identifier: Some(Box::new(r#gen::TableIdentifier {
                namespace: Box::new(database.clone().into()),
                name: table.to_string(),
            })),
            requirements,
            updates,
        };
        self.validate_glue_commit(database, table, &mut request)
            .await?;
        let table_name = table.to_string();
        self.with_publication_auth_retry(publish_deadline, |client| {
            let prefix = prefix.clone();
            let namespace = namespace.clone();
            let table_name = table_name.clone();
            let request = request.clone();
            async move {
                client
                    .update_table(prefix, namespace, table_name, request)
                    .await
            }
        })
        .await
        .map(|result| result.map(|response| response.inner))
    }
}

type CommitError = ApiError<r#gen::UpdateTableError>;

/// The create request for a table that the statement defines.
pub(super) fn create_table_request(
    table: &str,
    options: CreateTableOptions,
) -> CatalogResult<r#gen::CreateTableRequest> {
    let CreateTableOptions {
        columns,
        comment,
        constraints,
        location,
        format: _,
        partition_by,
        sort_by,
        bucket_by,
        mode: _,
        properties,
        is_external: _,
        is_write_precondition: _,
        publish_deadline: _,
    } = options;
    let format_version = requested_iceberg_format_version(&properties)?;
    let fields = columns_to_nested_fields(&columns, format_version)?;
    let (name_to_id, _) = lakeserve_iceberg::spec::SchemaBuilder::build_name_indexes(
        &StructType::new(fields.clone()),
    );
    let identifier_field_ids = constraints
        .iter()
        .filter_map(|c| match c {
            CatalogTableConstraint::PrimaryKey { columns, .. } => Some(
                columns
                    .iter()
                    .filter_map(|column| name_to_id.get(column).copied())
                    .collect::<Vec<_>>(),
            ),
            CatalogTableConstraint::Unique { .. } => None,
        })
        .flatten()
        .collect::<Vec<_>>();
    let schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids(identifier_field_ids)
        .build()
        .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
    // Checked here as every other way of creating a table checks it, so that the error is the
    // same in every catalog and does not depend on what the catalog accepts.
    check_schema_format_version(&schema, format_version, SchemaFor::NewTable)
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
    let partition_spec = build_partition_spec(
        &partition_fields(&partition_by, bucket_by.as_ref())?,
        &name_to_id,
    )?;
    let write_order = build_sort_order(&sort_by, &name_to_id)?;
    let mut props = std::collections::HashMap::new();
    if let Some(c) = comment {
        props.insert("comment".to_string(), c);
    }
    props.extend(properties);
    props.retain(|k, _| !lakeserve_iceberg::producer::is_checkpoint_property(k));
    Ok(r#gen::CreateTableRequest {
        name: table.to_string(),
        location,
        schema: Box::new(r#gen::Schema::try_from(schema)?),
        partition_spec,
        write_order,
        stage_create: Some(false),
        properties: if props.is_empty() { None } else { Some(props) },
    })
}

/// The table that a `CREATE OR REPLACE TABLE` statement without a query defines.
pub(crate) fn table_definition(
    options: &CreateTableOptions,
    location: String,
) -> CatalogResult<TableDefinition> {
    let format_version = requested_iceberg_format_version(&options.properties)?;
    let fields = columns_to_nested_fields(&options.columns, format_version)?;
    let (name_to_id, _) = lakeserve_iceberg::spec::SchemaBuilder::build_name_indexes(
        &StructType::new(fields.clone()),
    );
    let schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
    let mut properties = options.properties.clone();
    if let Some(comment) = &options.comment {
        properties.push(("comment".to_string(), comment.clone()));
    }
    Ok(TableDefinition {
        location,
        schema,
        partition_by: partition_fields(&options.partition_by, options.bucket_by.as_ref())?,
        sort_order: sort_order(&options.sort_by, &name_to_id)?,
        properties,
    })
}

fn commit_error(database: &Namespace, table: &str, error: CommitError) -> CatalogError {
    let name = format!(
        "{}.{}",
        quote_namespace_if_needed(database),
        quote_name_if_needed(table)
    );
    match error.status() {
        _ if IcebergRestCatalogProvider::commit_state_is_unknown(&error) => {
            CatalogError::CommitStateUnknown(
                format!("commit to {name} may have succeeded: {error}").into(),
            )
        }
        Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(CatalogObject::Table, name),
        Some(reqwest::StatusCode::CONFLICT) => CatalogError::Conflict(format!(
            "Iceberg REST catalog commit conflict for {name}: {error}"
        )),
        _ => CatalogError::External(format!("Failed to commit Iceberg table {name}: {error}")),
    }
}
