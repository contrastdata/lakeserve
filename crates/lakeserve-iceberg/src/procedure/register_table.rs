//! `register_table`: gives an Iceberg table that exists in storage a name in a catalog.

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::provider::{CreateTableColumnOptions, CreateTableOptions, CreateTablePhase};
use lakeserve_common::spec::CreateTableMode;
use lakeserve_common_datafusion::catalog::PublishDeadline;
use lakeserve_common_datafusion::catalog::managed::METADATA_LOCATION_UNDERSCORE_KEY;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::lakeprocedure::LakeProcedureCall;
use lakeserve_sql_analyzer::expression::from_ast_object_name;
use lakeserve_sql_analyzer::parser::parse_object_name;
use url::Url;

use super::arguments::required_string;
use crate::iceberg_type_to_arrow;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::load_metadata_file_bytes;
use crate::utils::{external_error, file_url_from_absolute_path, parse_absolute_url};

pub(crate) async fn register_table(
    ctx: &TaskContext,
    call: &LakeProcedureCall,
) -> Result<RecordBatch> {
    let name = required_string(&call.invocation, "table")?;
    if name.is_empty() {
        return plan_err!("Cannot handle an empty identifier for argument table");
    }
    let file = required_string(&call.invocation, "metadata_file")?;
    if file.is_empty() {
        return plan_err!("Cannot handle an empty argument metadata_file");
    }
    let Some(url) = parse_absolute_url(&file).or_else(|| file_url_from_absolute_path(&file)) else {
        return plan_err!("{file} is not a valid metadata file: give its full path or URL");
    };
    let metadata = read(ctx, &url).await.map_err(|error| {
        DataFusionError::Plan(format!("{file} is not a valid metadata file: {error}"))
    })?;

    let manager = ctx.extension::<CatalogManager>()?;
    let parts = parse_object_name(&name)
        .and_then(from_ast_object_name)
        .map(Vec::<String>::from)
        .map_err(external_error)?;
    let table = manager
        .resolve_table_reference_with_default_catalog(&call.catalog, &parts)
        .map_err(external_error)?;
    if !table.catalog().eq_ignore_ascii_case(&call.catalog) {
        return plan_err!(
            "Cannot run procedure from catalog '{}' against table '{name}' in catalog '{}'",
            call.catalog,
            table.catalog()
        );
    }
    manager
        .create_table(&table.parts(), options(&metadata, url.as_str())?)
        .await
        .map_err(external_error)?;
    output(call, &metadata)
}

async fn read(ctx: &TaskContext, url: &Url) -> Result<TableMetadata> {
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(url)
        .map_err(external_error)?;
    let bytes = load_metadata_file_bytes(&store, url.as_str()).await?;
    TableMetadata::from_json(&bytes).map_err(external_error)
}

/// What a catalog is asked for. It points its table at the metadata file, in which it finds the
/// rest itself; one that keeps the columns of its tables takes those given here.
fn options(metadata: &TableMetadata, file: &str) -> Result<CreateTableOptions> {
    let schema = metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{file} is not a valid metadata file: it has no schema"
        ))
    })?;
    let columns = (schema.fields().iter())
        .map(|field| {
            Ok(CreateTableColumnOptions {
                name: field.name.clone(),
                data_type: iceberg_type_to_arrow(&field.field_type)?,
                type_metadata: Default::default(),
                nullable: !field.required,
                comment: field.doc.clone(),
                default: None,
                generated_always_as: None,
                identity: None,
            })
        })
        .collect::<Result<_>>()?;
    Ok(CreateTableOptions {
        columns,
        comment: metadata.properties.get("comment").cloned(),
        constraints: vec![],
        location: Some(metadata.location.clone()),
        format: "iceberg".to_string(),
        partition_by: vec![],
        sort_by: vec![],
        bucket_by: None,
        mode: CreateTableMode::Create,
        properties: vec![(
            METADATA_LOCATION_UNDERSCORE_KEY.to_string(),
            file.to_string(),
        )],
        is_external: true,
        phase: CreateTablePhase::Statement,
        publish_deadline: Some(PublishDeadline::start()),
    })
}

fn output(call: &LakeProcedureCall, metadata: &TableMetadata) -> Result<RecordBatch> {
    let snapshot = metadata.current_snapshot();
    let total = |key: &str| {
        let summary = &snapshot?.summary.additional_properties;
        summary.get(key)?.parse::<i64>().ok()
    };
    let columns = [
        snapshot.map(|snapshot| snapshot.snapshot_id()),
        total("total-records"),
        total("total-data-files"),
    ]
    .into_iter()
    .map(|value| Arc::new(Int64Array::from(vec![value])) as _)
    .collect();
    Ok(RecordBatch::try_new(
        call.invocation.procedure.schema(),
        columns,
    )?)
}
