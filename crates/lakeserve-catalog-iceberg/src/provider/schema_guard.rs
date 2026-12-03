use std::sync::Arc;

use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::provider::Namespace;
use lakeserve_iceberg::spec::{NestedField, Schema, TableMetadata, Type};

use super::IcebergRestCatalogProvider;
use crate::r#gen;

impl IcebergRestCatalogProvider {
    fn uses_glue_rest(&self) -> bool {
        self.options
            .sigv4
            .as_ref()
            .is_some_and(|options| options.service.as_deref() == Some("glue"))
    }

    pub(super) fn validate_glue_schema(&self, schema: &r#gen::Schema) -> CatalogResult<()> {
        if self.uses_glue_rest() {
            validate_schema(&Schema::try_from(schema.clone())?)?;
        }
        Ok(())
    }

    pub(super) async fn validate_glue_metadata_location(
        &self,
        location: &str,
    ) -> CatalogResult<Option<Arc<TableMetadata>>> {
        if !self.uses_glue_rest() {
            return Ok(None);
        }
        let files = self
            .options
            .metadata_files
            .as_ref()
            .ok_or_else(|| unsupported("authoritative metadata-file access is unavailable"))?;
        let metadata = files.load(location).await.map_err(|error| {
            unsupported(&format!("cannot verify authoritative metadata: {error}"))
        })?;
        for schema in &metadata.schemas {
            validate_schema(schema)?;
        }
        Ok(Some(metadata))
    }

    pub(super) async fn validate_glue_commit(
        &self,
        database: &Namespace,
        table: &str,
        request: &mut r#gen::CommitTableRequest,
    ) -> CatalogResult<()> {
        if !self.uses_glue_rest() {
            return Ok(());
        }
        for update in &request.updates {
            let update = serde_json::to_value(update).map_err(|error| {
                CatalogError::External(format!("invalid REST table update: {error}"))
            })?;
            if update.get("action").and_then(serde_json::Value::as_str) == Some("add-schema") {
                let schema = serde_json::from_value::<Schema>(update["schema"].clone()).map_err(
                    |error| unsupported(&format!("cannot verify requested schema: {error}")),
                )?;
                validate_schema(&schema)?;
            }
        }
        if request
            .requirements
            .iter()
            .any(|requirement| matches!(requirement, r#gen::TableRequirement::AssertCreate))
        {
            return Ok(());
        }
        let base = self
            .load_table_result(database, table, None, super::TableLoad::Commit)
            .await?;
        let location = base.metadata_location.as_deref().ok_or_else(|| {
            unsupported("the catalog did not provide an authoritative metadata location")
        })?;
        let metadata = self
            .validate_glue_metadata_location(location)
            .await?
            .ok_or_else(|| unsupported("authoritative schema verification did not complete"))?;
        let uuid = metadata
            .table_uuid
            .ok_or_else(|| unsupported("the authoritative table UUID is missing"))?;
        for requirement in [
            serde_json::json!({"type": "assert-table-uuid", "uuid": uuid}),
            serde_json::json!({"type": "assert-current-schema-id", "current-schema-id": metadata.current_schema_id}),
        ] {
            let requirement = serde_json::from_value(requirement).map_err(|error| {
                CatalogError::External(format!("invalid schema requirement: {error}"))
            })?;
            request.requirements.push(requirement);
        }
        Ok(())
    }
}

/// Glue's Iceberg REST endpoint lowercases a table's column names, in the schema it serves and in
/// the metadata it writes for any commit, even one that leaves the schema as it is: a commit that
/// only sets a property or statistics renames `OrderID` to `orderid`. A `glue` catalog writes the
/// metadata itself, as Iceberg's `GlueCatalog` does, so it keeps the spelling.
fn unsupported(detail: &str) -> CatalogError {
    CatalogError::CommitRejected(format!(
        "[UNSUPPORTED_GLUE_REST_SCHEMA] Glue REST writes cannot preserve case-sensitive schema spelling: {detail}; publication refused. A `glue` catalog commits to the same tables and keeps their spelling"
    ))
}

fn validate_schema(schema: &Schema) -> CatalogResult<()> {
    for field in schema.as_struct().fields() {
        validate_field(field)?;
    }
    Ok(())
}

fn validate_field(field: &NestedField) -> CatalogResult<()> {
    if field.name.to_lowercase() != field.name {
        return Err(unsupported(&format!(
            "field '{}' would be lowercased",
            field.name
        )));
    }
    match field.field_type.as_ref() {
        Type::Primitive(_) => Ok(()),
        Type::Struct(fields) => {
            for field in fields.fields() {
                validate_field(field)?;
            }
            Ok(())
        }
        Type::List(list) => validate_field(&list.element_field),
        Type::Map(map) => {
            validate_field(&map.key_field)?;
            validate_field(&map.value_field)
        }
    }
}
