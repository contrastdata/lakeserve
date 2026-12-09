use datafusion_common::Result;

use crate::io::StoreContext;
use crate::table::metadata_loader::list_metadata_versions;

/// List all metadata files in the table's `metadata/` prefix that correspond to the
/// given version number.
pub async fn metadata_files_for_version(
    store_ctx: &StoreContext,
    version: i32,
) -> Result<Vec<String>> {
    let prefix = object_store::path::Path::from("metadata/");
    Ok(list_metadata_versions(store_ctx.prefixed.as_ref(), &prefix)
        .await?
        .into_iter()
        .filter(|(found, _)| *found == version)
        .map(|(_, object)| object.location.to_string())
        .collect())
}
