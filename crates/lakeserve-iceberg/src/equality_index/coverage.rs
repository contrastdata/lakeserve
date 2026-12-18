//! Coverage is a property of the live files and *current* declarations. CREATE/DROP INDEX
//! can change the latter without changing the snapshot. Cache only the immutable manifests.

use std::sync::Arc;
use std::time::Duration;

use datafusion::catalog::Session;
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::object_store::ObjectStoreUrl;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_source::lakesource::IndexCoverage;
use url::Url;

use super::{
    INDEX_PREFIX, IndexCache, IndexConfig, IndexedField, Marker, TextIndex, configured_columns,
    index_cache, inverted, marked_field,
};
use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::files_relation::{read_manifests, selection_concurrency};
use crate::datasource::scan::snapshot_files::{SnapshotFiles, live_data_files};
use crate::io::StoreContext;
use crate::spec::{DataFile, TableMetadata};
use crate::table::Table;
use crate::utils::{external_error, get_object_store_from_session, immutable_object_meta};

pub(crate) struct NamedIndex<'a> {
    pub(crate) name: &'a str,
    column: &'a str,
    pub(crate) field: IndexedField,
}

pub(crate) fn definitions(metadata: &TableMetadata) -> Result<(IndexConfig, Vec<NamedIndex<'_>>)> {
    let schema = metadata
        .current_schema()
        .ok_or_else(|| plan_datafusion_err!("Missing Iceberg schema"))?;
    let config = IndexConfig::resolve(&metadata.properties, schema)?
        .unwrap_or(IndexConfig { fields: vec![] });
    let mut named = vec![];
    for (key, column) in configured_columns(&metadata.properties) {
        if let Some(name) = key.strip_prefix(INDEX_PREFIX)
            && let Some(field) = config.fields.iter().find(|field| {
                schema
                    .field_by_id(field.field_id)
                    .is_some_and(|f| f.name == column)
            })
        {
            named.push(NamedIndex {
                name,
                column,
                field: *field,
            });
        }
    }
    Ok((config, named))
}

pub(crate) fn unknown(file: &DataFile, id: i32) -> bool {
    file.text_index.is_none()
        && match file.file_path.rsplit('/').next().and_then(marked_field) {
            Some(Marker::Single(field)) => id == field,
            Some(Marker::Multiple) => true,
            _ => false,
        }
}

pub(crate) struct Verifier {
    url: ObjectStoreUrl,
    // Never report yesterday's cached success for an object that has since disappeared.
    cache: IndexCache,
}

impl Verifier {
    pub(crate) fn new(url: &Url) -> Result<Self> {
        Ok(Self {
            url: ObjectStoreUrl::parse(&url[..url::Position::BeforePath])
                .map_err(external_error)?,
            cache: index_cache(0),
        })
    }

    pub(crate) async fn check(&self, store: &StoreContext, file: &DataFile) -> Option<TextIndex> {
        let path = store.resolve_to_absolute_path(&file.file_path).ok()?;
        let object = immutable_object_meta(path, file.file_size_in_bytes);
        let index = file.text_index.as_deref();
        let attachment = index.map(|index| index.clone().attach(store));
        let open = inverted::Reader::open_index(
            &store.base,
            &self.url,
            &object,
            file.record_count,
            &self.cache,
            attachment.as_ref(),
            true,
        );
        let reader = tokio::time::timeout(Duration::from_secs(10), open)
            .await
            .ok()??;
        Some(reader.receipt(index.and_then(|r| r.generation)))
    }
}

/// A receipt is sufficient for the default report. When checking storage, read
/// each relevant companion just once, even if it covers several declarations.
fn record(
    rows: &mut [(IndexedField, IndexCoverage)],
    file: &DataFile,
    receipt: Option<&TextIndex>,
    checked: bool,
) {
    for (field, row) in rows {
        row.files += 1;
        row.rows = row.rows.saturating_add(file.record_count);
        row.data_bytes = row.data_bytes.saturating_add(file.file_size_in_bytes);
        if let Some(index) = receipt.filter(|index| index.covers(*field)) {
            row.indexed_files += 1;
            row.indexed_rows = row.indexed_rows.saturating_add(file.record_count);
            row.indexed_data_bytes = row
                .indexed_data_bytes
                .saturating_add(file.file_size_in_bytes);
            row.index_bytes = row.index_bytes.saturating_add(u64::from(index.bytes));
        } else if !checked && unknown(file, field.field_id) {
            row.unknown_files += 1;
        } else if checked && receipt.is_none() && expected(file, *field) {
            row.unreadable_files += 1;
        }
    }
}

fn expected(file: &DataFile, field: IndexedField) -> bool {
    file.text_index.as_deref().map_or_else(
        || unknown(file, field.field_id),
        |index| index.covers(field),
    )
}

pub(crate) async fn coverage(
    session: &dyn Session,
    table: &Table,
    verify: bool,
) -> Result<Vec<IndexCoverage>> {
    let metadata = table.metadata();
    let (_, named) = definitions(metadata)?;
    let enabled = IcebergMetadataCache::text_indexes_enabled(session.config());
    let mut rows = named
        .into_iter()
        .map(
            |NamedIndex {
                 name,
                 column,
                 field,
             }| {
                (
                    field,
                    IndexCoverage {
                        name: name.to_string(),
                        column: column.to_string(),
                        snapshot_id: metadata.current_snapshot().map(|s| s.snapshot_id()),
                        enabled,
                        ..Default::default()
                    },
                )
            },
        )
        .collect::<Vec<_>>();
    let Some(snapshot) = metadata.current_snapshot().filter(|_| !rows.is_empty()) else {
        return Ok(rows.into_iter().map(|(_, row)| row).collect());
    };
    let url = table.table_url();
    let cache = IcebergMetadataCache::of(session.config())?;
    let store = StoreContext::new(get_object_store_from_session(session, url)?, url)?
        .with_metadata_cache(Some(Arc::clone(&cache)))
        .restrict_to_store(store_scope(url.scheme(), url.authority()).into())
        .with_manifest_schemas(metadata.schemas.clone().into());
    let files = SnapshotFiles::load(
        &cache,
        url,
        &store,
        snapshot.manifest_list(),
        metadata.format_version,
    )
    .await?;
    let entries = files.data_manifests();
    let concurrency = selection_concurrency(entries.iter().map(|m| m.entry.manifest_length));
    let manifests = read_manifests(entries.len(), concurrency, false, |i| {
        live_data_files(&cache.manifests, url, &store, &entries[i].entry)
    });
    let verifier = verify.then(|| Verifier::new(url)).transpose()?;
    let fields = rows.iter().map(|(field, _)| *field).collect::<Vec<_>>();
    let mut manifests = std::pin::pin!(manifests);
    while let Some((_, files)) = manifests.try_next().await? {
        let Some(verifier) = &verifier else {
            for entry in files.iter() {
                let file = &entry.data_file;
                record(&mut rows, file, file.text_index.as_deref(), false);
            }
            continue;
        };
        let (store, files) = (&store, &files);
        let checks = stream::iter(0..files.len())
            .map(|i| {
                let file = &files[i].data_file;
                let probe = fields.iter().any(|field| expected(file, *field));
                async move {
                    let receipt = if probe {
                        verifier.check(store, file).await
                    } else {
                        None
                    };
                    (file, receipt)
                }
            })
            .buffer_unordered(16);
        let mut checks = std::pin::pin!(checks);
        while let Some((file, receipt)) = checks.next().await {
            record(&mut rows, file, receipt.as_ref(), true);
        }
    }
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}
