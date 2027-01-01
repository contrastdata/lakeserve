//! Explicit, bounded index maintenance. The coordinator selects whole physical files from the live
//! data manifests. Only the coordinator can upload new companions and publish their receipts.
//! A successful repeat with no missing work reads metadata alone and creates no snapshot.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result, exec_err, plan_err};
use datafusion::execution::TaskContext;
use educe::Educe;
use futures::{Stream, StreamExt, TryStreamExt, future, stream};
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_common_datafusion::catalog::PublishDeadline;
use lakeserve_source::datasource::SourceInfo;
use lakeserve_source::lakeprocedure::{
    LakeProcedureCall, LakeProcedureInvocation, LakeProcedurePredicate,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::arguments::{optional_bool, optional_i64, required_string};
use super::rewrite_data_files::selection_filters;
use super::snapshot::commit_prepared_operation;
use super::table::{ProcedureTable, current_metadata_location};
use crate::cache::IcebergMetadataCache;
use crate::datasource::predicate::Predicate;
use crate::datasource::scan::snapshot_files::{CachedManifest, ResolvedManifest, SnapshotFiles};
use crate::equality_index::coverage::{Verifier, definitions, unknown};
use crate::equality_index::{IndexWriter, IndexedField, MAX_ROWS, TextIndex, configured_columns};
use crate::io::StoreContext;
use crate::lake_source::{IcebergReadPurpose, load_iceberg_read_table, require_text_indexes};
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::spec::avro_utils::MetadataCompression;
use crate::spec::{
    DataFile, DataFileFormat, FormatVersion, Manifest, ManifestFile, PartitionSpec, TableMetadata,
};
use crate::table::Table;

mod commit;

const DEFAULT_FILES: i64 = 32;
const MAX_FILES: i64 = 1024;
const DEFAULT_BYTES: i64 = 1 << 30;

/// A snapshot ID alone cannot guard a change to the schema or index declarations.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe, Serialize, Deserialize)]
#[educe(PartialOrd)]
pub(crate) struct MaterializePlan {
    table_uuid: Uuid,
    schema_id: i32,
    format: u8,
    definitions: BTreeMap<String, String>,
    field_id: i32,
    max_files: i64,
    max_bytes: i64,
    verify: bool,
    dry_run: bool,
    #[educe(PartialOrd(ignore))]
    predicate: Option<Predicate>,
}

fn declarations(metadata: &TableMetadata) -> BTreeMap<String, String> {
    configured_columns(&metadata.properties)
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

impl MaterializePlan {
    fn validate(&self, metadata: &TableMetadata) -> Result<()> {
        if metadata.table_uuid != Some(self.table_uuid)
            || metadata.current_schema_id != self.schema_id
            || metadata.format_version as u8 != self.format
            || declarations(metadata) != self.definitions
            || !metadata.encryption_keys.is_empty()
            || metadata
                .current_snapshot()
                .is_some_and(|s| s.key_id.is_some())
        {
            return exec_err!(
                "Iceberg table, schema or indexes changed during MATERIALIZE INDEX. Retry against the current table"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
struct Results {
    selected_files: i64,
    selected_bytes: i64,
    deferred_files: i64,
    skipped_files: i64,
    built: i64,
    reused: i64,
    bytes: i64,
    snapshot_id: Option<i64>,
}

impl Results {
    fn output(&self, invocation: &LakeProcedureInvocation) -> Result<RecordBatch> {
        let mut columns: Vec<ArrayRef> = [
            self.selected_files,
            self.selected_bytes,
            self.built,
            self.reused,
            self.bytes,
            self.deferred_files,
            self.skipped_files,
        ]
        .into_iter()
        .map(|n| Arc::new(Int64Array::from(vec![n])) as ArrayRef)
        .collect();
        columns.push(Arc::new(Int64Array::from(vec![self.snapshot_id])));
        Ok(RecordBatch::try_new(
            invocation.procedure.schema(),
            columns,
        )?)
    }
}

pub(super) async fn plan(
    session: &dyn Session,
    info: SourceInfo,
    predicates: &[LakeProcedurePredicate],
    call: &LakeProcedureCall,
) -> Result<MaterializePlan> {
    require_text_indexes(session.config())?;
    let invocation = &call.invocation;
    let name = required_string(invocation, "index_name")?;
    let max_files = optional_i64(invocation, "max_files")?.unwrap_or(DEFAULT_FILES);
    let max_bytes = optional_i64(invocation, "max_bytes")?.unwrap_or(DEFAULT_BYTES);
    if !(1..=MAX_FILES).contains(&max_files) || max_bytes <= 0 {
        return plan_err!(
            "MATERIALIZE INDEX requires max_files between 1 and {MAX_FILES} and positive max_bytes"
        );
    }
    let verify = optional_bool(invocation, "verify")?.unwrap_or(false);
    let case_sensitive = info.settings.case_sensitive;
    let (table, _) = load_iceberg_read_table(session, info, IcebergReadPurpose::DataScan).await?;
    let metadata = table.metadata();
    let Some(uuid) = metadata
        .table_uuid
        .filter(|_| metadata.format_version >= FormatVersion::V2)
    else {
        return plan_err!("MATERIALIZE INDEX requires an Iceberg v2 or v3 table with a UUID");
    };
    if !metadata.encryption_keys.is_empty()
        || metadata
            .current_snapshot()
            .is_some_and(|s| s.key_id.is_some())
    {
        return plan_err!("MATERIALIZE INDEX does not support encrypted Iceberg tables");
    }
    let (_, named) = definitions(metadata)?;
    let mut matching = named.into_iter().filter(|index| {
        index.name == name || (!case_sensitive && index.name.eq_ignore_ascii_case(&name))
    });
    let Some(index) = matching.next() else {
        return plan_err!(
            "Index '{name}' does not exist. Use SHOW INDEXES to list the declared text indexes"
        );
    };
    if matching.next().is_some() {
        return plan_err!("Ambiguous index name '{name}'");
    }
    let schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Missing Iceberg schema".into()))?;
    let filters = selection_filters(predicates)?;
    let predicate = (!filters.is_empty()).then(|| Predicate::conjunction(schema, &filters));
    if predicate.as_ref().is_some_and(|p| !p.supported()) {
        return plan_err!(
            "MATERIALIZE INDEX cannot translate WHERE into an Iceberg file predicate"
        );
    }
    Ok(MaterializePlan {
        table_uuid: uuid,
        schema_id: metadata.current_schema_id,
        format: metadata.format_version as u8,
        definitions: declarations(metadata),
        field_id: index.field.field_id,
        max_files,
        max_bytes,
        predicate,
        verify,
        dry_run: optional_bool(invocation, "dry_run")?.unwrap_or(false),
    })
}

/// On a cache hit, only a manifest selected for replacement needs a full decode. On a
/// miss retain the full entries until selection completes so the same GET serves both.
enum Entries {
    Cached(ResolvedManifest),
    Full(Manifest),
}

impl Entries {
    /// A cache hit has enough information for selection, but misses the original
    /// snapshot and file sequence numbers required to rewrite the manifest.
    async fn full(
        self,
        store: &StoreContext,
        parent: &ManifestFile,
        version: FormatVersion,
        selected: &[usize],
    ) -> Result<Manifest> {
        Ok(match self {
            Self::Full(entries) => entries,
            Self::Cached(cached) => {
                let entries = commit::existing(store, parent, version).await?;
                if selected.iter().any(|&i| {
                    entries.entries().get(i).is_none_or(|e| {
                        let file = &cached[i].data_file;
                        file.file_path != e.data_file.file_path
                            || file.file_size_in_bytes != e.data_file.file_size_in_bytes
                            || file.record_count != e.data_file.record_count
                    })
                }) {
                    return exec_err!("Selected files changed during MATERIALIZE INDEX");
                }
                entries
            }
        })
    }

    fn len(&self) -> usize {
        match self {
            Self::Cached(entries) => entries.len(),
            Self::Full(manifest) => manifest.entries().len(),
        }
    }

    fn file(&self, i: usize) -> &DataFile {
        match self {
            Self::Cached(entries) => &entries[i].data_file,
            Self::Full(manifest) => &manifest.entries()[i].data_file,
        }
    }
}

enum Build {
    Reuse(TextIndex),
    New(
        Vec<u8>,
        datafusion::execution::memory_pool::MemoryReservation,
    ),
}

impl MaterializePlan {
    async fn read<'a>(
        &self,
        store: &StoreContext,
        cache: &IcebergMetadataCache,
        base: &'a TableMetadata,
        manifest: &'a CachedManifest,
    ) -> Result<Option<(&'a CachedManifest, Option<&'a PartitionSpec>, Entries)>> {
        let parent = &manifest.entry;
        let spec = base
            .partition_specs
            .iter()
            .find(|s| s.spec_id() == parent.partition_spec_id);
        if let (Some(predicate), Some(spec), Some(parts)) =
            (&self.predicate, spec, &parent.partitions)
            && !predicate.manifest(spec, parts).may_match()
        {
            return Ok(None);
        }
        if parent.key_metadata.is_some() {
            return exec_err!("MATERIALIZE INDEX cannot read an encrypted manifest");
        }
        let entries = match manifest.cached_files(&cache.manifests).await {
            Some(entries) => Entries::Cached(entries),
            None => Entries::Full(commit::existing(store, parent, base.format_version).await?),
        };
        Ok(Some((manifest, spec, entries)))
    }
}

/// Keep each entry in the manifest that owns it. Only the file builds run across
/// manifest boundaries, within the group of manifests already decoded.
struct Selected<'a> {
    parent: &'a ManifestFile,
    manifest: Manifest,
    files: Vec<usize>,
    updates: Vec<commit::Update>,
}

struct Batch<'a> {
    store: &'a StoreContext,
    schema: &'a crate::spec::Schema,
    specs: &'a [PartitionSpec],
    field: IndexedField,
    writer: Arc<IndexWriter>,
    verifier: Verifier,
}

impl Batch<'_> {
    async fn select(
        &self,
        plan: &MaterializePlan,
        entries: &Entries,
        spec: Option<&PartitionSpec>,
        results: &mut Results,
    ) -> Vec<usize> {
        let (store, field, verifier) = (self.store, self.field, &self.verifier);
        let checks = stream::iter(0..entries.len())
            .map(|i| async move {
                let file = entries.file(i);
                if plan
                    .predicate
                    .as_ref()
                    .is_some_and(|p| !p.file(file, spec).may_match())
                {
                    return None;
                }
                if file
                    .text_index
                    .as_ref()
                    .is_some_and(|index| index.covers(field))
                    && (!plan.verify
                        || verifier
                            .check(store, file)
                            .await
                            .is_some_and(|r| r.covers(field)))
                {
                    return None;
                }
                Some(i)
            })
            .buffered(16);
        let mut checks = std::pin::pin!(checks);
        let mut selected = Vec::new();
        while let Some(check) = checks.next().await {
            let Some(i) = check else { continue };
            let file = entries.file(i);
            if file.file_format != DataFileFormat::Parquet
                || file.key_metadata.is_some()
                || !(1..=MAX_ROWS as u64).contains(&file.record_count)
                || file.file_size_in_bytes > plan.max_bytes as u64
                || store.resolve_to_absolute_path(&file.file_path).is_err()
            {
                results.skipped_files += 1;
            } else if results.selected_files >= plan.max_files
                || file.file_size_in_bytes > (plan.max_bytes - results.selected_bytes) as u64
            {
                results.deferred_files += 1;
            } else {
                selected.push(i);
                results.selected_files += 1;
                results.selected_bytes += file.file_size_in_bytes as i64;
            }
        }
        selected
    }

    /// A file per manifest is common after small appends. Fill the same two build
    /// slots from the entire group, without increasing the number of live payloads.
    /// Register every upload for cleanup before the next cancellation point.
    async fn build_files(
        &self,
        selected: &mut [Selected<'_>],
        uploads: &mut UncommittedFiles,
        results: &mut Results,
    ) -> Result<()> {
        let (store, field, verifier, writer) =
            (self.store, self.field, &self.verifier, &self.writer);
        let mut receipts = vec![];
        {
            let files = selected
                .iter()
                .enumerate()
                .flat_map(|(m, group)| group.files.iter().map(move |&i| (m, i)))
                .collect::<Vec<_>>();
            let manifests = &*selected;
            let builds = stream::iter(files)
                .map(|key @ (m, i)| async move {
                    let file = &manifests[m].manifest.entries()[i].data_file;
                    if unknown(file, field.field_id)
                        && let Some(index) = verifier.check(store, file).await
                        && index.covers(field)
                    {
                        return Ok((key, Some(Build::Reuse(index))));
                    }
                    let build = writer
                        .materialize(store, file, self.schema, self.specs)
                        .await?;
                    Ok::<_, DataFusionError>((
                        key,
                        build.map(|(data, memory)| Build::New(data, memory)),
                    ))
                })
                .buffer_unordered(2);
            let mut builds = std::pin::pin!(builds);
            while let Some((key, build)) = builds.try_next().await? {
                let Some(build) = build else {
                    // Discovery may have read the entire projection. Keep the
                    // file and bytes charged to this invocation's limits.
                    results.skipped_files += 1;
                    continue;
                };
                let (index, upload) = match build {
                    Build::Reuse(index) => {
                        results.reused += 1;
                        (index, None)
                    }
                    Build::New(bytes, reservation) => {
                        let id = Uuid::new_v4();
                        let index =
                            TextIndex::for_payload(&writer.config().fields, &bytes, Some(id))
                                .ok_or_else(|| {
                                    DataFusionError::Execution(
                                        "Invalid text index directory".into(),
                                    )
                                })?;
                        let path = store.resolve_to_absolute_path(&TextIndex::location(id))?;
                        IndexWriter::upload(&store.base, &path, bytes, reservation, false).await?;
                        uploads.push(&store.base, path.clone());
                        results.bytes += i64::from(index.bytes);
                        results.built += 1;
                        (index, Some(path))
                    }
                };
                receipts.push((key, index, upload));
            }
        }
        for ((m, i), index, upload) in receipts {
            let group = &mut selected[m];
            let entry = Arc::make_mut(&mut group.manifest.entries[i]);
            group
                .updates
                .push(commit::Update::install(entry, index, upload));
        }

        Ok(())
    }
}

/// Decoding a manifest and writing its replacement both use the manifest CPU pool.
/// Finish each group of reads before yielding any entries. With buffered reads a
/// pending future can reserve the last permit, then go unpolled while its consumer
/// waits for that same permit to re-read or replace a selected manifest.
fn manifest_reads<T, F: Future<Output = Result<T>>>(
    reads: impl Iterator<Item = F>,
) -> impl Stream<Item = Result<Vec<T>>> {
    async_stream::try_stream! {
        let mut reads = reads.peekable();
        while reads.peek().is_some() {
            yield future::try_join_all(reads.by_ref().take(8)).await?;
        }
    }
}

pub(crate) async fn execute(
    ctx: &TaskContext,
    table: &ProcedureTable,
    plan: &MaterializePlan,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    require_text_indexes(ctx.session_config())?;
    let mut results = Results::default();
    let url = table.table_url().await?;
    let cache = IcebergMetadataCache::of(ctx.session_config())?;
    let location =
        current_metadata_location(ctx, &table.table_properties, table.lakehouse_table()).await?;
    let current = Table::load_with_metadata_location(
        ctx.runtime_env().as_ref(),
        &cache,
        url.clone(),
        location,
    )
    .await?;
    let base = current.metadata();
    // Bind the meaning of the operation at planning, and the physical
    // files and their budgets at execution. Appends can land in between.
    plan.validate(base)?;
    let Some(snapshot) = base.current_snapshot() else {
        return results.output(invocation);
    };
    let store = current
        .store_context()
        .clone()
        .with_metadata_cache(Some(Arc::clone(&cache)))
        .restrict_to_store(store_scope(url.scheme(), url.authority()).into())
        .with_manifest_schemas(base.schemas.clone().into());
    let files = SnapshotFiles::load(
        &cache,
        &url,
        &store,
        snapshot.manifest_list(),
        base.format_version,
    )
    .await?;
    let (config, _) = definitions(base)?;

    let field = config
        .fields
        .iter()
        .find(|f| f.field_id == plan.field_id)
        .copied()
        .ok_or_else(|| DataFusionError::Execution("Missing bound index field".into()))?;
    let batch = Batch {
        field,
        store: &store,
        schema: base
            .current_schema()
            .ok_or_else(|| DataFusionError::Execution("Missing Iceberg schema".into()))?,
        specs: &base.partition_specs,
        writer: Arc::new(IndexWriter::new(config, ctx.memory_pool())),
        verifier: Verifier::new(&url)?,
    };
    let mut uploads = UncommittedFiles::default();
    let deadline = PublishDeadline::start();
    let compression =
        MetadataCompression::of_manifests(&base.properties).map_err(DataFusionError::Plan)?;
    let mut changes = commit::Changes::new(ctx, &files, &store, &url, compression);
    let manifests = files.data_manifests();
    let reads = manifest_reads(
        (0..manifests.len()).map(|i| plan.read(&store, &cache, base, &manifests[i])),
    );
    let mut reads = std::pin::pin!(reads);
    while let Some(group) = reads.try_next().await? {
        let mut selected = vec![];
        for (manifest, spec, entries) in group.into_iter().flatten() {
            let files = batch.select(plan, &entries, spec, &mut results).await;
            if plan.dry_run || files.is_empty() {
                if let Entries::Full(full) = entries {
                    manifest.remember_existing(&cache.manifests, full).await;
                }
                continue;
            }
            let parent = &manifest.entry;
            let manifest = entries
                .full(&store, parent, base.format_version, &files)
                .await?;
            selected.push(Selected {
                parent,
                manifest,
                files,
                updates: vec![],
            });
        }
        batch
            .build_files(&mut selected, &mut uploads, &mut results)
            .await?;
        for group in selected {
            if !group.updates.is_empty() {
                changes.replace(&mut uploads, group).await?;
            }
        }
    }
    if plan.dry_run || results.built + results.reused == 0 {
        return results.output(invocation);
    }
    let committed = commit_prepared_operation(
        ctx,
        &url,
        &table.table_properties,
        table.lakehouse_table(),
        false,
        Some(plan.table_uuid),
        (deadline, uploads),
        |metadata| changes.prepare(&cache, plan, metadata, results),
    )
    .await?;
    let (results, obsolete) = committed.output;
    // Only a confirmed commit can make a staged replacement or companion
    // obsolete. On retries it may still be needed, and on a no-op the
    // unsubmitted upload guard cleans up the whole batch.
    if results.snapshot_id.is_some() && !obsolete.is_empty() {
        let mut cleanup = UncommittedFiles::default();
        for path in obsolete {
            cleanup.push(&store.base, path);
        }
        cleanup.delete().await;
    }
    results.output(invocation)
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use tokio::sync::Semaphore;

    use super::manifest_reads;
    use crate::utils::external_error;

    #[tokio::test]
    async fn replacement_can_acquire_the_only_manifest_permit() -> datafusion::common::Result<()> {
        let pool = Semaphore::new(1);
        let reads = manifest_reads((0..17).map(|i| {
            let pool = &pool;
            async move {
                let _decode = pool.acquire().await.map_err(external_error)?;
                tokio::task::yield_now().await;
                Ok(i)
            }
        }));
        let mut reads = std::pin::pin!(reads);
        for group in (0..17).collect::<Vec<_>>().chunks(8) {
            assert_eq!(reads.try_next().await?.as_deref(), Some(group));
            assert!(pool.try_acquire().is_ok());
        }
        assert_eq!(reads.try_next().await?, None);
        Ok(())
    }
}
