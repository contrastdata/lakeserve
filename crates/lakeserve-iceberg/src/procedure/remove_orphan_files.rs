use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::TryStreamExt;
use lakeserve_catalog::lakehouse::LakehouseCapability;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::storage_credentials::{canonical_store_scheme, store_scope, unscoped_scheme};
use lakeserve_common_datafusion::catalog::{CommitAuthority, PublishDeadline};
use lakeserve_common_datafusion::extension::{SessionExtension, SessionExtensionAccessor};
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;
use object_store::ObjectStore;
use object_store::path::Path;
use url::Url;

use super::arguments::{optional_string, optional_string_map};
use super::expire_snapshots::statistics_files;
use super::reachable::{
    DEFAULT_DELETE_CONCURRENCY, Missing, TableFiles, check_unencrypted, delete_objects, gc_enabled,
    optional_bool, optional_timestamp_ms,
};
use super::table::{ProcedureTable, load_current_metadata_file};
use crate::catalog_support::commit::IcebergCatalogCommitCoordinator;
use crate::operations::write::uncommitted;
use crate::physical_plan::write_location::resolve_data_location_from_properties;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::{
    load_metadata_file_bytes, metadata_file_version_from_path,
    metadata_location_to_object_path_string,
};
use crate::utils::{
    external_error, file_url_from_absolute_path, parse_absolute_url, url_to_object_path,
};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
/// How old a file must be to be swept when the call gives no `older_than`.
const DEFAULT_OLDER_THAN_MS: i64 = 3 * DAY_MS;

/// The youngest cutoff a destructive orphan sweep accepts: 3 days (matching Spark and Iceberg's
/// default, with Lakeserve's 1-day publish deadline plus catalog and clock skew margin).
const MINIMUM_OLDER_THAN_MS: i64 = DAY_MS + 2 * (PublishDeadline::MAX_AGE.as_millis() as i64);

/// Bytes of orphan candidates found and deleted by `remove_orphan_files`.
///
/// Can be attached to a session (such as a maintenance action session) to capture per-service
/// totals, while every sweep also updates [`process_orphan_sweep_stats`].
#[derive(Debug, Default)]
pub struct OrphanSweepStats {
    pub bytes_found: AtomicU64,
    pub bytes_deleted: AtomicU64,
}

impl SessionExtension for OrphanSweepStats {
    fn name() -> &'static str {
        "orphan sweep stats"
    }
}

impl OrphanSweepStats {
    pub fn record(&self, found_bytes: u64, deleted_bytes: u64) {
        self.bytes_found.fetch_add(found_bytes, Ordering::Relaxed);
        self.bytes_deleted
            .fetch_add(deleted_bytes, Ordering::Relaxed);
    }

    pub fn bytes_found(&self) -> u64 {
        self.bytes_found.load(Ordering::Relaxed)
    }

    pub fn bytes_deleted(&self) -> u64 {
        self.bytes_deleted.load(Ordering::Relaxed)
    }
}

/// Process-wide totals of orphan bytes found and deleted across all `remove_orphan_files` calls.
pub fn process_orphan_sweep_stats() -> &'static OrphanSweepStats {
    static STATS: OnceLock<OrphanSweepStats> = OnceLock::new();
    STATS.get_or_init(OrphanSweepStats::default)
}

fn aliases(map: BTreeMap<String, String>) -> BTreeMap<String, String> {
    map.into_iter()
        .flat_map(|(names, canonical)| {
            names
                .split(',')
                .map(|name| (name.trim().to_string(), canonical.clone()))
                .collect::<Vec<_>>()
        })
        .collect()
}

struct Prefixes {
    schemes: BTreeMap<String, String>,
    authorities: BTreeMap<String, String>,
}

impl Prefixes {
    fn agrees(&self, valid: &Url, actual: &Url) -> bool {
        let equal = |map: &BTreeMap<String, String>, a: &str, b: &str| {
            map.get(a).map_or(a, String::as_str) == map.get(b).map_or(b, String::as_str)
        };
        let (a, b) = (
            unscoped_scheme(valid.scheme()),
            unscoped_scheme(actual.scheme()),
        );
        (equal(&self.schemes, a, b) || canonical_store_scheme(a) == canonical_store_scheme(b))
            && (valid.authority().is_empty()
                || equal(&self.authorities, valid.authority(), actual.authority()))
    }
}

async fn load_sweep_metadata(
    ctx: &TaskContext,
    table_url: &Url,
    table: &ProcedureTable,
    store: &Arc<dyn ObjectStore>,
    authoritative: Option<&lakeserve_common_datafusion::catalog::LakehouseExecutionContext>,
    scope: &str,
) -> Result<(String, TableMetadata)> {
    if let Some(target) = authoritative {
        let Some(location) = IcebergCatalogCommitCoordinator::load_current_metadata_location(
            ctx,
            target.catalog_table(),
        )
        .await?
        else {
            return plan_err!("Orphan sweep target no longer exists");
        };
        if parse_absolute_url(&location)
            .is_some_and(|url| store_scope(url.scheme(), url.authority()) != scope)
        {
            return plan_err!("Orphan sweep metadata location is outside the table's object store");
        }
        let path = metadata_location_to_object_path_string(&location)?;
        let metadata = TableMetadata::from_json(&load_metadata_file_bytes(store, &path).await?)
            .map_err(external_error)?;
        Ok((path, metadata))
    } else {
        load_current_metadata_file(
            ctx,
            table_url,
            &table.table_properties,
            table.lakehouse_table(),
        )
        .await
    }
}

fn validate_target(
    ctx: &TaskContext,
    metadata: &TableMetadata,
    expected: Option<uuid::Uuid>,
    scope: &str,
    root: &Path,
) -> Result<()> {
    crate::catalog_tables::check_base(ctx, metadata, expected)?;
    let directory = parse_absolute_url(&metadata.location)
        .or_else(|| file_url_from_absolute_path(&metadata.location));
    if !directory.is_some_and(|url| {
        store_scope(url.scheme(), url.authority()) == scope
            && url_to_object_path(&url).is_ok_and(|path| path == *root)
    }) {
        return plan_err!("Orphan sweep target location changed");
    }
    Ok(())
}

struct ReachabilityScan {
    seen_snapshots: HashSet<i64>,
    seen_manifests: HashSet<String>,
    local_reachable: Vec<Path>,
    conflicts: HashSet<Path>,
}

/// Removes files reachable from `metadata`'s snapshots not already in `scan.seen_snapshots`, plus
/// `metadata`'s statistics and metadata-log entries, from `old`.
async fn subtract_reachable(
    ctx: &TaskContext,
    table_url: &Url,
    metadata: &TableMetadata,
    prefixes: &Prefixes,
    track_local: bool,
    old: &mut BTreeMap<Path, u64>,
    scan: &mut ReachabilityScan,
) -> Result<()> {
    let files = TableFiles::new(ctx, table_url, metadata, None)?;
    let new_snapshots = metadata
        .snapshots
        .iter()
        .filter(|s| scan.seen_snapshots.insert(s.snapshot_id()))
        .collect::<Vec<_>>();
    let at = |raw: &str| {
        parse_absolute_url(raw)
            .filter(|url| prefixes.agrees(url, table_url))
            .map_or_else(
                || raw.to_owned(),
                |url| format!("{}{}", &table_url[..url::Position::BeforePath], url.path()),
            )
    };
    let lists = if new_snapshots.is_empty() {
        Vec::new()
    } else {
        files
            .snapshot_manifests_at(&new_snapshots, Missing::Fails, at)
            .await?
    };
    let mut new_manifests = Vec::new();
    for list in &lists {
        for manifest in &list.manifests {
            if scan.seen_manifests.insert(manifest.clone()) {
                new_manifests.push(manifest.clone());
            }
        }
    }
    let live = if new_manifests.is_empty() {
        Vec::new()
    } else {
        let read: Vec<_> = new_manifests.iter().map(|s| at(s)).collect();
        files.live_files(read, Missing::Fails, None).await?
    };
    let retained = lists
        .iter()
        .filter_map(|l| l.list.as_deref())
        .chain(new_manifests.iter().map(String::as_str))
        .chain(live.iter().map(|(_, path)| path.as_str()))
        .chain(statistics_files(metadata, |_| true))
        .chain(
            metadata
                .metadata_log
                .iter()
                .map(|log| log.metadata_file.as_str()),
        );
    for raw in retained {
        if let Some(url) = parse_absolute_url(raw) {
            let path = url_to_object_path(&url)?;
            if track_local {
                scan.local_reachable.push(path.clone());
            }
            if prefixes.agrees(&url, table_url) {
                old.remove(&path);
            } else if old.contains_key(&path) {
                scan.conflicts.insert(path);
            }
        } else {
            for path in files.paths(raw)? {
                old.remove(&path);
                if track_local {
                    scan.local_reachable.push(path);
                }
            }
        }
    }
    Ok(())
}

pub(super) async fn sweep(
    ctx: &TaskContext,
    table_url: &Url,
    table: &ProcedureTable,
    call: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let now = chrono::Utc::now().timestamp_millis();
    let older = optional_timestamp_ms(call, "older_than")?.unwrap_or(now - DEFAULT_OLDER_THAN_MS);
    let dry = optional_bool(call, "dry_run")?;
    let mode = optional_string(call, "prefix_mismatch_mode")?
        .unwrap_or_else(|| "ERROR".into())
        .to_ascii_uppercase();
    if !matches!(mode.as_str(), "ERROR" | "IGNORE" | "DELETE") {
        return plan_err!(
            "Invalid prefix_mismatch_mode '{mode}': expected ERROR, IGNORE, or DELETE"
        );
    }
    let mut schemes = aliases(BTreeMap::from([("s3n,s3a".into(), "s3".into())]));
    schemes.extend(aliases(
        optional_string_map(call, "equal_schemes")?.unwrap_or_default(),
    ));
    let prefixes = Prefixes {
        schemes,
        authorities: aliases(optional_string_map(call, "equal_authorities")?.unwrap_or_default()),
    };
    let root = url_to_object_path(table_url)?;
    let location = match optional_string(call, "location")? {
        Some(raw) => table_url.join(&raw).map_err(external_error)?,
        None => table_url.clone(),
    };
    let prefix = url_to_object_path(&location)?;
    if !prefixes.agrees(&location, table_url) {
        return plan_err!("Orphan file location must be in the table's object store");
    }
    let store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let catalog_table = table.lakehouse_table();
    let authoritative = catalog_table.filter(|table| {
        matches!(
            table.commit,
            CommitAuthority::IcebergRestCommit | CommitAuthority::IcebergMetadataLocationCas
        )
    });
    let is_local_catalog = catalog_table.is_some_and(|target| {
        table_url.scheme() == "file"
            && ctx
                .extension::<CatalogManager>()
                .ok()
                .and_then(|manager| {
                    manager
                        .has_lakehouse_capability(
                            target.catalog_table(),
                            LakehouseCapability::ExactIcebergCommitBase,
                        )
                        .ok()
                })
                .unwrap_or(false)
    });
    let scope = store_scope(table_url.scheme(), table_url.authority());

    // Step 1: Read current metadata, list old files, and compute reachability WITHOUT holding any
    // publication lock so concurrent writers are never stalled during listing or manifest scans.
    let (base_location, metadata) =
        load_sweep_metadata(ctx, table_url, table, &store, authoritative, &scope).await?;
    let expected = catalog_table
        .and_then(|t| t.table_identity.table_id.as_deref())
        .map(uuid::Uuid::parse_str)
        .transpose()
        .map_err(external_error)?;
    validate_target(ctx, &metadata, expected, &scope, &root)?;

    // On local, Glue, and REST catalogs, `remove_orphan_files` deletes by default (with a 3-day
    // minimum cutoff), `dry_run => true` lists only, and `gc.enabled=false` disables it.
    let permitted = is_local_catalog || authoritative.is_some();
    let delete = dry != Some(true) && permitted;
    if dry == Some(false) && !permitted {
        return plan_err!(
            "Orphan deletion requires a catalog-managed table (local, Glue, or Iceberg REST)"
        );
    }
    if delete && older > now - MINIMUM_OLDER_THAN_MS {
        return plan_err!(
            "Destructive orphan sweeps require older_than at least {} hours in the past",
            MINIMUM_OLDER_THAN_MS / 3_600_000
        );
    }
    if delete && !prefix.prefix_matches(&root) {
        return plan_err!(
            "Cannot delete outside the table directory; an external data directory may be shared. Use dry_run => true"
        );
    }
    if !prefix.prefix_matches(&root)
        && !prefix.prefix_matches(&url_to_object_path(
            &resolve_data_location_from_properties(&metadata.properties, table_url)?,
        )?)
    {
        return plan_err!("Orphan file location must be inside the table or its data directory");
    }
    if !gc_enabled(&metadata) {
        return plan_err!("Cannot remove orphan files when gc.enabled is false");
    }
    check_unencrypted(&metadata)?;
    let hadoop = match authoritative {
        Some(table) => ctx
            .extension::<CatalogManager>()?
            .has_lakehouse_capability(
                table.catalog_table(),
                LakehouseCapability::HadoopMetadataHistory,
            )
            .map_err(external_error)?,
        None => true,
    };
    let mut old = old_files(&store, &prefix, older, hadoop).await?;
    // Never treat files currently owned by in-flight writes in this process as orphans.
    old.retain(|path, _| !uncommitted::is_in_flight(path));
    let current = Path::parse(&base_location).map_err(external_error)?;
    old.remove(&current);
    let track_local = table_url.scheme() == "file";
    let mut scan = ReachabilityScan {
        seen_snapshots: HashSet::new(),
        seen_manifests: HashSet::new(),
        local_reachable: if track_local {
            vec![current]
        } else {
            Vec::new()
        },
        conflicts: HashSet::new(),
    };
    if !old.is_empty() {
        subtract_reachable(
            ctx,
            table_url,
            &metadata,
            &prefixes,
            track_local,
            &mut old,
            &mut scan,
        )
        .await?;
    }

    // Step 2: Before deleting, recheck the table's current version (taking the local publication
    // lock only briefly for the head read, never for manifest scans or deletes) and re-read only
    // snapshots added since Step 1.
    if delete && !old.is_empty() {
        let rechecked = if is_local_catalog {
            let target = catalog_table.ok_or_else(|| {
                DataFusionError::Internal("missing catalog table for local orphan recheck".into())
            })?;
            let lock = ctx
                .extension::<CatalogManager>()?
                .lock_table_for_gc(target.catalog_table())
                .await
                .map_err(external_error)?;
            let loaded =
                load_sweep_metadata(ctx, table_url, table, &store, authoritative, &scope).await;
            drop(lock);
            loaded?
        } else {
            load_sweep_metadata(ctx, table_url, table, &store, authoritative, &scope).await?
        };
        let (recheck_location, recheck_meta) = rechecked;
        validate_target(ctx, &recheck_meta, expected, &scope, &root)?;
        if !gc_enabled(&recheck_meta) {
            return plan_err!("Cannot remove orphan files when gc.enabled is false");
        }
        check_unencrypted(&recheck_meta)?;
        if recheck_location != base_location {
            let recheck_path = Path::parse(&recheck_location).map_err(external_error)?;
            old.remove(&recheck_path);
            if track_local {
                scan.local_reachable.push(recheck_path);
            }
            subtract_reachable(
                ctx,
                table_url,
                &recheck_meta,
                &prefixes,
                track_local,
                &mut old,
                &mut scan,
            )
            .await?;
        }
        old.retain(|path, _| !uncommitted::is_in_flight(path));
    }

    for path in scan.conflicts {
        if old.contains_key(&path) {
            match mode.as_str() {
                "ERROR" => {
                    return plan_err!(
                        "Conflicting scheme or authority for {path}; configure equal_schemes or equal_authorities"
                    );
                }
                "IGNORE" => {
                    old.remove(&path);
                }
                _ => {}
            }
        }
    }

    if delete && track_local && !old.is_empty() {
        let local_reachable = scan.local_reachable;
        old = tokio::task::spawn_blocking(move || {
            local_candidates(root, old, local_reachable, older)
        })
        .await
        .map_err(external_error)??;
        old.retain(|path, _| !uncommitted::is_in_flight(path));
    }

    let bytes_found: u64 = old.values().copied().sum();
    let mut bytes_deleted: u64 = 0;

    // Step 3: Delete with no publication lock held.
    if delete && !old.is_empty() {
        let deleted = tokio::spawn(async move {
            delete_objects(
                &store,
                old.into_iter().collect(),
                DEFAULT_DELETE_CONCURRENCY,
            )
            .await
        })
        .await
        .map_err(external_error)?;
        bytes_deleted = deleted.iter().map(|(_, size)| *size).sum();
        old = deleted.into_iter().collect();
    }

    process_orphan_sweep_stats().record(bytes_found, bytes_deleted);
    if let Ok(session_stats) = ctx.extension::<OrphanSweepStats>() {
        session_stats.record(bytes_found, bytes_deleted);
    }

    let locations = old
        .into_keys()
        .map(|path| {
            let mut url = table_url.clone();
            url.set_path(&format!("/{path}"));
            url.to_string()
        })
        .collect::<Vec<_>>();
    Ok(RecordBatch::try_new(
        call.procedure.schema(),
        vec![Arc::new(StringArray::from(locations))],
    )?)
}

async fn old_files(
    store: &Arc<dyn ObjectStore>,
    prefix: &Path,
    older: i64,
    hadoop: bool,
) -> Result<BTreeMap<Path, u64>> {
    let mut listed = store.list(Some(prefix));
    let mut old = BTreeMap::new();
    while let Some(object) = listed.try_next().await? {
        if object.last_modified.timestamp_millis() < older
            && !(hadoop
                && object.location.filename().is_some_and(|name| {
                    name == "version-hint.text"
                        || (name.starts_with('v')
                            && metadata_file_version_from_path(name).is_some())
                }))
        {
            old.insert(object.location, object.size);
        }
    }
    Ok(old)
}

fn local_candidates(
    root: Path,
    paths: BTreeMap<Path, u64>,
    reachable: Vec<Path>,
    older: i64,
) -> Result<BTreeMap<Path, u64>> {
    let store = object_store::local::LocalFileSystem::new();
    let root = store.path_to_filesystem(&root)?;
    let physical = root.canonicalize()?;
    let mut kept = HashSet::new();
    for path in reachable {
        match local_key(&store.path_to_filesystem(&path)?) {
            Ok(key) => {
                kept.insert(key);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let mut candidates = BTreeMap::new();
    for (path, size) in paths {
        let file = store.path_to_filesystem(&path)?;
        let Ok(relative) = file.strip_prefix(&root) else {
            continue;
        };
        if relative
            .components()
            .any(|part| part.as_os_str().as_encoded_bytes().starts_with(b"."))
        {
            continue;
        }
        let resolved = match file.canonicalize() {
            Ok(resolved) => resolved,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if resolved == physical.join(relative)
            && !kept.contains(&local_key(&resolved)?)
            && chrono::DateTime::<chrono::Utc>::from(file.metadata()?.modified()?)
                .timestamp_millis()
                < older
        {
            candidates.insert(path, size);
        }
    }
    Ok(candidates)
}

#[cfg(unix)]
fn local_key(path: &std::path::Path) -> std::io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    path.metadata().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn local_key(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    path.canonicalize()
}

#[cfg(test)]
mod tests {
    use lakeserve_source::lakeprocedure::LakeProcedureValue;

    use super::*;
    use crate::procedure::descriptor::IcebergProcedureType;
    use crate::procedure::expire_snapshots::tests::files::{Table, with_snapshots};

    #[test]
    fn the_default_cutoff_is_past_the_minimum_and_the_minimum_past_the_deadline() {
        let deadline = PublishDeadline::MAX_AGE.as_millis() as i64;
        assert!(
            MINIMUM_OLDER_THAN_MS > deadline,
            "{MINIMUM_OLDER_THAN_MS} > {deadline}"
        );
        const {
            assert!(MINIMUM_OLDER_THAN_MS <= DEFAULT_OLDER_THAN_MS);
            assert!(MINIMUM_OLDER_THAN_MS == 3 * DAY_MS);
        }
    }

    #[tokio::test]
    async fn an_escaped_current_metadata_key_is_not_an_orphan() -> Result<()> {
        let table = Table::new();
        let url = table.url.join("/t%23/").map_err(external_error)?;
        let mut metadata = with_snapshots(&[]);
        metadata.location = url.to_string();
        let head = url
            .join("metadata/00001-head.metadata.json")
            .map_err(external_error)?;
        table
            .put(head.as_str(), metadata.to_json().map_err(external_error)?)
            .await;
        let target = ProcedureTable {
            table_location: url.to_string(),
            table_properties: vec![],
            lakehouse_table: None,
        };
        let call = LakeProcedureInvocation {
            procedure: IcebergProcedureType::RemoveOrphanFiles
                .descriptor()
                .ok_or_else(|| DataFusionError::Internal("missing descriptor".into()))?,
            arguments: vec![
                LakeProcedureValue::Utf8("t".into()),
                LakeProcedureValue::TimestampMicros(i64::MAX),
                LakeProcedureValue::Null,
                LakeProcedureValue::Boolean(true),
            ],
        };
        assert_eq!(sweep(&table.ctx, &url, &target, &call).await?.num_rows(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn in_flight_writes_are_skipped_by_orphan_sweeps() -> Result<()> {
        let table = Table::new();
        let url = table.url.join("/t/").map_err(external_error)?;
        let mut metadata = with_snapshots(&[]);
        metadata.location = url.to_string();
        let head = url
            .join("metadata/00001-head.metadata.json")
            .map_err(external_error)?;
        table
            .put(head.as_str(), metadata.to_json().map_err(external_error)?)
            .await;
        let in_flight_url = url.join("data/in-flight.parquet").map_err(external_error)?;
        let orphan_url = url.join("data/orphan.parquet").map_err(external_error)?;
        table.put(in_flight_url.as_str(), vec![1u8; 64]).await;
        table.put(orphan_url.as_str(), vec![2u8; 128]).await;
        let in_flight_path = url_to_object_path(&in_flight_url)?;
        let _guard = uncommitted::InFlightGuard::new(in_flight_path);

        let stats = Arc::new(OrphanSweepStats::default());
        let ctx = TaskContext::default()
            .with_runtime(table.ctx.runtime_env())
            .with_session_config(
                table
                    .ctx
                    .session_config()
                    .clone()
                    .with_extension(Arc::clone(&stats)),
            );
        let target = ProcedureTable {
            table_location: url.to_string(),
            table_properties: vec![],
            lakehouse_table: None,
        };
        let call = LakeProcedureInvocation {
            procedure: IcebergProcedureType::RemoveOrphanFiles
                .descriptor()
                .ok_or_else(|| DataFusionError::Internal("missing descriptor".into()))?,
            arguments: vec![
                LakeProcedureValue::Utf8("t".into()),
                LakeProcedureValue::TimestampMicros(i64::MAX),
                LakeProcedureValue::Null,
                LakeProcedureValue::Boolean(true),
            ],
        };
        let batch = sweep(&ctx, &url, &target, &call).await?;
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(stats.bytes_found(), 128);
        assert_eq!(stats.bytes_deleted(), 0);
        Ok(())
    }

    #[test]
    fn native_store_aliases_cannot_make_reachable_files_orphans() -> Result<(), url::ParseError> {
        let prefixes = Prefixes {
            schemes: BTreeMap::new(),
            authorities: BTreeMap::new(),
        };
        for (reference, target) in [
            ("s3://bucket/t", "s3+scoped-0000000000000010://bucket/t"),
            ("abfs://account/t", "abfss://account/t"),
        ] {
            assert!(prefixes.agrees(&Url::parse(reference)?, &Url::parse(target)?));
        }
        Ok(())
    }
}
