use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::TryStreamExt;
use lakeserve_catalog::lakehouse::LakehouseCapability;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::storage_credentials::{canonical_store_scheme, store_scope, unscoped_scheme};
use lakeserve_common_datafusion::catalog::{CommitAuthority, PublishDeadline};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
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

/// The youngest cutoff a deleting sweep accepts: the writers' publish deadline, the catalog's as
/// well when no lock of the sweep's own orders publication, and a day for clocks that differ.
fn minimum_older_than_ms(locked: bool) -> i64 {
    let age = PublishDeadline::MAX_AGE.as_millis() as i64;
    DAY_MS + if locked { age } else { 2 * age }
}
const REMOTE_DELETE: &str = "lakeserve.maintenance.orphan-delete-without-lock";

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
    let lock = match (catalog_table, dry) {
        (Some(target), None | Some(false)) => ctx
            .extension::<CatalogManager>()?
            .lock_table_for_gc(target.catalog_table())
            .await
            .map_err(external_error)?,
        _ => None,
    };
    let authoritative = catalog_table.filter(|table| {
        matches!(
            table.commit,
            CommitAuthority::IcebergRestCommit | CommitAuthority::IcebergMetadataLocationCas
        )
    });
    let scope = store_scope(table_url.scheme(), table_url.authority());
    let (current, metadata) = if let Some(target) = authoritative {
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
        let metadata = TableMetadata::from_json(&load_metadata_file_bytes(&store, &path).await?)
            .map_err(external_error)?;
        (path, metadata)
    } else {
        load_current_metadata_file(ctx, table_url, &table.table_properties, catalog_table).await?
    };
    let expected = catalog_table
        .and_then(|t| t.table_identity.table_id.as_deref())
        .map(uuid::Uuid::parse_str)
        .transpose()
        .map_err(external_error)?;
    crate::catalog_tables::check_base(ctx, &metadata, expected)?;
    let directory = parse_absolute_url(&metadata.location)
        .or_else(|| file_url_from_absolute_path(&metadata.location));
    if !directory.is_some_and(|url| {
        store_scope(url.scheme(), url.authority()) == scope
            && url_to_object_path(&url).is_ok_and(|path| path == root)
    }) {
        return plan_err!("Orphan sweep target location changed");
    }
    let permitted = lock.is_some()
        || (authoritative.is_some()
            && table_url.scheme() != "file"
            && metadata
                .properties
                .get(REMOTE_DELETE)
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true")));
    let delete = dry != Some(true) && permitted;
    if dry == Some(false) && !permitted {
        return plan_err!(
            "Orphan deletion requires a local publication lock or a catalog with a bounded publish time and {REMOTE_DELETE}=true"
        );
    }
    let minimum = minimum_older_than_ms(lock.is_some());
    if delete && older > now - minimum {
        return plan_err!(
            "Destructive orphan sweeps require older_than at least {} hours in the past",
            minimum / 3_600_000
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
    let current = Path::parse(current).map_err(external_error)?;
    old.remove(&current);
    let mut local_reachable = vec![current];
    if !old.is_empty() {
        let files = TableFiles::new(ctx, table_url, &metadata, None)?;
        let snapshots = metadata.snapshots.iter().collect::<Vec<_>>();
        let at = |raw: &str| {
            parse_absolute_url(raw)
                .filter(|url| prefixes.agrees(url, table_url))
                .map_or_else(
                    || raw.to_owned(),
                    |url| format!("{}{}", &table_url[..url::Position::BeforePath], url.path()),
                )
        };
        let lists = files
            .snapshot_manifests_at(&snapshots, Missing::Fails, at)
            .await?;
        let manifests: HashSet<_> = lists.iter().flat_map(|l| &l.manifests).collect();
        let read: Vec<_> = manifests.iter().map(|s| at(s)).collect();
        let live = files.live_files(read, Missing::Fails, None).await?;
        let retained = lists
            .iter()
            .filter_map(|l| l.list.as_deref())
            .chain(manifests.into_iter().map(String::as_str))
            .chain(live.iter().map(|(_, path)| path.as_str()))
            .chain(statistics_files(&metadata, |_| true))
            .chain(
                metadata
                    .metadata_log
                    .iter()
                    .map(|log| log.metadata_file.as_str()),
            );
        let mut conflicts = HashSet::new();
        for raw in retained {
            if let Some(url) = parse_absolute_url(raw) {
                let path = url_to_object_path(&url)?;
                if lock.is_some() {
                    local_reachable.push(path.clone());
                }
                if prefixes.agrees(&url, table_url) {
                    old.remove(&path);
                } else if old.contains(&path) {
                    conflicts.insert(path);
                }
            } else {
                for path in files.paths(raw)? {
                    old.remove(&path);
                    if lock.is_some() {
                        local_reachable.push(path);
                    }
                }
            }
        }
        for path in conflicts {
            if old.contains(&path) {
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
    }
    if delete && !old.is_empty() {
        old = tokio::spawn(async move {
            let old = if lock.is_some() {
                tokio::task::spawn_blocking(move || {
                    local_candidates(root, old, local_reachable, older)
                })
                .await
                .map_err(external_error)??
            } else {
                old
            };
            let deleted = delete_objects(
                &store,
                old.into_iter().map(|path| (path, ())).collect(),
                DEFAULT_DELETE_CONCURRENCY,
            )
            .await;
            drop(lock);
            Ok::<_, DataFusionError>(deleted.into_iter().map(|(path, ())| path).collect())
        })
        .await
        .map_err(external_error)??;
    }
    let locations = old
        .into_iter()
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
) -> Result<BTreeSet<Path>> {
    let mut listed = store.list(Some(prefix));
    let mut old = BTreeSet::new();
    while let Some(object) = listed.try_next().await? {
        if object.last_modified.timestamp_millis() < older
            && !(hadoop
                && object.location.filename().is_some_and(|name| {
                    name == "version-hint.text"
                        || (name.starts_with('v')
                            && metadata_file_version_from_path(name).is_some())
                }))
        {
            old.insert(object.location);
        }
    }
    Ok(old)
}

fn local_candidates(
    root: Path,
    paths: BTreeSet<Path>,
    reachable: Vec<Path>,
    older: i64,
) -> Result<BTreeSet<Path>> {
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
    let mut candidates = BTreeSet::new();
    for path in paths {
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
            candidates.insert(path);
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
    fn the_default_cutoff_is_past_every_minimum_and_every_minimum_past_the_deadline() {
        let deadline = PublishDeadline::MAX_AGE.as_millis() as i64;
        for locked in [true, false] {
            let minimum = minimum_older_than_ms(locked);
            assert!(minimum > deadline, "{minimum} > {deadline}");
            assert!(minimum <= DEFAULT_OLDER_THAN_MS, "{minimum}");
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
