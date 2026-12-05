// SPDX-License-Identifier: Apache-2.0

//! The `remove_orphan_files` procedure: it deletes the files under the table's location that
//! the table's metadata does not name and that are older than a cutoff.
//!
//! The age rule, the hidden-path rule and the checks of a listed object before it is deleted
//! are ported from Sail (https://github.com/lakehq/sail at 7fa0aa0,
//! `crates/sail-iceberg/src/procedure/remove_orphan_files.rs`), which follows
//! `DeleteOrphanFiles` of Apache Iceberg. How files are matched to the table's metadata is
//! Lakeserve's.
//!
//! A file that a writer has written and not yet committed is in no metadata. Only its age
//! protects it, which is why the cutoff cannot be less than a day ago.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::common::{DataFusionError, Result, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt};
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use url::Url;

use super::arguments::optional_string;
use super::reachable::{
    KeepFile, Missing, TableFiles, check_unencrypted, delete_concurrency, gc_enabled,
    optional_bool, optional_timestamp_ms,
};
use super::table::{ProcedureTable, load_current_metadata_file};
use crate::physical_plan::write_location::resolve_data_location_from_properties;
use crate::spec::TableMetadata;
use crate::table::metadata_loader::metadata_location_to_object_path;
use crate::utils::external_error;

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
/// How old a file is before the procedure deletes it, unless `older_than` says otherwise.
const DEFAULT_AGE_MS: i64 = 3 * DAY_MS;
/// The youngest a file may be for the procedure to delete it, whatever `older_than` says.
const MIN_AGE_MS: i64 = DAY_MS;
const VERSION_HINT_FILE: &str = "version-hint.text";

/// Runs `remove_orphan_files` and returns the locations of the files it deleted, or with
/// `dry_run` the ones it would delete.
pub(super) async fn remove_orphan_files(
    ctx: &TaskContext,
    table: &ProcedureTable,
    table_url: &Url,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let now = chrono::Utc::now().timestamp_millis();
    let cutoff = optional_timestamp_ms(invocation, "older_than")?.unwrap_or(now - DEFAULT_AGE_MS);
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/procedures/RemoveOrphanFilesProcedure.java
    if cutoff > now - MIN_AGE_MS {
        return plan_err!(
            "Cannot remove orphan files with an interval less than 24 hours. Executing this \
             procedure with a short interval may corrupt the table if other operations are \
             happening at the same time."
        );
    }
    // SPDX-SnippetEnd
    let dry_run = optional_bool(invocation, "dry_run")?.unwrap_or(false);
    let concurrency = delete_concurrency(invocation)?;
    let location = optional_string(invocation, "location")?;

    let load = || {
        load_current_metadata_file(
            ctx,
            table_url,
            &table.table_properties,
            table.lakehouse_table.as_ref(),
        )
    };
    let (metadata_file, metadata) = load().await?;
    check_table(&metadata)?;
    let files = Arc::new(TableFiles::new(ctx, table_url, &metadata, None)?);
    // The metadata names its files by their locations. Unless it is the metadata of the table
    // at this location, the files listed here would all seem to be named by nothing.
    if files.paths(&metadata.location)?.as_slice() != [files.prefix().clone()] {
        return plan_err!(
            "Cannot remove orphan files: the table's metadata gives its location as {}, which \
             is not {table_url}",
            metadata.location
        );
    }
    let scan = scan_location(&files, table_url, &metadata, location.as_deref())?;
    let (identity, staged) = if table_url.scheme() == "file" {
        let identity = Identity::local(&scan)?;
        let staged = identity.staged_files(&metadata, cutoff).await?;
        (identity, staged)
    } else {
        (Identity::Object, vec![])
    };
    let mut orphans = Orphans::list(&files, &metadata, &scan, cutoff, identity).await?;
    let mut named = Named::default();
    named
        .remove_from(&mut orphans, &files, &metadata_file, &metadata)
        .await?;
    if !orphans.is_empty() {
        // A commit since the metadata was read may name files that it did not.
        let (current_file, current) = load().await?;
        if current_file != metadata_file {
            check_table(&current)?;
            if current.table_uuid != metadata.table_uuid || current.location != metadata.location {
                return plan_err!(
                    "Cannot remove orphan files: the table was replaced during the procedure"
                );
            }
            named
                .remove_from(&mut orphans, &files, &current_file, &current)
                .await?;
        }
    }
    let orphans = orphans.into_objects();
    let removed = if dry_run {
        orphans.into_iter().map(|object| object.location).collect()
    } else {
        delete_listed(files.object_store(), orphans, concurrency).await
    };
    let mut locations = removed
        .iter()
        .map(|path| files.location(path))
        .collect::<Vec<_>>();
    for file in staged {
        if dry_run || tokio::fs::remove_file(&file).await.is_ok() {
            locations.push(format!("file://{}", file.display()));
        }
    }
    locations.sort_unstable();
    Ok(RecordBatch::try_new(
        invocation.procedure.schema(),
        vec![Arc::new(StringArray::from(locations))],
    )?)
}

fn check_table(metadata: &TableMetadata) -> Result<()> {
    if !gc_enabled(metadata) {
        return plan_err!(
            "Cannot remove orphan files: GC is disabled (deleting files may corrupt other tables)"
        );
    }
    check_unencrypted(metadata)
}

/// The object path of the directory that the procedure lists: the table's location or, with
/// the `location` argument, a directory in it or in the directory the table writes its data
/// files to. Nothing else is listed, so that the files of another table are never candidates.
fn scan_location(
    files: &TableFiles,
    table_url: &Url,
    metadata: &TableMetadata,
    location: Option<&str>,
) -> Result<Path> {
    let Some(location) = location else {
        return Ok(files.prefix().clone());
    };
    if !files.in_table_store(location) {
        return plan_err!("The location {location} is not in the table's store");
    }
    let scan = metadata_location_to_object_path(location)?;
    let mut roots = vec![files.prefix().clone()];
    // Unless a property moves it, the data location is in the table's location.
    if ["write.data.path", "write.folder-storage.path"]
        .iter()
        .any(|key| metadata.properties.contains_key(*key))
    {
        let data = resolve_data_location_from_properties(&metadata.properties, table_url)?;
        if files.in_table_store(data.as_str()) {
            roots.push(crate::utils::url_to_object_path(&data)?);
        }
    }
    if !roots
        .iter()
        .any(|root| root.parts().count() > 0 && scan.prefix_matches(root))
    {
        return plan_err!(
            "The location {location} is not in the table's location or its data location"
        );
    }
    Ok(scan)
}

/// How a listed object and a location in the table's metadata are known to be the same file.
enum Identity {
    /// By their object paths, with their percent escapes resolved: a writer may have escaped
    /// a location that the store keeps unescaped.
    Object,
    /// On the local file system, also by the file that the paths lead to: a directory that
    /// is a link gives a file two paths.
    Local {
        store: LocalFileSystem,
        /// The directory listed.
        root: PathBuf,
        /// The directory listed, with the links on the way to it resolved.
        resolved_root: PathBuf,
    },
}

impl Identity {
    fn local(scan: &Path) -> Result<Self> {
        let store = LocalFileSystem::new();
        let root = store.path_to_filesystem(scan)?;
        let resolved_root = match root.canonicalize() {
            Ok(resolved) => resolved,
            // Nothing is listed in a directory that does not exist.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => root.clone(),
            Err(error) => return Err(error.into()),
        };
        Ok(Self::Local {
            store,
            root,
            resolved_root,
        })
    }

    /// The files in the directory listed that the local object store staged for a write and
    /// never renamed, `<name>#<digits>`, that were last modified before `cutoff` and are not
    /// hidden: what a server that stopped during a write left behind. The store leaves them
    /// out of its listings and refuses their paths, and no metadata names one.
    async fn staged_files(&self, metadata: &TableMetadata, cutoff: i64) -> Result<Vec<PathBuf>> {
        let Self::Local { resolved_root, .. } = self else {
            return Ok(vec![]);
        };
        let root = resolved_root.clone();
        let partition_fields = partition_field_names(metadata)
            .into_iter()
            .map(str::to_string)
            .collect::<HashSet<_>>();
        tokio::task::spawn_blocking(move || {
            let mut staged = vec![];
            let mut directories = vec![root];
            while let Some(directory) = directories.pop() {
                let entries = match std::fs::read_dir(&directory) {
                    Ok(entries) => entries,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                for entry in entries {
                    let entry = entry?;
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        continue;
                    };
                    if is_hidden(name, |field| partition_fields.contains(field)) {
                        continue;
                    }
                    // A link is another file's second path.
                    let file_type = entry.file_type()?;
                    if file_type.is_dir() {
                        directories.push(entry.path());
                    } else if file_type.is_file()
                        && is_staged_upload(name)
                        && entry
                            .metadata()
                            .and_then(|metadata| metadata.modified())
                            .is_ok_and(|modified| {
                                chrono::DateTime::<chrono::Utc>::from(modified).timestamp_millis()
                                    < cutoff
                            })
                    {
                        staged.push(entry.path());
                    }
                }
            }
            Ok(staged)
        })
        .await
        .map_err(external_error)?
    }

    /// The object path with its percent escapes resolved.
    fn unescaped(path: &Path) -> String {
        Path::from_url_path(path.as_ref()).map_or_else(|_| path.to_string(), |path| path.into())
    }

    /// The local file a listed object is, unless a link is on the way to it from the directory
    /// listed: such an object is another file's second path, and is never deleted.
    fn listed_file(&self, path: &Path) -> Result<Option<PathBuf>> {
        let Self::Local {
            store,
            root,
            resolved_root,
        } = self
        else {
            return Ok(None);
        };
        let file = store.path_to_filesystem(path)?;
        let Ok(relative) = file.strip_prefix(root) else {
            return Ok(None);
        };
        match file.canonicalize() {
            Ok(resolved) if resolved == resolved_root.join(relative) => Ok(Some(resolved)),
            Ok(_) => Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The local file that a path the metadata names leads to, if it exists.
    fn named_file(&self, path: &Path) -> Result<Option<PathBuf>> {
        let Self::Local { store, .. } = self else {
            return Ok(None);
        };
        match store.path_to_filesystem(path)?.canonicalize() {
            Ok(resolved) => Ok(Some(resolved)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
}

/// The names of the partition fields of every partition spec of the table.
fn partition_field_names(metadata: &TableMetadata) -> HashSet<&str> {
    metadata
        .partition_specs
        .iter()
        .flat_map(|spec| spec.fields())
        .map(|field| field.name.as_str())
        .collect()
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/hadoop/HiddenPathFilter.java and https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java
/// Whether a file or directory of this name is hidden, as Iceberg hides it: its name starts
/// with `.` or `_`, and it is not the directory of a partition field with such a name.
fn is_hidden(name: &str, is_partition_field: impl Fn(&str) -> bool) -> bool {
    name.starts_with(['.', '_'])
        && !name
            .split_once('=')
            .is_some_and(|(field, _)| is_partition_field(field))
}
// SPDX-SnippetEnd

/// Whether the local object store gives this name to a file that it is still writing: it
/// writes `<name>#<digits>` and renames it when the write is complete.
fn is_staged_upload(name: &str) -> bool {
    name.split_once('#').is_some_and(|(_, suffix)| {
        !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_digit())
    })
}

/// The listed objects that may be orphans: old enough, not hidden, and not yet found in the
/// table's metadata.
struct Orphans {
    identity: Identity,
    /// The candidates by their unescaped object path.
    objects: HashMap<String, ObjectMeta>,
    /// The unescaped object path of each candidate on the local file system, by its file.
    local: HashMap<PathBuf, String>,
}

impl Orphans {
    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/hadoop/HiddenPathFilter.java and https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/DeleteOrphanFilesSparkAction.java
    /// Lists the objects under `scan` that were last modified before `cutoff`. A file or
    /// directory whose name starts with `.` or `_` is hidden and skipped, as Iceberg skips
    /// it, unless it is the directory of a partition field with such a name.
    async fn list(
        files: &TableFiles,
        metadata: &TableMetadata,
        scan: &Path,
        cutoff: i64,
        identity: Identity,
    ) -> Result<Self> {
        let partition_fields = partition_field_names(metadata);
        let mut orphans = Self {
            identity,
            objects: HashMap::new(),
            local: HashMap::new(),
        };
        let mut ambiguous = HashSet::new();
        let mut listing = files.object_store().list(Some(scan));
        while let Some(object) = listing.try_next().await.map_err(external_error)? {
            let hidden = {
                let Some(mut parts) = object.location.prefix_match(scan) else {
                    return plan_err!(
                        "The object store listed {}, which is not in {scan}",
                        object.location
                    );
                };
                parts.any(|part| is_hidden(part.as_ref(), |field| partition_fields.contains(field)))
            };
            if hidden || object.last_modified.timestamp_millis() >= cutoff {
                continue;
            }
            let key = Identity::unescaped(&object.location);
            if let Identity::Local { .. } = &orphans.identity {
                match orphans.identity.listed_file(&object.location)? {
                    Some(file) => {
                        orphans.local.insert(file, key.clone());
                    }
                    None => continue,
                }
            }
            if orphans.objects.insert(key.clone(), object).is_some() {
                ambiguous.insert(key);
            }
        }
        // Two objects whose paths differ only in their escapes: the metadata cannot say which
        // of them it names.
        for key in ambiguous {
            orphans.objects.remove(&key);
        }
        Ok(orphans)
    }
    // SPDX-SnippetEnd

    fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }

    /// The candidates that the object paths `paths`, which the metadata names, may be.
    fn named(&self, paths: &[Path]) -> Result<Vec<String>> {
        let mut keys = vec![];
        for path in paths {
            let key = Identity::unescaped(path);
            if self.objects.contains_key(&key) {
                keys.push(key);
            }
            if let Some(file) = self.identity.named_file(path)?
                && let Some(key) = self.local.get(&file)
            {
                keys.push(key.clone());
            }
        }
        Ok(keys)
    }

    /// Drops the candidates that `paths` may be: the metadata names them.
    fn keep(&mut self, paths: &[Path]) -> Result<()> {
        for key in self.named(paths)? {
            self.objects.remove(&key);
        }
        Ok(())
    }

    fn into_objects(self) -> Vec<ObjectMeta> {
        self.objects.into_values().collect()
    }
}

/// What of the table's metadata has been matched against the candidates already.
#[derive(Default)]
struct Named {
    manifest_lists: HashSet<String>,
    manifests: HashSet<String>,
}

impl Named {
    /// Drops from `orphans` every file that `metadata`, read from `metadata_file`, names:
    /// the metadata files of its log, its statistics files, the manifest lists and manifests
    /// of its snapshots and the files of their live entries. Manifest lists and manifests
    /// matched by an earlier call are not read again.
    async fn remove_from(
        &mut self,
        orphans: &mut Orphans,
        files: &Arc<TableFiles>,
        metadata_file: &str,
        metadata: &TableMetadata,
    ) -> Result<()> {
        let metadata_directory = files.prefix().clone().join("metadata");
        orphans.keep(&[
            Path::parse(metadata_file).map_err(external_error)?,
            metadata_directory.join(VERSION_HINT_FILE),
        ])?;
        for entry in &metadata.metadata_log {
            orphans.keep(&[metadata_location_to_object_path(&entry.metadata_file)?])?;
        }
        let statistics = metadata
            .statistics
            .iter()
            .map(|file| &file.statistics_path)
            .chain(
                metadata
                    .partition_statistics
                    .iter()
                    .map(|file| &file.statistics_path),
            );
        for statistics in statistics {
            orphans.keep(&files.paths(statistics)?)?;
        }
        let snapshots = metadata
            .snapshots
            .iter()
            .filter(|snapshot| !self.manifest_lists.contains(snapshot.manifest_list()))
            .collect::<Vec<_>>();
        let mut manifests = vec![];
        for snapshot in files.snapshot_manifests(&snapshots, Missing::Fails).await? {
            if let Some(list) = snapshot.list {
                orphans.keep(&files.paths(&list)?)?;
                self.manifest_lists.insert(list);
            }
            for manifest in snapshot.manifests {
                orphans.keep(&files.paths(&manifest)?)?;
                if self.manifests.insert(manifest.clone()) {
                    manifests.push(manifest);
                }
            }
        }
        if orphans.is_empty() || manifests.is_empty() {
            return Ok(());
        }
        // The manifests are decoded on other threads, which only tell the candidates' files
        // from the others; the candidates are dropped here.
        let candidates = Arc::new(std::mem::replace(
            orphans,
            Orphans {
                identity: Identity::Object,
                objects: HashMap::new(),
                local: HashMap::new(),
            },
        ));
        let is_candidate: KeepFile = {
            let candidates = Arc::clone(&candidates);
            let files = Arc::clone(files);
            Arc::new(move |file: &str| Ok(!candidates.named(&files.paths(file)?)?.is_empty()))
        };
        let live = files
            .live_files(manifests, Missing::Fails, Some(is_candidate))
            .await;
        *orphans = Arc::try_unwrap(candidates).map_err(|_| {
            DataFusionError::Internal("a manifest read outlived its procedure".to_string())
        })?;
        for (_, file) in live? {
            orphans.keep(&files.paths(&file)?)?;
        }
        Ok(())
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Ported from Sail: https://github.com/lakehq/sail/blob/7fa0aa0/crates/sail-iceberg/src/procedure/remove_orphan_files.rs
/// Whether the object now at a listed path is the object that was listed. An HTTP `HEAD`
/// gives the time an object was modified to the second, and a listing may give it more
/// precisely; listings leave out object versions, and Azure's leave the quotes off ETags.
fn same_listed_object(listed: &ObjectMeta, current: &ObjectMeta) -> bool {
    let same_time = if current.last_modified.timestamp_subsec_nanos() == 0 {
        current.last_modified.timestamp() == listed.last_modified.timestamp()
    } else {
        current.last_modified == listed.last_modified
    };
    let same_etag = match (&listed.e_tag, &current.e_tag) {
        (Some(left), Some(right)) => left.trim_matches('"') == right.trim_matches('"'),
        (left, right) => left == right,
    };
    current.location == listed.location
        && current.size == listed.size
        && same_time
        && same_etag
        && listed
            .version
            .as_ref()
            .is_none_or(|version| current.version.as_ref() == Some(version))
}

/// Deletes the listed `objects`, `concurrency` at once, and returns the paths of the ones it
/// deleted. An object that was written again since it was listed is another file, and stays;
/// so does one that cannot be deleted, with a warning.
async fn delete_listed(
    store: &Arc<dyn ObjectStore>,
    objects: Vec<ObjectMeta>,
    concurrency: usize,
) -> Vec<Path> {
    futures::stream::iter(objects)
        .map(|listed| async move {
            match store.head(&listed.location).await {
                Ok(current) if same_listed_object(&listed, &current) => {}
                Ok(_) | Err(object_store::Error::NotFound { .. }) => return None,
                Err(error) => {
                    log::warn!("cannot check the orphan file {}: {error}", listed.location);
                    return None;
                }
            }
            match store.delete(&listed.location).await {
                Ok(()) => Some(listed.location),
                Err(object_store::Error::NotFound { .. }) => None,
                Err(error) => {
                    log::warn!("cannot delete the orphan file {}: {error}", listed.location);
                    None
                }
            }
        })
        .buffer_unordered(concurrency)
        .filter_map(futures::future::ready)
        .collect()
        .await
}
// SPDX-SnippetEnd
