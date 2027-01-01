//! The state one statement's commit keeps across its attempts: a fixed snapshot id, the
//! manifests it wrote, and the objects it may delete.
//!
//! Manifests are written once and reused by later attempts, which re-stamp the sequence number
//! in the manifest list. No object is deleted while an attempt's outcome may be unknown.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_common_datafusion::catalog::PublishDeadline;
use object_store::path::Path as ObjectPath;

use crate::cache::IcebergMetadataCache;
use crate::io::StoreContext;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::spec::manifest::ManifestEntry;
use crate::spec::{DataFile, ManifestFile, ManifestStatus};

/// How many objects a commit uploads or deletes at once.
const OBJECT_CONCURRENCY: usize = 16;

/// A manifest this statement wrote, which no committed snapshot references yet.
#[derive(Debug)]
pub(crate) struct PendingManifest {
    /// The manifest list entry, with this statement's snapshot id and no sequence number yet.
    pub file: ManifestFile,
    /// The entries as written: ADDED entries leave sequence numbers and row ids to inheritance.
    pub entries: Arc<Vec<ManifestEntry>>,
    object_path: ObjectPath,
    /// The encoded manifest, until it is uploaded.
    bytes: Option<Bytes>,
    /// The smallest explicit data sequence number of a live entry.
    min_explicit_sequence_number: Option<i64>,
}

impl PendingManifest {
    pub(crate) fn new(
        file: ManifestFile,
        entries: Vec<ManifestEntry>,
        object_path: ObjectPath,
        bytes: Bytes,
    ) -> Self {
        let min_explicit_sequence_number = entries
            .iter()
            .filter(|entry| entry.status != ManifestStatus::Deleted)
            .filter_map(|entry| entry.sequence_number)
            .min();
        Self {
            file,
            entries: Arc::new(entries),
            object_path,
            bytes: Some(bytes),
            min_explicit_sequence_number,
        }
    }

    /// The manifest list entry for an attempt that commits with `sequence_number`.
    pub(crate) fn stamped(&self, sequence_number: i64) -> ManifestFile {
        let mut file = self.file.clone();
        file.sequence_number = sequence_number;
        file.min_sequence_number = self
            .min_explicit_sequence_number
            .map_or(sequence_number, |min| min.min(sequence_number));
        file
    }
}

/// The state of one statement's commit across its attempts.
pub struct CommitStatement {
    snapshot_id: i64,
    publish_deadline: Option<PublishDeadline>,
    attempts: u32,
    store: Option<StoreContext>,
    /// Manifests written by this statement, by manifest location.
    pending: HashMap<String, PendingManifest>,
    /// Reusable results, keyed by what they were computed from.
    pub(crate) new_manifests: Option<(String, Vec<String>)>,
    pub(crate) filtered: HashMap<String, FilteredManifest>,
    pub(crate) merged: HashMap<Vec<String>, String>,
    /// The delete files the statement adds, with duplicate deletion vectors merged.
    pub(crate) added_delete_files: Option<Vec<DataFile>>,
    /// The locations of the objects this statement created, which it deletes unless the
    /// committed snapshot keeps them.
    created: Vec<String>,
    /// The locations of the data and delete files its writers wrote, which it deletes with the
    /// objects it created unless it commits them.
    written: Vec<String>,
    /// Process-wide in-flight registrations keeping active write files protected from orphan sweeps
    /// until this commit finishes or is abandoned.
    in_flight: Vec<super::write::uncommitted::InFlightGuard>,
    /// Whether a publication is in flight or ended with an unknown outcome.
    pub(crate) publishing: bool,
    finished: bool,
    /// The cache that the committed snapshot's files are loaded into, for the scans after it.
    metadata_cache: Option<Arc<IcebergMetadataCache>>,
}

/// What filtering one parent manifest produced: the rewritten manifest, if any, and what it
/// removed.
#[derive(Debug, Clone, Default)]
pub(crate) struct FilteredManifest {
    pub rewritten: Option<String>,
    pub removed_paths: Vec<String>,
    pub removed: super::summary::SnapshotMetrics,
}

impl CommitStatement {
    pub fn new(snapshot_id: i64) -> Self {
        Self {
            snapshot_id,
            publish_deadline: None,
            attempts: 0,
            store: None,
            pending: HashMap::new(),
            new_manifests: None,
            filtered: HashMap::new(),
            merged: HashMap::new(),
            added_delete_files: None,
            created: Vec::new(),
            written: Vec::new(),
            in_flight: Vec::new(),
            publishing: false,
            finished: false,
            metadata_cache: None,
        }
    }

    pub(crate) fn with_metadata_cache(mut self, cache: Option<Arc<IcebergMetadataCache>>) -> Self {
        self.metadata_cache = cache;
        self
    }

    pub(crate) fn metadata_cache(&self) -> Option<&Arc<IcebergMetadataCache>> {
        self.metadata_cache.as_ref()
    }

    pub fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub(crate) fn inherit_publish_deadline(&mut self, deadline: Option<PublishDeadline>) {
        if let Some(deadline) = deadline {
            self.publish_deadline = Some(self.publish_deadline().min(deadline));
        }
    }

    pub(crate) fn publish_deadline(&mut self) -> PublishDeadline {
        *self
            .publish_deadline
            .get_or_insert_with(PublishDeadline::start)
    }

    /// Starts an attempt and returns its number, from 1.
    pub(crate) fn next_attempt(&mut self, store: &StoreContext) -> u32 {
        self.publish_deadline();
        self.store.get_or_insert_with(|| store.clone());
        self.attempts += 1;
        self.attempts
    }

    fn track_in_flight(&mut self, location: &str) {
        if let Some(path) = self
            .store
            .as_ref()
            .and_then(|s| s.resolve(location).ok().map(|(_, p)| p))
            .or_else(|| {
                crate::utils::parse_absolute_url(location)
                    .and_then(|url| crate::utils::url_to_object_path(&url).ok())
            })
        {
            self.in_flight
                .push(super::write::uncommitted::InFlightGuard::new(path));
        }
    }

    pub(crate) fn add_pending(&mut self, manifest: PendingManifest) -> String {
        let location = manifest.file.manifest_path.clone();
        self.track_in_flight(&location);
        self.created.push(location.clone());
        self.pending.insert(location.clone(), manifest);
        location
    }

    pub(crate) fn pending(&self, location: &str) -> Option<&PendingManifest> {
        self.pending.get(location)
    }

    /// Records an object the statement created, such as a manifest list or a merged DV.
    pub(crate) fn created(&mut self, location: String) {
        self.track_in_flight(&location);
        self.created.push(location);
    }

    pub(crate) fn published(&mut self, location: &str) {
        self.created.retain(|created| created != location);
    }

    /// Records data or delete files the statement's writers wrote in `store`.
    pub(crate) fn wrote(&mut self, store: &StoreContext, files: &[DataFile]) {
        self.store.get_or_insert_with(|| store.clone());
        for file in files {
            self.track_in_flight(file.file_path());
            self.written.push(file.file_path().to_string());
        }
    }

    pub(crate) fn merged_vectors(
        &mut self,
        inputs: &[DataFile],
        files: &[DataFile],
        new: Vec<String>,
    ) {
        if new.is_empty() {
            return;
        }
        let mut unused: HashSet<_> = inputs.iter().map(DataFile::file_path).collect();
        for file in files {
            unused.remove(file.file_path());
        }
        self.created.extend(
            self.written
                .extract_if(.., |path| unused.contains(path.as_str())),
        );
        for loc in &new {
            self.track_in_flight(loc);
        }
        self.written.extend(new);
    }

    /// Uploads the pending manifests among `manifests` that are not uploaded yet, together with
    /// `extra` objects, concurrently.
    pub(crate) async fn upload(
        &mut self,
        store: &StoreContext,
        manifests: &[ManifestFile],
        extra: Vec<(ObjectPath, Bytes)>,
    ) -> Result<(), String> {
        let mut uploads = extra;
        for manifest in manifests {
            if let Some(pending) = self.pending.get_mut(&manifest.manifest_path)
                && let Some(bytes) = pending.bytes.take()
            {
                uploads.push((pending.object_path.clone(), bytes));
            }
        }
        let puts = uploads
            .into_iter()
            .map(|(path, bytes)| put(store, path, bytes))
            .collect::<Vec<_>>();
        stream::iter(puts)
            .buffer_unordered(OBJECT_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    /// Marks that an attempt's outcome may be unknown from now on: nothing is deleted.
    pub(crate) fn begin_publication(&mut self) -> datafusion_common::Result<()> {
        self.publish_deadline().check()?;
        self.publication_started();
        Ok(())
    }

    pub(crate) fn publication_started(&mut self) {
        self.publishing = true;
    }

    /// Marks that the attempt in flight definitely did not publish.
    pub(crate) fn publication_did_not_happen(&mut self) {
        self.publishing = false;
    }

    /// Deletes an object of a definitely failed attempt.
    pub(crate) async fn discard(&mut self, location: &str) {
        if let Some(store) = &self.store {
            delete_objects(store, &[location.to_string()]).await;
        }
        self.created.retain(|created| created != location);
    }

    /// Ends a committed statement, deleting the objects the committed snapshot does not use.
    pub(crate) async fn committed(&mut self, kept: &HashSet<String>) {
        self.finished = true;
        self.written.clear();
        self.in_flight.clear();
        let Some(store) = self.store.clone() else {
            return;
        };
        let unused = std::mem::take(&mut self.created)
            .into_iter()
            .filter(|location| !kept.contains(location))
            .collect::<Vec<_>>();
        delete_objects(&store, &unused).await;
    }

    /// Ends a statement that failed, deleting what it and its writers wrote unless a
    /// publication's outcome is unknown.
    pub async fn abandon(&mut self) {
        self.finished = true;
        if self.publishing {
            self.in_flight.clear();
            return;
        }
        if let Some(store) = self.store.clone() {
            delete_objects(&store, &self.take_unpublished()).await;
        }
        self.in_flight.clear();
    }

    /// The objects the statement created and the files its writers wrote.
    fn take_unpublished(&mut self) -> Vec<String> {
        let mut objects = std::mem::take(&mut self.created);
        objects.append(&mut self.written);
        objects
    }

    /// Hands what the statement wrote to the commit that publishes its snapshot.
    pub(crate) fn hand_over(mut self) -> UncommittedFiles {
        self.finished = true;
        let objects = self.take_unpublished();
        match &self.store {
            Some(store) => owned_files(store, &objects),
            None => UncommittedFiles::default(),
        }
    }

    /// Keeps the files the statement's writers wrote, as when it succeeded.
    pub(crate) fn keep_written(&mut self) {
        self.written.clear();
    }

    /// Ends a statement whose commit may have been applied, keeping everything it wrote.
    pub(crate) fn keep_all(&mut self) {
        self.finished = true;
        self.created.clear();
        self.written.clear();
        self.in_flight.clear();
    }
}

impl Drop for CommitStatement {
    fn drop(&mut self) {
        if self.finished || self.publishing {
            return;
        }
        let paths = self.take_unpublished();
        let Some(store) = self.store.clone().filter(|_| !paths.is_empty()) else {
            return;
        };
        drop(owned_files(&store, &paths));
    }
}

pub(crate) async fn put(
    store: &StoreContext,
    path: ObjectPath,
    bytes: Bytes,
) -> Result<(), String> {
    UncommittedFiles::put(
        &store.prefixed,
        &path,
        bytes.clone().into(),
        Default::default(),
    )
    .await
    .map_err(|error| format!("failed to write Iceberg metadata {path}: {error}"))?;
    crate::io::remember_written(store, &path, &bytes);
    Ok(())
}

fn owned_files(store: &StoreContext, locations: &[String]) -> UncommittedFiles {
    let mut files = UncommittedFiles::default();
    for location in locations {
        match store.resolve(location) {
            Ok((store, path)) => files.push(store, path),
            Err(error) => {
                log::warn!("cannot resolve uncommitted Iceberg object {location}: {error}")
            }
        }
    }
    files
}

async fn delete_objects(store: &StoreContext, locations: &[String]) {
    owned_files(store, locations).delete().await;
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use url::Url;

    use super::*;
    use crate::spec::{DataContentType, DataFileFormat};

    fn data_file(path: &str) -> DataFile {
        DataFile {
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![],
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
            text_index: None,
        }
    }

    /// A statement whose writers wrote a data file, which is in the returned store.
    async fn written() -> (CommitStatement, Arc<dyn ObjectStore>, ObjectPath) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table = Url::parse("s3://bucket/table/").expect("table URL");
        let context = StoreContext::new(Arc::clone(&store), &table).expect("store context");
        let path = ObjectPath::from("table/data/a.parquet");
        store
            .put(&path, PutPayload::from_static(b"parquet"))
            .await
            .expect("data file");
        let mut statement = CommitStatement::new(1);
        statement.wrote(&context, &[data_file("s3://bucket/table/data/a.parquet")]);
        (statement, store, path)
    }

    #[tokio::test]
    async fn an_abandoned_statement_deletes_its_writers_files_unless_it_may_have_published() {
        for publishing in [false, true] {
            let (mut statement, store, path) = written().await;
            if publishing {
                statement.publication_started();
            }
            statement.abandon().await;
            assert_eq!(store.head(&path).await.is_ok(), publishing);
        }
    }

    #[tokio::test]
    async fn a_committed_statement_keeps_its_writers_files() {
        let (mut statement, store, path) = written().await;
        statement.publication_started();
        statement.committed(&HashSet::new()).await;
        drop(statement);
        tokio::task::yield_now().await;
        assert!(store.head(&path).await.is_ok());
    }

    #[tokio::test]
    async fn a_statement_dropped_before_it_publishes_deletes_its_writers_files() {
        let (statement, store, path) = written().await;
        drop(statement);
        for _ in 0..100 {
            if store.head(&path).await.is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(store.head(&path).await.is_err());
    }
}
