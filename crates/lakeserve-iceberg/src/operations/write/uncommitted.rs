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

//! The files of a write that no snapshot holds yet.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use datafusion::execution::runtime_env::RuntimeEnv;
use futures::StreamExt;
use lakeserve_object_store::cleanup::{self, Cleanups};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutOptions, PutPayload, PutResult};

use crate::equality_index::sidecar_path;
use crate::io::StoreContext;
use crate::spec::DataFile;

/// A writer dropped while it uploads a file leaves the upload's last request in flight, and the
/// file may land after it was deleted: it is deleted again after each of these.
const DELETE_AGAIN_AFTER: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(60)];

/// Process-wide reference-counted set of object paths owned by in-flight writes in this process.
/// Orphan sweeps and expiry consult this set and skip any path still owned by an active write.
fn in_flight_registry() -> &'static Mutex<HashMap<Path, usize>> {
    static IN_FLIGHT: OnceLock<Mutex<HashMap<Path, usize>>> = OnceLock::new();
    IN_FLIGHT.get_or_init(|| Mutex::new(HashMap::new()))
}

/// RAII registration of an object path in the process-wide in-flight write set.
#[derive(Debug)]
pub(crate) struct InFlightGuard(Path);

impl InFlightGuard {
    pub(crate) fn new(path: Path) -> Self {
        let mut map = in_flight_registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *map.entry(path.clone()).or_insert(0) += 1;
        Self(path)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut map = in_flight_registry()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(count) = map.get_mut(&self.0) {
            if *count <= 1 {
                map.remove(&self.0);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Whether `path` is currently owned by an in-flight write in this process.
pub(crate) fn is_in_flight(path: &Path) -> bool {
    in_flight_registry()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_key(path)
}

/// Files a write has written, or started to, that nothing else will commit or delete: the
/// writer's own until it hands them on, then the commit's until a snapshot may hold them. Dropped
/// before that, as when the write fails or is cancelled, it deletes them, as Spark aborts the
/// tasks of a failed write. A file that was never completed is not there to delete.
pub struct UncommittedFiles {
    files: Vec<(Arc<dyn ObjectStore>, Path, InFlightGuard)>,
    pub(crate) submitted: bool,
    /// Where the deletes run: the process's, which a server that stops waits for.
    cleanups: &'static Cleanups,
}

impl Default for UncommittedFiles {
    fn default() -> Self {
        Self {
            files: Vec::new(),
            submitted: false,
            cleanups: cleanup::process(),
        }
    }
}

impl lakeserve_source::lakesource::StagedTableMetadata for UncommittedFiles {
    fn submitted(&mut self) -> &mut bool {
        &mut self.submitted
    }
}

impl UncommittedFiles {
    /// Transfer the files and their in-flight registrations into a single commit.
    pub(crate) fn append(&mut self, mut other: Self) {
        debug_assert!(!self.submitted && !other.submitted);
        self.files.append(&mut other.files);
    }

    pub(crate) fn checkpoint(&self) -> usize {
        self.files.len()
    }

    pub(crate) async fn discard_after(&mut self, checkpoint: usize) {
        Self {
            files: self.files.split_off(checkpoint),
            ..Default::default()
        }
        .delete()
        .await;
    }

    pub(crate) async fn create(
        &mut self,
        store: &Arc<dyn ObjectStore>,
        path: Path,
        bytes: PutPayload,
    ) -> object_store::Result<()> {
        Self::put(
            store,
            &path,
            bytes,
            PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            },
        )
        .await?;
        self.push(store, path);
        Ok(())
    }

    pub(crate) async fn put(
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        bytes: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let target = Arc::clone(store);
        let key = path.clone();
        let conditional = !matches!(options.mode, object_store::PutMode::Overwrite);
        Self::upload(store, path, conditional, async move {
            target.put_opts(&key, bytes, options).await
        })
        .await
    }

    pub(crate) async fn copy(
        &mut self,
        store: &Arc<dyn ObjectStore>,
        source: Path,
        dest: Path,
    ) -> object_store::Result<()> {
        self.create(store, dest.clone(), PutPayload::default())
            .await?;
        let target = Arc::clone(store);
        let key = dest.clone();
        Self::upload(store, &dest, false, async move {
            target.copy(&source, &key).await
        })
        .await
    }

    pub(crate) async fn upload<T: Send + 'static>(
        store: &Arc<dyn ObjectStore>,
        path: &Path,
        conditional: bool,
        write: impl Future<Output = object_store::Result<T>> + Send + 'static,
    ) -> object_store::Result<T> {
        let store = Arc::clone(store);
        let path = path.clone();
        let (result, mut ownership) = finish_upload(async move {
            let guard = InFlightGuard::new(path.clone());
            let result = write.await;
            let mut ownership = Self::default();
            if !conditional || result.is_ok() {
                ownership.files.push((store, path, guard));
            }
            (result, ownership)
        })
        .await?;
        ownership.hand_on();
        result
    }

    pub(crate) async fn delete(mut self) {
        delete(&self.files).await;
        self.hand_on();
    }

    pub(crate) fn push(&mut self, store: &Arc<dyn ObjectStore>, path: Path) {
        // Only the data file travels between the writer, coordinator and commit.
        // Each owner must protect and, on abort, remove the companion as well.
        if let Some(companion) = sidecar_path(&path) {
            let guard = InFlightGuard::new(companion.clone());
            self.files.push((Arc::clone(store), companion, guard));
        }
        let guard = InFlightGuard::new(path.clone());
        self.files.push((Arc::clone(store), path, guard));
    }

    /// Adds the data or delete files `files`, each in the store that `runtime` has for its
    /// location.
    pub fn add_located(&mut self, runtime: &RuntimeEnv, files: &[DataFile]) {
        for file in files {
            let location = file.file_path();
            let located = crate::utils::parse_absolute_url(location)
                .ok_or_else(|| "not an absolute location".to_string())
                .and_then(|url| {
                    let store = runtime
                        .object_store_registry
                        .get_store(&url)
                        .map_err(|e| e.to_string())?;
                    let path = crate::utils::url_to_object_path(&url).map_err(|e| e.to_string())?;
                    Ok((store, path))
                });
            match located {
                Ok((store, path)) => self.push(&store, path),
                Err(error) => log::warn!("cannot locate Iceberg file {location}: {error}"),
            }
        }
    }

    /// Adds the data or delete files `files`, which `store` locates.
    pub(crate) fn add(&mut self, store: &StoreContext, files: &[DataFile]) {
        for file in files {
            match store.resolve(file.file_path()) {
                Ok((store, path)) => self.push(store, path),
                Err(error) => {
                    log::warn!("cannot locate Iceberg file {}: {error}", file.file_path());
                }
            }
        }
    }

    /// Lets the files go: whoever they are handed to commits or deletes them.
    pub fn hand_on(&mut self) {
        self.files.clear();
    }
}

pub(crate) async fn finish_upload<T: Send + 'static>(
    write: impl Future<Output = T> + Send + 'static,
) -> object_store::Result<T> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return Ok(write.await);
    };
    let (send, receive) = tokio::sync::oneshot::channel();
    cleanup::process().spawn_on(
        &runtime,
        lakeserve_memory::Tracked::inheriting(async move {
            let _ = send.send(write.await);
        }),
    );
    receive.await.map_err(|error| object_store::Error::Generic {
        store: "Iceberg upload",
        source: Box::new(error),
    })
}

impl Drop for UncommittedFiles {
    fn drop(&mut self) {
        if self.submitted || self.files.is_empty() {
            return;
        }
        let files = std::mem::take(&mut self.files);
        let count = files.len();
        if !self
            .cleanups
            .spawn(delete_until_settled(self.cleanups, files))
        {
            log::warn!("cannot remove the {count} files of a failed Iceberg write: no runtime");
        }
    }
}

/// Deletes `files`, and again after each of [`DELETE_AGAIN_AFTER`], or once more soon if the
/// server stops meanwhile.
async fn delete_until_settled(
    cleanups: &Cleanups,
    files: Vec<(Arc<dyn ObjectStore>, Path, InFlightGuard)>,
) {
    let failed = tokio::time::Instant::now();
    log::info!(
        "deleting the {} files of a failed Iceberg write",
        files.len()
    );
    delete(&files).await;
    for after in DELETE_AGAIN_AFTER {
        let last = cleanups.pause(failed, after).await;
        delete(&files).await;
        if last {
            break;
        }
    }
}

/// Deletes `files`, those of each store in one stream, which the store may batch.
async fn delete(files: &[(Arc<dyn ObjectStore>, Path, InFlightGuard)]) {
    let mut stores: Vec<&Arc<dyn ObjectStore>> = Vec::new();
    for (store, _, _) in files {
        if !stores.iter().any(|other| Arc::ptr_eq(other, store)) {
            stores.push(store);
        }
    }
    for store in stores {
        let paths = files
            .iter()
            .filter(|(other, _, _)| Arc::ptr_eq(other, store))
            .map(|(_, path, _)| Ok(path.clone()))
            .collect::<Vec<_>>();
        let mut results = store.delete_stream(futures::stream::iter(paths).boxed());
        while let Some(result) = results.next().await {
            match result {
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => log::warn!("cannot remove a file of a failed Iceberg write: {error}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};

    use super::*;

    async fn exists(store: &Arc<dyn ObjectStore>, path: &Path) -> bool {
        store.head(path).await.is_ok()
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn companion_follows_the_owner_across_handoff_and_abort() {
        use crate::equality_index::{Analyzer, IndexConfig, matches_index};
        use crate::operations::write::file_writer::location_generator::DefaultLocationGenerator;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let locations = DefaultLocationGenerator::new(Path::from("table/data"), Default::default());
        let (_, plain) = locations.next_data_path(Some("hour=10")).unwrap();
        assert!(sidecar_path(&plain).is_none());
        for kind in [Analyzer::String, Analyzer::Integer, Analyzer::Text] {
            let index = IndexConfig::single(17, kind);
            let (_, data) = locations
                .next_data_path_with_index(Some("hour=10"), Some(&index))
                .unwrap();
            assert!(data.as_ref().ends_with(".ls-iv-17.parquet"));
            assert!(matches_index(&data, 17));
            let companion = sidecar_path(&data).unwrap();
            let mut writer = UncommittedFiles::default();
            writer.push(&store, data.clone());
            for path in [&data, &companion] {
                assert!(is_in_flight(path));
                store
                    .put(path, PutPayload::from_static(b"x"))
                    .await
                    .unwrap();
            }
            writer.hand_on();
            let mut commit = UncommittedFiles::default();
            commit.push(&store, data.clone());
            for path in [&data, &companion] {
                assert!(is_in_flight(path));
                assert!(exists(&store, path).await);
            }
            commit.delete().await;
            for path in [&data, &companion] {
                assert!(!is_in_flight(path));
                assert!(!exists(&store, path).await);
            }
        }
    }

    #[tokio::test]
    #[expect(clippy::unwrap_used)]
    async fn files_dropped_before_they_are_handed_on_are_deleted() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let written = Path::from("data/written.parquet");
        let kept = Path::from("data/kept.parquet");
        for path in [&written, &kept] {
            store
                .put(path, PutPayload::from_static(b"x"))
                .await
                .unwrap();
        }
        let mut handed_on = UncommittedFiles::default();
        handed_on.push(&store, kept.clone());
        handed_on.hand_on();
        drop(handed_on);
        let mut files = UncommittedFiles::default();
        files.push(&store, written.clone());
        // A file whose upload was aborted is not there.
        files.push(&store, Path::from("data/aborted.parquet"));
        drop(files);
        for _ in 0..100 {
            if !exists(&store, &written).await {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!exists(&store, &written).await);
        assert!(exists(&store, &kept).await);
    }

    #[tokio::test(start_paused = true)]
    #[expect(clippy::unwrap_used)]
    async fn a_file_that_lands_after_it_was_deleted_is_deleted_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let late = Path::from("data/late.parquet");
        let mut files = UncommittedFiles::default();
        files.push(&store, late.clone());
        drop(files);
        // The dropped writer's last upload lands after the first deletion.
        tokio::time::sleep(Duration::from_secs(1)).await;
        store
            .put(&late, PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert!(exists(&store, &late).await);
        tokio::time::sleep(DELETE_AGAIN_AFTER[0]).await;
        assert!(!exists(&store, &late).await);
    }

    #[tokio::test(start_paused = true)]
    #[expect(clippy::unwrap_used)]
    async fn a_server_that_stops_deletes_a_late_file_before_it_exits() {
        let cleanups: &'static Cleanups = Box::leak(Box::new(Cleanups::new()));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let late = Path::from("data/late.parquet");
        let mut files = UncommittedFiles {
            files: Vec::new(),
            cleanups,
            submitted: false,
        };
        files.push(&store, late.clone());
        let dropped = tokio::time::Instant::now();
        drop(files);
        tokio::time::sleep(Duration::from_secs(1)).await;
        store
            .put(&late, PutPayload::from_static(b"x"))
            .await
            .unwrap();
        // The server stops before the next pass was due, and waits for one soon.
        assert_eq!(cleanups.finish(Duration::from_secs(30)).await, 0);
        assert!(!exists(&store, &late).await);
        assert!(dropped.elapsed() < DELETE_AGAIN_AFTER[0]);
    }
}
