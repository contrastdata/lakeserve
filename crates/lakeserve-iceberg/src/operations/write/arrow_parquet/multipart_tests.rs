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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use tokio::sync::Notify;

use super::*;
use crate::operations::write::memory::WriterMemory;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// The store keeps no reference to a part's bytes once it has them, as a remote store.
    Remote,
    /// The store creates the upload, and its reply waits for `create_release`.
    PendingCreate,
    PendingPart,
    PendingCompletion,
    GatedCompletion,
    PartError,
    CompletionError,
    LostAcknowledgement,
}

#[derive(Debug, Default)]
struct Events {
    multipart: AtomicUsize,
    completion: AtomicUsize,
    abort: AtomicUsize,
    deletes: AtomicUsize,
    shutdown_started: Notify,
    create_started: Notify,
    create_release: Notify,
    part_started: Notify,
    completion_started: Notify,
    complete_release: Notify,
    complete_finished: Notify,
    abort_started: Notify,
    abort_release: Notify,
    abort_finished: Notify,
}

#[derive(Debug)]
struct Store {
    inner: object_store::memory::InMemory,
    fault: Fault,
    events: Arc<Events>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ControlledMultipartStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.events.multipart.fetch_add(1, Ordering::Relaxed);
        let upload = Box::new(Upload {
            inner: Some(self.inner.put_multipart_opts(path, options).await?),
            fault: self.fault,
            events: Arc::clone(&self.events),
        });
        if self.fault == Fault::PendingCreate {
            self.events.create_started.notify_one();
            self.events.create_release.notified().await;
        }
        Ok(upload)
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.events.deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// An upload that, as in S3, holds nothing once aborted, and is not found by another abort.
#[derive(Debug)]
struct Upload {
    inner: Option<Box<dyn MultipartUpload>>,
    fault: Fault,
    events: Arc<Events>,
}

impl Upload {
    fn inner(&mut self) -> object_store::Result<&mut Box<dyn MultipartUpload>> {
        self.inner
            .as_mut()
            .ok_or_else(|| object_store::Error::NotFound {
                path: "data".to_string(),
                source: "the upload was aborted".into(),
            })
    }
}

fn injected_error() -> object_store::Error {
    object_store::Error::Generic {
        store: "controlled multipart",
        source: std::io::Error::other("injected multipart failure").into(),
    }
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        let payload = if self.fault == Fault::Remote {
            let mut sent = Vec::with_capacity(payload.content_length());
            for chunk in &payload {
                sent.extend_from_slice(chunk);
            }
            PutPayload::from(sent)
        } else {
            payload
        };
        let part = match self.inner() {
            Ok(inner) => inner.put_part(payload),
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let events = Arc::clone(&self.events);
        let fault = self.fault;
        Box::pin(async move {
            events.part_started.notify_one();
            if fault == Fault::PendingPart {
                futures::future::pending::<()>().await;
            }
            if fault == Fault::PartError {
                return Err(injected_error());
            }
            part.await
        })
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.events.completion.fetch_add(1, Ordering::Relaxed);
        self.events.completion_started.notify_one();
        if self.fault == Fault::PendingCompletion {
            futures::future::pending::<()>().await;
        }
        if self.fault == Fault::GatedCompletion {
            self.events.complete_release.notified().await;
        }
        if self.fault == Fault::CompletionError {
            return Err(injected_error());
        }
        let result = self.inner()?.complete().await?;
        self.events.complete_finished.notify_one();
        if self.fault == Fault::LostAcknowledgement {
            return Err(injected_error());
        }
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner()?;
        self.events.abort.fetch_add(1, Ordering::Relaxed);
        self.events.abort_started.notify_one();
        self.events.abort_release.notified().await;
        if let Some(mut inner) = self.inner.take() {
            inner.abort().await?;
        }
        self.events.abort_finished.notify_one();
        Ok(())
    }
}

#[expect(clippy::unwrap_used)]
fn fixture(
    fault: Fault,
) -> (
    ParquetObjectSink,
    WriterMemory,
    Arc<dyn MemoryPool>,
    Arc<Store>,
) {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4 * UPLOAD_PART_SIZE));
    let mut memory = WriterMemory::new(
        "multipart test",
        &pool,
        Arc::new(DiskManagerBuilder::default().build().unwrap()),
        None,
    );
    memory.reserve_writer_floor(0, UPLOAD_PART_SIZE).unwrap();
    let store = Arc::new(Store {
        inner: object_store::memory::InMemory::new(),
        fault,
        events: Arc::default(),
    });
    let sink = ParquetObjectSink::new(
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        Path::from("data"),
        memory.output(),
    );
    (sink, memory, pool, store)
}

#[expect(clippy::unwrap_used)]
async fn notified(event: &Notify) {
    tokio::time::timeout(Duration::from_secs(5), event.notified())
        .await
        .unwrap();
}

#[expect(clippy::unwrap_used)]
async fn cancellation_aborts(fault: Fault) {
    let (mut sink, memory, pool, store) = fixture(fault);
    sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE]))
        .await
        .unwrap();
    let started = Arc::clone(&store.events);
    let task = tokio::spawn(async move {
        started.shutdown_started.notify_one();
        sink.complete().await
    });
    notified(&store.events.shutdown_started).await;
    let events = &store.events;
    match fault {
        Fault::PendingPart => {
            notified(&events.part_started).await;
            assert_eq!(events.completion.load(Ordering::Relaxed), 0);
        }
        Fault::PendingCompletion => notified(&events.completion_started).await,
        _ => unreachable!(),
    }
    drop(memory);
    assert_eq!(pool.reserved(), UPLOAD_PART_SIZE);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    notified(&events.abort_started).await;
    assert_eq!(pool.reserved(), UPLOAD_PART_SIZE);
    events.abort_release.notify_one();
    notified(&events.abort_finished).await;
    assert_eq!(events.abort.load(Ordering::Relaxed), 1);
    assert_eq!(events.deletes.load(Ordering::Relaxed), 0);
    assert_eq!(pool.reserved(), 0);
    assert!(matches!(
        store.head(&Path::from("data")).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn cancellation_during_multipart_completion_aborts_owned_upload() {
    cancellation_aborts(Fault::PendingCompletion).await;
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn a_multipart_completion_that_outlives_its_writer_removes_its_object() {
    use datafusion::execution::object_store::ObjectStoreRegistry;
    use lakeserve_common::runtime::RuntimeHandle;
    use lakeserve_common::storage_credentials::scoped_scheme;
    use lakeserve_object_store::DynamicObjectStoreRegistry;

    let (_unused, memory, _pool, store) = fixture(Fault::GatedCompletion);
    let handle = tokio::runtime::Handle::current();
    let registry = DynamicObjectStoreRegistry::new(
        RuntimeHandle::new(handle.clone(), handle),
        Default::default(),
    );
    let url = url::Url::parse(&format!("{}://bucket/", scoped_scheme("s3", 1))).unwrap();
    registry.register_store(&url, store.clone());
    let path = Path::from("late");
    let mut sink = ParquetObjectSink::new(
        registry.get_store(&url).unwrap(),
        path.clone(),
        memory.output(),
    );
    sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE]))
        .await
        .unwrap();
    let task = tokio::spawn(async move { sink.complete().await });
    notified(&store.events.completion_started).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    store.events.complete_release.notify_one();
    notified(&store.events.complete_finished).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.head(&path).await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancellation_during_multipart_part_wait_aborts_owned_upload() {
    cancellation_aborts(Fault::PendingPart).await;
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn cancellation_while_the_store_creates_an_upload_aborts_it() {
    let (mut sink, memory, pool, store) = fixture(Fault::PendingCreate);
    let task =
        tokio::spawn(async move { sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE])).await });
    let events = &store.events;
    notified(&events.create_started).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The upload exists in the store; its creation's reply comes once nobody waits for it.
    events.abort_release.notify_one();
    events.create_release.notify_one();
    notified(&events.abort_finished).await;
    assert_eq!(events.multipart.load(Ordering::Relaxed), 1);
    assert_eq!(events.abort.load(Ordering::Relaxed), 1);
    assert_eq!(events.completion.load(Ordering::Relaxed), 0);
    drop(memory);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn multipart_part_and_completion_errors_abort_without_deleting_objects() {
    for fault in [
        Fault::PartError,
        Fault::CompletionError,
        Fault::LostAcknowledgement,
    ] {
        let (mut sink, memory, pool, store) = fixture(fault);
        store.events.abort_release.notify_one();
        sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE]))
            .await
            .unwrap();
        assert!(sink.complete().await.is_err());
        drop(sink);
        drop(memory);
        notified(&store.events.abort_finished).await;
        assert_eq!(store.events.abort.load(Ordering::Relaxed), 1);
        assert_eq!(store.events.deletes.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(
            store.head(&Path::from("data")).await.is_ok(),
            fault == Fault::LostAcknowledgement
        );
    }
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn successful_single_put_and_multipart_completion_are_not_aborted() {
    for length in [4, UPLOAD_PART_SIZE] {
        let (mut sink, memory, pool, store) = fixture(Fault::None);
        sink.write(Bytes::from(vec![7; length])).await.unwrap();
        sink.complete().await.unwrap();
        drop(sink);
        drop(memory);
        tokio::task::yield_now().await;
        assert_eq!(
            store.events.multipart.load(Ordering::Relaxed),
            usize::from(length == UPLOAD_PART_SIZE)
        );
        assert_eq!(
            store.events.completion.load(Ordering::Relaxed),
            usize::from(length == UPLOAD_PART_SIZE)
        );
        assert_eq!(store.events.abort.load(Ordering::Relaxed), 0);
        assert_eq!(store.events.deletes.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserved(), 0);
        let actual = store
            .get(&Path::from("data"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(actual, Bytes::from(vec![7; length]));
    }
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn uploading_bytes_stay_counted_during_a_blocked_abort() {
    for fault in [Fault::PendingPart, Fault::PendingCompletion] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let mut memory = WriterMemory::new(
            "uploading",
            &pool,
            Arc::new(DiskManagerBuilder::default().build().unwrap()),
            None,
        );
        memory.reserve_writer_floor(4 * 1024 * 1024, 0).unwrap();
        let store = Arc::new(Store {
            inner: object_store::memory::InMemory::new(),
            fault,
            events: Arc::default(),
        });
        let mut sink = ParquetObjectSink::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("data"),
            memory.output(),
        );
        sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE]))
            .await
            .unwrap();
        let started = Arc::clone(&store.events);
        let task = tokio::spawn(async move {
            started.shutdown_started.notify_one();
            sink.complete().await
        });
        notified(&store.events.shutdown_started).await;
        if fault == Fault::PendingPart {
            notified(&store.events.part_started).await;
        } else {
            notified(&store.events.completion_started).await;
        }
        drop(memory);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        notified(&store.events.abort_started).await;
        assert_eq!(pool.reserved(), UPLOAD_PART_SIZE);
        store.events.abort_release.notify_one();
        notified(&store.events.abort_finished).await;
        assert_eq!(pool.reserved(), 0);
        assert_eq!(store.events.abort.load(Ordering::Relaxed), 1);
        assert_eq!(store.events.deletes.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
#[expect(clippy::unwrap_used)]
async fn a_written_buffer_goes_once_its_whole_parts_are_sent() {
    let (mut sink, memory, pool, store) = fixture(Fault::Remote);
    sink.write(Bytes::from(vec![7; UPLOAD_PART_SIZE + 3]))
        .await
        .unwrap();
    // The part is sent; the three bytes beyond it wait in a copy of their own.
    assert_eq!(pool.reserved(), 3);
    sink.write(Bytes::from(vec![8; 2])).await.unwrap();
    sink.complete().await.unwrap();
    drop((sink, memory));
    assert_eq!(pool.reserved(), 0);
    let written = store
        .get(&Path::from("data"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let mut expected = vec![7; UPLOAD_PART_SIZE + 3];
    expected.extend([8, 8]);
    assert_eq!(written, Bytes::from(expected));
}
