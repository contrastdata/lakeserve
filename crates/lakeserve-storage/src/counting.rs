//! Counts the requests that reach a remote object store; it sits below every cache.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, OBJECT_STORE_COALESCE_DEFAULT,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result, coalesce_ranges,
};

/// Request counters for remote object stores.
#[derive(Debug, Default)]
pub struct ObjectStoreCounters {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    head_requests: AtomicU64,
    list_requests: AtomicU64,
    write_requests: AtomicU64,
}

/// A point-in-time copy of [`ObjectStoreCounters`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreCountersSnapshot {
    pub get_requests: u64,
    pub get_bytes: u64,
    pub head_requests: u64,
    pub list_requests: u64,
    pub write_requests: u64,
}

impl ObjectStoreCounters {
    pub fn snapshot(&self) -> ObjectStoreCountersSnapshot {
        ObjectStoreCountersSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            head_requests: self.head_requests.load(Ordering::Relaxed),
            list_requests: self.list_requests.load(Ordering::Relaxed),
            write_requests: self.write_requests.load(Ordering::Relaxed),
        }
    }

    fn get(&self, bytes: u64) {
        self.get_requests.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}

fn inc(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

/// Wraps a remote store and counts every request made through it.
#[derive(Debug)]
pub struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<ObjectStoreCounters>,
}

impl CountingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, counters: Arc<ObjectStoreCounters>) -> Self {
        Self { inner, counters }
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        inc(&self.counters.write_requests);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        inc(&self.counters.write_requests);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            inc(&self.counters.head_requests);
            return self.inner.get_opts(location, options).await;
        }
        let result = self.inner.get_opts(location, options).await;
        let bytes = result
            .as_ref()
            .map(|r| r.range.end.saturating_sub(r.range.start))
            .unwrap_or(0);
        self.counters.get(bytes);
        result
    }

    /// Coalesces the ranges here, as the default implementation does, so that each request sent
    /// to the inner store is counted.
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        coalesce_ranges(
            ranges,
            |range| async move {
                let bytes = self.inner.get_range(location, range.clone()).await;
                self.counters.get(range.end - range.start);
                bytes
            },
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let counters = Arc::clone(&self.counters);
        let locations = locations
            .inspect(move |_| inc(&counters.write_requests))
            .boxed();
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        inc(&self.counters.list_requests);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        inc(&self.counters.list_requests);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        inc(&self.counters.list_requests);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        inc(&self.counters.write_requests);
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        inc(&self.counters.write_requests);
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    #[tokio::test]
    async fn counts_each_request_after_coalescing() {
        let counters = Arc::new(ObjectStoreCounters::default());
        let store = CountingObjectStore::new(Arc::new(InMemory::new()), Arc::clone(&counters));
        let path = Path::from("a");
        store
            .put(&path, PutPayload::from(vec![0u8; 4 << 20]))
            .await
            .unwrap();
        // Two nearby ranges coalesce into one request; a distant one needs a second.
        let ranges = [0..10, 20..30, (3 << 20)..((3 << 20) + 5)];
        let parts = store.get_ranges(&path, &ranges).await.unwrap();
        assert_eq!(
            parts.iter().map(|b| b.len()).collect::<Vec<_>>(),
            [10, 10, 5]
        );
        store.head(&path).await.unwrap();
        let counted = counters.snapshot();
        assert_eq!(
            (
                counted.get_requests,
                counted.get_bytes,
                counted.head_requests,
                counted.write_requests
            ),
            (2, 35, 1, 1)
        );
    }
}
