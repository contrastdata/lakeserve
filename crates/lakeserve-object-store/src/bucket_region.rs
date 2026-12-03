//! An S3 store that reads from the region the process is configured for while the region of its
//! bucket is looked up, so that the first reads of a bucket do not wait for the lookup.

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt, Shared};
use futures::stream::{BoxStream, StreamExt};
use log::debug;
use object_store::aws::{AmazonS3Builder, resolve_bucket_region};
use object_store::path::Path;
use object_store::{
    ClientOptions, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

/// An S3 store of a bucket whose region is being looked up: reads go to the store of the
/// configured region meanwhile, and again to the store of the bucket's region if that is another;
/// other operations wait for the lookup. A bucket whose region cannot be looked up is read in the
/// configured region.
pub(crate) struct BucketRegionStore {
    configured: Arc<dyn ObjectStore>,
    bucket: Shared<BoxFuture<'static, Arc<dyn ObjectStore>>>,
}

impl BucketRegionStore {
    /// The store of `bucket` that `builder` builds, with `region` configured and the bucket's
    /// region looked up from now.
    pub(crate) fn try_new(
        builder: AmazonS3Builder,
        bucket: String,
        region: String,
    ) -> Result<Self> {
        let configured: Arc<dyn ObjectStore> =
            Arc::new(builder.clone().with_region(region.clone()).build()?);
        let in_configured = Arc::clone(&configured);
        let lookup = async move {
            match resolve_bucket_region(&bucket, &ClientOptions::default()).await {
                Ok(resolved) if resolved != region => {
                    debug!("S3 bucket {bucket} is in {resolved}, not the configured {region}");
                    match builder.with_region(resolved).build() {
                        Ok(store) => Arc::new(store) as Arc<dyn ObjectStore>,
                        Err(e) => {
                            debug!("S3 store of bucket {bucket} in its region: {e}");
                            in_configured
                        }
                    }
                }
                Ok(_) => in_configured,
                Err(e) => {
                    debug!("S3 bucket {bucket} region lookup: {e}");
                    in_configured
                }
            }
        };
        Ok(Self::new(configured, lookup))
    }

    /// The store that reads from `configured` until `lookup` gives the store of the bucket's
    /// region, which is looked up from now.
    fn new(
        configured: Arc<dyn ObjectStore>,
        lookup: impl Future<Output = Arc<dyn ObjectStore>> + Send + 'static,
    ) -> Self {
        let bucket = lookup.boxed().shared();
        tokio::spawn(bucket.clone());
        Self { configured, bucket }
    }

    async fn store(&self) -> Arc<dyn ObjectStore> {
        self.bucket.clone().await
    }

    /// `read` from the store of the bucket's region: while the lookup lasts, from the store of
    /// the configured region, and again from the bucket's if that is another.
    async fn read<T, F, Fut>(&self, read: F) -> Result<T>
    where
        F: Fn(Arc<dyn ObjectStore>) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        if let Some(store) = self.bucket.peek() {
            return read(Arc::clone(store)).await;
        }
        let (configured, store) = futures::join!(read(Arc::clone(&self.configured)), self.store());
        if Arc::ptr_eq(&store, &self.configured) {
            configured
        } else {
            read(store).await
        }
    }
}

impl fmt::Display for BucketRegionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.bucket.peek() {
            Some(store) => write!(f, "{store}"),
            None => write!(f, "{} (bucket region being looked up)", self.configured),
        }
    }
}

impl fmt::Debug for BucketRegionStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BucketRegionStore")
            .field("configured", &self.configured)
            .field("bucket", &self.bucket.peek())
            .finish()
    }
}

#[async_trait::async_trait]
impl ObjectStore for BucketRegionStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.store().await.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.store().await.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.read(|store| {
            let options = options.clone();
            async move { store.get_opts(location, options).await }
        })
        .await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.read(|store| async move { store.get_ranges(location, ranges).await })
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.bucket
            .clone()
            .map(|store| store.delete_stream(locations))
            .flatten_stream()
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let prefix = prefix.cloned();
        self.bucket
            .clone()
            .map(move |store| store.list(prefix.as_ref()))
            .flatten_stream()
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let (prefix, offset) = (prefix.cloned(), offset.clone());
        self.bucket
            .clone()
            .map(move |store| store.list_with_offset(prefix.as_ref(), &offset))
            .flatten_stream()
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.store().await.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.store().await.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.store().await.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use tokio::sync::oneshot;

    use super::*;

    /// An in-memory store holding `value` at `key`.
    async fn holding(value: &'static str) -> Arc<dyn ObjectStore> {
        let store = InMemory::new();
        store
            .put(
                &Path::from("key"),
                PutPayload::from_static(value.as_bytes()),
            )
            .await
            .unwrap();
        Arc::new(store)
    }

    async fn read(store: &BucketRegionStore) -> String {
        let bytes = store
            .get(&Path::from("key"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// A store whose region lookup gives `bucket`, the store of the configured region if `None`,
    /// once the returned sender is sent to.
    async fn looked_up_by(
        configured: &Arc<dyn ObjectStore>,
        bucket: Option<Arc<dyn ObjectStore>>,
    ) -> (BucketRegionStore, oneshot::Sender<()>) {
        let (found, lookup) = oneshot::channel();
        let bucket = bucket.unwrap_or_else(|| Arc::clone(configured));
        let store = BucketRegionStore::new(Arc::clone(configured), async move {
            lookup.await.unwrap();
            bucket
        });
        (store, found)
    }

    #[tokio::test]
    async fn reads_wait_for_the_lookup_only_if_the_bucket_is_elsewhere() {
        let configured = holding("configured").await;
        // The bucket in the configured region: the read made meanwhile stands.
        let (store, found) = looked_up_by(&configured, None).await;
        let reading = tokio::spawn(async move { read(&store).await });
        tokio::task::yield_now().await;
        found.send(()).unwrap();
        assert_eq!(reading.await.unwrap(), "configured");
        // Elsewhere: the read is made again in the bucket's region, and later ones only there.
        let (store, found) = looked_up_by(&configured, Some(holding("bucket").await)).await;
        let store = Arc::new(store);
        let reading = tokio::spawn({
            let store = Arc::clone(&store);
            async move { read(&store).await }
        });
        tokio::task::yield_now().await;
        found.send(()).unwrap();
        assert_eq!(reading.await.unwrap(), "bucket");
        assert_eq!(read(&store).await, "bucket");
        let ranges = store
            .get_ranges(&Path::from("key"), &[0..3, 3..6])
            .await
            .unwrap();
        assert_eq!([ranges[0].as_ref(), ranges[1].as_ref()], [b"buc", b"ket"]);
    }

    #[tokio::test]
    async fn writes_and_lists_wait_for_the_lookup() {
        let configured: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let bucket: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (store, found) = looked_up_by(&configured, Some(Arc::clone(&bucket))).await;
        let store = Arc::new(store);
        let writing = tokio::spawn({
            let store = Arc::clone(&store);
            async move {
                store
                    .put(&Path::from("new"), PutPayload::from_static(b"v"))
                    .await
                    .unwrap();
                store.list(None).count().await
            }
        });
        tokio::task::yield_now().await;
        assert!(!writing.is_finished());
        found.send(()).unwrap();
        assert_eq!(writing.await.unwrap(), 1);
        assert!(bucket.head(&Path::from("new")).await.is_ok());
        assert!(configured.head(&Path::from("new")).await.is_err());
    }
}
