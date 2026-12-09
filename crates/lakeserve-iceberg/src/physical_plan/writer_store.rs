use std::fmt;
use std::sync::{Arc, OnceLock};

use datafusion::execution::context::TaskContext;
use datafusion_common::Result;
use futures::stream::BoxStream;
use lakeserve_common_datafusion::catalog::PublishDeadline;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use url::Url;

use crate::utils::get_object_store_from_context;

/// The output store of one writer partition. Buffering and waiting for input take no time
/// from its publish window until it starts uploading its first file.
#[derive(Debug)]
pub(super) struct WriterStore {
    inner: Arc<dyn ObjectStore>,
    deadline: OnceLock<PublishDeadline>,
}

impl WriterStore {
    pub(super) fn new(context: &Arc<TaskContext>, location: &Url) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: get_object_store_from_context(context, location)?,
            deadline: OnceLock::new(),
        }))
    }

    pub(super) fn publish_deadline(&self) -> Option<PublishDeadline> {
        self.deadline.get().copied()
    }
}

impl fmt::Display for WriterStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IcebergWriterStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for WriterStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.deadline.get_or_init(PublishDeadline::start);
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.deadline.get_or_init(PublishDeadline::start);
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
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
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.deadline.get_or_init(PublishDeadline::start);
        self.inner.copy_opts(from, to, opts).await
    }
}
