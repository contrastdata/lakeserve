//! A log of the reads that reach remote object stores, one CSV line each, for profiling what a
//! query waits on: which requests it sent, when, and how long each took to its first byte and to
//! its last. It sits below the block cache, so it records only what the cache did not serve.
//!
//! Columns, in order:
//!
//! - `start_unix_us`: when the request was sent, in microseconds since the Unix epoch;
//! - `first_byte_us`: microseconds from then to the response's headers;
//! - `end_us`: microseconds from then to the end of the response's body, or to when its reader
//!   dropped it, or to the error;
//! - `method`: `GET`, `HEAD` or `LIST`;
//! - `status`: `ok`; `error` if the request failed; `body_error` if the body failed after its
//!   headers; `dropped` if its reader dropped the body before its end;
//! - `bytes`: the bytes of the response's range, or for `LIST` the objects listed;
//! - `store`: the store's URL, such as `s3://bucket`;
//! - `path`: the object, or for `LIST` the prefix;
//! - `range_start`, `range_end`: the byte range of the object read; empty if not known.

use std::fmt;
use std::fs::File;
use std::io::{self, LineWriter, Write};
use std::ops::Range;
use std::path::Path as FilePath;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::stream::{BoxStream, Stream, StreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, RenameOptions, Result, coalesce_ranges,
};
use url::Url;

const HEADER: &str = "start_unix_us,first_byte_us,end_us,method,status,bytes,store,path,\
                      range_start,range_end";

/// The file that a process's object store reads are logged to: see the [module](self).
pub struct RequestLog {
    file: Mutex<LineWriter<File>>,
}

impl fmt::Debug for RequestLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestLog").finish_non_exhaustive()
    }
}

impl RequestLog {
    /// Appends to the file at `path`, created with a header line if it is new or empty.
    pub fn open(path: &FilePath) -> io::Result<Self> {
        let file = File::options().create(true).append(true).open(path)?;
        let mut file = LineWriter::new(file);
        if file.get_ref().metadata()?.len() == 0 {
            writeln!(file, "{HEADER}")?;
        }
        Ok(Self {
            file: Mutex::new(file),
        })
    }

    fn write(&self, line: fmt::Arguments<'_>) {
        // A line that cannot be written is lost; the read it records goes on.
        if let Ok(mut file) = self.file.lock() {
            let _ = file.write_fmt(line);
        }
    }
}

/// A request being logged, written once it ends.
struct Request {
    log: Arc<RequestLog>,
    store: Arc<str>,
    start_unix_us: u128,
    begun: Instant,
    first_byte_us: u128,
    method: &'static str,
    path: String,
    range: Option<Range<u64>>,
    bytes: u64,
}

impl Request {
    fn new(
        log: &Arc<RequestLog>,
        store: &Arc<str>,
        method: &'static str,
        path: &Path,
        range: Option<Range<u64>>,
    ) -> Self {
        Self {
            log: Arc::clone(log),
            store: Arc::clone(store),
            start_unix_us: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_micros()),
            begun: Instant::now(),
            first_byte_us: 0,
            method,
            path: path.to_string(),
            range,
            bytes: 0,
        }
    }

    /// Starts the request's clock again, for a listing whose stream was made before it was read.
    fn restart(&mut self) {
        self.start_unix_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_micros());
        self.begun = Instant::now();
    }

    fn headers(&mut self) {
        self.first_byte_us = self.begun.elapsed().as_micros();
    }

    fn end(&self, status: &str) {
        let (start, end) = match &self.range {
            Some(range) => (range.start.to_string(), range.end.to_string()),
            None => (String::new(), String::new()),
        };
        self.log.write(format_args!(
            "{},{},{},{},{status},{},{},{},{start},{end}\n",
            self.start_unix_us,
            self.first_byte_us,
            self.begun.elapsed().as_micros(),
            self.method,
            self.bytes,
            self.store,
            csv_field(&self.path),
        ));
    }
}

/// `field` quoted if it holds a comma, a quote or a line break, as CSV quotes it.
fn csv_field(field: &str) -> std::borrow::Cow<'_, str> {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\"")).into()
    } else {
        field.into()
    }
}

/// A response body, or a listing, that logs its request once it ends or is dropped.
struct Logged<T> {
    inner: BoxStream<'static, Result<T>>,
    request: Option<Request>,
    /// Whether each item counts one toward `bytes`, as a listing's objects do; a listing's
    /// request is sent when its stream is first read.
    count_items: bool,
    polled: bool,
}

impl<T> Logged<T> {
    fn end(&mut self, status: &str) {
        if let Some(request) = self.request.take() {
            request.end(status);
        }
    }
}

impl<T> Stream for Logged<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.polled {
            self.polled = true;
            if self.count_items
                && let Some(request) = &mut self.request
            {
                request.restart();
            }
        }
        let polled = self.inner.poll_next_unpin(cx);
        match &polled {
            Poll::Ready(None) => self.end("ok"),
            Poll::Ready(Some(Err(_))) => self.end("body_error"),
            Poll::Ready(Some(Ok(_))) if self.count_items => {
                if let Some(request) = &mut self.request {
                    request.bytes += 1;
                }
            }
            _ => {}
        }
        polled
    }
}

impl<T> Drop for Logged<T> {
    fn drop(&mut self) {
        self.end("dropped");
    }
}

/// Wraps a remote store and logs its reads to a [`RequestLog`]: see the [module](self).
#[derive(Debug)]
pub struct LoggedRequestsObjectStore {
    inner: Arc<dyn ObjectStore>,
    log: Arc<RequestLog>,
    /// The store's URL, as the log names it.
    store: Arc<str>,
}

impl LoggedRequestsObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, log: Arc<RequestLog>, url: &Url) -> Self {
        let store = format!("{}://{}", url.scheme(), url.authority());
        Self {
            inner,
            log,
            store: Arc::from(csv_field(&store).as_ref()),
        }
    }

    fn request(&self, method: &'static str, path: &Path, range: Option<Range<u64>>) -> Request {
        Request::new(&self.log, &self.store, method, path, range)
    }

    fn listing(
        &self,
        prefix: Option<&Path>,
        inner: BoxStream<'static, Result<ObjectMeta>>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        // A listing's pages come as its items do: its first byte is not seen here, and stays 0;
        // its clock starts when its stream is first read.
        let request = self.request("LIST", prefix.unwrap_or(&Path::default()), None);
        Logged {
            inner,
            request: Some(request),
            count_items: true,
            polled: false,
        }
        .boxed()
    }
}

impl fmt::Display for LoggedRequestsObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LoggedRequestsObjectStore({})", self.inner)
    }
}

#[async_trait::async_trait]
#[deny(clippy::missing_trait_methods)]
impl ObjectStore for LoggedRequestsObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let method = if options.head { "HEAD" } else { "GET" };
        let asked = match &options.range {
            Some(GetRange::Bounded(range)) => Some(range.clone()),
            _ => None,
        };
        let mut request = self.request(method, location, asked);
        let result = self.inner.get_opts(location, options).await;
        request.headers();
        let mut result = match result {
            Ok(result) => result,
            Err(e) => {
                request.end("error");
                return Err(e);
            }
        };
        if method == "HEAD" {
            request.end("ok");
            return Ok(result);
        }
        request.range = Some(result.range.clone());
        request.bytes = result.range.end.saturating_sub(result.range.start);
        result.payload = match result.payload {
            GetResultPayload::Stream(inner) => GetResultPayload::Stream(
                Logged {
                    inner,
                    request: Some(request),
                    count_items: false,
                    polled: false,
                }
                .boxed(),
            ),
            payload => {
                request.end("ok");
                payload
            }
        };
        Ok(result)
    }

    /// Coalesces the ranges here, as the default implementation does, so that each request sent
    /// to the inner store is logged.
    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        coalesce_ranges(
            ranges,
            |range| self.get_range(location, range),
            OBJECT_STORE_COALESCE_DEFAULT,
        )
        .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listing(prefix, self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.listing(prefix, self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let mut request = self.request("LIST", prefix.unwrap_or(&Path::default()), None);
        let result = self.inner.list_with_delimiter(prefix).await;
        request.headers();
        match &result {
            Ok(listed) => {
                request.bytes = (listed.objects.len() + listed.common_prefixes.len()) as u64;
                request.end("ok");
            }
            Err(_) => request.end("error"),
        }
        result
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    fn lines(path: &FilePath) -> Vec<Vec<String>> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| line.split(',').map(str::to_string).collect())
            .collect()
    }

    async fn logged(dir: &tempfile::TempDir) -> (LoggedRequestsObjectStore, std::path::PathBuf) {
        let path = dir.path().join("requests.csv");
        let objects = InMemory::new();
        objects
            .put(
                &Path::from("t/a.parquet"),
                PutPayload::from(vec![7u8; 1000]),
            )
            .await
            .unwrap();
        let store = LoggedRequestsObjectStore::new(
            Arc::new(objects),
            Arc::new(RequestLog::open(&path).unwrap()),
            &Url::parse("s3://bucket/t").unwrap(),
        );
        (store, path)
    }

    #[tokio::test]
    async fn logs_each_read_once_it_ends() {
        let dir = tempfile::tempdir().unwrap();
        let (store, path) = logged(&dir).await;
        let a = Path::from("t/a.parquet");
        assert_eq!(store.get_range(&a, 100..300).await.unwrap().len(), 200);
        store.head(&a).await.unwrap();
        let listed = store.list(Some(&Path::from("t"))).collect::<Vec<_>>().await;
        assert_eq!(listed.len(), 1);
        assert!(store.get(&Path::from("t/missing")).await.is_err());
        // A body that its reader drops before its end.
        drop(store.get(&a).await.unwrap());

        let lines = lines(&path);
        assert_eq!(lines[0].join(","), HEADER.replace(' ', ""));
        let rows = &lines[1..];
        let fields = |row: &Vec<String>| {
            (
                row[3].clone(),
                row[4].clone(),
                row[5].clone(),
                row[6].clone(),
                row[7].clone(),
                row[8].clone(),
                row[9].clone(),
            )
        };
        let s = |v: &str| v.to_string();
        assert_eq!(
            rows.iter().map(fields).collect::<Vec<_>>(),
            [
                (
                    s("GET"),
                    s("ok"),
                    s("200"),
                    s("s3://bucket"),
                    s("t/a.parquet"),
                    s("100"),
                    s("300")
                ),
                (
                    s("HEAD"),
                    s("ok"),
                    s("0"),
                    s("s3://bucket"),
                    s("t/a.parquet"),
                    s(""),
                    s("")
                ),
                (
                    s("LIST"),
                    s("ok"),
                    s("1"),
                    s("s3://bucket"),
                    s("t"),
                    s(""),
                    s("")
                ),
                (
                    s("GET"),
                    s("error"),
                    s("0"),
                    s("s3://bucket"),
                    s("t/missing"),
                    s(""),
                    s("")
                ),
                (
                    s("GET"),
                    s("dropped"),
                    s("1000"),
                    s("s3://bucket"),
                    s("t/a.parquet"),
                    s("0"),
                    s("1000")
                ),
            ]
        );
        for row in rows {
            let start: u128 = row[0].parse().unwrap();
            let (first_byte, end): (u128, u128) =
                (row[1].parse().unwrap(), row[2].parse().unwrap());
            assert!(start > 0 && first_byte <= end, "{row:?}");
        }
    }

    #[tokio::test]
    async fn appends_to_a_log_without_repeating_its_header() {
        let dir = tempfile::tempdir().unwrap();
        let (store, path) = logged(&dir).await;
        store
            .get_range(&Path::from("t/a.parquet"), 0..10)
            .await
            .unwrap();
        drop(store);
        let (store, path_again) = logged(&dir).await;
        assert_eq!(path, path_again);
        store
            .get_ranges(&Path::from("t/a.parquet"), &[0..10, 20..30])
            .await
            .unwrap();
        let lines = lines(&path);
        assert_eq!(lines.iter().filter(|l| l[0] == "start_unix_us").count(), 1);
        // The two nearby ranges were read in one request.
        assert_eq!(lines.len(), 3);
    }

    #[test]
    fn quotes_paths_as_csv_does() {
        assert_eq!(csv_field("t/a.parquet"), "t/a.parquet");
        assert_eq!(
            csv_field("t/a,b \"c\".parquet"),
            "\"t/a,b \"\"c\"\".parquet\""
        );
    }
}
