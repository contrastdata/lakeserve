//! Range reads for a single immutable Parquet object of known size.
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use lakeserve_object_store::CacheFill;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt, coalesce_ranges};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

#[derive(Clone)]
pub(crate) struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
    footer: Option<Bytes>,
}

impl ObjectStoreParquetReader {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: ObjectPath, size: u64) -> Self {
        Self {
            store,
            path,
            size,
            footer: None,
        }
    }

    /// A one-pass maintenance read should neither fill the scan cache nor round
    /// a small column up to whole cache blocks. Keep the footer request locally.
    /// For a tiny object it already contains every column.
    pub(crate) async fn for_projection(mut self) -> ParquetResult<Self> {
        let start = self.size.saturating_sub(8 << 10);
        self.footer = Some(self.projected(start..self.size).await?);
        Ok(self)
    }

    async fn projected(&self, range: Range<u64>) -> ParquetResult<Bytes> {
        if range.start > range.end || range.end > self.size {
            return Err(ParquetError::General("Invalid Parquet column range".into()));
        }
        if let Some(footer) = &self.footer {
            let start = self.size - footer.len() as u64;
            if range.start >= start {
                return Ok(
                    footer.slice((range.start - start) as usize..(range.end - start) as usize)
                );
            }
        }
        let mut options = GetOptions::new().with_range(Some(range.clone()));
        options.extensions.insert(CacheFill::Bypass);
        let result = self
            .store
            .get_opts(&self.path, options)
            .await
            .map_err(parquet_object_store_error)?;
        if result.range != range || result.meta.size != self.size {
            return Err(ParquetError::General(
                "Parquet size or range differs from the manifest".into(),
            ));
        }
        let bytes = result.bytes().await.map_err(parquet_object_store_error)?;
        if bytes.len() as u64 != range.end - range.start {
            return Err(ParquetError::General("Short Parquet read".into()));
        }
        Ok(bytes)
    }
}

impl AsyncFileReader for ObjectStoreParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        Box::pin(async move {
            if self.footer.is_some() {
                return self.projected(range).await;
            }
            self.store
                .get_range(&self.path, range)
                .await
                .map_err(parquet_object_store_error)
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        Box::pin(async move {
            if self.footer.is_some() {
                // Combine adjacent columns, without pulling in large unindexed values.
                return coalesce_ranges(&ranges, |range| self.projected(range), 4096).await;
            }
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(parquet_object_store_error)
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let size = self.size;
        Box::pin(async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(self.footer.as_ref().map(Bytes::len))
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(metadata))
        })
    }
}

fn parquet_object_store_error(error: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}
