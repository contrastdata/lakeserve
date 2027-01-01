//! The rows of the metadata tables that list what manifests hold.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{Result, internal_err};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use url::Url;

use super::IcebergMetadataRelationType;
use super::entries::EntriesProjection;
use super::files::FilesProjection;
use super::position_deletes::PositionDeletesProjection;
use crate::cache::IcebergMetadataCache;
use crate::datasource::scan::snapshot_files::live_data_files;
use crate::io::StoreContext;
use crate::spec::{DataFile, ManifestContentType, ManifestEntry, ManifestFile, TableMetadata};
use crate::table::files::{EntrySelection, manifest_entries};

/// Reads the entries of manifests that `selection` selects.
pub(crate) struct ManifestReader<'a> {
    pub(crate) cache: &'a IcebergMetadataCache,
    pub(crate) table_url: &'a Url,
    pub(crate) store: &'a StoreContext,
    pub(crate) selection: &'a EntrySelection,
    /// The most rows of a batch.
    pub(crate) batch_size: usize,
    /// The delete files of a manifest that are opened at once.
    pub(crate) concurrency: usize,
}

impl ManifestReader<'_> {
    async fn entries(&self, manifest: &ManifestFile) -> Result<Vec<ManifestEntry>> {
        let mut entries = manifest_entries(self.store, manifest).await?;
        entries.retain(|entry| self.selection.matches(entry));
        Ok(entries)
    }

    /// The files of the entries of `manifest`. A data manifest's live files come from the manifest
    /// cache that scans share, and a miss leaves them there for scans.
    async fn files(&self, manifest: &ManifestFile) -> Result<Vec<Arc<DataFile>>> {
        if self.selection.selects_live_data() && manifest.content == ManifestContentType::Data {
            let cache = &self.cache.manifests;
            let files = live_data_files(cache, self.table_url, self.store, manifest).await?;
            return Ok(files
                .iter()
                .map(|file| Arc::clone(&file.data_file))
                .collect());
        }
        Ok(self
            .entries(manifest)
            .await?
            .into_iter()
            .map(|entry| Arc::new(entry.data_file))
            .collect())
    }
}

/// What the rows of a metadata table are of the manifests it reads.
pub(crate) enum ManifestRows<'a> {
    Files(FilesProjection<'a>),
    Entries(EntriesProjection<'a>),
    PositionDeletes(PositionDeletesProjection<'a>),
}

impl<'a> ManifestRows<'a> {
    /// The columns `projection` of `relation`.
    pub(crate) fn try_new(
        relation: IcebergMetadataRelationType,
        metadata: &'a TableMetadata,
        projection: &[usize],
    ) -> Result<Self> {
        use IcebergMetadataRelationType::*;

        let schema: SchemaRef = Arc::new(relation.schema(metadata)?.project(projection)?);
        Ok(match relation {
            Files | DataFiles | DeleteFiles | AllFiles | AllDataFiles | AllDeleteFiles => {
                Self::Files(FilesProjection::try_new(metadata, schema)?)
            }
            Entries | AllEntries => Self::Entries(EntriesProjection::try_new(metadata, schema)?),
            PositionDeletes => {
                Self::PositionDeletes(PositionDeletesProjection::try_new(metadata, schema)?)
            }
            History | MetadataLogEntries | Snapshots | Refs | Manifests | Partitions
            | AllManifests | Statistics | Changes => {
                return internal_err!("{} does not list manifest entries", relation.name());
            }
        })
    }

    /// Reads `manifest`, and returns its rows as batches that are made as they are asked for.
    pub(crate) async fn read<'b>(
        &'b self,
        reader: &'b ManifestReader<'_>,
        manifest: ManifestFile,
    ) -> Result<BoxStream<'b, Result<RecordBatch>>> {
        let batch_size = reader.batch_size;
        Ok(match self {
            Self::Files(files) => {
                let rows = reader.files(&manifest).await?;
                batches(rows, batch_size, |rows| files.batch(rows))
            }
            Self::Entries(entries) => {
                let rows = reader.entries(&manifest).await?;
                batches(rows, batch_size, |rows| entries.batch(rows))
            }
            Self::PositionDeletes(deletes) => stream::iter(reader.files(&manifest).await?)
                .map(move |file| deletes.read(reader.store, file, batch_size))
                .buffered(reader.concurrency)
                .try_flatten()
                .boxed(),
        })
    }
}

fn batches<'a, T: Send + 'a>(
    rows: Vec<T>,
    batch_size: usize,
    batch: impl Fn(&[T]) -> Result<RecordBatch> + Send + 'a,
) -> BoxStream<'a, Result<RecordBatch>> {
    let mut start = 0;
    stream::iter(std::iter::from_fn(move || {
        let end = rows.len().min(start + batch_size);
        let chunk = (start < end).then(|| batch(&rows[start..end]));
        start = end;
        chunk
    }))
    .boxed()
}
