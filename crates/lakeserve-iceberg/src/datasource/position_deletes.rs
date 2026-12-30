//! The position deletes of a data file as a row selection of its scan. A scan carries the delete
//! files of each data file, not their rows: whoever opens the data file reads them, and keeps
//! them decoded for the scans that follow.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetRowSelector,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint};
use datafusion::prelude::SessionConfig;
use datafusion_common::{DataFusionError, Result, plan_datafusion_err};
use moka::future::Cache;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;
use roaring::RoaringTreemap;
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::io::{StoreContext, absolute_location};
use crate::physical_plan::delete_apply_exec::read_position_deletes;
use crate::shared_load::SharedLoadCache;
use crate::spec::delete_index::PositionDeleteFile;
use crate::utils::{external_error, parse_table_uri};

/// Decoded position delete files, by their absolute locations and, for deletion vectors, their
/// offsets there.
pub(crate) type PositionDeleteCache = SharedLoadCache<(String, u64), Arc<DeletedPositions>>;

/// A cache of decoded position delete files of about `size_limit` bytes in all.
pub(crate) fn position_delete_cache(size_limit: u64) -> PositionDeleteCache {
    Cache::builder()
        .name("iceberg-position-deletes")
        .weigher(|key: &(String, u64), positions: &Arc<DeletedPositions>| {
            u32::try_from(key.0.len() + positions.size()).unwrap_or(u32::MAX)
        })
        .max_capacity(size_limit)
        .build()
        .into()
}

/// The positions that a position delete file deletes.
#[derive(Debug)]
pub(crate) enum DeletedPositions {
    /// Those of a deletion vector, which belongs to one data file.
    Vector(DeletionVector),
    /// Those of a Parquet file, by the path of each data file it names.
    File(HashMap<String, RoaringTreemap>),
}

impl DeletedPositions {
    fn of(&self, data_file_path: &str) -> Option<&RoaringTreemap> {
        match self {
            Self::Vector(vector) => Some(&vector.positions),
            Self::File(files) => files.get(data_file_path),
        }
    }

    /// A rough size in memory, for cache weights.
    fn size(&self) -> usize {
        match self {
            // Each position ends at most two runs of the rows the vector leaves.
            Self::Vector(vector) => {
                vector.positions.serialized_size()
                    + 2 * size_of::<RowSelector>()
                        * usize::try_from(vector.positions.len()).unwrap_or(usize::MAX)
            }
            Self::File(files) => files
                .iter()
                .map(|(path, positions)| path.len() + positions.serialized_size())
                .sum(),
        }
    }
}

/// The positions that a deletion vector deletes of its data file, and the rows they leave of it,
/// which every scan of the file selects alike: once found, scans that follow take them as they
/// are rather than walk the positions again.
#[derive(Debug)]
pub(crate) struct DeletionVector {
    positions: RoaringTreemap,
    /// The rows left of a file of the first count of rows asked for.
    live: OnceLock<(u64, Option<RowSelection>)>,
}

impl DeletionVector {
    fn new(positions: RoaringTreemap) -> Self {
        Self {
            positions,
            live: OnceLock::new(),
        }
    }

    /// The rows that the vector leaves of its file of `rows` rows, or `None` if it leaves
    /// them all.
    fn live_rows(&self, rows: u64) -> Option<RowSelection> {
        let (counted, live) = self
            .live
            .get_or_init(|| (rows, live_rows(&self.positions, rows)));
        if *counted == rows {
            live.clone()
        } else {
            live_rows(&self.positions, rows)
        }
    }
}

/// What reads the position deletes of a table's data files: the table's store, and the cache of
/// the server that reads them.
#[derive(Clone)]
pub struct PositionDeleteReader {
    table_url: Arc<Url>,
    store: StoreContext,
    cache: Arc<IcebergMetadataCache>,
}

impl PositionDeleteReader {
    /// The reader for the table at `table_url` in a session with `runtime` and `config`.
    pub fn try_new(runtime: &RuntimeEnv, config: &SessionConfig, table_url: &str) -> Result<Self> {
        let table_url = parse_table_uri(table_url)?;
        let store = runtime
            .object_store_registry
            .get_store(&table_url)
            .map_err(external_error)?;
        Ok(Self {
            store: StoreContext::new(store, &table_url)?,
            cache: {
                let cache = IcebergMetadataCache::for_table(config, &table_url)?;
                cache.check_serves(table_url.as_str())?;
                cache
            },
            table_url: Arc::new(table_url),
        })
    }

    /// Whether `other` reads the same table from the same store through the same cache.
    fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store.base, &other.store.base)
            && Arc::ptr_eq(&self.cache, &other.cache)
            && self.table_url == other.table_url
    }

    async fn read(&self, file: &PositionDeleteFile) -> Result<Arc<DeletedPositions>> {
        let (path, offset) = match file {
            PositionDeleteFile::DeletionVector { path, range, .. } => (path, range.start),
            PositionDeleteFile::Parquet { path, .. } => (path, 0),
        };
        let location = absolute_location(&self.table_url, path);
        let load = || {
            let (store, file) = (self.store.clone(), file.clone());
            async move {
                let positions = match file {
                    PositionDeleteFile::DeletionVector {
                        path,
                        range,
                        cardinality,
                    } => DeletedPositions::Vector(DeletionVector::new(
                        crate::io::deletion_vector::read_deletion_vector(
                            &store,
                            &path,
                            range,
                            cardinality,
                        )
                        .await?,
                    )),
                    PositionDeleteFile::Parquet { path, size } => {
                        DeletedPositions::File(read_position_deletes(&store, &path, size).await?)
                    }
                };
                Ok(Arc::new(positions))
            }
        };
        self.cache
            .position_deletes
            .get_or_load(&(location, offset), load)
            .await
            .map_err(DataFusionError::Shared)
    }
}

/// The rows of a data file that its position delete files leave, chosen when a scan opens the
/// file.
pub struct PositionDeletes {
    reader: PositionDeleteReader,
    /// The file's path as the table's metadata and its delete files name it.
    data_file_path: String,
    delete_files: Vec<PositionDeleteFile>,
}

impl PositionDeletes {
    pub(crate) fn new(
        reader: PositionDeleteReader,
        data_file_path: String,
        delete_files: Vec<PositionDeleteFile>,
    ) -> Self {
        Self {
            reader,
            data_file_path,
            delete_files,
        }
    }

    /// The position deletes of the data file at `data_file_path` from their encoded
    /// `delete_files`, as [`Self::encode_delete_files`] writes them.
    pub fn try_decode(
        reader: PositionDeleteReader,
        data_file_path: String,
        delete_files: &str,
    ) -> Result<Self> {
        let delete_files = serde_json::from_str(delete_files)
            .map_err(|error| plan_datafusion_err!("invalid position delete files: {error}"))?;
        Ok(Self::new(reader, data_file_path, delete_files))
    }

    /// The position deletes that the scan of `file` applies, if it applies any.
    pub fn of(file: &PartitionedFile) -> Option<&Self> {
        let deferred = file.extensions.get::<DeferredParquetRowSelection>()?;
        (deferred.selector().as_ref() as &dyn std::any::Any).downcast_ref()
    }

    /// The extension of a scanned file that applies these deletes.
    pub fn into_extension(self) -> DeferredParquetRowSelection {
        DeferredParquetRowSelection::new(Arc::new(self))
    }

    pub fn table_url(&self) -> &str {
        self.reader.table_url.as_str()
    }

    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }

    pub fn encode_delete_files(&self) -> Result<String> {
        serde_json::to_string(&self.delete_files)
            .map_err(|error| plan_datafusion_err!("cannot encode position delete files: {error}"))
    }
}

/// Lets a session with `runtime` and `config` read the position deletes of the files of `groups`,
/// which another session may have planned.
pub fn read_deletes_by(
    runtime: &RuntimeEnv,
    config: &SessionConfig,
    groups: &mut [FileGroup],
) -> Result<()> {
    // The files of a scan are most often of one table.
    let mut reader: Option<PositionDeleteReader> = None;
    for group in groups {
        for index in 0..group.len() {
            let Some(deletes) = PositionDeletes::of(&group[index]) else {
                continue;
            };
            let of_table =
                |reader: &PositionDeleteReader| reader.table_url.as_str() == deletes.table_url();
            let reader = match reader.take().filter(of_table) {
                Some(known) => reader.insert(known),
                None => reader.insert(PositionDeleteReader::try_new(
                    runtime,
                    config,
                    deletes.table_url(),
                )?),
            };
            if deletes.reader.is_same(reader) {
                continue;
            }
            let deletes = PositionDeletes::new(
                reader.clone(),
                deletes.data_file_path.clone(),
                deletes.delete_files.clone(),
            );
            group[index].extensions.insert(deletes.into_extension());
        }
    }
    Ok(())
}

impl fmt::Debug for PositionDeletes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PositionDeletes")
            .field("data_file_path", &self.data_file_path)
            .field("delete_files", &self.delete_files)
            .finish()
    }
}

#[async_trait]
impl ParquetRowSelector for PositionDeletes {
    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<(), NoFingerprint> {
        let Self {
            // How the delete files are read.
            reader: _,
            data_file_path,
            delete_files,
        } = self;
        state.write_str(data_file_path);
        // The delete files apply together, whatever their order.
        let mut files = delete_files
            .iter()
            .map(|file| {
                let mut part = Fingerprinter::part();
                match file {
                    PositionDeleteFile::Parquet { path, size } => {
                        part.write_u8(0);
                        part.write_str(path);
                        part.write_u64(*size);
                    }
                    PositionDeleteFile::DeletionVector {
                        path,
                        range,
                        cardinality,
                    } => {
                        part.write_u8(1);
                        part.write_str(path);
                        part.write_u64(range.start);
                        part.write_u64(range.end);
                        part.write_u64(*cardinality);
                    }
                }
                part.finish()
            })
            .collect::<Vec<_>>();
        files.sort_unstable();
        state.write_usize(files.len());
        files.iter().for_each(|file| state.write_fingerprint(file));
        Ok(())
    }

    async fn row_selection(&self, metadata: &ParquetMetaData) -> Result<Option<RowSelection>> {
        let files = futures::future::try_join_all(
            self.delete_files.iter().map(|file| self.reader.read(file)),
        )
        .await?;
        let rows = u64::try_from(metadata.file_metadata().num_rows()).unwrap_or(0);
        if let [file] = files.as_slice()
            && let DeletedPositions::Vector(vector) = file.as_ref()
        {
            return Ok(vector.live_rows(rows));
        }
        let deleted: Vec<&RoaringTreemap> = files
            .iter()
            .filter_map(|file| file.of(&self.data_file_path))
            .collect();
        Ok(match deleted.as_slice() {
            [] => None,
            [deleted] => live_rows(deleted, rows),
            _ => {
                let mut all = RoaringTreemap::new();
                for deleted in deleted {
                    all |= deleted;
                }
                live_rows(&all, rows)
            }
        })
    }
}

/// The rows that `deleted` leaves of a file of `rows` rows, or `None` if it leaves them all.
fn live_rows(deleted: &RoaringTreemap, rows: u64) -> Option<RowSelection> {
    // Every deleted position ends at most one run of selected rows and one of skipped rows.
    let runs = usize::try_from(deleted.len()).unwrap_or(usize::MAX);
    let mut selectors = Vec::with_capacity(runs.saturating_mul(2).saturating_add(1));
    // The first row after the runs selected or skipped so far.
    let mut next = 0;
    let mut positions = deleted
        .iter()
        .take_while(|&position| position < rows)
        .peekable();
    while let Some(start) = positions.next() {
        let mut end = start + 1;
        while positions.next_if_eq(&end).is_some() {
            end += 1;
        }
        if start > next {
            selectors.push(RowSelector::select((start - next) as usize));
        }
        selectors.push(RowSelector::skip((end - start) as usize));
        next = end;
    }
    if selectors.is_empty() {
        return None;
    }
    if next < rows {
        selectors.push(RowSelector::select((rows - next) as usize));
    }
    Some(RowSelection::from(selectors))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selectors(deleted: &[u64], rows: u64) -> Option<Vec<RowSelector>> {
        live_rows(&deleted.iter().copied().collect(), rows).map(Into::into)
    }

    #[test]
    fn deleted_positions_become_skipped_runs() {
        assert_eq!(
            selectors(&[2, 3, 7], 10),
            Some(vec![
                RowSelector::select(2),
                RowSelector::skip(2),
                RowSelector::select(3),
                RowSelector::skip(1),
                RowSelector::select(2),
            ])
        );
        assert_eq!(
            selectors(&[0, 9], 10),
            Some(vec![
                RowSelector::skip(1),
                RowSelector::select(8),
                RowSelector::skip(1),
            ])
        );
        assert_eq!(selectors(&[0, 1, 2], 3), Some(vec![RowSelector::skip(3)]));
    }

    #[test]
    fn a_deletion_vector_keeps_the_rows_it_leaves() {
        let vector = DeletionVector::new([2, 3, 7].into_iter().collect());
        let expected = selectors(&[2, 3, 7], 10);
        assert_eq!(vector.live_rows(10).map(Vec::from), expected);
        assert!(vector.live.get().is_some());
        assert_eq!(vector.live_rows(10).map(Vec::from), expected);
        // A file of another row count leaves its own rows.
        assert_eq!(vector.live_rows(5).map(Vec::from), selectors(&[2, 3, 7], 5));
        assert_eq!(vector.live_rows(10).map(Vec::from), expected);
    }

    #[test]
    fn positions_past_the_file_delete_nothing() {
        assert_eq!(selectors(&[], 10), None);
        assert_eq!(selectors(&[10, 11], 10), None);
        assert_eq!(
            selectors(&[9, 10], 10),
            Some(vec![RowSelector::select(9), RowSelector::skip(1)])
        );
    }
}
