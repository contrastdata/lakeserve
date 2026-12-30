//! Index lookups put off until the scan opens a file. An unordered small LIMIT whose filter the
//! index answers only in part reads its files one after another, and mostly ends in the first:
//! looking up all of them during planning costs more than the scan.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::{Result, ScalarValue, internal_datafusion_err};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DeferredParquetRowSelection, ParquetRowSelection, ParquetRowSelector,
};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::fingerprint::{Fingerprinter, NoFingerprint};
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::{ExecutionPlan, collect};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::file::metadata::ParquetMetaData;
use tokio::sync::OnceCell;

use super::{Attachment, EqualityLookup, Ordering, ProbeBudget, matches_index, probe_deadline};

/// A plan of one Int64 column: the positions of the rows of a file that pass the whole filter,
/// read without the index.
pub(in crate::datasource::scan) type Rescan =
    dyn Fn(PartitionedFile) -> Result<Arc<dyn ExecutionPlan>> + Send + Sync;

/// What a late lookup needs besides the file.
#[derive(Clone)]
pub(in crate::datasource::scan) struct LateScan {
    pub store: Arc<dyn ObjectStore>,
    pub rescan: Arc<Rescan>,
    pub context: Arc<TaskContext>,
    /// The scan's whole filter, which tells its rows from those of another scan of the files.
    pub filter: Arc<str>,
    pub late: Count,
}

/// The rows of a file that the index finds, looked up when the scan opens the file.
struct LateLookup {
    lookup: Arc<EqualityLookup>,
    scan: LateScan,
    file: PartitionedFile,
    /// The parts of a file that is read in several share its lookup.
    rows: OnceCell<RowSelection>,
}

impl EqualityLookup {
    /// Look up the first of `files` alone. If it has at least `limit` candidate rows for every
    /// file, the leftover filter probably keeps enough of them, and the others wait until the
    /// scan opens them: returns the expected candidates of all files. Otherwise the caller looks
    /// up the others now, and the first is resolved, or `None` if the index rules it out.
    pub(in crate::datasource::scan) async fn first_file(
        self: &Arc<Self>,
        scan: &LateScan,
        files: &mut [PartitionedFile],
        limit: usize,
    ) -> FirstFile {
        let Some((first, others)) = files.split_first_mut() else {
            return FirstFile::Alone(false);
        };
        let budget = ProbeBudget::new(probe_deadline());
        if !self.select(&scan.store, first, &budget).await {
            return FirstFile::Alone(false);
        }
        let rows = match first.extensions.get::<ParquetRowSelection>() {
            Some(rows) if !self.needs_recheck.load(Ordering::Relaxed) => {
                rows.selection().row_count()
            }
            _ => return FirstFile::Alone(true),
        };
        let count = others.len() + 1;
        if rows < limit.saturating_mul(count) {
            return FirstFile::Alone(true);
        }
        for file in others {
            let late = LateLookup {
                lookup: Arc::clone(self),
                scan: scan.clone(),
                file: file.clone(),
                rows: OnceCell::new(),
            };
            file.extensions
                .insert(DeferredParquetRowSelection::new(Arc::new(late)));
            if let Some(stats) = file.statistics.take() {
                file.statistics = Some(Arc::new(Arc::unwrap_or_clone(stats).to_inexact()));
            }
        }
        FirstFile::Enough(rows.saturating_mul(count))
    }

    /// Whether lookups may wait for the scan: it runs in this process, keeps a filter of its own,
    /// and every file says that its index has all the fields the lookup reads.
    pub(in crate::datasource::scan) fn can_wait(&self, files: &[PartitionedFile]) -> bool {
        // PROTOTYPE: compare one binary with itself.
        std::env::var_os("SB_NO_LATE").is_none()
            && !self.has_mesh
            && files.len() > 1
            && self.row_residual().is_some_and(|left| !left.is_empty())
            && files.iter().all(|file| {
                self.eligible(file)
                    && !file.extensions.contains::<DeferredParquetRowSelection>()
                    && file
                        .statistics
                        .as_ref()
                        .is_some_and(|stats| stats.num_rows.get_value().is_some())
                    && self
                        .clauses
                        .iter()
                        .flat_map(|clause| &clause.terms)
                        .all(|term| match file.extensions.get::<Attachment>() {
                            Some(index) => index.receipt.has_id(term.field_id),
                            None => matches_index(&file.object_meta.location, term.field_id),
                        })
            })
    }
}

pub(in crate::datasource::scan) enum FirstFile {
    /// The other files wait. The expected candidates of all files.
    Enough(usize),
    /// Only the first file was looked up. Whether the scan reads it.
    Alone(bool),
}

impl LateLookup {
    async fn find(&self, rows: usize) -> Result<RowSelection> {
        self.scan.late.add(1);
        let mut file = self.file.clone();
        let budget = ProbeBudget::new(probe_deadline());
        if !self
            .lookup
            .select(&self.scan.store, &mut file, &budget)
            .await
        {
            return Ok(RowSelection::from(vec![RowSelector::skip(rows)]));
        }
        if !self.lookup.needs_recheck.load(Ordering::Relaxed)
            && let Some(found) = file.extensions.get::<ParquetRowSelection>()
        {
            return Ok(found.selection().clone());
        }
        // The scan no longer has the conjuncts that the index was to answer.
        let plan = (self.scan.rescan)(self.file.clone())?;
        let mut positions = vec![];
        for batch in collect(plan, Arc::clone(&self.scan.context)).await? {
            for row in 0..batch.num_rows() {
                let position = ScalarValue::try_from_array(batch.column(0), row)?;
                let ScalarValue::Int64(Some(position)) = position else {
                    return Err(internal_datafusion_err!("a row position is an Int64"));
                };
                positions.push(usize::try_from(position).map_err(|_| {
                    internal_datafusion_err!("a row position is negative: {position}")
                })?);
            }
        }
        positions.sort_unstable();
        Ok(RowSelection::from_consecutive_ranges(
            positions.into_iter().map(|row| row..row + 1),
            rows,
        ))
    }
}

impl fmt::Debug for LateLookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LateLookup")
            .field("file", &self.file.object_meta.location)
            .field("filter", &self.scan.filter)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ParquetRowSelector for LateLookup {
    async fn row_selection(&self, metadata: &ParquetMetaData) -> Result<Option<RowSelection>> {
        let rows = usize::try_from(metadata.file_metadata().num_rows())
            .map_err(|_| internal_datafusion_err!("a file has a negative number of rows"))?;
        let found = self.rows.get_or_try_init(|| self.find(rows)).await?;
        Ok(Some(found.clone()))
    }

    /// The scan lists the file itself.
    fn fingerprint(&self, state: &mut Fingerprinter) -> Result<(), NoFingerprint> {
        state.write_str(&self.scan.filter);
        Ok(())
    }
}
