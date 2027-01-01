//! File selection shared by logical metadata evaluation and physical scans.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::logical_expr::Expr;
use futures::{StreamExt, TryStreamExt};
use url::Url;

use super::IcebergScan;
use super::files_relation::{MANIFEST_FETCH_CONCURRENCY, data_files, select_files};
pub(super) use super::snapshot_files::SnapshotFiles;
use super::snapshot_files::{CachedManifest, ScanDeletes, load_scan_snapshot_in_background};
use crate::cache::IcebergMetadataCache;
use crate::datasource::predicate::{Predicate, compare};
use crate::io::StoreContext;
use crate::spec::delete_index::{MatchedDeletes, referenced_path};
use crate::spec::types::values::{Datum, PrimitiveLiteral};
use crate::spec::types::{PrimitiveType, Type};
use crate::spec::{DataFile, ManifestFile, PartitionSpec, Schema, Snapshot};
use crate::utils::{get_object_store_from_session, parse_table_uri};

#[derive(Debug, Clone)]
pub struct IcebergFileScanTask {
    pub data_file: Arc<DataFile>,
    pub data_sequence_number: i64,
    pub deletes: MatchedDeletes,
    pub residual: Vec<Expr>,
}

impl IcebergFileScanTask {
    /// How many of the file's rows its deletes delete, if the table's metadata says so: it does
    /// for a deletion vector, which is the only one of its file, while files of position deletes
    /// may name a row twice, and equality deletes name none.
    pub(super) fn deleted_rows(&self) -> Option<usize> {
        match (
            self.deletes.positional.as_slice(),
            self.deletes.equality.is_empty(),
        ) {
            ([], true) => Some(0),
            ([delete], true) if delete.data_file.is_deletion_vector() => {
                usize::try_from(delete.data_file.record_count()).ok()
            }
            _ => None,
        }
    }

    /// The delete files that apply to the file.
    pub fn delete_files(&self) -> usize {
        self.deletes.positional.len() + self.deletes.equality.len()
    }

    /// The rows that the deletion vector or the position delete files of this file alone
    /// remove; a delete file of a whole partition counts for none.
    pub fn deleted_records(&self) -> u64 {
        self.deletes
            .positional
            .iter()
            .filter(|delete| referenced_path(&delete.data_file).is_some())
            .map(|delete| delete.data_file.record_count)
            .fold(0, u64::saturating_add)
    }
}

/// A request-scoped selection from the source's fixed snapshot. Projection does
/// not change the selected rows, so residual aggregates can reuse these tasks.
#[derive(Debug)]
pub(crate) struct IcebergScanPlan {
    pub tasks: Vec<IcebergFileScanTask>,
    filters: Vec<Expr>,
    pub limit: Option<usize>,
    /// The time that selecting the tasks took.
    pub cost: std::time::Duration,
}

impl IcebergScanPlan {
    pub fn matches(&self, filters: &[Expr], limit: Option<usize>) -> bool {
        self.filters == filters && self.limit == limit
    }

    pub fn residual_filters(&self) -> Vec<Expr> {
        self.filters
            .iter()
            .filter(|filter| self.tasks.iter().any(|task| task.residual.contains(filter)))
            .cloned()
            .collect()
    }
}

impl IcebergScan {
    /// Starts reading the manifest list of the snapshot this scan reads, and its manifests if it
    /// has few, into the server's cache, while the rest of the query resolves and is optimized.
    /// Planning the scan then finds them read or joins the reads. Best effort: planning reads
    /// what this could not. A scan with storage credentials of its own reads only when planned.
    pub(crate) fn load_snapshot_early(&self, session: &dyn Session) {
        let Some(snapshot) = self.snapshot.as_ref() else {
            return;
        };
        if self.is_scoped() {
            return;
        }
        let Ok(table_url) = Url::parse(&self.table_uri) else {
            return;
        };
        let (Ok(store), Ok(cache)) = (
            get_object_store_from_session(session, &table_url),
            self.metadata_cache(session),
        ) else {
            return;
        };
        let Ok(store_ctx) = StoreContext::new(store, &table_url) else {
            return;
        };
        let store_ctx = store_ctx
            .with_metadata_cache(Some(Arc::clone(&cache)))
            .with_manifest_schemas(Arc::clone(&self.schema_history));
        load_scan_snapshot_in_background(
            cache,
            table_url,
            store_ctx,
            snapshot.manifest_list().to_owned(),
            self.format_version,
        );
    }

    pub(crate) async fn plan_files(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<IcebergScanPlan> {
        let start = std::time::Instant::now();
        let mut planned = self.plan_tasks(session, filters, limit).await?;
        planned.cost = start.elapsed();
        Ok(planned)
    }

    /// The tasks of the files that the scan with `filters` and `limit` reads.
    async fn plan_tasks(
        &self,
        session: &dyn Session,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<IcebergScanPlan> {
        let mut planned = IcebergScanPlan {
            tasks: vec![],
            filters: filters.to_vec(),
            limit,
            cost: std::time::Duration::ZERO,
        };
        let Some(snapshot) = self.snapshot.as_ref() else {
            return Ok(planned);
        };
        let table_url = parse_table_uri(&self.table_uri)?;
        let store = get_object_store_from_session(session, &table_url)?;
        let cache = self.metadata_cache(session)?;
        let store_ctx = StoreContext::new(store, &table_url)?
            .with_metadata_cache(Some(Arc::clone(&cache)))
            .with_manifest_schemas(Arc::clone(&self.schema_history));
        let snapshot_files = SnapshotFiles::load(
            &cache,
            &table_url,
            &store_ctx,
            snapshot.manifest_list(),
            self.format_version,
        )
        .await?;
        if let Some(appends) = &self.appends {
            let (pruning_filters, _) = self.separate_filters(filters);
            let files = self
                .appended_files(appends, &pruning_filters, &cache, &store_ctx)
                .await?;
            let predicates: Vec<_> = filters
                .iter()
                .map(|filter| (filter, Predicate::new(&self.schema, filter)))
                .collect();
            planned.tasks = files
                .into_iter()
                .filter(|(data_file, _)| {
                    (self.file_sample).is_none_or(|sample| sample.keeps(data_file.file_path()))
                })
                .map(|(data_file, sequence)| {
                    self.file_scan_task(data_file, sequence, &predicates, None)
                })
                .collect::<Result<_>>()?;
            return Ok(planned);
        }
        // The top-N of the files of an unfiltered scan of a snapshot without deletes is a query
        // over its files relation alone, which the snapshot keeps.
        let kept_top_n = self.top_n.as_ref().filter(|_| {
            filters.is_empty()
                && limit.is_none()
                && self.copy_on_write_predicate.is_none()
                && self.reads_snapshot()
                && !snapshot_files.has_delete_manifests()
        });
        if let Some(files) = kept_top_n.and_then(|top_n| snapshot_files.top_n_files(top_n)) {
            planned.tasks = (files.iter())
                .map(|(data_file, sequence)| {
                    self.file_scan_task(Arc::clone(data_file), *sequence, &[], None)
                })
                .collect::<Result<_>>()?;
            return Ok(planned);
        }
        let (pruning_filters, _) = self.separate_filters(filters);
        let file_limit =
            limit.filter(|_| filters.is_empty() && !snapshot_files.has_delete_manifests());
        // Rows dropped after selection would make the selected files cover fewer rows.
        let selection_limit =
            file_limit.filter(|_| self.copy_on_write_predicate.is_none() && self.reads_snapshot());
        let mut files = self
            .select_data_files(
                &pruning_filters,
                &cache,
                &store_ctx,
                &snapshot_files,
                selection_limit,
            )
            .await?;
        if cache.manifest_prefetch {
            snapshot_files.prefetch(&cache.manifests, &store_ctx);
        }
        if let Some(predicate) = &self.copy_on_write_predicate {
            files = crate::datasource::copy_on_write::select_copy_on_write_files(
                predicate,
                &self.schema,
                &self.partition_specs,
                files,
            )
            .candidates;
        }
        if let Some(sample) = &self.file_sample {
            files.retain(|(data_file, _)| sample.keeps(data_file.file_path()));
        }
        if let Some(limit) = file_limit {
            limit_files(&mut files, limit);
        }
        if files.is_empty() {
            return Ok(planned);
        }
        let deletes = snapshot_files
            .delete_index_for(
                &files,
                &self.schema,
                &self.schema_history,
                &self.partition_specs,
                self.format_version,
                &cache.manifests,
                &store_ctx,
            )
            .await?;
        let predicates = filters
            .iter()
            .map(|filter| (filter, Predicate::new(&self.schema, filter)))
            .collect::<Vec<_>>();
        if let Some(top_n) = &self.top_n
            && self.copy_on_write_predicate.is_none()
            && self.reads_snapshot()
        {
            // Only the files that the top-N takes are asked whether the scan keeps all their rows.
            let before = files.len();
            files = top_n.select(files, &self.schema, |data_file, data_sequence_number| {
                let task = self.file_scan_task(
                    Arc::clone(data_file),
                    data_sequence_number,
                    &predicates,
                    deletes.as_ref(),
                )?;
                Ok(task.deletes.is_empty() && task.residual.is_empty())
            })?;
            if let Some(top_n) = kept_top_n {
                snapshot_files.keep_top_n_files(top_n.clone(), &files, before);
            }
        }
        planned.tasks = files
            .into_iter()
            .map(|(data_file, data_sequence_number)| {
                self.file_scan_task(
                    data_file,
                    data_sequence_number,
                    &predicates,
                    deletes.as_ref(),
                )
            })
            .collect::<Result<_>>()?;
        if limit.is_none() {
            if snapshot_files
                .overlap
                .observe(self, &predicates, &planned.tasks)
            {
                cache.overlapping.insert(
                    crate::io::absolute_location(&table_url, snapshot.manifest_list()),
                    Arc::downgrade(&snapshot_files),
                );
            }
            self.keep_planned_value_rows(
                filters,
                &pruning_filters,
                &planned.tasks,
                &snapshot_files,
            );
        }
        Ok(planned)
    }

    /// Restrict a global aggregate's input when metadata decides the filter for every
    /// file. Retain the original plan unless at least one scan task can be removed.
    pub(crate) fn prune_aggregate_files(
        &self,
        planned: &IcebergScanPlan,
        filter: &Expr,
    ) -> Option<IcebergScanPlan> {
        let predicate = Predicate::new(&self.schema, filter);
        let mut selected = Vec::new();
        for (i, task) in planned.tasks.iter().enumerate() {
            let spec = self
                .partition_specs
                .iter()
                .find(|s| s.spec_id() == task.data_file.partition_spec_id);
            let truth = predicate.file(&task.data_file, spec);
            if truth.all_match() {
                selected.push(i);
            } else if truth.may_match() {
                return None;
            }
        }
        if selected.len() == planned.tasks.len() {
            return None;
        }
        let mut filters = planned.filters.clone();
        filters.push(filter.clone());
        Some(IcebergScanPlan {
            tasks: selected
                .into_iter()
                .map(|i| planned.tasks[i].clone())
                .collect(),
            filters,
            limit: planned.limit,
            cost: planned.cost,
        })
    }

    /// The task that scans `data_file`: the `filters` its statistics do not show every row to
    /// match, and the deletes that apply to it.
    fn file_scan_task(
        &self,
        data_file: Arc<DataFile>,
        data_sequence_number: i64,
        predicates: &[(&Expr, Predicate)],
        deletes: Option<&ScanDeletes>,
    ) -> Result<IcebergFileScanTask> {
        let spec = self
            .partition_specs
            .iter()
            .find(|spec| spec.spec_id() == data_file.partition_spec_id);
        let residual = predicates
            .iter()
            .filter(|(_, predicate)| !predicate.file(&data_file, spec).all_match())
            .map(|(filter, _)| (*filter).clone())
            .collect();
        let deletes = deletes
            .map(|deletes| deletes.for_data_file(&data_file, data_sequence_number))
            .transpose()?
            .unwrap_or_default();
        Ok(IcebergFileScanTask {
            data_file,
            data_sequence_number,
            deletes,
            residual,
        })
    }

    /// The cached files of the scan's snapshot.
    pub(super) async fn load_snapshot_files(
        &self,
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Result<Arc<SnapshotFiles>> {
        let snapshot = self.snapshot.as_ref().ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(
                "Iceberg table has no current snapshot".to_string(),
            )
        })?;
        let table_url = parse_table_uri(&self.table_uri)?;
        SnapshotFiles::load(
            cache,
            &table_url,
            store_ctx,
            snapshot.manifest_list(),
            self.format_version,
        )
        .await
    }

    /// Selects the live data files that may match `filters`, with their data sequence numbers.
    /// Manifests are pruned by partition summaries before they are loaded; files by partition
    /// values and column metrics. With `limit`, which only an unfiltered scan has, manifests are
    /// loaded in list order only until their files hold that many rows.
    pub(super) async fn select_data_files(
        &self,
        filters: &[Expr],
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
        snapshot_files: &SnapshotFiles,
        limit: Option<usize>,
    ) -> Result<Vec<(Arc<DataFile>, i64)>> {
        let spec_map: HashMap<i32, &PartitionSpec> = self
            .partition_specs
            .iter()
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let summary_filters = self
            .copy_on_write_predicate
            .as_ref()
            .map(|predicate| vec![predicate.clone()]);
        let summary_predicate =
            Predicate::conjunction(&self.schema, summary_filters.as_deref().unwrap_or(filters));
        let candidates = snapshot_files
            .data_manifests()
            .iter()
            .filter(|manifest| may_hold(&manifest.entry, &spec_map, &summary_predicate))
            .collect::<Vec<_>>();
        let predicate =
            (!filters.is_empty()).then(|| Arc::new(Predicate::conjunction(&self.schema, filters)));
        let Some(limit) = limit.map(|limit| limit as u64) else {
            return self
                .resolve_manifests(&candidates, predicate, &spec_map, cache, store_ctx)
                .await;
        };
        // Load as many manifests as the list's row counts say hold `limit` rows, then more
        // only if their files hold fewer, so missing or wrong counts cannot lose rows.
        let mut files = Vec::new();
        let mut rows = 0u64;
        let mut rest = candidates.as_slice();
        while rows < limit && !rest.is_empty() {
            let mut expected = rows;
            let take = rest
                .iter()
                .take_while(|manifest| {
                    let before = expected;
                    expected = expected.saturating_add(manifest_rows(&manifest.entry));
                    before < limit
                })
                .count()
                .max(1);
            let (batch, tail) = rest.split_at(take);
            rest = tail;
            let selected = self
                .resolve_manifests(batch, predicate.clone(), &spec_map, cache, store_ctx)
                .await?;
            rows = selected.iter().fold(rows, |rows, (file, _)| {
                rows.saturating_add(file.record_count())
            });
            files.extend(selected);
        }
        Ok(files)
    }

    /// The files of `candidates` that may match `predicate`, in list order.
    /// The files that `appends` added and that may match `filters`, with their data sequence
    /// numbers.
    async fn appended_files(
        &self,
        appends: &[Snapshot],
        filters: &[Expr],
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Result<Vec<(Arc<DataFile>, i64)>> {
        let table_url = parse_table_uri(&self.table_uri)?;
        let specs: HashMap<i32, &PartitionSpec> = (self.partition_specs.iter())
            .map(|spec| (spec.spec_id(), spec))
            .collect();
        let predicate = Predicate::conjunction(&self.schema, filters);
        let predicate = &predicate;
        let specs = &specs;
        let of_append = |append: &Snapshot| {
            let id = append.snapshot_id();
            let list = append.manifest_list().to_string();
            let table_url = &table_url;
            async move {
                let files =
                    SnapshotFiles::load(cache, table_url, store_ctx, &list, self.format_version)
                        .await?;
                // The manifests of the snapshots before it are in its list as well.
                let manifests = (files.data_manifests().iter()).filter(|manifest| {
                    manifest.entry.added_snapshot_id == id
                        && may_hold(&manifest.entry, specs, predicate)
                });
                let mut selected = vec![];
                for manifest in manifests {
                    let added = manifest.added_files(store_ctx).await?;
                    let spec = specs.get(&manifest.entry.partition_spec_id).copied();
                    selected.extend(select_files(&added, Some(predicate), spec));
                }
                Ok::<_, datafusion::common::DataFusionError>(selected)
            }
        };
        let reads: Vec<_> = appends.iter().map(of_append).collect();
        let files: Vec<_> = futures::stream::iter(reads)
            .buffered(MANIFEST_FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(files.into_iter().flatten().collect())
    }

    async fn resolve_manifests(
        &self,
        candidates: &[&CachedManifest],
        predicate: Option<Arc<Predicate>>,
        spec_map: &HashMap<i32, &PartitionSpec>,
        cache: &IcebergMetadataCache,
        store_ctx: &StoreContext,
    ) -> Result<Vec<(Arc<DataFile>, i64)>> {
        // Pruning on a decode worker takes its own handles to the specs.
        let specs: HashMap<i32, Arc<PartitionSpec>> = spec_map
            .iter()
            .map(|(id, spec)| (*id, Arc::new(PartitionSpec::clone(spec))))
            .collect();
        data_files(candidates, &cache.manifests, store_ctx, predicate, &specs).await
    }
}

/// Whether `manifest` may hold files that match `predicate`, by the partitions it summarizes.
fn may_hold(
    manifest: &ManifestFile,
    specs: &HashMap<i32, &PartitionSpec>,
    predicate: &Predicate,
) -> bool {
    let Some(spec) = specs.get(&manifest.partition_spec_id) else {
        return true;
    };
    (manifest.partitions.as_ref())
        .is_none_or(|summaries| predicate.manifest(spec, summaries).may_match())
}

/// The live rows of a data manifest by the manifest list's counts; zero when they are missing,
/// which keeps loading manifests until their files hold enough rows.
pub(super) fn manifest_rows(manifest: &ManifestFile) -> u64 {
    let rows = |count: Option<i64>| count.and_then(|n| u64::try_from(n).ok()).unwrap_or(0);
    rows(manifest.added_rows_count).saturating_add(rows(manifest.existing_rows_count))
}

/// The live data files of a data manifest by the manifest list's counts, if it has them.
pub(super) fn manifest_files(manifest: &ManifestFile) -> Option<u64> {
    let files = |count: Option<i32>| count.and_then(|n| u64::try_from(n).ok());
    Some(files(manifest.added_files_count)?.saturating_add(files(manifest.existing_files_count)?))
}

/// Keeps the first of `files`, as many as hold `limit` rows.
fn limit_files(files: &mut Vec<(Arc<DataFile>, i64)>, limit: usize) {
    let mut rows = 0u64;
    files.retain(|(file, _)| {
        let keep = rows < limit as u64;
        rows = rows.saturating_add(file.record_count());
        keep
    });
}

/// The first `fetch` rows of a scan in its order by a column, which a top-N above the scan keeps.
///
/// Only some of the table's files may hold them. Take files by the best value their metrics give
/// the column until those taken hold at least `fetch` rows with a value that the scan keeps (it
/// keeps every row of a file whose metrics show all its rows to pass its filters): the first rows
/// then sort no later than the worst value of the taken files, and a file whose best value sorts
/// after it holds none of them, whatever later sort keys say. This is the top-N of the table's
/// files relation, which planning answers from the metadata before it plans any file.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TopNFiles {
    pub field_id: i32,
    pub descending: bool,
    pub nulls_first: bool,
    pub fetch: usize,
}

/// What a file's metrics say of the column of a top-N.
struct TopNFacts {
    /// The file's best and worst value in the top-N's order, by its bounds.
    best: Option<PrimitiveLiteral>,
    worst: Option<PrimitiveLiteral>,
    /// The rows of the file that hold a value, by its metrics.
    rows: Option<u64>,
    may_hold_nulls: bool,
}

impl TopNFiles {
    fn facts(&self, file: &DataFile, primitive: Option<&PrimitiveType>) -> TopNFacts {
        let id = self.field_id;
        let nulls = file.null_value_counts().get(&id).copied();
        // Bounds leave NaNs out, which sort after every number: they bound a file's values only
        // where the metrics count no NaN.
        let floating = matches!(
            primitive,
            Some(PrimitiveType::Float | PrimitiveType::Double)
        );
        let ordinary = !floating || file.nan_value_counts().get(&id) == Some(&0);
        let bound = |bounds: &HashMap<i32, Datum>| {
            let literal = &bounds.get(&id).filter(|_| ordinary)?.literal;
            Some(primitive?.in_units(literal)?.into_owned())
        };
        let (lower, upper) = (bound(file.lower_bounds()), bound(file.upper_bounds()));
        let rows = nulls.map(|nulls| file.record_count().saturating_sub(nulls));
        let (best, worst) = if self.descending {
            (upper, lower)
        } else {
            (lower, upper)
        };
        TopNFacts {
            best,
            worst,
            rows,
            may_hold_nulls: nulls != Some(0),
        }
    }

    /// The order of the column's values in the top-N, if they compare.
    fn order(&self, a: &PrimitiveLiteral, b: &PrimitiveLiteral) -> Option<std::cmp::Ordering> {
        let order = compare(a, b)?;
        Some(if self.descending {
            order.reverse()
        } else {
            order
        })
    }

    /// The files that may hold the first rows, in their order. `keeps_all(file, sequence)` says
    /// whether the scan keeps every row that a file's metrics count: deletes leave fewer, and a
    /// filter that the metrics do not show every row to pass may drop some. Only the files that
    /// the top-N takes to bound its rows are asked.
    pub(crate) fn select(
        &self,
        files: Vec<(Arc<DataFile>, i64)>,
        schema: &Schema,
        mut keeps_all: impl FnMut(&Arc<DataFile>, i64) -> Result<bool>,
    ) -> Result<Vec<(Arc<DataFile>, i64)>> {
        let primitive =
            schema
                .field_by_id(self.field_id)
                .and_then(|field| match field.field_type.as_ref() {
                    Type::Primitive(primitive) => Some(primitive),
                    _ => None,
                });
        let facts: Vec<TopNFacts> = files
            .iter()
            .map(|(file, _)| self.facts(file, primitive))
            .collect();
        // Any files taken bound the first rows by their worst value; those that come first
        // bound them most tightly. Few are taken: a heap orders only those.
        let mut taken = std::collections::BinaryHeap::from_iter(
            (0..facts.len())
                .filter(|&index| facts[index].best.is_some())
                .map(|index| Ranked {
                    index,
                    facts: &facts,
                    top_n: self,
                }),
        );
        let mut rows = 0u64;
        let mut worst: Option<&PrimitiveLiteral> = None;
        while let Some(Ranked { index, .. }) = taken.pop() {
            let fact = &facts[index];
            let (Some(value), Some(counted)) = (&fact.worst, fact.rows) else {
                continue;
            };
            let (file, sequence) = &files[index];
            if counted == 0 || !keeps_all(file, *sequence)? {
                continue;
            }
            worst = Some(match worst {
                None => value,
                Some(current) => match self.order(current, value) {
                    Some(std::cmp::Ordering::Less) => value,
                    Some(_) => current,
                    // Values that do not compare bound nothing.
                    None => return Ok(files),
                },
            });
            rows = rows.saturating_add(counted);
            if rows >= self.fetch as u64 {
                break;
            }
        }
        let Some(worst) = worst.filter(|_| rows >= self.fetch as u64).cloned() else {
            return Ok(files);
        };
        Ok(files
            .into_iter()
            .zip(facts)
            .filter(|(_, fact)| {
                (self.nulls_first && fact.may_hold_nulls)
                    || fact.best.as_ref().is_none_or(|best| {
                        self.order(best, &worst) != Some(std::cmp::Ordering::Greater)
                    })
            })
            .map(|(file, _)| file)
            .collect())
    }
}

/// A file of a top-N's selection, which a heap pops best first.
struct Ranked<'a> {
    index: usize,
    facts: &'a [TopNFacts],
    top_n: &'a TopNFiles,
}

impl Ranked<'_> {
    /// The order of the files' best values, the best last as a heap pops it first.
    fn rank(&self, other: &Self) -> std::cmp::Ordering {
        let (a, b) = (&self.facts[self.index].best, &other.facts[other.index].best);
        match (a, b) {
            (Some(a), Some(b)) => self
                .top_n
                .order(a, b)
                .unwrap_or(std::cmp::Ordering::Equal)
                .reverse(),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

impl PartialEq for Ranked<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.rank(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for Ranked<'_> {}

impl PartialOrd for Ranked<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ranked<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.rank(other)
    }
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use super::{IcebergFileScanTask, TopNFiles};
    use crate::spec::delete_index::{DeleteFileRef, MatchedDeletes};
    use crate::spec::types::values::{Datum, PrimitiveLiteral};
    use crate::spec::types::{NestedField, PrimitiveType, Type};
    use crate::spec::{DataFile, Schema};

    fn schema(primitive: PrimitiveType) -> Schema {
        Schema::builder()
            .with_schema_id(0)
            .with_fields([Arc::new(NestedField::optional(
                1,
                "c",
                Type::Primitive(primitive),
            ))])
            .build()
            .expect("schema")
    }

    /// The task of a file at `path` whose column `c` holds `rows` longs from `min` to `max`, and
    /// `nulls` nulls.
    fn task(path: &str, min: i64, max: i64, rows: u64, nulls: u64) -> IcebergFileScanTask {
        let mut file: DataFile = serde_json::from_value(serde_json::json!({
            "content": "DATA", "file_path": path, "file_format": "PARQUET", "partition": [],
            "record_count": rows, "file_size_in_bytes": 100, "partition_spec_id": 0
        }))
        .expect("data file");
        let long = |value| Datum::new(PrimitiveType::Long, PrimitiveLiteral::Long(value));
        file.lower_bounds.insert(1, long(min));
        file.upper_bounds.insert(1, long(max));
        file.null_value_counts.insert(1, nulls);
        IcebergFileScanTask {
            data_file: Arc::new(file),
            data_sequence_number: 1,
            deletes: MatchedDeletes::default(),
            residual: vec![],
        }
    }

    fn top_n(descending: bool, nulls_first: bool, fetch: usize) -> TopNFiles {
        TopNFiles {
            field_id: 1,
            descending,
            nulls_first,
            fetch,
        }
    }

    /// The paths of the files of `tasks` that `top_n` selects, the scan keeping all the rows of
    /// those without deletes or residual filters.
    fn selected(
        top_n: &TopNFiles,
        tasks: Vec<IcebergFileScanTask>,
        schema: &Schema,
    ) -> Vec<String> {
        let keeps_all: std::collections::HashMap<String, bool> = tasks
            .iter()
            .map(|task| {
                let keeps = task.deletes.is_empty() && task.residual.is_empty();
                (task.data_file.file_path().to_string(), keeps)
            })
            .collect();
        let files = tasks
            .into_iter()
            .map(|task| (task.data_file, task.data_sequence_number))
            .collect();
        top_n
            .select(files, schema, |file, _| Ok(keeps_all[file.file_path()]))
            .expect("selection")
            .iter()
            .map(|(file, _)| file.file_path().to_string())
            .collect()
    }

    #[test]
    fn a_top_n_plans_only_the_files_that_may_hold_its_first_rows() {
        let schema = schema(PrimitiveType::Long);
        // Files of 100 values each, 0..100, 100..200 and so on; `x` overlaps the last.
        let tasks = || {
            let mut tasks: Vec<_> = (0..4)
                .map(|i| task(&format!("{i}"), i * 100, i * 100 + 99, 100, 0))
                .collect();
            tasks.push(task("x", 350, 360, 100, 0));
            tasks
        };
        assert_eq!(
            selected(&top_n(true, false, 10), tasks(), &schema),
            ["3", "x"]
        );
        assert_eq!(selected(&top_n(false, true, 10), tasks(), &schema), ["0"]);
        assert_eq!(
            selected(&top_n(true, false, 250), tasks(), &schema),
            ["2", "3", "x"]
        );
        // Too few rows to rule out any file.
        assert_eq!(
            selected(&top_n(true, false, 600), tasks(), &schema).len(),
            5
        );
        // A file tied with the worst value taken may hold first rows on later keys.
        let mut tied = tasks();
        tied.push(task("tie", 0, 300, 100, 0));
        assert_eq!(
            selected(&top_n(true, false, 10), tied, &schema),
            ["3", "x", "tie"]
        );
    }

    #[test]
    fn a_top_n_orders_promoted_dates_by_midnight() {
        let micros = 86_400_000_000;
        let dated = |path: &str, day: i32| {
            let mut dated = task(path, 0, 0, 10, 0);
            let file = Arc::make_mut(&mut dated.data_file);
            let day = Datum::new(PrimitiveType::Date, PrimitiveLiteral::Int(day));
            file.lower_bounds.insert(1, day.clone());
            file.upper_bounds.insert(1, day);
            dated
        };
        let tasks = || {
            vec![
                dated("day 5", 5),
                task("day 3", 3 * micros, 3 * micros, 10, 0),
                task("day 4", 4 * micros, 4 * micros, 10, 0),
            ]
        };
        let timestamps = schema(PrimitiveType::Timestamp);
        assert_eq!(
            selected(&top_n(true, false, 1), tasks(), &timestamps),
            ["day 5"]
        );
        assert_eq!(
            selected(&top_n(false, false, 1), tasks(), &timestamps),
            ["day 3"]
        );
        // A day that nanoseconds cannot represent may come anywhere.
        let far = vec![
            dated("far", 2_932_896),
            task("0", 0, 0, 10, 0),
            task("1", 1, 1, 10, 0),
        ];
        assert_eq!(
            selected(
                &top_n(false, false, 1),
                far,
                &schema(PrimitiveType::TimestampNs)
            ),
            ["far", "0"]
        );
    }

    #[test]
    fn a_top_n_counts_only_rows_the_scan_reads_that_hold_a_value() {
        let schema = schema(PrimitiveType::Long);
        // The last file's deletes leave fewer rows than its metrics count: the next is taken.
        let mut deleted = task("3", 300, 399, 100, 0);
        deleted.deletes.positional.push(DeleteFileRef {
            data_file: DataFile::clone(&task("d", 0, 0, 1, 0).data_file),
            data_sequence_number: 2,
            partition_spec_id: 0,
            is_unpartitioned_spec: true,
        });
        let tasks = vec![
            task("1", 100, 199, 100, 0),
            task("2", 200, 299, 100, 0),
            deleted,
        ];
        assert_eq!(
            selected(&top_n(true, false, 10), tasks, &schema),
            ["2", "3"]
        );
        // Nulls count for none of the first rows; where they sort first, their files may hold
        // some.
        let tasks = || {
            vec![
                task("1", 100, 199, 100, 0),
                task("2", 200, 299, 100, 0),
                task("3", 300, 399, 100, 95),
            ]
        };
        assert_eq!(
            selected(&top_n(true, false, 10), tasks(), &schema),
            ["2", "3"]
        );
        assert_eq!(
            selected(&top_n(false, true, 10), tasks(), &schema),
            ["1", "3"]
        );
        // A filter that the last file's metrics do not show all its rows to pass may drop them.
        let mut filtered = task("3", 300, 399, 100, 0);
        filtered
            .residual
            .push(datafusion::prelude::col("c").gt(datafusion::prelude::lit(5)));
        let tasks = vec![
            task("1", 100, 199, 100, 0),
            task("2", 200, 299, 100, 0),
            filtered,
        ];
        assert_eq!(
            selected(&top_n(true, false, 10), tasks, &schema),
            ["2", "3"]
        );
    }

    #[test]
    fn floating_point_bounds_select_files_only_without_nans() {
        let schema = schema(PrimitiveType::Double);
        let double = |value: f64| {
            Datum::new(
                PrimitiveType::Double,
                PrimitiveLiteral::Double(value.into()),
            )
        };
        let task = |path: &str, min: f64, max: f64, nans: Option<u64>| {
            let mut task = task(path, 0, 0, 100, 0);
            let file = Arc::make_mut(&mut task.data_file);
            file.lower_bounds.insert(1, double(min));
            file.upper_bounds.insert(1, double(max));
            if let Some(nans) = nans {
                file.nan_value_counts.insert(1, nans);
            }
            task
        };
        let tasks = |nans| vec![task("low", 0.0, 1.0, Some(0)), task("high", 2.0, 3.0, nans)];
        assert_eq!(
            selected(&top_n(true, false, 10), tasks(Some(0)), &schema),
            ["high"]
        );
        // NaNs sort after every number: a file that may hold them may hold the first rows, and
        // its bounds take no part.
        assert_eq!(
            selected(&top_n(true, false, 10), tasks(None), &schema).len(),
            2
        );
        assert_eq!(
            selected(&top_n(true, false, 10), tasks(Some(3)), &schema).len(),
            2
        );
    }
}
