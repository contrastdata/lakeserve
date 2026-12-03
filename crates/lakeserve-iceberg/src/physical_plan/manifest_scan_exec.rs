use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, OnceLock, PoisonError};

use async_stream::try_stream;
use async_trait::async_trait;
use datafusion::arrow::array::{BooleanArray, Int32Array, RecordBatch, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion_common::{DataFusionError, Result};
use tokio::sync::OnceCell;
use url::Url;

use crate::cache::IcebergMetadataCache;
use crate::datasource::predicate::Predicate;
use crate::datasource::scan::files_relation::{
    MANIFEST_FETCH_CONCURRENCY, partition_concurrency, select_arriving_files,
};
use crate::datasource::scan::snapshot_files::{ManifestKey, resolved_manifest};
use crate::io::{StoreContext, load_manifest_list as io_load_manifest_list};
use crate::spec::{DataFile, ManifestContentType, ManifestFile, PartitionSpec, Snapshot};
use crate::utils::parse_table_uri;

/// How many pieces a fair share of a partition's work may be cut into. Greedy placement of
/// pieces no larger than `1 / n` of a share leaves no partition more than `1 / n` above it. Every
/// partition of a process reads a manifest from one shared decode, so a piece costs only a pass
/// over its own entries.
const PIECES_PER_PARTITION_SHARE: u64 = 4;

/// [`PIECES_PER_PARTITION_SHARE`] for the workers of a cluster: each worker given a piece of a
/// manifest fetches and decodes the whole manifest, so manifests are cut more coarsely.
const PIECES_PER_WORKER_SHARE: u64 = 2;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ManifestPruning {
    pub(crate) schemas: Arc<[crate::spec::Schema]>,
    pub(crate) predicate: Predicate,
    pub(crate) specs: Vec<PartitionSpec>,
    pub(crate) floating_field_ids: Option<Vec<i32>>,
    pub(crate) limit: Option<usize>,
    /// Candidate manifest paths and their spec IDs by execution partition. Empty until the
    /// manifests are assigned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) groups: Vec<ManifestGroup>,
}

/// The files of a manifest that the scan's filter keeps whose rank among them, in the order the
/// manifest lists them, is `index` modulo `count`. Every process decodes a manifest's immutable
/// bytes and evaluates the filter alike, so the slices `0..count` of one `count` hold each kept
/// file exactly once, whatever the manifest list says the manifest holds, and as many of them as
/// each other even when the kept files recur at a fixed stride, as the files of interleaved
/// writers do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "(u32, u32)", into = "(u32, u32)")]
pub(crate) struct EntrySlice(u32, u32);

impl TryFrom<(u32, u32)> for EntrySlice {
    type Error = String;

    fn try_from((index, count): (u32, u32)) -> std::result::Result<Self, String> {
        if index >= count {
            return Err(format!("invalid Iceberg manifest slice {index} of {count}"));
        }
        Ok(Self(index, count))
    }
}

impl From<EntrySlice> for (u32, u32) {
    fn from(slice: EntrySlice) -> Self {
        (slice.0, slice.1)
    }
}

impl EntrySlice {
    pub(crate) const WHOLE: Self = Self(0, 1);

    fn is_whole(&self) -> bool {
        self.1 == 1
    }

    fn index(self) -> usize {
        self.0 as usize
    }

    fn count(self) -> usize {
        self.1 as usize
    }

    /// The slices that together hold this slice's entries, at most `parts` of them.
    fn split(self, parts: u64) -> impl Iterator<Item = Self> {
        let parts = u32::try_from(parts)
            .unwrap_or(u32::MAX)
            .min(u32::MAX / self.1)
            .max(1);
        (0..parts).map(move |part| Self(self.0 + self.1 * part, self.1 * parts))
    }
}

impl Default for EntrySlice {
    fn default() -> Self {
        Self::WHOLE
    }
}

/// A manifest of a scan, with the values its manifest list assigns it, or a slice of its entries.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ManifestLocation {
    pub(crate) path: Arc<str>,
    pub(crate) spec_id: i32,
    pub(crate) length: u64,
    pub(crate) sequence_number: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) first_row_id: Option<i64>,
    /// The live files and rows that the manifest list counts in the whole manifest; they only
    /// weigh and bound work, and may be missing or wrong.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) files: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rows: Option<u64>,
    #[serde(default, skip_serializing_if = "EntrySlice::is_whole")]
    pub(crate) slice: EntrySlice,
}

type ManifestGroup = Arc<[ManifestLocation]>;

impl ManifestLocation {
    /// The estimated bytes of manifest the location reads entries of, at least 1.
    fn weight(&self) -> u64 {
        (self.length / self.slice.1 as u64).max(1)
    }

    /// The live files in the location's slice, by the manifest list's count.
    fn slice_files(&self) -> Option<u64> {
        self.files.map(|files| files.div_ceil(self.slice.1 as u64))
    }

    fn slice_rows(&self) -> u64 {
        self.rows.unwrap_or(0) / self.slice.1 as u64
    }

    /// The location cut into `parts` slices, or fewer for a slice of fewer listed files.
    fn split(self, parts: u64) -> impl Iterator<Item = Self> {
        let parts = parts.min(self.slice_files().unwrap_or(u64::MAX)).max(1);
        self.slice.split(parts).map(move |slice| Self {
            slice,
            ..self.clone()
        })
    }

    /// The position of the location on a ring of workers.
    fn ring_hash(&self) -> u64 {
        use twox_hash::XxHash3_64;
        if self.slice.is_whole() {
            XxHash3_64::oneshot(self.path.as_bytes())
        } else {
            let seed = (u64::from(self.slice.0) << 32) | u64::from(self.slice.1);
            XxHash3_64::oneshot_with_seed(seed, self.path.as_bytes())
        }
    }
}

/// How many pieces work of `weight` is cut into when `share` is the fair share of a place it
/// may go to, at most `max_parts`.
fn pieces(weight: u64, share: u128, pieces_per_share: u64, max_parts: u64) -> u64 {
    let parts = (u128::from(weight) * u128::from(pieces_per_share)).div_ceil(share.max(1));
    u64::try_from(parts)
        .unwrap_or(u64::MAX)
        .clamp(1, max_parts.max(1))
}

/// Spreads `manifests` over at most `partitions` groups of about equal bytes. A manifest larger
/// than a piece of a partition's share is cut into slices of its entries; partitions that share
/// a manifest share its decode.
fn distribute(manifests: Vec<ManifestLocation>, partitions: usize) -> Vec<ManifestGroup> {
    let partitions = partitions.max(1);
    if manifests.is_empty() {
        return vec![ManifestGroup::from([])];
    }
    let total: u128 = manifests.iter().map(|m| u128::from(m.weight())).sum();
    let share = total.div_ceil(partitions as u128);
    let pieces = manifests
        .into_iter()
        .flat_map(|manifest| {
            let parts = pieces(
                manifest.weight(),
                share,
                PIECES_PER_PARTITION_SHARE,
                partitions as u64,
            );
            manifest.split(parts)
        })
        .collect::<Vec<_>>();
    crate::table::files::balance_by_size(pieces, partitions, ManifestLocation::weight)
        .into_iter()
        .enumerate()
        .map(|(partition, mut group)| {
            // Partitions that share manifests start with different ones, which loads them
            // concurrently.
            if !group.is_empty() {
                let start = partition % group.len();
                group.rotate_left(start);
            }
            ManifestGroup::from(group)
        })
        .collect()
}

/// The manifests of `groups`, with the slices of a manifest that together hold all its entries
/// joined back into the whole manifest, in the order the groups first name them.
fn whole_manifests(groups: &[ManifestGroup]) -> Vec<ManifestLocation> {
    let mut order = vec![];
    let mut slices: HashMap<&str, Vec<&ManifestLocation>> = HashMap::new();
    for location in groups.iter().flat_map(|group| group.iter()) {
        let entry = slices.entry(&location.path).or_default();
        if entry.is_empty() {
            order.push(&*location.path);
        }
        entry.push(location);
    }
    let mut manifests = vec![];
    for path in order {
        let parts = &slices[path];
        let count = parts[0].slice.1;
        let mut seen = vec![false; count as usize];
        let complete = parts.len() == count as usize
            && parts.iter().all(|part| {
                part.slice.1 == count
                    && part.slice.0 < count
                    && !std::mem::replace(&mut seen[part.slice.0 as usize], true)
            });
        if complete {
            manifests.push(ManifestLocation {
                slice: EntrySlice::WHOLE,
                ..parts[0].clone()
            });
        } else {
            manifests.extend(parts.iter().map(|&part| part.clone()));
        }
    }
    manifests
}

impl ManifestPruning {
    fn candidates<'a>(
        &'a self,
        manifests: impl Iterator<Item = &'a ManifestFile> + 'a,
    ) -> impl Iterator<Item = &'a ManifestFile> + 'a {
        manifests
            .filter(|m| m.content == ManifestContentType::Data)
            .filter(|manifest| {
                let spec = self
                    .specs
                    .iter()
                    .find(|s| s.spec_id() == manifest.partition_spec_id);
                spec.zip(manifest.partitions.as_ref())
                    .is_none_or(|(spec, summaries)| {
                        self.predicate.manifest(spec, summaries).may_match()
                    })
            })
    }

    pub(crate) fn assign_manifests(
        mut self,
        manifests: &[ManifestFile],
        partitions: usize,
    ) -> Self {
        let candidates = self
            .candidates(manifests.iter())
            .map(manifest_location)
            .collect::<Vec<_>>();
        // A pushed limit belongs to the whole scan. Keep it on one stream, in list order, to
        // stop opening files as soon as the manifest row counts cover it.
        self.groups = if self.limit.is_some() {
            vec![candidates.into()]
        } else {
            distribute(candidates, partitions)
        };
        self
    }
}

fn manifest_location(manifest: &ManifestFile) -> ManifestLocation {
    let count = |count: Option<i32>| count.and_then(|n| u64::try_from(n).ok());
    let rows = |rows: Option<i64>| rows.and_then(|n| u64::try_from(n).ok());
    ManifestLocation {
        path: manifest.manifest_path.as_str().into(),
        spec_id: manifest.partition_spec_id,
        length: manifest.manifest_length.max(0) as u64,
        sequence_number: manifest.sequence_number,
        first_row_id: manifest.first_row_id,
        files: count(manifest.added_files_count)
            .zip(count(manifest.existing_files_count))
            .map(|(added, existing)| added.saturating_add(existing)),
        rows: rows(manifest.added_rows_count)
            .zip(rows(manifest.existing_rows_count))
            .map(|(added, existing)| added.saturating_add(existing)),
        slice: EntrySlice::WHOLE,
    }
}

/// Column names for the metadata batch produced by `IcebergManifestScanExec`.
pub const COL_FILE_PATH: &str = "file_path";
pub const COL_FILE_FORMAT: &str = "file_format";
pub const COL_RECORD_COUNT: &str = "record_count";
pub const COL_FILE_SIZE_IN_BYTES: &str = "file_size_in_bytes";
pub const COL_PARTITION_SPEC_ID: &str = "partition_spec_id";
pub const COL_CONTENT_TYPE: &str = "content_type";
pub const COL_NAN_FREE: &str = "nan_free";

/// Returns the Arrow schema used by the manifest scan metadata batch.
pub fn manifest_scan_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(COL_FILE_PATH, DataType::Utf8, false),
        Field::new(COL_FILE_FORMAT, DataType::Utf8, false),
        Field::new(COL_RECORD_COUNT, DataType::UInt64, false),
        Field::new(COL_FILE_SIZE_IN_BYTES, DataType::UInt64, false),
        Field::new(COL_PARTITION_SPEC_ID, DataType::Int32, false),
        Field::new(COL_CONTENT_TYPE, DataType::Utf8, false),
        Field::new(COL_NAN_FREE, DataType::Boolean, false),
    ]))
}

/// Physical execution plan that scans Iceberg manifests from the snapshot's manifest list
/// and produces data file metadata as an Arrow `RecordBatch`.
#[derive(Debug)]
pub struct IcebergManifestScanExec {
    table_url: String,
    snapshot: Snapshot,
    pruning: Arc<ManifestPruning>,
    output_schema: SchemaRef,
    cache: Arc<PlanProperties>,
    /// The metadata cache of the plan's partitions when the session has none it may use: a read
    /// with storage credentials of its own, or a session without a server. Partitions that read
    /// slices of one manifest share its decode through it.
    private_cache: OnceLock<Arc<IcebergMetadataCache>>,
    /// The files that the filter keeps of each manifest that partitions read slices of, which
    /// the first of them to need it selects for all.
    kept: Arc<KeptFiles>,
}

/// The kept files of manifests, by path.
type KeptFiles = std::sync::Mutex<HashMap<Arc<str>, Arc<OnceCell<Arc<[Arc<DataFile>]>>>>>;

impl IcebergManifestScanExec {
    pub fn new(table_url: String, snapshot: Snapshot, pruning: ManifestPruning) -> Self {
        let output_schema = manifest_scan_schema();
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(output_schema.clone()),
            datafusion::physical_plan::Partitioning::UnknownPartitioning(
                pruning.groups.len().max(1),
            ),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            table_url,
            snapshot,
            pruning: Arc::new(pruning),
            output_schema,
            cache,
            private_cache: OnceLock::new(),
            kept: Arc::default(),
        }
    }

    /// Whether this plan carries an explicit work assignment, including a single worker's share.
    pub fn has_assignment(&self) -> bool {
        !self.pruning.groups.is_empty()
    }

    /// Place immutable manifests on a consistent hash ring of stable worker IDs. A worker's
    /// cores determine its share of ring positions, its byte budget and its streams, as for
    /// fanned-out file ranges. Every coordinator therefore places a manifest the same way,
    /// whatever its session's partition count or the number of manifests a filter leaves. A
    /// manifest larger than a piece of the smallest worker's share is cut into slices of its
    /// entries, placed apart; each worker spreads what it gets over its cores the same way.
    pub fn worker_scans(&self, workers: &[(&str, usize)]) -> Vec<(usize, Self)> {
        use twox_hash::XxHash3_64;
        if workers.is_empty() || self.pruning.limit.is_some() {
            return vec![];
        }
        let capacities: Vec<_> = workers.iter().map(|&(_, c)| c.max(1)).collect();
        let cores: u128 = capacities.iter().map(|&c| c as u128).sum();
        let smallest = capacities.iter().copied().min().unwrap_or(1) as u128;
        let whole = whole_manifests(&self.pruning.groups);
        let total: u128 = whole.iter().map(|m| u128::from(m.weight())).sum();
        // The fair share of the worker with the fewest cores, and how many of them all hold.
        let share = (total * smallest).div_ceil(cores.max(1));
        let shares = u64::try_from(cores.div_ceil(smallest)).unwrap_or(u64::MAX);
        let mut manifests: Vec<_> = whole
            .into_iter()
            .flat_map(|manifest| {
                let parts = pieces(manifest.weight(), share, PIECES_PER_WORKER_SHARE, shares);
                manifest.split(parts)
            })
            .map(|m| (m.ring_hash(), m))
            .collect();
        if manifests.len() < 2 {
            return vec![];
        }
        // Sorting by content, independent of the incoming partition order, gives large
        // manifests first choice. The hash also serves as each manifest's ring position.
        manifests.sort_unstable_by(|(ha, a), (hb, b)| {
            b.weight()
                .cmp(&a.weight())
                .then_with(|| ha.cmp(hb))
                .then_with(|| a.path.cmp(&b.path))
                .then_with(|| a.slice.0.cmp(&b.slice.0))
        });
        // Bounds the ring's size, and with it the cost of planning, on very large workers.
        const MAX_RING_CORES: usize = 64;
        const POINTS_PER_CORE: usize = 16;
        let largest = u128::from(manifests[0].1.weight());
        let caps: Vec<_> = capacities
            .iter()
            .map(|&c| (total * c as u128).div_ceil(cores).max(largest))
            .collect();
        let points = |w: usize| capacities[w].min(MAX_RING_CORES) * POINTS_PER_CORE;
        let mut ring = Vec::with_capacity((0..workers.len()).map(points).sum());
        for (w, &(id, _)) in workers.iter().enumerate() {
            for point in 0..points(w) {
                ring.push((
                    XxHash3_64::oneshot_with_seed(point as u64, id.as_bytes()),
                    w,
                ));
            }
        }
        ring.sort_unstable_by(|&(ha, a), &(hb, b)| {
            ha.cmp(&hb).then_with(|| workers[a].0.cmp(workers[b].0))
        });
        let mut loads = vec![0u128; workers.len()];
        let mut assigned = vec![Vec::new(); workers.len()];
        // The manifest that last visited each worker on its walk, so that a walk stops once it
        // has seen every worker instead of going round the whole ring.
        let mut visited = vec![usize::MAX; workers.len()];
        for (n, (hash, manifest)) in manifests.into_iter().enumerate() {
            let bytes = u128::from(manifest.weight());
            let start = ring.partition_point(|&(point, _)| point < hash);
            // A worker that cannot take the manifest at its first point cannot at a later one.
            let mut preferred = None;
            let mut unseen = workers.len();
            for &(_, w) in ring[start..].iter().chain(&ring[..start]) {
                if std::mem::replace(&mut visited[w], n) == n {
                    continue;
                }
                if loads[w] + bytes <= caps[w] {
                    preferred = Some(w);
                    break;
                }
                unseen -= 1;
                if unseen == 0 {
                    break;
                }
            }
            // If this indivisible manifest fits no remaining budget, minimize projected
            // bytes per core. Stable IDs break the tie independently of membership order.
            let worker = preferred.unwrap_or_else(|| {
                (0..workers.len())
                    .min_by(|&a, &b| {
                        ((loads[a] + bytes) * capacities[b] as u128)
                            .cmp(&((loads[b] + bytes) * capacities[a] as u128))
                            .then_with(|| workers[a].0.cmp(workers[b].0))
                    })
                    .unwrap_or(0)
            });
            loads[worker] += bytes;
            assigned[worker].push(manifest);
        }
        assigned
            .into_iter()
            .enumerate()
            .filter(|(_, items)| !items.is_empty())
            .map(|(worker, items)| {
                (
                    worker,
                    Self::new(
                        self.table_url.clone(),
                        self.snapshot.clone(),
                        ManifestPruning {
                            groups: distribute(items, capacities[worker]),
                            ..self.pruning.as_ref().clone()
                        },
                    ),
                )
            })
            .collect()
    }

    pub fn table_url(&self) -> &str {
        &self.table_url
    }

    pub fn pruning(&self) -> &ManifestPruning {
        &self.pruning
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// The cache that the default planner uses for the table, so that scans share manifests
    /// they decode with each other and with planning.
    fn metadata_cache(&self, context: &TaskContext) -> Arc<IcebergMetadataCache> {
        if !crate::scoped::is_scoped_url(&self.table_url)
            && let Ok(cache) = IcebergMetadataCache::of(context.session_config())
        {
            return cache;
        }
        Arc::clone(
            self.private_cache
                .get_or_init(|| Arc::new(IcebergMetadataCache::private())),
        )
    }
}

impl DisplayAs for IcebergManifestScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IcebergManifestScanExec: table_url={}, snapshot_id={}",
                    self.table_url,
                    self.snapshot.snapshot_id()
                )
            }
        }
    }
}

#[async_trait]
impl ExecutionPlan for IcebergManifestScanExec {
    fn name(&self) -> &str {
        "IcebergManifestScanExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Plan(
                "IcebergManifestScanExec does not accept children".to_string(),
            ))
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![]
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let table_url = self.table_url.clone();
        let snapshot = self.snapshot.clone();
        let schema = self.output_schema.clone();
        let pruning = self.pruning.clone();
        let assigned = if pruning.groups.is_empty() && partition == 0 {
            None
        } else {
            Some(Arc::clone(pruning.groups.get(partition).ok_or_else(
                || DataFusionError::Internal(format!("No Iceberg manifest partition {partition}")),
            )?))
        };
        let metadata_cache = self.metadata_cache(&context);
        let kept = Arc::clone(&self.kept);
        // A partition keeps its next manifests loading while the Parquet scan reads the files of
        // earlier ones, and the partitions of a scan about as many as the default planner does.
        let lookahead = if pruning.limit.is_some() {
            MANIFEST_FETCH_CONCURRENCY
        } else {
            partition_concurrency(pruning.groups.len())
        };

        let stream = try_stream! {
            let url = parse_table_uri(&table_url)?;
            let store = context.runtime_env().object_store_registry.get_store(&url)?;
            let store_ctx = StoreContext::new(store, &url)?
                .with_metadata_cache(Some(Arc::clone(&metadata_cache)))
                .with_manifest_schemas(Arc::clone(&pruning.schemas));
            let manifests: ManifestGroup = match assigned {
                Some(group) => group,
                None => {
                    let list = io_load_manifest_list(&store_ctx, snapshot.manifest_list()).await?;
                    pruning.candidates(list.entries().iter()).map(manifest_location).collect()
                }
            };
            let read = ManifestRead {
                kept,
                url: Arc::new(url),
                store_ctx,
                cache: metadata_cache,
                pruning: Arc::clone(&pruning),
                schema,
            };
            let mut remaining = pruning.limit;
            let mut loads = VecDeque::new();
            let mut next = 0;
            // The rows that the manifest list counts in the manifests that are loading.
            let mut expected = 0u64;
            while remaining != Some(0) {
                // With a limit, load ahead only the manifests whose listed rows may be needed
                // to cover it, and one at a time where the list does not count them.
                while let Some(location) = manifests.get(next) {
                    let covered = remaining.is_some_and(|rows| expected >= rows as u64);
                    if !loads.is_empty() && (loads.len() >= lookahead || covered) {
                        break;
                    }
                    let rows = location.slice_rows();
                    expected = expected.saturating_add(rows);
                    loads.push_back((rows, SpawnedTask::spawn(read.clone().select(location.clone(), next == 0))));
                    next += 1;
                }
                let Some((rows, load)) = loads.pop_front() else { break };
                expected = expected.saturating_sub(rows);
                let files = load.join().await.map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))??;
                if let Some(batch) = files.take(&mut remaining)? {
                    yield batch;
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.output_schema.clone(),
            stream,
        )))
    }
}

/// What a partition needs to read the files of its manifests.
#[derive(Clone)]
struct ManifestRead {
    kept: Arc<KeptFiles>,
    url: Arc<Url>,
    store_ctx: StoreContext,
    cache: Arc<IcebergMetadataCache>,
    pruning: Arc<ManifestPruning>,
    schema: SchemaRef,
}

impl ManifestRead {
    /// The files of `location` that may hold matching rows, in manifest order.
    async fn select(self, location: ManifestLocation, inline_small: bool) -> Result<SelectedFiles> {
        let slice = location.slice;
        let key = ManifestKey::of_location(
            &self.url,
            &location.path,
            location.spec_id,
            location.sequence_number,
            location.first_row_id,
        );
        let files = resolved_manifest(
            &self.cache.manifests,
            &self.store_ctx,
            &key,
            &location.path,
            None,
            inline_small,
        )
        .await?;
        let spec = (self.pruning.specs.iter())
            .position(|s| s.spec_id() == location.spec_id)
            .map(|index| ScanSpec(Arc::clone(&self.pruning), index));
        let predicate = (!matches!(self.pruning.predicate, Predicate::Unknown))
            .then(|| ScanPredicate(Arc::clone(&self.pruning)));
        let keep = || async move {
            let kept = select_arriving_files(files, predicate, spec).await?;
            Ok::<_, DataFusionError>(kept.into_iter().map(|(file, _)| file).collect::<Arc<[_]>>())
        };
        let kept = if slice.is_whole() {
            keep().await?
        } else {
            let cell = {
                let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
                Arc::clone(kept.entry(Arc::clone(&location.path)).or_default())
            };
            let kept = cell.get_or_try_init(keep).await?;
            Arc::clone(kept)
        };
        let files = if slice.is_whole() {
            kept.to_vec()
        } else {
            kept.iter()
                .skip(slice.index())
                .step_by(slice.count())
                .cloned()
                .collect()
        };
        Ok(SelectedFiles {
            files,
            spec_id: location.spec_id,
            pruning: self.pruning,
            schema: self.schema,
        })
    }
}

/// The predicate of a scan's pruning, shared with the reads of its manifests.
struct ScanPredicate(Arc<ManifestPruning>);

impl std::ops::Deref for ScanPredicate {
    type Target = Predicate;

    fn deref(&self) -> &Predicate {
        &self.0.predicate
    }
}

/// A partition spec of a scan's pruning, by its index among the scan's specs.
struct ScanSpec(Arc<ManifestPruning>, usize);

impl std::ops::Deref for ScanSpec {
    type Target = PartitionSpec;

    fn deref(&self) -> &PartitionSpec {
        &self.0.specs[self.1]
    }
}

/// The files of a manifest, or a slice of one, that a partition scans.
struct SelectedFiles {
    files: Vec<Arc<DataFile>>,
    spec_id: i32,
    pruning: Arc<ManifestPruning>,
    schema: SchemaRef,
}

impl SelectedFiles {
    /// The batch of the files, as many as cover `limit` rows if there is one, which they reduce.
    fn take(self, limit: &mut Option<usize>) -> Result<Option<RecordBatch>> {
        let mut rows = ManifestRows::default();
        for file in &self.files {
            if *limit == Some(0) {
                break;
            }
            if let Some(remaining) = limit {
                *remaining = remaining
                    .saturating_sub(usize::try_from(file.record_count()).unwrap_or(usize::MAX));
            }
            rows.push(file, self.spec_id, &self.pruning);
        }
        (!rows.paths.is_empty())
            .then(|| rows.finish(self.schema))
            .transpose()
    }
}

/// Only the metadata the Parquet scan consumes survives decoding.
#[derive(Default)]
struct ManifestRows {
    paths: Vec<String>,
    formats: Vec<&'static str>,
    counts: Vec<u64>,
    sizes: Vec<u64>,
    specs: Vec<i32>,
    contents: Vec<&'static str>,
    nan_free: Vec<bool>,
}

impl ManifestRows {
    fn push(&mut self, file: &DataFile, spec: i32, pruning: &ManifestPruning) {
        self.formats.push(file.file_format().as_action_str());
        self.counts.push(file.record_count());
        self.sizes.push(file.file_size_in_bytes());
        self.specs.push(spec);
        self.contents.push(file.content_type().as_action_str());
        self.nan_free
            .push(pruning.floating_field_ids.as_ref().is_some_and(|ids| {
                ids.iter()
                    .all(|id| file.nan_value_counts.get(id) == Some(&0))
            }));
        self.paths.push(file.file_path.clone());
    }

    fn finish(self, schema: SchemaRef) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(self.paths)),
                Arc::new(StringArray::from(self.formats)),
                Arc::new(UInt64Array::from(self.counts)),
                Arc::new(UInt64Array::from(self.sizes)),
                Arc::new(Int32Array::from(self.specs)),
                Arc::new(StringArray::from(self.contents)),
                Arc::new(BooleanArray::from(self.nan_free)),
            ],
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::external_error;

    #[test]
    fn manifest_pruning_worker_payload_preserves_historical_schema_ids() -> Result<()> {
        use crate::spec::types::{NestedField, PrimitiveType, Type};
        let historical = crate::spec::Schema::builder()
            .with_schema_id(3)
            .with_fields([Arc::new(NestedField::new(
                7,
                "old_name",
                Type::Primitive(PrimitiveType::String),
                false,
            ))])
            .build()
            .map_err(DataFusionError::Plan)?;
        let pruning = ManifestPruning {
            groups: vec![Arc::from([ManifestLocation {
                path: "manifest.avro".into(),
                spec_id: 7,
                length: 256,
                sequence_number: 3,
                first_row_id: Some(40),
                files: Some(12),
                rows: Some(1200),
                slice: EntrySlice(1, 4),
            }])],
            predicate: Predicate::Unknown,
            specs: vec![],
            schemas: Arc::from([historical]),
            floating_field_ids: None,
            limit: None,
        };
        let mut json = serde_json::to_value(&pruning).map_err(external_error)?;
        let round_trip: ManifestPruning =
            serde_json::from_value(json.clone()).map_err(external_error)?;
        assert_eq!(round_trip.schemas, pruning.schemas);
        assert_eq!(round_trip.groups, pruning.groups);
        if let serde_json::Value::Object(fields) = &mut json {
            fields.remove("groups");
        }
        let unassigned: ManifestPruning = serde_json::from_value(json).map_err(external_error)?;
        assert!(unassigned.groups.is_empty());
        Ok(())
    }

    fn location(path: &str, length: u64, files: Option<u64>) -> ManifestLocation {
        ManifestLocation {
            path: path.into(),
            spec_id: 0,
            length,
            sequence_number: 1,
            first_row_id: None,
            files,
            rows: files,
            slice: EntrySlice::WHOLE,
        }
    }

    /// Each entry position of each manifest, in `groups`, by how many groups read it.
    fn coverage(groups: &[ManifestGroup], entries: usize) -> HashMap<(Arc<str>, usize), usize> {
        let mut seen = HashMap::new();
        for location in groups.iter().flat_map(|group| group.iter()) {
            for entry in
                (0..entries).filter(|&e| e % location.slice.count() == location.slice.index())
            {
                *seen.entry((Arc::clone(&location.path), entry)).or_default() += 1;
            }
        }
        seen
    }

    #[test]
    fn a_whole_manifest_leaves_its_slice_and_absent_counts_out_of_the_plan() -> Result<()> {
        let json = serde_json::to_value(location("m.avro", 64, None)).map_err(external_error)?;
        assert_eq!(
            json,
            serde_json::json!({"path": "m.avro", "spec_id": 0, "length": 64, "sequence_number": 1})
        );
        Ok(())
    }

    #[test]
    fn invalid_slices_are_rejected() {
        for slice in [[2, 2], [0, 0]] {
            let bad: std::result::Result<ManifestLocation, _> =
                serde_json::from_value(serde_json::json!({
                    "path": "m.avro", "spec_id": 0, "length": 64, "sequence_number": 1,
                    "slice": slice
                }));
            assert!(bad.is_err(), "{slice:?}");
        }
    }

    #[test]
    fn a_single_manifest_is_sliced_over_every_partition() {
        let groups = distribute(vec![location("m.avro", 1 << 20, Some(1000))], 8);
        assert_eq!(groups.len(), 8);
        let seen = coverage(&groups, 1000);
        assert_eq!(seen.len(), 1000);
        assert!(seen.values().all(|&n| n == 1));
        // A manifest of three files is cut into no more than three slices.
        let groups = distribute(vec![location("m.avro", 1 << 20, Some(3))], 8);
        assert_eq!(groups.len(), 3);
        assert!(coverage(&groups, 3).values().all(|&n| n == 1));
        // Without counts, every slice is assigned, so no entry is lost.
        let groups = distribute(vec![location("m.avro", 1 << 20, None)], 8);
        assert_eq!(groups.len(), 8);
        let seen = coverage(&groups, 5);
        assert_eq!(seen.len(), 5);
        assert!(seen.values().all(|&n| n == 1));
    }

    #[test]
    fn slices_balance_manifests_of_uneven_size() {
        let mut manifests = vec![location("big.avro", 90 << 20, Some(9000))];
        manifests.extend((0..20).map(|i| location(&format!("{i}.avro"), 1 << 19, Some(50))));
        let groups = distribute(manifests.clone(), 8);
        assert_eq!(groups.len(), 8);
        let loads: Vec<u64> = groups
            .iter()
            .map(|group| group.iter().map(ManifestLocation::weight).sum())
            .collect();
        let total: u64 = manifests.iter().map(ManifestLocation::weight).sum();
        let (max, fair) = (*loads.iter().max().unwrap_or(&0), total / 8);
        assert!(max <= fair + fair / 4, "{loads:?}");
        for manifest in &manifests {
            let entries = manifest.files.unwrap_or(0) as usize;
            let seen = coverage(&groups, entries);
            assert!((0..entries).all(|e| seen.get(&(Arc::clone(&manifest.path), e)) == Some(&1)));
        }
        // Many manifests of one size are not cut.
        let many: Vec<_> = (0..48)
            .map(|i| location(&format!("{i}.avro"), 4096, Some(10)))
            .collect();
        let groups = distribute(many, 8);
        assert!(
            groups
                .iter()
                .flat_map(|g| g.iter())
                .all(|m| m.slice.is_whole())
        );
        assert!(groups.iter().all(|g| g.len() == 6));
        assert_eq!(distribute(vec![], 8).len(), 1);
    }

    #[test]
    fn worker_slices_join_back_into_whole_manifests() {
        let manifests = vec![
            location("a.avro", 100, Some(64)),
            location("b.avro", 10, Some(2)),
        ];
        let groups = distribute(manifests.clone(), 8);
        assert_eq!(whole_manifests(&groups).len(), 2);
        let mut joined = whole_manifests(&groups);
        joined.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(joined, manifests);
        // An incomplete set of slices stays as it is.
        let partial: Vec<ManifestGroup> = vec![Arc::from([ManifestLocation {
            slice: EntrySlice(1, 4),
            ..manifests[0].clone()
        }])];
        assert_eq!(whole_manifests(&partial)[0].slice, EntrySlice(1, 4));
    }

    #[test]
    fn manifest_scan_schema_has_expected_columns() {
        let schema = manifest_scan_schema();
        assert_eq!(schema.fields().len(), 7);
        assert!(schema.field_with_name(COL_FILE_PATH).is_ok());
        assert!(schema.field_with_name(COL_FILE_FORMAT).is_ok());
        assert!(schema.field_with_name(COL_RECORD_COUNT).is_ok());
        assert!(schema.field_with_name(COL_FILE_SIZE_IN_BYTES).is_ok());
        assert!(schema.field_with_name(COL_PARTITION_SPEC_ID).is_ok());
        assert!(schema.field_with_name(COL_CONTENT_TYPE).is_ok());
        assert!(schema.field_with_name(COL_NAN_FREE).is_ok());
    }
}
