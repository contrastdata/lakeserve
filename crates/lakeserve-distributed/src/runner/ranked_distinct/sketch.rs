//! The two passes of ranked-distinct pruning.
//!
//! The first pass feeds the hash of every `(p, i)` row's item into a frequent-items sketch per
//! `p` (`datasketches::frequencies`). Without false negatives, the sketch reports the frequent
//! items with an upper bound on their rows, and every item it does not report has at most
//! `maximum_error` rows. A `p` is screened when its K-th reported upper bound exceeds the bound
//! of the items past the shortlist.
//!
//! The second pass runs the grouped aggregate over the rows of the shortlisted items of a
//! screened `p` and every row of any other `p`, so its distinct counts are exact for every item
//! it keeps. They prove the result when, for each screened `p`, the K-th largest count exceeds
//! the omitted bound, as an item's distinct count never exceeds its rows. Each pass reserves
//! its memory from the query's pool and gives up, leaving the plan to run unpruned, when the
//! pool or the limits below refuse it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::runtime::JoinSet;
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::projection::ProjectionExec;
use datasketches::frequencies::{ErrorType, FrequentItemsSketch};
use futures::TryStreamExt;
use twox_hash::XxHash3_64;

use super::shape::RankedDistinct;
use super::{Plan, ScreenedScan, Source, substitute};

/// The map size of each frequent-items sketch, which bounds the items it tracks and so its
/// error. A cost threshold that trades sketch memory against how tight the bounds are.
const MAP_SIZE: usize = 8192;
/// The most frequent items of each `p` that the second pass aggregates. A cost threshold: more
/// items make the proof likelier and the second pass larger.
const SHORTLIST: usize = 128;
/// The most values of `p` the first pass sketches before it gives up: one sketch each.
pub(super) const MAX_GROUPS: usize = 64;
/// The reservation for one sketch: fixed-size hash keys, counters, hash table control bytes,
/// and scratch for a purge.
const SKETCH_BYTES: usize = MAP_SIZE * 48;
/// The longest value of `p`, in bytes, that the first pass keeps a sketch for; a longer one
/// makes it give up.
const MAX_GROUP_KEY_BYTES: usize = 1024;
/// The reservation for a screened `p` besides its key and shortlist.
const SCREENED_GROUP_BYTES: usize = 256;
/// The reservation for each shortlisted item hash of a screened `p`.
const SHORTLISTED_ITEM_BYTES: usize = 32;
/// The most memory, over all partitions, that the second pass may buffer of the grouped result
/// before the rewrite falls back. A cost threshold.
const EXACT_PASS_BYTES: usize = 128 << 20;

type Counts = HashMap<String, FrequentItemsSketch<u64>>;

pub(super) fn strings(array: &ArrayRef) -> Result<Box<dyn Iterator<Item = Option<&str>> + '_>> {
    Ok(match array.data_type() {
        DataType::Utf8 => Box::new(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid string array".into()))?
                .iter(),
        ),
        DataType::LargeUtf8 => Box::new(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid large string array".into()))?
                .iter(),
        ),
        DataType::Utf8View => Box::new(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid string view array".into()))?
                .iter(),
        ),
        _ => return internal_err!("ranked distinct needs text keys"),
    })
}

struct Group {
    hashes: HashSet<u64>,
    omitted_upper: u64,
}

#[derive(Clone)]
pub(super) struct Candidates {
    groups: HashMap<String, Arc<Group>>,
    _reservation: Arc<MemoryReservation>,
}

impl Candidates {
    pub(super) fn len(&self) -> usize {
        self.groups.len()
    }
    pub(super) fn keep(&self, group: &str, item: &str, pass_others: bool) -> bool {
        self.groups.get(group).map_or(pass_others, |g| {
            g.hashes.contains(&XxHash3_64::oneshot(item.as_bytes()))
        })
    }
}

fn reservation(ctx: &TaskContext) -> MemoryReservation {
    MemoryConsumer::new("RankedDistinctScan").register(ctx.memory_pool())
}

fn group<'a>(
    map: &'a mut Counts,
    key: &str,
    memory: &MemoryReservation,
) -> Result<Option<&'a mut FrequentItemsSketch<u64>>> {
    if !map.contains_key(key) {
        if map.len() >= MAX_GROUPS
            || key.len() > MAX_GROUP_KEY_BYTES
            || memory.try_grow(SKETCH_BYTES + key.len()).is_err()
        {
            return Ok(None);
        }
        let new = FrequentItemsSketch::new(MAP_SIZE)
            .map_err(|e| DataFusionError::Internal(e.to_string()))?;
        map.insert(key.to_owned(), new);
    }
    Ok(map.get_mut(key))
}

async fn sketch(
    plan: Plan,
    ctx: Arc<TaskContext>,
    k: usize,
    keep_exact_groups: bool,
) -> Result<Option<Candidates>> {
    let mut tasks = JoinSet::new();
    for part in 0..plan.output_partitioning().partition_count() {
        let plan = Arc::clone(&plan);
        let ctx = Arc::clone(&ctx);
        tasks.spawn(async move {
            let mut input = plan.execute(part, Arc::clone(&ctx))?;
            let mut groups = Counts::new();
            let memory = reservation(&ctx);
            while let Some(batch) = input.try_next().await? {
                let groups_in = strings(batch.column(0))?;
                let items = strings(batch.column(1))?;
                for (g, t) in groups_in.zip(items) {
                    let (Some(g), Some(t)) = (g, t) else {
                        continue;
                    };
                    let Some(s) = group(&mut groups, g, &memory)? else {
                        return Ok(None);
                    };
                    s.update(XxHash3_64::oneshot(t.as_bytes()));
                }
            }
            Ok::<_, DataFusionError>(Some((groups, memory)))
        });
    }
    let mut merged = Counts::new();
    let memory = reservation(&ctx);
    while let Some(done) = tasks.join_next().await {
        let Some((counts, _held)) =
            done.map_err(|e| DataFusionError::Execution(e.to_string()))??
        else {
            return Ok(None);
        };
        for (k, s) in counts {
            let Some(summary) = group(&mut merged, &k, &memory)? else {
                return Ok(None);
            };
            summary.merge(&s);
        }
    }
    let mut groups = HashMap::new();
    let output = reservation(&ctx);
    for (key, summary) in merged {
        // A sketch without purges holds every item hash. Its small group can go
        // through both exact counts even when the distinct-count boundary ties.
        if keep_exact_groups && summary.maximum_error() == 0 {
            continue;
        }
        // Every unreported key occurs at most maximum_error times. Among the reported
        // keys not shortlisted the largest upper bound is the first one excluded.
        let rows = summary.frequent_items(ErrorType::NoFalseNegatives);
        let omitted_upper = rows.get(SHORTLIST).map_or(summary.maximum_error(), |r| {
            r.upper_bound().max(summary.maximum_error())
        });
        // Exact counts cannot exceed row frequencies. Skip groups which cannot clear
        // the omitted bound even if every row had a distinct value.
        if omitted_upper == 0
            || rows
                .get(k - 1)
                .is_none_or(|r| r.upper_bound() <= omitted_upper)
        {
            continue;
        }
        let limit = rows.len().min(SHORTLIST);
        if output
            .try_grow(SCREENED_GROUP_BYTES + key.len() + limit * SHORTLISTED_ITEM_BYTES)
            .is_err()
        {
            return Ok(None);
        }
        groups.insert(
            key,
            Arc::new(Group {
                hashes: rows.iter().take(SHORTLIST).map(|r| *r.item()).collect(),
                omitted_upper,
            }),
        );
    }
    if groups.is_empty() {
        return Ok(None);
    }
    Ok(Some(Candidates {
        groups,
        _reservation: Arc::new(output),
    }))
}

pub(super) struct Cached {
    pub(super) partitions: Vec<Vec<RecordBatch>>,
    pub(super) certified: usize,
    _reservations: Vec<MemoryReservation>,
}

pub(super) async fn prepare(
    shape: &RankedDistinct,
    ctx: Arc<TaskContext>,
) -> Result<Option<Arc<Cached>>> {
    let schema = shape.probe.schema();
    let cols = [shape.partition_col, shape.item_col].map(|i| {
        let name = schema.field(i).name();
        (
            Arc::new(Column::new(name, i)) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            name.to_owned(),
        )
    });
    // Each pass consumes its own file queue. A work-stealing scan cannot replay
    // row groups from an execution state whose workers already drained them.
    let scan = Arc::clone(&shape.probe).reset_state()?;
    let projection = ProjectionExec::try_new(cols, Arc::clone(&scan))?;
    let projected = scan
        .try_swapping_with_projection(&projection)?
        .unwrap_or_else(|| Arc::new(projection));
    let Some(candidates) = sketch(
        projected,
        Arc::clone(&ctx),
        shape.limit,
        shape.final_row_count.is_some(),
    )
    .await?
    else {
        return Ok(None);
    };
    let candidates = Arc::new(candidates);
    let filtered: Plan = Arc::new(ScreenedScan {
        input: Arc::clone(&shape.probe).reset_state()?,
        keys: [shape.partition_col, shape.item_col],
        source: Source::Candidates(Arc::clone(&candidates)),
        metrics: Default::default(),
    });
    let exact = substitute(
        Arc::clone(&shape.final_aggregate),
        &shape.partial_input,
        &filtered,
    )?;
    let mut streams = JoinSet::new();
    let partition_count = exact.output_partitioning().partition_count();
    let budget = EXACT_PASS_BYTES / partition_count.max(1);
    for partition in 0..partition_count {
        let exact = Arc::clone(&exact);
        let ctx = Arc::clone(&ctx);
        let screened = Arc::clone(&candidates);
        let group = shape.final_partition;
        let distinct = shape.final_distinct;
        let k = shape.limit;
        streams.spawn(async move {
            let memory = reservation(&ctx);
            let mut batches = Vec::new();
            let mut input = exact.execute(partition, ctx)?;
            let mut tops: HashMap<String, Vec<u64>> = HashMap::new();
            while let Some(batch) = input.try_next().await? {
                let bytes = batch.get_array_memory_size() + std::mem::size_of::<RecordBatch>();
                if memory.size().saturating_add(bytes) > budget || memory.try_grow(bytes).is_err() {
                    return Ok(None);
                }
                let counts = batch
                    .column(distinct)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("expected COUNT to produce Int64".into())
                    })?;
                for (group, count) in strings(batch.column(group))?.zip(counts.iter()) {
                    if let (Some(group), Some(count)) = (group, count)
                        && screened.groups.contains_key(group)
                    {
                        let top = tops.entry(group.to_owned()).or_default();
                        keep_largest(top, count as u64, k);
                    }
                }
                batches.push(batch);
            }
            Ok::<_, DataFusionError>(Some((partition, batches, memory, tops)))
        });
    }
    let mut lower = HashMap::<String, Vec<u64>>::new();
    let mut partitions = vec![Vec::new(); partition_count];
    let mut reservations = Vec::with_capacity(partition_count);
    while let Some(done) = streams.join_next().await {
        let Some((partition, batches, reservation, tops)) =
            done.map_err(|e| DataFusionError::Execution(e.to_string()))??
        else {
            return Ok(None);
        };
        partitions[partition] = batches;
        reservations.push(reservation);
        for (g, counts) in tops {
            let top = lower.entry(g).or_default();
            for count in counts {
                keep_largest(top, count, shape.limit);
            }
        }
    }
    let proved = candidates.groups.iter().all(|(k, g)| {
        lower
            .get(k)
            .is_some_and(|counts| counts.len() == shape.limit && counts[0] > g.omitted_upper)
    });
    Ok(proved.then(|| {
        Arc::new(Cached {
            partitions,
            certified: candidates.len(),
            _reservations: reservations,
        })
    }))
}

fn keep_largest(top: &mut Vec<u64>, count: u64, k: usize) {
    if top.len() < k {
        top.push(count);
    } else if count > top[0] {
        top[0] = count;
    } else {
        return;
    }
    top.sort_unstable();
}
