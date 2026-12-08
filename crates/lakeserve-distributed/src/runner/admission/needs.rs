//! What plans need: what their runs held at most, by their keys.
//!
//! A plan's need, here and on a worker, rises at once to what a run held at most and falls by at
//! most an eighth of itself ([`DECAY`]) with each run that held all it would have and held less: a
//! plan whose runs vary needs about what its larger ones held, and one whose runs hold less for
//! good soon needs less. The most of a window of runs keeps a plan's largest run for as long as it
//! lasts, which holds back the others for a run that seldom comes back, and measured slower. A run
//! that was refused memory, asked to give some back or cancelled for memory held less than it would
//! have, by an unknown amount: it says only that the plan needs at least what it held. It raises a
//! need to that, as the least the plan needs, and lowers none: under load such runs hold what they
//! were let hold, and letting them lower needs lets the next runs start together beyond the memory
//! and be cut short lower still. Counting them as more than they held makes needs grow past what
//! any run holds, and heavy queries then run one at a time: runs refused under load peak about
//! where those that were not do, as they are refused near the end of their growth. A plan's exact
//! key is looked up first, then its shape, and runs are kept under both. A plan never seen needs
//! what [`prior`] gives.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion::physical_plan::{ExecutionPlan, Statistics};
use lakeserve_common_datafusion::scan::parquet_scan;

use super::fingerprint::{PlanKeys, holds_state, keeps_input};
use crate::planner::scan_bytes_of;

/// A need falls by at most one part in this many of itself with each run that held less.
pub(super) const DECAY: usize = 8;
/// The keys of each kind that the model keeps; the least recently used are forgotten first.
pub(super) const KEPT_KEYS: usize = 4096;
/// A plan that holds state needs at most this many times the bytes its scans decode, before any
/// of its runs is known.
const PRIOR_INPUT_FACTOR: u64 = 4;
/// What a hash table keeps for each of its rows beside the row: its hash, its slot and the
/// links between rows of a key.
const TABLE_ROW_BYTES: u64 = 32;

/// What a query holds at its peak, as the allocator counts it: in the process that runs the
/// plan or the part of it above its stages (here), and on the worker that holds the most.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Need {
    pub(crate) here: usize,
    pub(crate) worker: usize,
}

impl Need {
    /// `bytes` here and on a worker.
    pub(crate) fn both(bytes: usize) -> Self {
        Self {
            here: bytes,
            worker: bytes,
        }
    }

    /// `self` after `run`: what it held if more, else, if it held all it would have, `self` less
    /// at most an eighth of itself ([`DECAY`]). A run cut short says only that the plan needs at
    /// least what it held, so it lowers no need.
    fn after(self, run: Run) -> Self {
        let fall = |need: usize, peak: usize| match run.clean {
            true => peak.max(need - need / DECAY),
            false => peak.max(need),
        };
        Self {
            here: fall(self.here, run.peak.here),
            worker: fall(self.worker, run.peak.worker),
        }
    }
}

/// One run of a plan: what it held at its peak, and whether it held all it would have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Run {
    pub(crate) peak: Need,
    pub(crate) clean: bool,
}

/// Where a query's need came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NeedSource {
    /// Runs of the same plan with the same literals.
    Exact,
    /// Runs of the same plan with other literals.
    Shape,
    /// No run: the plan holds state, which may take what planning estimates, up to what its
    /// input decodes to and the budget.
    Prior,
    /// No run: the plan streams its rows and holds little.
    Small,
}

impl NeedSource {
    pub(crate) const ALL: [Self; 4] = [Self::Exact, Self::Shape, Self::Prior, Self::Small];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Shape => "shape",
            Self::Prior => "prior",
            Self::Small => "small",
        }
    }
}

/// What plans need, by their exact keys and by their shapes.
#[derive(Debug, Default)]
pub(crate) struct NeedModel {
    exact: Kept,
    shape: Kept,
}

impl NeedModel {
    /// What the plan of `keys` needs, from runs of the same plan or else of its shape; `None` if
    /// neither ran. Both keys count as used.
    pub(crate) fn need(&mut self, keys: PlanKeys) -> Option<(Need, NeedSource)> {
        let shape = self.shape.need(keys.shape);
        match self.exact.need(keys.exact) {
            Some(need) => Some((need, NeedSource::Exact)),
            None => shape.map(|need| (need, NeedSource::Shape)),
        }
    }

    /// Keeps `run` of the plan of `keys`.
    pub(crate) fn record(&mut self, keys: PlanKeys, run: Run) {
        log::debug!(
            "plan {:x} held at most {:?}, clean: {}",
            keys.exact,
            run.peak,
            run.clean
        );
        self.exact.record(keys.exact, run);
        self.shape.record(keys.shape, run);
    }
}

/// The needs of the keys of one kind, with when each key was last used.
#[derive(Debug, Default)]
struct Kept {
    keys: HashMap<u64, (Need, u64)>,
    by_use: BTreeMap<u64, u64>,
    uses: u64,
}

impl Kept {
    fn touch(&mut self, key: u64) -> Option<&mut Need> {
        self.uses += 1;
        let uses = self.uses;
        let (need, used) = self.keys.get_mut(&key)?;
        self.by_use.remove(used);
        *used = uses;
        self.by_use.insert(uses, key);
        Some(need)
    }

    fn need(&mut self, key: u64) -> Option<Need> {
        self.touch(key).copied()
    }

    /// Keeps `run` of the key.
    fn record(&mut self, key: u64, run: Run) {
        match self.touch(key) {
            Some(need) => *need = need.after(run),
            None => {
                self.keys.insert(key, (run.peak, self.uses));
                self.by_use.insert(self.uses, key);
            }
        }
        while self.keys.len() > KEPT_KEYS {
            let Some((_, oldest)) = self.by_use.pop_first() else {
                break;
            };
            self.keys.remove(&oldest);
        }
    }
}

/// What a plan that never ran needs in each of the `parts` processes it is spread over, and
/// why: little (`light`) if it streams its rows. If it holds state:
/// - what planning estimates its state takes (`estimated`, see [`estimated_state`]), if it
///   estimates all of it;
/// - at most [`PRIOR_INPUT_FACTOR`] times what its scans decode, when every scan is of Parquet
///   files whose decoded bytes are known;
/// - at most the `budget`; and a heavy query's `floor` if neither is known.
///
/// State grows with the rows a plan reads and keeps, not with a share of the pool: an
/// aggregation over many keys may need several floors, and starting several such plans together
/// on a guess of one floor each spills them all; a plan that keeps a few groups of many rows
/// needs little, and waiting for room for what it reads holds it back for nothing. `light`,
/// `floor`, `budget`, `estimated` and the bytes decoded are in bytes as the allocator counts
/// them.
pub(crate) fn prior(
    plan: &Arc<dyn ExecutionPlan>,
    limits: (usize, usize, usize),
    parts: usize,
    estimated: impl FnOnce() -> Option<usize>,
) -> (usize, NeedSource) {
    let (light, floor, budget) = limits;
    if !holds_state(plan) {
        return (light, NeedSource::Small);
    }
    let estimated = estimated().map(|bytes| (bytes / parts.max(1)).max(light));
    let mut decoded = Some(0u64);
    let _ = plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            decoded = decoded.map(|bytes| bytes.saturating_add(scan_bytes_of(config)));
        } else if node.children().is_empty() {
            // Rows of another source, whose size is not known.
            decoded = None;
        }
        Ok(match decoded {
            Some(_) => TreeNodeRecursion::Continue,
            None => TreeNodeRecursion::Stop,
        })
    });
    let read = decoded.map(|bytes| {
        let bytes = bytes.saturating_mul(PRIOR_INPUT_FACTOR) / parts.max(1) as u64;
        usize::try_from(bytes).unwrap_or(usize::MAX)
    });
    let need = match (estimated, read) {
        (Some(estimated), Some(read)) => estimated.min(read),
        (Some(bytes), None) | (None, Some(bytes)) => bytes,
        (None, None) => floor,
    };
    (need.min(budget), NeedSource::Prior)
}

/// What planning estimates the state of `plan` takes, from the rows and bytes `registry` (or
/// else DataFusion's own statistics) estimates its operators output; `None` unless it estimates
/// each operator that holds state:
/// - a grouped aggregate as a hash table of the groups its final step outputs, twice over for the
///   partial step's table beside a final step's, once for a single step;
/// - an aggregate without groups that keeps what it aggregates or its distinct values (as
///   `array_agg`, `median` or `COUNT(DISTINCT ...)`) as a table of its input, twice over for a
///   partial step's, whose final step merges what it kept;
/// - a hash join as a table of its build side;
/// - a nested loop or cross join as its left side, a sort without a limit or a window as its
///   input.
///
/// Every table counts at once, as a join's build stays while the rows it is probed with are
/// aggregated, so the sum is what the plan holds at most.
pub(crate) fn estimated_state(
    plan: &Arc<dyn ExecutionPlan>,
    registry: Option<&StatisticsRegistry>,
) -> Option<usize> {
    let statistics = |node: &Arc<dyn ExecutionPlan>| -> Option<Arc<Statistics>> {
        match registry {
            Some(registry) => Some(Arc::clone(
                StatisticsContext::new_with_registry(registry.clone())
                    .compute_extended(node.as_ref(), &StatisticsArgs::new())
                    .ok()?
                    .base_arc(),
            )),
            None => StatisticsContext::new()
                .compute(node.as_ref(), &StatisticsArgs::new())
                .ok(),
        }
    };
    let table = |node: &Arc<dyn ExecutionPlan>| -> Option<u64> {
        let statistics = statistics(node)?;
        let rows = *statistics.num_rows.get_value()? as u64;
        let fixed: u64 = node
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type().primitive_width().unwrap_or(0) as u64)
            .sum();
        let payload = statistics
            .total_byte_size
            .get_value()
            .map(|bytes| *bytes as u64)
            .unwrap_or(0)
            .max(rows.saturating_mul(fixed));
        Some(payload.saturating_add(rows.saturating_mul(TABLE_ROW_BYTES)))
    };
    let mut total = Some(0u64);
    let _ = plan.apply(|node| {
        let state = if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            let single = matches!(
                aggregate.mode(),
                AggregateMode::Single | AggregateMode::SinglePartitioned
            );
            let last = single
                || matches!(
                    aggregate.mode(),
                    AggregateMode::Final | AggregateMode::FinalPartitioned
                );
            let twice = |bytes: u64| bytes.saturating_mul(2);
            if !aggregate.group_expr().is_empty() {
                // The groups count at the last step, which holds all of them.
                match (last, single) {
                    (false, _) => Some(0),
                    (true, true) => table(node),
                    (true, false) => table(node).map(twice),
                }
            } else if keeps_input(aggregate) {
                // What it keeps counts at the step that reads its input.
                match (last, single) {
                    (_, true) => table(aggregate.input()),
                    (false, false) => table(aggregate.input()).map(twice),
                    (true, false) => Some(0),
                }
            } else {
                Some(0)
            }
        } else if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            table(join.left())
        } else if let Some(join) = node.downcast_ref::<NestedLoopJoinExec>() {
            table(join.left())
        } else if let Some(join) = node.downcast_ref::<CrossJoinExec>() {
            table(join.left())
        } else if let Some(sort) = node.downcast_ref::<SortExec>() {
            match sort.fetch() {
                Some(_) => Some(0),
                None => table(sort.input()),
            }
        } else if let Some(window) = node.downcast_ref::<WindowAggExec>() {
            table(window.input())
        } else {
            Some(0)
        };
        total = total
            .zip(state)
            .map(|(total, state)| total.saturating_add(state));
        Ok(match total {
            Some(_) => TreeNodeRecursion::Continue,
            None => TreeNodeRecursion::Stop,
        })
    });
    total.map(|bytes| usize::try_from(bytes).unwrap_or(usize::MAX))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn keys(exact: u64, shape: u64) -> PlanKeys {
        PlanKeys { exact, shape }
    }

    fn here(bytes: usize) -> Need {
        Need {
            here: bytes,
            worker: 0,
        }
    }

    fn run(bytes: usize, clean: bool) -> Run {
        Run {
            peak: here(bytes),
            clean,
        }
    }

    #[test]
    fn a_need_rises_at_once_and_falls_by_an_eighth_per_smaller_run() {
        let mut model = NeedModel::default();
        let plan = keys(1, 1);
        assert_eq!(model.need(plan), None);
        model.record(plan, run(100, true));
        assert_eq!(model.need(plan), Some((here(100), NeedSource::Exact)));
        model.record(plan, run(800, true));
        assert_eq!(model.need(plan), Some((here(800), NeedSource::Exact)));
        // Smaller runs since: an eighth less each, never below what the last held.
        model.record(plan, run(10, true));
        assert_eq!(model.need(plan).unwrap().0, here(700));
        model.record(plan, run(650, true));
        assert_eq!(model.need(plan).unwrap().0, here(650));
        for _ in 0..40 {
            model.record(plan, run(10, true));
        }
        assert_eq!(model.need(plan).unwrap().0, here(10));
    }

    #[test]
    fn a_run_short_of_memory_raises_a_need_to_what_it_held_and_lowers_none() {
        let mut model = NeedModel::default();
        let plan = keys(1, 10);
        // Refused under load near the end of its growth: what it held is the least it needs.
        model.record(plan, run(600, false));
        assert_eq!(model.need(plan), Some((here(600), NeedSource::Exact)));
        // A run with room holds more, and the need grows to it at once.
        model.record(plan, run(800, true));
        assert_eq!(model.need(plan).unwrap().0, here(800));
        // Smaller runs cut short lower nothing; a larger one raises it, as one with room does.
        model.record(plan, run(300, false));
        assert_eq!(model.need(plan).unwrap().0, here(800));
        model.record(plan, run(900, false));
        assert_eq!(model.need(plan).unwrap().0, here(900));
        assert_eq!(
            model.need(keys(2, 10)),
            Some((here(900), NeedSource::Shape))
        );
        // A smaller run that held all it would have lowers it by an eighth.
        model.record(plan, run(300, true));
        assert_eq!(model.need(plan).unwrap().0, here(788));
    }

    #[test]
    fn a_plan_s_need_comes_from_its_exact_key_then_its_shape() {
        let mut model = NeedModel::default();
        model.record(keys(1, 10), run(100, true));
        // Other literals, the same shape.
        assert_eq!(
            model.need(keys(2, 10)),
            Some((here(100), NeedSource::Shape))
        );
        model.record(keys(2, 10), run(50, true));
        assert_eq!(model.need(keys(2, 10)), Some((here(50), NeedSource::Exact)));
        // The shape keeps the runs of both: the smaller lowers it by an eighth.
        assert_eq!(model.need(keys(3, 10)), Some((here(88), NeedSource::Shape)));
        assert_eq!(model.need(keys(4, 11)), None);
    }

    #[test]
    fn the_least_recently_used_keys_are_forgotten_first() {
        let mut model = NeedModel::default();
        for key in 0..KEPT_KEYS as u64 {
            model.record(keys(key, key), run(1, true));
        }
        // Key 0 is used again: key 1 is now the least recently used.
        assert!(model.need(keys(0, 0)).is_some());
        let next = KEPT_KEYS as u64;
        model.record(keys(next, next), run(1, true));
        assert_eq!(model.exact.keys.len(), KEPT_KEYS);
        assert_eq!(model.shape.keys.len(), KEPT_KEYS);
        assert!(model.need(keys(1, 1)).is_none());
        assert!(model.need(keys(0, 0)).is_some());
        assert!(model.need(keys(next, next)).is_some());
    }

    #[test]
    fn planning_estimates_a_sort_s_state_as_its_input_and_a_stream_s_as_nothing() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::expressions::col;

        let rows = 10_000;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )
        .unwrap();
        let scan =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None).unwrap();
        let scan: Arc<dyn ExecutionPlan> = scan;
        assert_eq!(estimated_state(&scan, None), Some(0));
        let order = LexOrdering::new([PhysicalSortExpr::new_default(col("a", &schema).unwrap())]);
        let sort: Arc<dyn ExecutionPlan> =
            Arc::new(SortExec::new(order.unwrap(), Arc::clone(&scan)));
        let state = estimated_state(&sort, None).unwrap() as u64;
        let least = rows as u64 * (8 + TABLE_ROW_BYTES);
        assert!((least..least * 4).contains(&state), "{state}");
    }

    #[test]
    fn planning_estimates_a_single_step_s_groups_once_and_a_kept_input_as_its_table() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::functions_aggregate::array_agg::array_agg_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        use datafusion::physical_plan::expressions::col;

        let rows = 10_000;
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )
        .unwrap();
        let scan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None).unwrap();
        let grouped = |mode| -> Arc<dyn ExecutionPlan> {
            let groups =
                PhysicalGroupBy::new_single(vec![(col("a", &schema).unwrap(), "a".into())]);
            let input = Arc::clone(&scan);
            let aggregate =
                AggregateExec::try_new(mode, groups, vec![], vec![], input, Arc::clone(&schema));
            Arc::new(aggregate.unwrap())
        };
        // A single step holds its groups once; a final step beside a partial step's, twice.
        let single = estimated_state(&grouped(AggregateMode::Single), None).unwrap();
        let last = estimated_state(&grouped(AggregateMode::FinalPartitioned), None);
        assert_eq!(last, Some(single * 2));

        // `SELECT array_agg(a)` keeps its input, though it outputs one row: it holds state.
        let kept = AggregateExprBuilder::new(array_agg_udaf(), vec![col("a", &schema).unwrap()])
            .schema(Arc::clone(&schema))
            .alias("v")
            .build()
            .unwrap();
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(
            AggregateExec::try_new(
                AggregateMode::Single,
                PhysicalGroupBy::new_single(vec![]),
                vec![Arc::new(kept)],
                vec![None],
                Arc::clone(&scan),
                Arc::clone(&schema),
            )
            .unwrap(),
        );
        assert!(holds_state(&aggregate));
        let state = estimated_state(&aggregate, None).unwrap() as u64;
        let least = rows as u64 * (8 + TABLE_ROW_BYTES);
        assert!((least..least * 4).contains(&state), "{state}");
    }
}
