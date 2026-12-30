//! Price row-independent work where the stage planner can move its gather.
//! Work stays in plan order. Only a prefix of the pipeline can run remotely.

use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;

use super::join_distribution::row_width;
use super::portability::{Split, split};
use super::spread::{DECODE_BYTES_PER_CORE_SECOND, PEER_BYTES_PER_SECOND, TASK_LATENCY_SECONDS};
use super::*;
use crate::RowCost;

/// Intersect capabilities before choosing a whole worker, exchange owners,
/// fixed assignments or their retry lists. Cost hints never grant eligibility.
pub(super) fn workers_for(
    cluster: &Cluster,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<Vec<WorkerInfo>> {
    let mut workers = compatible_workers(cluster);
    let codecs = cluster.codecs();
    if !codecs.is_empty() && !workers.is_empty() {
        plan.apply(|node| {
            if let Some(codec) = codecs.codec(node.as_ref())
                && codecs.placement(node.as_ref()).is_some()
            {
                workers.retain(|w| codec.supports_worker(node.as_ref(), w));
            }
            Ok(if workers.is_empty() {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
    }
    Ok(workers)
}

struct Input {
    rows: f64,
    largest: f64,
    units: usize,
}

impl Input {
    fn of(node: &Arc<dyn ExecutionPlan>, codecs: &ExecutionCodecs) -> Option<Self> {
        if let Some(ExecutionPlacement::Scan(scan)) = codecs.placement(node.as_ref()) {
            let mut rows = 0.;
            let mut largest = 0u64;
            for unit in scan.units() {
                let n = unit.rows?;
                rows += n as f64;
                largest = largest.max(n);
            }
            return Some(Self {
                rows,
                largest: largest as f64,
                units: scan.units().len(),
            });
        }
        let (config, _) = parquet_scan(node)?;
        let rows = scan_rows_of(config)? as f64;
        Some(Self {
            rows,
            largest: 0.,
            units: config.file_groups.len(),
        })
    }
}

#[derive(Default, Debug)]
pub(super) struct Estimate {
    /// Number of nodes above the chosen gather, counted from the stage root.
    pub local: usize,
    /// Even a small scan should bypass the whole-plan shortcut.
    pub split: bool,
    /// Charge this work to scan units for load balancing, never for I/O accounting.
    work_per_row: f64,
}

impl Estimate {
    pub(super) fn weight(&self, unit: &ScanUnit) -> u64 {
        let work = self.work_per_row * unit.rows.unwrap_or_default() as f64;
        unit.bytes
            .saturating_add((work * DECODE_BYTES_PER_CORE_SECOND) as u64)
            .max(1)
    }
}

struct Boundary {
    depth: usize,
    local: f64,
    remote: f64,
    transfer: f64,
}

fn price(input: Input, cuts: &[Boundary], full: Boundary, capacity: f64) -> Option<Estimate> {
    if input.rows <= 0. || cuts.is_empty() {
        return None;
    }
    // The slowest worker must at least run the largest indivisible unit.
    let sites = capacity.min(input.units as f64).max(1.);
    let critical = (input.rows / sites).max(input.largest);
    let startup = (sites - 1.) * TASK_LATENCY_SECONDS;
    let whole = full.remote * input.rows + full.transfer;
    let mut best = full.remote * critical + full.transfer;
    let mut local = 0;
    for cut in cuts {
        let seconds = cut.remote * critical + (full.local - cut.local) * input.rows + cut.transfer;
        if seconds < best {
            best = seconds;
            local = cut.depth;
        }
    }
    (whole.is_finite() && best.is_finite()).then_some(Estimate {
        local,
        split: best + startup < whole,
        work_per_row: full.remote,
    })
}

pub(super) fn estimate(
    plan: &Arc<dyn ExecutionPlan>,
    codecs: &ExecutionCodecs,
    capacity: f64,
) -> Option<Estimate> {
    if codecs.is_empty() {
        return None;
    }
    let mut pipeline: Vec<(&Arc<dyn ExecutionPlan>, Option<RowCost>)> = vec![];
    let mut node = plan;
    let mut priced = false;
    while let [input] = node.children().as_slice() {
        if node.fetch().is_some() {
            return None;
        }
        let predicate = pipeline.last().and_then(|(parent, _)| {
            parent
                .downcast_ref::<FilterExec>()
                .map(FilterExec::predicate)
        });
        let cost = if node.is::<ProjectionExec>()
            || node.is::<FilterExec>()
            || node.is::<CooperativeExec>()
            // Round-robin fan-out changes streams within a worker, not the
            // scan units, row count or width. Hash and ordered exchanges stay boundaries.
            || ((node.is::<RepartitionExec>() || node.is::<ExplicitRepartitionExec>())
                && split(node.as_ref()) == Split::LeafPerPartition)
        {
            None
        } else {
            if !matches!(
                codecs.placement(node.as_ref()),
                Some(ExecutionPlacement::PerPartition)
            ) {
                return None;
            }
            let cost = codecs
                .codec(node.as_ref())?
                .row_cost(node.as_ref(), predicate)?;
            if !cost.rows_per_input.is_finite()
                || cost.rows_per_input < 0.
                || cost
                    .filter_selectivity
                    .is_some_and(|s| predicate.is_none() || !(0.0..=1.0).contains(&s))
            {
                return None;
            }
            priced = true;
            Some(cost)
        };
        pipeline.push((node, cost));
        node = *input;
    }
    if !priced {
        return None;
    }
    let input = Input::of(node, codecs)?;
    let mut width = row_width(&node.schema());
    let mut fraction = 1.;
    let mut remote = 0.;
    let mut local = 0.;
    let mut selectivity = None;
    let mut cuts = vec![];
    let transfer = move |fraction: f64, width: u64| {
        fraction * input.rows * width as f64 / PEER_BYTES_PER_SECOND
    };
    for (depth, (node, cost)) in pipeline.into_iter().enumerate().rev() {
        if let Some(cost) = cost {
            cuts.push(Boundary {
                depth: depth + 1,
                local,
                remote,
                transfer: transfer(fraction, width),
            });
            local += fraction * cost.coordinator.as_secs_f64();
            remote += fraction * cost.worker.as_secs_f64();
            fraction *= cost.rows_per_input;
            width = cost
                .bytes_per_output
                .unwrap_or_else(|| row_width(&node.schema()));
            selectivity = cost.filter_selectivity;
        } else {
            if node.is::<FilterExec>() {
                fraction *= selectivity.take().unwrap_or(1.);
            }
            if node.is::<ProjectionExec>()
                || node
                    .downcast_ref::<FilterExec>()
                    .is_some_and(|f| f.projection().is_some())
            {
                width = row_width(&node.schema());
            }
        }
    }
    price(
        input,
        &cuts,
        Boundary {
            depth: 0,
            local,
            remote,
            transfer: transfer(fraction, width),
        },
        capacity,
    )
}

impl StagePlanner<'_> {
    pub(super) fn row_work(&self, plan: &Arc<dyn ExecutionPlan>) -> Option<Estimate> {
        if !self.options.spread_by_cost {
            return None;
        }
        let sites = self
            .shares
            .as_ref()
            .map_or(self.workers.len() as f64, |s| s.iter().sum());
        estimate(plan, self.query.cluster.codecs(), sites)
    }

    /// Lift the selected suffix over the existing gather. Never move a
    /// per-task limit or ordering across a row-changing operator.
    pub(super) fn gather_below(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        depth: usize,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let mut node = plan;
        let mut suffix = vec![];
        for _ in 0..depth {
            suffix.push(node);
            node = node.children()[0];
        }
        let Some(mut result) = self.gather_at(node, GatherMode::Union { fetch: None })? else {
            return Ok(None);
        };
        for parent in suffix.into_iter().rev() {
            result = replace_children(Arc::clone(parent), vec![result])?;
        }
        Ok(Some(result))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn input() -> Input {
        Input {
            rows: 100.,
            largest: 10.,
            units: 10,
        }
    }

    fn cut(depth: usize, remote: f64, local: f64, transfer: f64) -> Boundary {
        Boundary {
            depth,
            remote,
            local,
            transfer,
        }
    }

    #[test]
    fn transfer_and_worker_capacity_move_the_boundary() {
        // Same computation. Expansion favors gathering inputs instead of outputs.
        let choose = |sites, output| {
            price(
                input(),
                &[cut(1, 0., 0., 0.1)],
                cut(0, 0.01, 0.006, output),
                sites,
            )
            .unwrap()
        };
        assert_eq!(choose(2., 0.1).local, 0);
        assert_eq!(choose(2., 1.).local, 1);
        assert_eq!(choose(1., 0.1).local, 1);
        // Both the slowest indivisible unit and starting another task matter.
        let skew = Input {
            largest: 99.,
            ..input()
        };
        let tiny = price(skew, &[cut(1, 0., 0., 0.)], cut(0, 0.001, 0.002, 0.), 2.).unwrap();
        assert!(!tiny.split);
    }

    #[test]
    fn keep_a_cheap_reduction_remote_and_expand_locally() {
        let cuts = [cut(2, 0., 0., 0.4), cut(1, 0.001, 0.2, 0.01)];
        let choice = price(input(), &cuts, cut(0, 0.3, 0.201, 2.), 2.).unwrap();
        assert_eq!(choice.local, 1);
        assert!(choice.split);
        assert!(
            price(
                Input {
                    rows: 0.,
                    ..input()
                },
                &cuts,
                cut(0, 0., 0., 0.),
                2.
            )
            .is_none()
        );
    }

    #[test]
    fn row_work_changes_unit_weights_without_changing_scan_bytes() {
        let mut unit = ScanUnit {
            bytes: 50,
            rows: None,
            locality: String::new(),
        };
        let work = Estimate {
            work_per_row: 0.001,
            ..Default::default()
        };
        assert_eq!(work.weight(&unit), 50);
        unit.rows = Some(100);
        assert_eq!(Estimate::default().weight(&unit), 50);
        assert!(work.weight(&unit) > 50);
        unit.rows = Some(u64::MAX);
        assert_eq!(work.weight(&unit), u64::MAX);
        assert_eq!(unit.bytes, 50);
    }
}
