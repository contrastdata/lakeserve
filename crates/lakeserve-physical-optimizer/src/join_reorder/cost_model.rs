use datafusion::physical_plan::joins::PartitionMode;

use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::dp_plan::{DPPlan, Stream};

/// A dynamic filter that the build side of a join applies to a relation of its probe side.
#[derive(Debug, Clone, Copy)]
pub struct ProbeFilter {
    /// The relation whose scan the filter runs in.
    pub relation: usize,
    /// The fraction of the relation's rows that the filter keeps.
    pub kept: f64,
    /// The rows of the relation that reach the filter, which it looks up.
    pub rows: f64,
    /// The distinct key columns of the relation that the filter reads.
    pub keys: usize,
    /// The share of the relation's scan in the files and row groups whose bounds of its keys
    /// meet the bounds of the build's keys: those the filter does not rule out (see
    /// [`super::pruning`]); 1 if their bounds are not known.
    pub read: f64,
    /// The cost of reading the relation's scan in full (see [`CostModel::scan`]).
    pub scan: f64,
}

/// How the join builds its hash table.
#[derive(Debug, Clone, Copy)]
pub struct JoinBuild {
    pub mode: PartitionMode,
    /// Minimum row width to charge for the build, in the same units as [`DPPlan::width`].
    pub min_width: f64,
}

/// The rows a join is costed by.
#[derive(Debug, Clone, Copy)]
pub struct JoinRows {
    /// The rows it is expected to hold.
    pub expected: f64,
    /// The pairs of rows it is expected to match on its keys, of which its filter keeps those.
    pub pairs: f64,
}

/// Cost model for evaluating the quality of a join plan.
///
/// `HashJoinExec` builds its hash table from the left input and probes with the right input.
/// The join-output term preserves the previous Cmout behavior, counting also the pairs of rows a
/// join matches and its filter drops, while build/probe terms let DP choose the physical child
/// order that best matches execution cost. Each term counts the size of its rows, by their number
/// and their width. A join is costed in the mode the reorder gives it (see [`crate::join_shape`]).
pub struct CostModel {
    build_side_weight: f64,
    probe_side_weight: f64,
    filter_lookup_weight: f64,
    output_weight: f64,
    row_count_weight: f64,
    network_weight: f64,
    scan_read_weight: f64,
}

impl CostModel {
    pub fn new(options: &JoinReorderOptions) -> Self {
        Self {
            build_side_weight: options.build_side_weight,
            probe_side_weight: options.probe_side_weight,
            filter_lookup_weight: options.filter_lookup_weight,
            output_weight: options.output_weight,
            row_count_weight: options.row_count_weight,
            network_weight: options.network_weight,
            scan_read_weight: options.scan_read_weight,
        }
    }

    /// The cost of joining `build` and `probe` into `rows`, and its streams
    /// (see [`DPPlan::streams`]), where the build's dynamic filter keeps `filter`'s fraction of
    /// the rows of a relation of the probe side. The rows of the plans are those they are
    /// expected to hold (see [`DPPlan::expected`]).
    ///
    /// A collected join that `skips_probe` reads no row of its probe side when its build side has
    /// none, and so runs none of the probe side's joins or scans: everything the probe side
    /// costs is spent only if the build has a row. A build expected to hold `b < 1` rows has one
    /// with probability at most `b` (Markov's inequality), and the probe side is costed at that
    /// share; a build expected to hold a row or more is taken to have one. So a plan that builds
    /// first what very selective joins keep of small tables, expected to be a fraction of a row,
    /// is cheaper by the large probe side it likely skips, while the bound discounts no probe
    /// side more than the expected rows of its build require.
    ///
    /// The filter runs in that relation's scan, before the probe side's joins and exchanges: the
    /// probe side's intermediate results that stream its rows, and the rows the join probes and
    /// moves, shrink with it, as bitvector-aware optimization costs them (Ding et al., "Bitvector-
    /// aware query optimization for decision support queries", SIGMOD 2020).
    ///
    /// The scan of the filtered relation skips the files and row groups whose bounds of its keys
    /// lie outside the build's. Every plan reads every scan, which the model leaves unpriced, so
    /// what a filter rules out of what the plan's earlier filters leave the scan to read is a
    /// saving of the join that puts the filter there, whether or not its probe side runs: the
    /// cost of a plan may be below zero. A plan's streams carry what its filters saved (see
    /// [`DPPlan::unread`]), so the joins above it discount and clamp only the probe side's work,
    /// and the saving counts the same wherever the filter's join lies in the order. Filters on several keys of one scan are taken to rule
    /// out the same units, as filters on keys that go together (a date and its week) do: the
    /// scan reads the least that one of them leaves.
    pub fn join(
        &self,
        build: &DPPlan,
        probe: &DPPlan,
        rows: JoinRows,
        filter: Option<ProbeFilter>,
        JoinBuild { mode, min_width }: JoinBuild,
        skips_probe: bool,
    ) -> (f64, Vec<Stream>) {
        let (build_rows, probe_rows) = (build.expected(), probe.expected());
        let kept = filter.map_or(1.0, |filter| filter.kept.clamp(0.0, 1.0));
        let filtered = filter.map_or(0.0, |filter| probe.share(filter.relation));
        // The share of the filtered relation's scan that the probe side reads, and that it reads
        // with this filter.
        let read_before = filter.map_or(1.0, |filter| probe.read(filter.relation));
        let read = filter.map_or(1.0, |filter| read_before.min(filter.read.clamp(0.0, 1.0)));
        let unread = filter.map_or(0.0, |filter| filter.scan * (read_before - read));
        // What the probe side spends on its rows, which it spends only if it runs; what its
        // filters saved of its scans is saved whether or not it runs.
        let probe_cost = (probe.work() - filtered * (1.0 - kept)).max(0.0);
        // The filter looks up each row of the relation that reaches it, in the scan or, where it
        // does not pay there, in its join: the rows that the filters of the joins below keep.
        // The more selective filters thus go below, as predicates of equal cost are ordered by
        // their selectivity (Hellerstein and Stonebraker, "Predicate migration", SIGMOD 1993).
        // A lookup decodes and hashes each of its key columns, so a filter on several keys costs
        // as many times more a row: of two filters that keep about as many rows, the one on
        // fewer keys goes below, and the other checks only the rows that one keeps.
        // The units that filters rule out are not read, whatever the order of their joins: every
        // filter that reaches the scan is complete before it opens, as each join builds before it
        // reads its probe side. So the order of the joins of one scan's filters changes what the
        // scan reads nothing, and its lookups are of the rows the filters' estimates keep.
        let lookups = filter.map_or(0.0, |filter| {
            filter.rows * filter.keys.max(1) as f64 * self.filter_lookup_weight
        });
        let JoinRows { expected, pairs } = rows;
        // A join gathers the columns its filter reads of every pair of rows its keys match, and
        // those of its output of the pairs the filter keeps: a pair it drops costs a row of no
        // width. A join on a key of many rows is thus as dear as the pairs it matches, however
        // few of them its other conditions leave.
        let dropped = self.size((pairs - expected).max(0.0), 0.0);
        let output =
            (self.size(expected, build.width + probe.width) + dropped) * self.output_weight;
        let build_size = self.size(build_rows, build.width.max(min_width));
        let probe_size = self.size(probe_rows * kept, probe.width);
        // A join that collects its build moves only that side; a partitioned join moves both
        // inputs, as Trino's join reorder counts the network cost of a join.
        // The fixed-width minimum is for the hash table in memory. Moving the input
        // still costs its estimated size, as it does on the probe side.
        let build_terms = build_size * self.build_side_weight
            + self.size(build_rows, build.width) * self.network_weight;
        let probe_terms = probe_size
            * (self.probe_side_weight
                + if mode == PartitionMode::CollectLeft {
                    0.0
                } else {
                    self.network_weight
                });
        // The probe side's part, which a collected join spends only if its build has a row. A
        // partitioned join's probe side is read by an exchange that runs whatever the builds.
        let runs_probe = if skips_probe && mode == PartitionMode::CollectLeft {
            build_rows.min(1.0)
        } else {
            1.0
        };
        let probe_part = (probe_cost + output + probe_terms + lookups) * runs_probe;
        let cost = build.cost + build_terms + probe_part - probe.unread() - unread;
        // The shares of a probe side come from the intermediate results along its probe path, and
        // a relation's share counts those after the relation joined it: of two relations of the
        // probe side, the share of the one joined later is part of the other's. The filtered rows
        // thus shrink the smaller of a relation's share and the filtered relation's, which keeps
        // the cost of builds along the path out of the share a later filter takes from.
        //
        // Only the rows of the probe side stream through the join: the build is costed at its
        // estimate, without the filters of later joins on its relations. Those filters still run
        // in the build's scans, after the filters its own joins put there, so the build's
        // relations keep what those keep, as the rows a later filter looks up.
        let probe_streams = probe.join_set.iter().map(|relation| {
            let share = probe.share(relation);
            let filtered_here = filter.is_some_and(|filter| filter.relation == relation);
            Stream {
                relation,
                share: (share - share.min(filtered) * (1.0 - kept) + probe_terms + output)
                    * runs_probe,
                kept: probe.kept(relation) * if filtered_here { kept } else { 1.0 },
                read: if filtered_here {
                    read
                } else {
                    probe.read(relation)
                },
                scan: match filter {
                    Some(filter) if filtered_here => filter.scan,
                    _ => probe.scan(relation),
                },
            }
        });
        let build_streams = build.join_set.iter().map(|relation| Stream {
            relation,
            share: 0.0,
            kept: build.kept(relation),
            read: build.read(relation),
            scan: build.scan(relation),
        });
        let streams = probe_streams.chain(build_streams).collect();
        (cost, streams)
    }

    /// The cost of a scan that reads `rows` rows of a relative `width`: what a dynamic filter that
    /// rules out all of it saves (see [`CostModel::join`]).
    pub fn scan(&self, rows: f64, width: f64) -> f64 {
        if rows.is_finite() && rows > 0.0 {
            self.size(rows, width) * self.scan_read_weight
        } else {
            0.0
        }
    }

    /// The size of `rows` rows of a relative `width`, blending their count and their bytes as
    /// Spark's join reorder does: rows that carry wider columns cost more to hash, probe and move.
    fn size(&self, rows: f64, width: f64) -> f64 {
        rows * (self.row_count_weight + (1.0 - self.row_count_weight) * width)
    }
}

impl Default for CostModel {
    fn default() -> Self {
        Self::new(&JoinReorderOptions::default())
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::join_reorder::join_set::JoinSet;

    const COLLECTED: JoinBuild = JoinBuild {
        mode: PartitionMode::CollectLeft,
        min_width: 0.0,
    };
    const PARTITIONED: JoinBuild = JoinBuild {
        mode: PartitionMode::Partitioned,
        min_width: 0.0,
    };

    /// The rows of a join whose keys match no more pairs than it holds.
    fn rows(expected: f64) -> JoinRows {
        JoinRows {
            expected,
            pairs: expected,
        }
    }

    impl CostModel {
        fn compute_cost(&self, build: &DPPlan, probe: &DPPlan, cardinality: f64) -> f64 {
            self.join(build, probe, rows(cardinality), None, COLLECTED, false)
                .0
        }
    }

    #[test]
    fn test_compute_cost() {
        let model = CostModel::default();

        let left_plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        let right_plan = DPPlan::new_leaf(1, 2000.0).unwrap();

        let cost = model.compute_cost(&left_plan, &right_plan, 500.0);

        // Cost = output + build + probe + moved = 500 * 1.3 + 1000 + 200 + 1000 = 2850: the
        // output rows carry the columns of both relations, and the build side is collected.
        assert_eq!(cost, 2850.0);
    }

    #[test]
    fn test_compute_cost_with_existing_costs() {
        let model = CostModel::default();

        let mut left_plan = DPPlan::new_leaf(0, 1000.0).unwrap();
        left_plan.cost = 100.0;

        let mut right_plan = DPPlan::new_leaf(1, 2000.0).unwrap();
        right_plan.cost = 200.0;

        let cost = model.compute_cost(&left_plan, &right_plan, 500.0);

        // Cost = child costs + output + build + probe + moved = 100 + 200 + 650 + 1000 + 200 + 1000
        assert_eq!(cost, 3150.0);
    }

    #[test]
    fn test_wider_rows_cost_more() {
        let model = CostModel::default();
        let narrow = DPPlan::new_leaf(0, 1000.0).unwrap();
        let wide = DPPlan::new_leaf(1, 1000.0).unwrap().with_width(2.0);
        let probe = DPPlan::new_leaf(2, 2000.0).unwrap();

        // Builds of as many rows: the wider one costs 1000 * (0.7 + 0.3 * 2) = 1300 to build and
        // to move, and its output 500 * (0.7 + 0.3 * 3) = 800.
        assert_eq!(model.compute_cost(&narrow, &probe, 500.0), 2850.0);
        assert_eq!(model.compute_cost(&wide, &probe, 500.0), 3600.0);
    }

    #[test]
    fn the_minimum_width_only_affects_building_the_table() {
        let model = CostModel::default();
        let build = DPPlan::new_leaf(0, 1000.0).unwrap();
        let probe = DPPlan::new_leaf(1, 2000.0).unwrap();
        let cost = |min_width| {
            let shape = JoinBuild {
                min_width,
                ..COLLECTED
            };
            model
                .join(&build, &probe, rows(500.0), None, shape, false)
                .0
        };
        // Doubling the width adds 30% to the hash build alone. A smaller minimum
        // leaves the estimate intact.
        assert_eq!(cost(2.0) - cost(1.0), 300.0);
        assert_eq!(cost(0.5), cost(1.0));
    }

    #[test]
    fn dynamic_filters_shrink_the_rows_their_probe_side_streams() {
        let model = CostModel::default();
        let dates = DPPlan::new_leaf(0, 100.0).unwrap();
        let sales = DPPlan::new_leaf(1, 1_000_000.0).unwrap();
        let items = DPPlan::new_leaf(2, 1000.0).unwrap();
        let filter = |relation, kept| {
            Some(ProbeFilter {
                relation,
                kept,
                rows: 0.0,
                keys: 1,
                read: 1.0,
                scan: 0.0,
            })
        };

        // Sales joined with their items: the items probe every sale, and the sales stream
        // through the join.
        let (cost, streams) = model.join(&items, &sales, rows(1_000_000.0), None, COLLECTED, false);
        let sold = DPPlan::new_join(items.join_set, sales.join_set, vec![0], cost, 1_000_000.0)
            .with_width(2.0)
            .with_streams(streams);
        assert_eq!(sold.share(1), cost - 2000.0);
        assert_eq!(sold.share(2), 0.0);

        // A tenth of the sales on the dates of the build: the join of the dates probes a tenth of
        // them, and the join of the items below takes a tenth of what it spent on them.
        let unfiltered = model
            .join(&dates, &sold, rows(100_000.0), None, COLLECTED, false)
            .0;
        let filtered = model
            .join(
                &dates,
                &sold,
                rows(100_000.0),
                filter(1, 0.1),
                COLLECTED,
                false,
            )
            .0;
        let probed = 1_000_000.0 * 0.9 * (0.7 + 0.3 * 2.0) * 0.1;
        assert!((unfiltered - filtered - sold.share(1) * 0.9 - probed).abs() < 1e-6);

        // On a relation of the build side of the join below, it saves the join's probe only:
        // that build is costed at its estimate.
        let filtered = model
            .join(
                &dates,
                &sold,
                rows(100_000.0),
                filter(2, 0.1),
                COLLECTED,
                false,
            )
            .0;
        assert!((unfiltered - filtered - probed).abs() < 1e-6);

        // The dates keep a tenth of the sales and the items below them a tenth of that: the items
        // take a tenth of what the sales still cost, not of what building the items cost.
        let (cost, streams) = model.join(
            &dates,
            &sold,
            rows(100_000.0),
            filter(1, 0.1),
            COLLECTED,
            false,
        );
        let dated = DPPlan::new_join(dates.join_set, sold.join_set, vec![1], cost, 100_000.0)
            .with_width(3.0)
            .with_streams(streams);
        let output = 100_000.0 * (0.7 + 0.3 * 3.0);
        let streamed = sold.share(1) * 0.1 + probed / 9.0 + output;
        assert!((dated.share(1) - streamed).abs() < 1e-6);
        assert!((dated.share(2) - probed / 9.0 - output).abs() < 1e-6);
        assert_eq!((dated.kept(1), dated.kept(2)), (0.1, 1.0));
    }

    #[test]
    fn the_more_selective_dynamic_filter_runs_first() {
        let model = CostModel::default();
        let sales = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let stores = DPPlan::new_leaf(1, 10.0).unwrap();
        let dates = DPPlan::new_leaf(2, 10.0).unwrap();

        // The filter of each join looks up the sales that the filters below it keep.
        let cost = |first: &DPPlan, first_kept: f64, second: &DPPlan, second_kept: f64| {
            let filter = |plan: &DPPlan, kept| {
                Some(ProbeFilter {
                    relation: 0,
                    kept,
                    rows: 1_000_000.0 * plan.kept(0),
                    keys: 1,
                    read: 1.0,
                    scan: 0.0,
                })
            };
            let rows = 1_000_000.0 * first_kept;
            let (cost, streams) = model.join(
                first,
                &sales,
                JoinRows {
                    expected: rows,
                    pairs: rows,
                },
                filter(&sales, first_kept),
                COLLECTED,
                false,
            );
            let below = DPPlan::new_join(first.join_set, sales.join_set, vec![0], cost, rows)
                .with_width(2.0)
                .with_streams(streams);
            let rows = rows * second_kept;
            model
                .join(
                    second,
                    &below,
                    JoinRows {
                        expected: rows,
                        pairs: rows,
                    },
                    filter(&below, second_kept),
                    COLLECTED,
                    false,
                )
                .0
        };
        assert!(cost(&dates, 0.01, &stores, 0.5) < cost(&stores, 0.5, &dates, 0.01));
    }

    #[test]
    fn a_collected_build_expected_below_a_row_discounts_the_probe_side_it_skips() {
        use std::sync::Arc;

        use crate::join_reorder::cardinality_estimator::SetStatistics;

        let model = CostModel::default();
        let mut probe = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        probe.cost = 5_000_000.0;
        // A build counted as one row, as estimates are, and expected to hold `expected`.
        let build = |expected: f64| {
            DPPlan::new_leaf(1, 1.0).unwrap().with_statistics(Arc::new(
                SetStatistics::of_rows(1.0).with_expected(1.0, expected),
            ))
        };
        let cost = |build: &DPPlan, mode, skips| {
            model.join(build, &probe, rows(10.0), None, mode, skips).0
        };

        // A build expected to hold a tenth of a row has one at most a tenth of the time: all the
        // probe side costs, beyond what building costs, counts a tenth.
        let tenth = build(0.1);
        let building =
            model.size(0.1, tenth.width) * (model.build_side_weight + model.network_weight);
        let read = cost(&tenth, COLLECTED, false) - building;
        assert!(read > probe.cost);
        assert!((cost(&tenth, COLLECTED, true) - (building + read * 0.1)).abs() < 1e-6);

        // A partitioned join's exchange reads its probe side whatever the build holds, and a build
        // expected to hold a row is taken to have one.
        assert_eq!(
            cost(&tenth, PARTITIONED, true),
            cost(&tenth, PARTITIONED, false)
        );
        let one = build(1.0);
        assert_eq!(cost(&one, COLLECTED, true), cost(&one, COLLECTED, false));

        // The probe side's streams carry the same share.
        let streams = |skips| {
            model
                .join(&tenth, &probe, rows(10.0), None, COLLECTED, skips)
                .1
        };
        let (skipped, read) = (streams(true), streams(false));
        assert!((skipped[0].share - read[0].share * 0.1).abs() < 1e-6);
    }

    #[test]
    fn a_dynamic_filter_on_fewer_keys_runs_first() {
        let model = CostModel::default();
        let sales = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let dates = DPPlan::new_leaf(1, 10.0).unwrap();
        let returns = DPPlan::new_leaf(2, 10.0).unwrap();

        // The dates keep 2% of the sales by one key, the returns 1% by three: the returns'
        // filter is the more selective, but each lookup of it costs three of the dates'.
        let cost = |first: (&DPPlan, f64, usize), second: (&DPPlan, f64, usize)| {
            let filter = |plan: &DPPlan, kept, keys| {
                Some(ProbeFilter {
                    relation: 0,
                    kept,
                    rows: 1_000_000.0 * plan.kept(0),
                    keys,
                    read: 1.0,
                    scan: 0.0,
                })
            };
            let rows = 1_000_000.0 * first.1;
            let (cost, streams) = model.join(
                first.0,
                &sales,
                JoinRows {
                    expected: rows,
                    pairs: rows,
                },
                filter(&sales, first.1, first.2),
                COLLECTED,
                false,
            );
            let below = DPPlan::new_join(first.0.join_set, sales.join_set, vec![0], cost, rows)
                .with_width(2.0)
                .with_streams(streams);
            let rows = rows * second.1;
            model
                .join(
                    second.0,
                    &below,
                    JoinRows {
                        expected: rows,
                        pairs: rows,
                    },
                    filter(&below, second.1, second.2),
                    COLLECTED,
                    false,
                )
                .0
        };
        let (dated, returned) = ((&dates, 0.02, 1), (&returns, 0.01, 3));
        assert!(cost(dated, returned) < cost(returned, dated));

        // On as many keys, the more selective one runs first.
        let returned = (&returns, 0.01, 1);
        assert!(cost(returned, dated) < cost(dated, returned));

        // A filter's lookups cost by its keys.
        let lookups = |keys| {
            let filter = Some(ProbeFilter {
                relation: 0,
                kept: 1.0,
                rows: 1_000_000.0,
                keys,
                read: 1.0,
                scan: 0.0,
            });
            model
                .join(&dates, &sales, rows(1_000_000.0), filter, COLLECTED, false)
                .0
                - model
                    .join(&dates, &sales, rows(1_000_000.0), None, COLLECTED, false)
                    .0
        };
        assert!((lookups(1) - 20_000.0).abs() < 1e-6);
        assert!((lookups(3) - 60_000.0).abs() < 1e-6);
    }

    #[test]
    fn test_partitioned_joins_move_both_inputs() {
        let model = CostModel::default();
        let probe = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let build = DPPlan::new_leaf(1, 1000.0).unwrap();

        // output 1.3 * 1,000,000 + build + probe 0.1 * 1,000,000 + moved
        let cost = |mode| {
            model
                .join(&build, &probe, rows(1_000_000.0), None, mode, false)
                .0
        };
        assert_eq!(cost(COLLECTED), 1_300_000.0 + 1000.0 + 100_000.0 + 1000.0);
        assert_eq!(
            cost(PARTITIONED),
            1_300_000.0 + 1000.0 + 100_000.0 + 1_001_000.0
        );
    }

    #[test]
    fn a_join_costs_the_pairs_its_filter_drops() {
        let model = CostModel::default();
        let sales = DPPlan::new_leaf(0, 1000.0).unwrap();
        let stock = DPPlan::new_leaf(1, 100_000.0).unwrap();
        let cost = |pairs| {
            let rows = JoinRows {
                expected: 1000.0,
                pairs,
            };
            model.join(&sales, &stock, rows, None, COLLECTED, false)
        };
        // Every pair the filter drops is read as a row of no width, where the join runs and in
        // what its probe side streams.
        let ((exact, exact_streams), (loose, loose_streams)) = (cost(1000.0), cost(2_000_000.0));
        let dropped = 1_999_000.0 * 0.7;
        assert!((loose - exact - dropped).abs() < 1e-3);
        let share = |streams: &[Stream]| {
            streams
                .iter()
                .find(|stream| stream.relation == 1)
                .unwrap()
                .share
        };
        assert!((share(&loose_streams) - share(&exact_streams) - dropped).abs() < 1e-3);
        // Fewer pairs than rows are no credit.
        assert_eq!(cost(0.0).0, exact);
    }

    #[test]
    fn a_filter_saves_the_scan_the_files_it_rules_out_once() {
        let model = CostModel::new(&JoinReorderOptions {
            scan_read_weight: 0.1,
            ..JoinReorderOptions::default()
        });
        // A million sales, whose scan costs 100,000 at the weight, and a few dates.
        let scan = model.scan(1_000_000.0, 1.0);
        assert!((scan - 100_000.0).abs() < 1e-6);
        let sales = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let dates = DPPlan::new_leaf(1, 10.0).unwrap();
        let filter = |read| {
            Some(ProbeFilter {
                relation: 0,
                kept: 1.0,
                rows: 1_000_000.0,
                keys: 1,
                read,
                scan,
            })
        };
        let join = |build: &DPPlan, probe: &DPPlan, read| {
            model.join(
                build,
                probe,
                rows(1_000_000.0),
                filter(read),
                COLLECTED,
                false,
            )
        };
        let (whole, _) = join(&dates, &sales, 1.0);
        let (quarter, streams) = join(&dates, &sales, 0.25);
        // Reading a quarter of the files saves three quarters of the scan.
        assert!(
            (whole - quarter - 75_000.0).abs() < 1e-6,
            "{whole} {quarter}"
        );
        let read = streams
            .iter()
            .find(|stream| stream.relation == 0)
            .unwrap()
            .read;
        assert_eq!(read, 0.25);

        // A second filter on the same scan saves only what it rules out of the quarter left.
        let filtered = DPPlan::new_join(
            JoinSet::new_singleton(1).unwrap(),
            JoinSet::new_singleton(0).unwrap(),
            vec![0],
            quarter,
            1_000_000.0,
        )
        .with_streams(streams);
        let items = DPPlan::new_leaf(2, 10.0).unwrap();
        let (half, _) = join(&items, &filtered, 0.5);
        let (eighth, _) = join(&items, &filtered, 0.125);
        assert!((half - join(&items, &filtered, 1.0).0).abs() < 1e-6);
        assert!(eighth < half);

        // Unpriced, the bounds change nothing.
        let unpriced = CostModel::new(&JoinReorderOptions {
            scan_read_weight: 0.0,
            ..JoinReorderOptions::default()
        });
        assert_eq!(unpriced.scan(1_000_000.0, 1.0), 0.0);
    }

    #[test]
    fn a_scan_saved_below_a_probe_side_is_saved_whether_or_not_it_runs() {
        let model = CostModel::new(&JoinReorderOptions {
            scan_read_weight: 0.1,
            ..JoinReorderOptions::default()
        });
        let scan = model.scan(1_000_000.0, 1.0);
        let sales = DPPlan::new_leaf(0, 1_000_000.0).unwrap();
        let dates = DPPlan::new_leaf(1, 10.0).unwrap();
        let filter = |relation, read| {
            Some(ProbeFilter {
                relation,
                kept: 1.0,
                rows: 1_000_000.0,
                keys: 1,
                read,
                scan,
            })
        };
        // The dates read a quarter of the sales, or all of them.
        let dated = |read| {
            let (cost, streams) = model.join(
                &dates,
                &sales,
                rows(1_000_000.0),
                filter(0, read),
                COLLECTED,
                false,
            );
            DPPlan::new_join(
                JoinSet::new_singleton(1).unwrap(),
                JoinSet::new_singleton(0).unwrap(),
                vec![0],
                cost,
                1_000_000.0,
            )
            .with_streams(streams)
        };
        let (quarter, whole) = (dated(0.25), dated(1.0));
        assert!((quarter.unread() - 75_000.0).abs() < 1e-6);
        assert_eq!(whole.unread(), 0.0);
        assert!((quarter.work() - whole.work()).abs() < 1e-6);
        // An item expected to hold half a row builds above: the probe side runs at most half
        // the time, but its scan saves what it saves in any case, unscaled and unclamped.
        let item = DPPlan::new_leaf(2, 0.5).unwrap();
        let above = |probe: &DPPlan| {
            model
                .join(&item, probe, rows(0.5), filter(0, 1.0), COLLECTED, true)
                .0
        };
        let saved = above(&whole) - above(&quarter);
        assert!((saved - 75_000.0).abs() < 1e-6, "{saved}");
        // Joined above the item, the dates' filter saves the same scan.
        let (item_first, streams) =
            model.join(&item, &sales, rows(0.5), filter(0, 1.0), COLLECTED, true);
        let items = DPPlan::new_join(
            JoinSet::new_singleton(2).unwrap(),
            JoinSet::new_singleton(0).unwrap(),
            vec![1],
            item_first,
            0.5,
        )
        .with_streams(streams);
        let dates_above = |read| {
            model
                .join(&dates, &items, rows(0.5), filter(0, read), COLLECTED, false)
                .0
        };
        let saved = dates_above(1.0) - dates_above(0.25);
        assert!((saved - 75_000.0).abs() < 1e-6, "{saved}");
    }
}
