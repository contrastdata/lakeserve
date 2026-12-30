//! Match by the engine's exact data and expression identities. A covering
//! aggregate is a stricter, separately gated rule. It never merges states,
//! combines totals, changes a scan, or invents an absent group.

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::EmissionType;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::fingerprint::{NodeFingerprint, PlanFingerprints};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::scan::{
    is_scoped_store_url, parquet_scan, scan_table, unit_bounds,
};
use lakeserve_common_datafusion::statistics::Estimates;

use super::*;
use crate::kept_rows::write_layout;
use crate::reuse::session_fingerprints;

// A limit can leave a partition unread. Require a full sort between it
// and the aggregate. The whitelist also excludes write and analysis roots.
pub(super) fn boundary(mut node: &Plan) -> Option<&Plan> {
    let mut cuts = false;
    for _ in 0..32 {
        if node.is::<AggregateExec>() {
            return (!cuts
                && node.pipeline_behavior() == EmissionType::Final
                && !node.boundedness().is_unbounded())
            .then_some(node);
        }
        if node.is::<GlobalLimitExec>() || node.is::<LocalLimitExec>() {
            cuts = true;
        } else if node.is::<SortExec>() {
            cuts = false;
        } else if !(node.is::<ProjectionExec>()
            || node.is::<FilterExec>()
            || node.is::<SortPreservingMergeExec>()
            || node.is::<CoalescePartitionsExec>())
        {
            return None;
        }
        node = *node.children().first()?;
    }
    None
}

pub(super) struct Shape {
    pub(super) exact: Fingerprint,
    schema: SchemaRef,
    pub(super) partitions: usize,
    pub(super) bytes: usize,
    pub(super) observe: bool,
    family: Option<Family>,
}

struct Family {
    base: Fingerprint,
    groups: usize,
    measures: Vec<Fingerprint>,
    range: Option<Range>,
}

#[derive(Clone)]
struct Range {
    key: usize,
    op: Operator,
    value: ScalarValue,
}

#[derive(Default)]
pub(super) struct Mapping {
    pub(super) project: Option<Vec<usize>>,
    pub(super) filter: Option<Arc<dyn PhysicalExpr>>,
}

impl Shape {
    pub(super) fn of(
        node: &Plan,
        config: &SessionConfig,
        user: &str,
        background: bool,
        bytes: usize,
        mode: InflightMode,
    ) -> Option<Self> {
        let agg = node.downcast_ref::<AggregateExec>()?;
        let partitions = node.output_partitioning().partition_count();
        if bytes < 4096
            || !(1..=128).contains(&partitions)
            || node.schema().fields().len() > 64
            || agg.limit_options().is_some()
        {
            return None;
        }
        // Reject tiny, branched and unversioned inputs before walking
        // the whole plan to compute its fingerprint and physical layout.
        let mut input = agg.input();
        let table = loop {
            if let Some((scan, _)) = parquet_scan(input) {
                if is_scoped_store_url(&scan.object_store_url) {
                    return None;
                }
                let table = scan_table(scan)?;
                if table.rows.is_some_and(|n| n < 65_536) {
                    return None;
                }
                break table;
            }
            let children = input.children();
            let [next] = children.as_slice() else {
                return None;
            };
            input = next;
        };
        // With row and join-build reuse off, use the same cached options
        // salt as other reuse paths. Keep node fingerprints local to this
        // attempt so the family check can reuse the walk below.
        let fingerprints = config
            .get_extension::<PlanFingerprints>()
            .unwrap_or_else(|| Arc::new(session_fingerprints(config)));
        let digest = fingerprints.of(node);
        if digest.partial || digest.any_valid {
            return None;
        }
        let digest = digest.fingerprint.ok()?;
        let mut common = Fingerprinter::part();
        common.write_str(user);
        common.write_bool(background);
        common.write_usize(config.target_partitions());
        common.write_usize(config.batch_size());
        common.write_usize(bytes);
        write_layout(&mut common, node.as_ref()).ok()?;
        // Match the Iceberg snapshot even if it reused the same files.
        common.write_hash(table);
        let common = common.finish();
        let schema = node.schema();
        let mut exact = Fingerprinter::part();
        exact.write_fingerprint(&common);
        exact.write_fingerprint(&digest);
        exact.write_schema(&schema);
        let family = if matches!(mode, InflightMode::Compatible | InflightMode::Observe) {
            Family::of(node, agg, common, &fingerprints)
        } else {
            None
        };
        Some(Self {
            exact: exact.finish(),
            schema,
            partitions,
            bytes,
            observe: mode == InflightMode::Observe,
            family,
        })
    }

    pub(super) fn fits(&self, node: &Plan, config: &SessionConfig) -> bool {
        let width = self
            .schema
            .fields()
            .iter()
            .map(|f| f.data_type().primitive_width().unwrap_or(24))
            .sum::<usize>();
        // Logical widths omit validity, allocation rounding and backing
        // buffers held by sliced Arrow arrays. Leave half the budget for
        // these and for estimation error. The capture checks actual bytes.
        let estimates = Estimates::of_session(config);
        if estimates
            .rows(node)
            .is_some_and(|n| n.saturating_mul(width) > self.bytes / 2)
            || estimates.bytes(node).is_some_and(|n| n > self.bytes / 2)
        {
            INFLIGHT.oversized.fetch_add(1, Relaxed);
            return false;
        }
        true
    }

    pub(super) fn covers(&self, reader: &Self) -> Option<Mapping> {
        if self.partitions != reader.partitions {
            return None;
        }
        if self.exact == reader.exact && self.schema == reader.schema {
            return Some(Mapping::default());
        }
        let producer = self.family.as_ref()?;
        let request = reader.family.as_ref()?;
        if producer.base != request.base || producer.groups != request.groups {
            return None;
        }
        let filter = match (&producer.range, &request.range) {
            (None, None) => None,
            (Some(a), Some(b)) if a.covers(b) && a.value == b.value => None,
            (Some(a), Some(b)) if a.covers(b) => {
                if reader
                    .schema
                    .fields()
                    .iter()
                    .any(|f| f.data_type().primitive_width().is_none())
                {
                    return None;
                }
                let key = reader.schema.field(b.key);
                Some(Arc::new(BinaryExpr::new(
                    Arc::new(Column::new(key.name(), b.key)),
                    b.op,
                    Arc::new(Literal::new(b.value.clone())),
                )) as Arc<dyn PhysicalExpr>)
            }
            _ => return None,
        };
        let mut columns: Vec<_> = (0..producer.groups).collect();
        for key in &request.measures {
            // Never amplify the reader's materialized footprint by
            // projecting a column more times than it appeared in the input.
            let source = producer.groups + producer.measures.iter().position(|k| k == key)?;
            if columns.contains(&source) {
                return None;
            }
            columns.push(source);
        }
        if self
            .schema
            .project(&columns)
            .ok()?
            .ne(reader.schema.as_ref())
        {
            return None;
        }
        let projected = !columns.iter().copied().eq(0..self.schema.fields().len());
        Some(Mapping {
            project: projected.then_some(columns),
            filter,
        })
    }
}

impl Family {
    fn of(
        node: &Plan,
        agg: &AggregateExec,
        common: Fingerprint,
        fingerprints: &PlanFingerprints,
    ) -> Option<Self> {
        let groups = agg.group_expr().expr().len();
        if node.output_ordering().is_some()
            || agg.aggr_expr().is_empty()
            || node.schema().fields().len() != groups + agg.aggr_expr().len()
        {
            return None;
        }
        if let Partitioning::Hash(exprs, _) = node.output_partitioning()
            && !exprs.iter().all(|expr| {
                expr.downcast_ref::<Column>()
                    .is_some_and(|c| c.index() < groups)
            })
        {
            return None;
        }
        let mut base = Fingerprinter::part();
        base.write_fingerprint(&common);
        let mut keys: Vec<_> = agg
            .aggr_expr()
            .iter()
            .map(|_| Fingerprinter::part())
            .collect();
        // Match both the partial state builder and its finalizer. Ignore only
        // exchanges that the engine proves pass exactly those states through.
        let mut stage = agg;
        loop {
            if !stage.group_expr().is_single()
                || !stage.group_expr().null_expr().is_empty()
                || stage.limit_options().is_some()
                || !stage.dynamic_expressions_produced().is_empty()
                || stage.aggr_expr().len() != keys.len()
                || stage.filter_expr().len() != keys.len()
            {
                return None;
            }
            base.write_hash(&std::mem::discriminant(stage.mode()));
            base.write_usize(stage.group_expr().expr().len());
            base.write_hash(stage.group_expr().groups());
            for (expr, name) in stage.group_expr().expr() {
                base.write_expr(expr).ok()?;
                base.write_str(name);
            }
            for ((key, measure), filter) in keys
                .iter_mut()
                .zip(stage.aggr_expr())
                .zip(stage.filter_expr())
            {
                if !measure.fingerprint(key).ok()? {
                    return None;
                }
                key.write_bool(filter.is_some());
                if let Some(filter) = filter {
                    key.write_expr(filter).ok()?;
                }
            }
            match stage.mode() {
                AggregateMode::Single
                | AggregateMode::SinglePartitioned
                | AggregateMode::Partial => break,
                AggregateMode::Final | AggregateMode::FinalPartitioned => {
                    let mut input = stage.input();
                    while !input.is::<AggregateExec>() {
                        if !matches!(
                            input.fingerprint(&mut Fingerprinter::part()),
                            Ok(NodeFingerprint::Transparent)
                        ) {
                            return None;
                        }
                        let children = input.children();
                        let [next] = children.as_slice() else {
                            return None;
                        };
                        input = next;
                    }
                    stage = input.downcast_ref::<AggregateExec>()?;
                    if *stage.mode() != AggregateMode::Partial
                        || stage.group_expr().expr().len() != groups
                    {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        // Each final key must still refer to the same partial key position.
        if !std::ptr::eq(stage, agg)
            && !agg
                .group_expr()
                .expr()
                .iter()
                .enumerate()
                .all(|(i, (e, _))| e.downcast_ref::<Column>().is_some_and(|c| c.index() == i))
        {
            return None;
        }
        let input = stage.input();
        let (source, range) = match Range::of(stage) {
            Some((source, range)) => (source, Some(range)),
            None => (Arc::clone(input), None),
        };
        let raw = fingerprints.of(&source);
        if raw.any_valid || raw.partial {
            return None;
        }
        base.write_fingerprint(&raw.fingerprint.ok()?);
        base.write_schema(&input.schema());
        base.write_bool(range.is_some());
        Some(Self {
            base: base.finish(),
            groups,
            range,
            measures: keys.into_iter().map(Fingerprinter::finish).collect(),
        })
    }
}

impl Range {
    // Only comparisons on an actual grouping column commute with this
    // aggregate. The normalized scan is fingerprinted, never executed.
    // Its files, selected row groups, snapshot, access scope, projection,
    // and all other scan parameters must still match.
    fn of(stage: &AggregateExec) -> Option<(Plan, Self)> {
        let (scan, parquet) = parquet_scan(stage.input())?;
        if scan.limit.is_some() {
            return None;
        }
        let predicate = scan.file_source.filter()?;
        if scan.file_source.exact_filter()?.as_ref() != predicate.as_ref() {
            return None;
        }
        let cmp = predicate.downcast_ref::<BinaryExpr>()?;
        let column = cmp.left().downcast_ref::<Column>()?;
        let op = *cmp.op();
        if !matches!(
            op,
            Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
        ) {
            return None;
        }
        let value = cmp.right().downcast_ref::<Literal>()?.value();
        let ty = value.data_type();
        if value.is_null()
            || !(ty.is_integer() || matches!(ty, DataType::Date32 | DataType::Date64))
            || scan.file_schema().fields().get(column.index())?.data_type() != &ty
        {
            return None;
        }
        // Avoid attaching a narrow or well-clustered read to a much
        // broader one. Use existing metadata only. Every scanned unit
        // must still span at least half of its original key range.
        for unit in scan.file_groups.iter().flat_map(|g| g.iter()) {
            let (low, high) = unit_bounds(unit, column.index())?;
            let width = high.distance_u64(low)? as u128;
            let retained = match op {
                Operator::Gt | Operator::GtEq if value < high => {
                    high.distance_u64(if low > value { low } else { value })?
                }
                Operator::Lt | Operator::LtEq if value > low => {
                    low.distance_u64(if high < value { high } else { value })?
                }
                _ => return None,
            };
            if width == 0 || (retained as u128) * 2 < width {
                return None;
            }
        }
        let projection = scan.file_source.projection()?;
        let key = stage.group_expr().expr().iter().position(|(expr, _)| {
            let Some(key) = expr.downcast_ref::<Column>() else {
                return false;
            };
            projection
                .iter()
                .nth(key.index())
                .and_then(|p| p.expr.downcast_ref::<Column>())
                .is_some_and(|c| c.index() == column.index())
        })?;
        let mut normalized = scan.clone();
        normalized.file_source = Arc::new(
            parquet.with_predicate(Arc::new(Literal::new(ScalarValue::Boolean(Some(true))))),
        );
        Some((
            DataSourceExec::from_data_source(normalized),
            Self {
                key,
                op,
                value: value.clone(),
            },
        ))
    }

    fn covers(&self, other: &Self) -> bool {
        self.key == other.key
            && self.op == other.op
            && self.value.data_type() == other.value.data_type()
            && match self.op {
                Operator::Gt | Operator::GtEq => self.value <= other.value,
                Operator::Lt | Operator::LtEq => self.value >= other.value,
                _ => false,
            }
    }
}

#[cfg(test)]
pub(super) fn fixture(id: u8, parts: usize, bytes: usize) -> Shape {
    Shape {
        exact: Fingerprint::from_bytes([id; 16]),
        schema: crate::test_source::schema(),
        partitions: parts,
        bytes,
        observe: false,
        family: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(clippy::unwrap_used)]
    fn covering_measures_must_be_present_once_with_matching_types() {
        use datafusion::arrow::datatypes::{Field, Schema};
        let digest = |n| Fingerprint::from_bytes([n; 16]);
        let make = |id, columns: &[u8]| {
            let mut fields = vec![Field::new("k", DataType::Int64, true)];
            fields.extend(
                columns
                    .iter()
                    .map(|n| Field::new(format!("c{n}"), DataType::Int64, true)),
            );
            Shape {
                schema: Arc::new(Schema::new(fields)),
                family: Some(Family {
                    base: digest(42),
                    groups: 1,
                    measures: columns.iter().copied().map(digest).collect(),
                    range: None,
                }),
                ..fixture(id, 2, 4096)
            }
        };
        let wide = make(1, &[10, 20, 30]);
        let subset = make(2, &[30, 10]);
        assert_eq!(wide.covers(&subset).unwrap().project, Some(vec![0, 3, 1]));
        assert!(subset.covers(&wide).is_none());
        assert!(wide.covers(&make(3, &[10, 10])).is_none());
        let mut wrong_type = make(4, &[10]);
        wrong_type.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("c10", DataType::Float64, true),
        ]));
        assert!(wide.covers(&wrong_type).is_none());
        let mut different_input = make(5, &[10]);
        different_input.family.as_mut().unwrap().base = digest(43);
        assert!(wide.covers(&different_input).is_none());
    }

    #[test]
    fn coverage_requires_the_same_comparison_type_and_group() {
        let bound = |op, v| Range {
            key: 0,
            op,
            value: ScalarValue::Int64(Some(v)),
        };
        for op in [Operator::Gt, Operator::GtEq, Operator::Lt, Operator::LtEq] {
            for a in [-1, 0, 1, i64::MIN, i64::MAX] {
                for b in [-1, 0, 1, i64::MIN, i64::MAX] {
                    let (left, right) = (bound(op, a), bound(op, b));
                    let ascending = matches!(op, Operator::Gt | Operator::GtEq);
                    assert_eq!(left.covers(&right), if ascending { a <= b } else { a >= b });
                    assert!(!left.covers(&Range {
                        key: 1,
                        ..right.clone()
                    }));
                    assert!(!left.covers(&Range {
                        value: ScalarValue::Int32(Some(1)),
                        ..right
                    }));
                    assert!(!left.covers(&bound(Operator::Eq, b)));
                }
            }
        }
    }
}
