//! What tells a plan's runs apart from other plans' for what memory they need: a walk of the
//! physical plan's structure, not of its display.
//!
//! Each node counts with its name, its output schema and its children in order, and the operators
//! that hold expressions with them: filters, projections, aggregates, joins, sorts, windows,
//! limits and hash repartitions. A scan counts with its table (the Iceberg table's identity, or
//! the directory its files are in), its file type, its output and its predicate, and never with
//! its files, their byte ranges or statistics: a table that commits new files keeps its plans'
//! keys. Two keys come of one walk: [`PlanKeys::exact`] with every literal, and
//! [`PlanKeys::shape`] with each literal replaced by its type, an `IN` list by its type alone,
//! each value computed as the query runs (a scalar subquery's, a dynamic filter's) by its type,
//! and no column or field name, which may spell a literal: a dashboard's query keeps its shape
//! whatever its filters' values. A directory of Hive partitions (`key=value`) counts as the
//! table's directory, so a scan that pruned partitions keeps its keys.

use std::fmt::{Display, Write};
use std::hash::Hasher;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, Literal,
};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use lakeserve_common_datafusion::scan::scan_table;
use twox_hash::XxHash3_64;

/// Where a plan runs, which changes what it needs where: whole here, whole on one worker, or in
/// stages on several workers below what stays here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum PlacementKind {
    Local,
    SingleWorker,
    FanOut,
}

/// The two keys of a plan where it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PlanKeys {
    /// The plan with its literals.
    pub(crate) exact: u64,
    /// The plan with each literal's type in place of its value.
    pub(crate) shape: u64,
}

impl PlanKeys {
    /// The keys of `plan` running as `placement` says.
    pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, placement: PlacementKind) -> Self {
        let mut keys = Walk::default();
        keys.both(&[placement as u8]);
        keys.plan(plan);
        Self {
            exact: keys.exact.finish(),
            shape: keys.shape.finish(),
        }
    }
}

/// Both keys as the walk writes them.
#[derive(Default)]
struct Walk {
    exact: XxHash3_64,
    shape: XxHash3_64,
}

/// Hashes text as it is written, as it would be hashed whole.
struct Hashed<'a>(&'a mut XxHash3_64);

impl Write for Hashed<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.0.write(text.as_bytes());
        Ok(())
    }
}

/// Writes the display of `value` to `hasher`.
fn hash_display(hasher: &mut XxHash3_64, value: &impl Display) {
    // Writing to a hasher does not fail, and a display that does ends there, as text would.
    let _ = write!(Hashed(hasher), "{value}");
}

impl Walk {
    fn both(&mut self, bytes: &[u8]) {
        self.exact.write(bytes);
        self.shape.write(bytes);
    }

    fn text(&mut self, text: &str) {
        self.both(&(text.len() as u64).to_le_bytes());
        self.both(text.as_bytes());
    }

    /// A number the exact key counts, and the shape key only as there or not.
    fn number(&mut self, number: Option<usize>) {
        self.shape.write_u8(u8::from(number.is_some()));
        self.exact.write_u64(number.map_or(u64::MAX, |n| n as u64));
    }

    fn plan(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        self.text(plan.name());
        self.schema(&plan.schema());
        self.number(plan.fetch());
        self.operator(plan);
        let children = plan.children();
        self.both(&(children.len() as u64).to_le_bytes());
        for child in children {
            self.plan(child);
        }
    }

    /// The names and types of `schema`'s fields; the shape key takes their types only.
    fn schema(&mut self, schema: &SchemaRef) {
        self.both(&(schema.fields().len() as u64).to_le_bytes());
        for field in schema.fields() {
            self.exact.write(field.name().as_bytes());
            self.exact.write_u8(0);
            hash_display(&mut self.exact, field.data_type());
            hash_display(&mut self.shape, field.data_type());
            self.both(&[u8::from(field.is_nullable())]);
        }
    }

    fn expr(&mut self, expr: &Arc<dyn PhysicalExpr>) {
        hash_display(&mut self.exact, expr);
        self.exact.write_u8(0);
        match expr.downcast_ref::<Column>() {
            // Most expressions are a column alone, whose shape needs no rewriting.
            Some(column) => hash_display(&mut self.shape, &Column::new("", column.index())),
            None => self.shape.write(shape_of(expr).as_bytes()),
        }
        self.shape.write_u8(0);
    }

    fn exprs<'a>(&mut self, exprs: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>) {
        let mut count = 0u64;
        for expr in exprs {
            self.expr(expr);
            count += 1;
        }
        self.both(&count.to_le_bytes());
    }

    fn sort(&mut self, ordering: &[PhysicalSortExpr]) {
        for sort in ordering {
            self.expr(&sort.expr);
            self.text(&format!("{:?}", sort.options));
        }
        self.both(&(ordering.len() as u64).to_le_bytes());
    }

    fn join_filter(&mut self, filter: Option<&JoinFilter>) {
        match filter {
            Some(filter) => self.expr(filter.expression()),
            None => self.both(&[0]),
        }
    }

    /// What an operator holds beyond its name, schema and children.
    fn operator(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
            if let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() {
                self.scan(config);
            }
        } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
            self.expr(filter.predicate());
            self.text(&format!("{:?}", filter.projection()));
        } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            self.exprs(projection.expr().iter().map(|e| &e.expr));
        } else if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
            self.text(&format!("{:?}", aggregate.mode()));
            let groups = aggregate.group_expr();
            self.exprs(groups.expr().iter().map(|(expr, _)| expr));
            self.text(&format!("{:?}", groups.groups()));
            for function in aggregate.aggr_expr() {
                self.text(function.fun().name());
                self.both(&[
                    u8::from(function.is_distinct()),
                    u8::from(function.ignore_nulls()),
                ]);
                self.exprs(function.expressions().iter());
                self.sort(function.order_bys());
            }
            for filter in aggregate.filter_expr() {
                match filter {
                    Some(filter) => self.expr(filter),
                    None => self.both(&[0]),
                }
            }
        } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            self.text(&format!(
                "{:?} {:?}",
                join.join_type(),
                join.partition_mode()
            ));
            self.exprs(join.on().iter().flat_map(|(left, right)| [left, right]));
            self.join_filter(join.filter());
        } else if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
            self.text(&format!("{:?}", join.join_type()));
            self.exprs(join.on().iter().flat_map(|(left, right)| [left, right]));
            self.join_filter(join.filter().as_ref());
        } else if let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() {
            self.text(&format!("{:?}", join.join_type()));
            self.join_filter(join.filter());
        } else if let Some(sort) = plan.downcast_ref::<SortExec>() {
            self.sort(sort.expr());
        } else if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
            self.sort(merge.expr());
        } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
            self.windows(window.window_expr());
        } else if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
            self.windows(window.window_expr());
        } else if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
            self.number(Some(limit.skip()));
        } else if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
            // How it partitions, and not into how many partitions, which follows the cores.
            match repartition.partitioning() {
                Partitioning::Hash(exprs, _) => {
                    self.both(&[1]);
                    self.exprs(exprs.iter());
                }
                _ => self.both(&[0]),
            }
        }
    }

    fn windows(&mut self, windows: &[Arc<dyn datafusion::physical_plan::WindowExpr>]) {
        for window in windows {
            self.exprs(window.expressions().iter());
            self.exprs(window.partition_by().iter());
            self.sort(window.order_by());
            let frame = window.get_window_frame();
            self.shape.write(format!("{:?}", frame.units).as_bytes());
            self.exact.write(format!("{frame:?}").as_bytes());
        }
        self.both(&(windows.len() as u64).to_le_bytes());
    }

    /// The table a scan reads, not its files: the Iceberg table's identity, or the directory that
    /// holds its files.
    fn scan(&mut self, config: &FileScanConfig) {
        match scan_table(config) {
            Some(table) => self.text(&table.table),
            None => {
                self.text(config.object_store_url.as_str());
                self.text(common_directory(config));
            }
        }
        self.text(config.file_source().file_type());
        match config.file_source().filter() {
            Some(predicate) => self.expr(&predicate),
            None => self.both(&[0]),
        }
        self.number(config.limit);
    }
}

/// The longest directory that holds every file of a scan, above any of Hive partitions
/// (`key=value`), or the empty path if it has none.
fn common_directory(config: &FileScanConfig) -> &str {
    let mut files = config.file_groups.iter().flat_map(FileGroup::iter);
    let Some(first) = files.next() else {
        return "";
    };
    let first = first.object_meta.location.as_ref();
    let mut common = first.rfind('/').map_or("", |end| &first[..end]);
    for file in files {
        let location = file.object_meta.location.as_ref();
        while !(location.starts_with(common)
            && location.as_bytes().get(common.len()) == Some(&b'/'))
        {
            match common.rfind('/') {
                Some(end) => common = &common[..end],
                None => return "",
            }
        }
    }
    loop {
        let (parent, last) = common.rsplit_once('/').unwrap_or(("", common));
        if !last.contains('=') {
            return common;
        }
        common = parent;
    }
}

/// `expr` with each literal and each value computed as the query runs in place of its type, an
/// `IN` list by its type alone, and each column by its place alone, as text.
fn shape_of(expr: &Arc<dyn PhysicalExpr>) -> String {
    let placeholder = |text: String| Arc::new(Column::new(&text, 0)) as Arc<dyn PhysicalExpr>;
    let masked = Arc::clone(expr).transform_up(|node| {
        // Their display shows the value they hold, once computed.
        if node.is::<ScalarSubqueryExpr>() || node.is::<DynamicFilterPhysicalExpr>() {
            let data_type = node
                .return_field(&Schema::empty())
                .map(|field| field.data_type().to_string())
                .unwrap_or_default();
            return Ok(Transformed::yes(placeholder(format!(
                "\0value {data_type}"
            ))));
        }
        if let Some(literal) = node.downcast_ref::<Literal>() {
            let data_type = literal.value().data_type();
            return Ok(Transformed::yes(placeholder(format!(
                "\0literal {data_type}"
            ))));
        }
        if let Some(column) = node.downcast_ref::<Column>() {
            return Ok(Transformed::yes(
                Arc::new(Column::new("", column.index())) as Arc<dyn PhysicalExpr>
            ));
        }
        if let Some(list) = node.downcast_ref::<InListExpr>() {
            let data_type = list
                .list()
                .first()
                .map(|item| format!("{item}"))
                .unwrap_or_default();
            let negated = if list.negated() { "not in" } else { "in" };
            return Ok(Transformed::yes(Arc::new(BinaryExpr::new(
                Arc::clone(list.expr()),
                Operator::Eq,
                placeholder(format!("\0{negated} {data_type}")),
            ))));
        }
        Ok(Transformed::no(node))
    });
    match masked {
        Ok(masked) => format!("{}", masked.data),
        // An expression that cannot be rebuilt keeps its literals: the shape is then the plan's.
        Err(_) => format!("{expr}"),
    }
}

/// Whether `plan` holds state in proportion to what it reads: a grouped aggregate or one that
/// keeps its input, a hash join, a nested loop or cross join, a sort without a limit or a window
/// over unbounded partitions. A plan without one streams its rows through little memory.
pub(crate) fn holds_state(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut holds = false;
    let _ = plan.apply(|node| {
        holds = if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
            !aggregate.group_expr().is_empty() || keeps_input(aggregate)
        } else if let Some(sort) = node.downcast_ref::<SortExec>() {
            sort.fetch().is_none()
        } else {
            node.is::<HashJoinExec>()
                || node.is::<NestedLoopJoinExec>()
                || node.is::<CrossJoinExec>()
                || node.is::<WindowAggExec>()
        };
        Ok(if holds {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    holds
}

/// Whether one of `aggregate`'s functions keeps what it aggregates, or its distinct values.
pub(crate) fn keeps_input(aggregate: &AggregateExec) -> bool {
    /// Aggregates that keep what they aggregate.
    const KEEPING: [&str; 8] = [
        "array_agg",
        "string_agg",
        "median",
        "percentile_cont",
        "percentile_disc",
        "collect_list",
        "collect_set",
        "mode",
    ];
    aggregate.aggr_expr().iter().any(|function| {
        function.is_distinct()
            || KEEPING.contains(&function.fun().name().to_ascii_lowercase().as_str())
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_expr::expressions::{binary, col, in_list, lit};
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use lakeserve_common_datafusion::scan::ScanTable;

    use super::*;

    /// The files `names` of the table at `table`, which belong to the Iceberg table `iceberg` if
    /// given.
    fn files(table: &str, names: &[&str], iceberg: Option<&str>) -> Vec<PartitionedFile> {
        names
            .iter()
            .map(|name| {
                let mut file =
                    PartitionedFile::new(format!("{table}/data/{name}.parquet"), 1 << 20);
                if let Some(iceberg) = iceberg {
                    file.extensions.insert(ScanTable {
                        table: Arc::from(iceberg),
                        snapshot: names.len() as i64,
                        rows: Some(names.len() as u64),
                    });
                }
                file
            })
            .collect()
    }

    /// A Parquet scan of columns `a` and `b` of `files`.
    fn scan_of(files: Vec<PartitionedFile>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let source = ParquetSource::new(schema);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_group(files.into_iter().collect())
                .build();
        DataSourceExec::from_data_source(config)
    }

    fn scan(table: &str, names: &[&str]) -> Arc<dyn ExecutionPlan> {
        scan_of(files(table, names, None))
    }

    fn filtered(input: Arc<dyn ExecutionPlan>, value: i64) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let predicate = binary(
            col("a", &schema).unwrap(),
            Operator::Gt,
            lit(value),
            &schema,
        );
        Arc::new(FilterExec::try_new(predicate.unwrap(), input).unwrap())
    }

    fn in_values(input: Arc<dyn ExecutionPlan>, values: &[i64]) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let list = values.iter().map(|value| lit(*value)).collect();
        let predicate = in_list(col("a", &schema).unwrap(), list, &false, &schema).unwrap();
        Arc::new(FilterExec::try_new(predicate, input).unwrap())
    }

    fn grouped(input: Arc<dyn ExecutionPlan>, column: &str) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        let group = (col(column, &schema).unwrap(), column.to_string());
        let groups = PhysicalGroupBy::new_single(vec![group]);
        Arc::new(
            AggregateExec::try_new(AggregateMode::Single, groups, vec![], vec![], input, schema)
                .unwrap(),
        )
    }

    fn keys(plan: &Arc<dyn ExecutionPlan>) -> PlanKeys {
        PlanKeys::of(plan, PlacementKind::Local)
    }

    /// Expressions are hashed as they are written, and a column's shape without rewriting it: the
    /// keys are those of the text.
    #[test]
    fn expressions_are_hashed_as_their_text() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let column = col("b", &schema).unwrap();
        let sum = binary(
            col("a", &schema).unwrap(),
            Operator::Plus,
            lit(7i64),
            &schema,
        )
        .unwrap();
        for expr in [column, sum] {
            let mut walk = Walk::default();
            walk.expr(&expr);
            let (mut exact, mut shape) = (XxHash3_64::default(), XxHash3_64::default());
            exact.write(format!("{expr}\0").as_bytes());
            shape.write(format!("{}\0", shape_of(&expr)).as_bytes());
            assert_eq!(walk.exact.finish(), exact.finish());
            assert_eq!(walk.shape.finish(), shape.finish());
        }
    }

    #[test]
    fn a_table_that_commits_new_files_keeps_its_plans_keys() {
        let before = filtered(scan("s3://lake/t", &["a", "b"]), 5);
        let after = filtered(scan("s3://lake/t", &["a", "b", "c", "d", "e", "f", "g"]), 5);
        assert_eq!(keys(&before), keys(&after));
        let compacted = grouped(scan("s3://lake/t", &["z"]), "a");
        assert_eq!(
            keys(&grouped(scan("s3://lake/t", &["a"]), "a")),
            keys(&compacted)
        );
        // An Iceberg table counts by its identity, whatever snapshot and files a scan reads.
        let iceberg = |names: &[&str]| keys(&scan_of(files("s3://lake/i", names, Some("uuid"))));
        assert_eq!(iceberg(&["a"]), iceberg(&["b", "c"]));
        let other = keys(&scan_of(files("s3://lake/i", &["a"], Some("other"))));
        assert_ne!(iceberg(&["a"]), other);
    }

    #[test]
    fn other_literals_keep_the_shape_and_change_the_exact_key() {
        let five = keys(&filtered(scan("s3://lake/t", &["a"]), 5));
        let six = keys(&filtered(scan("s3://lake/t", &["a"]), 6));
        assert_ne!(five.exact, six.exact);
        assert_eq!(five.shape, six.shape);
        // An IN list's length is not part of its shape.
        let two = keys(&in_values(scan("s3://lake/t", &["a"]), &[1, 2]));
        let three = keys(&in_values(scan("s3://lake/t", &["a"]), &[1, 2, 3]));
        assert_ne!(two.exact, three.exact);
        assert_eq!(two.shape, three.shape);
        assert_ne!(two.shape, five.shape);
        // A literal counts by its type.
        let shape = |value: ScalarValue| shape_of(&lit(value));
        assert_eq!(
            shape(ScalarValue::Int64(Some(1))),
            shape(ScalarValue::Int64(None))
        );
        assert_ne!(
            shape(ScalarValue::Int64(Some(1))),
            shape(ScalarValue::Int32(Some(1)))
        );
    }

    #[test]
    fn a_scalar_subquery_s_value_keeps_the_shape() {
        use datafusion::logical_expr::physical_planning_context::{
            ScalarSubqueryResults, SubqueryIndex,
        };

        let input = scan("s3://lake/t", &["a"]);
        let below = |value: Option<i64>| {
            let (results, index) = (ScalarSubqueryResults::new(1), SubqueryIndex::new(0));
            if let Some(value) = value {
                results.set(index, ScalarValue::Int64(Some(value))).unwrap();
            }
            let value = ScalarSubqueryExpr::new(DataType::Int64, true, index, results);
            let predicate = binary(
                col("a", &input.schema()).unwrap(),
                Operator::Lt,
                Arc::new(value),
                &input.schema(),
            );
            let filter = FilterExec::try_new(predicate.unwrap(), Arc::clone(&input)).unwrap();
            keys(&(Arc::new(filter) as Arc<dyn ExecutionPlan>))
        };
        let (pending, five, six) = (below(None), below(Some(5)), below(Some(6)));
        assert_ne!(five.exact, six.exact);
        assert_eq!(five.shape, six.shape);
        assert_eq!(pending.shape, five.shape);
        assert_ne!(five.shape, keys(&filtered(Arc::clone(&input), 5)).shape);
    }

    #[test]
    fn other_tables_groups_or_placements_change_both_keys() {
        let plan = grouped(scan("s3://lake/t", &["a"]), "a");
        let base = keys(&plan);
        for other in [
            grouped(scan("s3://lake/u", &["a"]), "a"),
            grouped(scan("s3://lake/t", &["a"]), "b"),
            scan("s3://lake/t", &["a"]),
        ] {
            let other = keys(&other);
            assert_ne!(base.exact, other.exact);
            assert_ne!(base.shape, other.shape);
        }
        let fanned = PlanKeys::of(&plan, PlacementKind::FanOut);
        assert_ne!(base.exact, fanned.exact);
        assert_ne!(base.shape, fanned.shape);
    }

    #[test]
    fn a_scan_s_files_count_by_the_directory_that_holds_them() {
        let directory = |paths: &[&str]| {
            let files = paths
                .iter()
                .map(|path| PartitionedFile::new(path.to_string(), 1))
                .collect();
            let plan = scan_of(files);
            let source = plan.downcast_ref::<DataSourceExec>().unwrap();
            let config = source
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap();
            common_directory(config).to_string()
        };
        assert_eq!(directory(&["t/d=1/a.parquet", "t/d=2/b.parquet"]), "t");
        // Partitions that pruning kept count as their table.
        assert_eq!(directory(&["t/d=1/a.parquet", "t/d=1/b.parquet"]), "t");
        assert_eq!(directory(&["t/d=1/h=2/a.parquet"]), "t");
        assert_eq!(directory(&["d=1/a.parquet"]), "");
        assert_eq!(directory(&["t/a.parquet", "u/b.parquet"]), "");
        assert_eq!(directory(&["tt/a.parquet", "t/b.parquet"]), "");
        assert_eq!(directory(&[]), "");
    }

    #[test]
    fn plans_that_stream_hold_no_state_and_grouped_ones_do() {
        let scan = scan("s3://lake/t", &["a"]);
        assert!(!holds_state(&scan));
        assert!(!holds_state(&filtered(Arc::clone(&scan), 1)));
        assert!(holds_state(&grouped(Arc::clone(&scan), "a")));
    }
}
