//! The predicates of scans that a join's keys can narrow: Parquet scans, and those of an embedding
//! server that take predicates ([`DistributedScan::predicates`]).
//!
//! The planner and the workers reach a scan's dynamic filters only through [`FilteredScan`], so
//! that a runtime filter finds, waits for and fills every kind of scan alike.

use std::sync::Arc;

use datafusion::common::{Result, internal_err};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_expr::utils::conjunction;
use datafusion::physical_expr::{PhysicalExprRef, split_conjunction};
use datafusion::physical_plan::ExecutionPlan;
use lakeserve_common_datafusion::scan::parquet_scan;

use crate::extension::{DistributedScan, ExecutionCodecs, ExecutionPlacement};

/// A leaf that reads less by its predicate.
pub(crate) enum FilteredScan<'a> {
    Parquet(&'a FileScanConfig, &'a ParquetSource),
    /// A scan of an embedding server, and its conjuncts.
    Extension(
        &'a Arc<dyn ExecutionPlan>,
        &'a dyn DistributedScan,
        &'a [PhysicalExprRef],
    ),
}

impl<'a> FilteredScan<'a> {
    /// `node` as such a scan, if it is one.
    pub(crate) fn of(node: &'a Arc<dyn ExecutionPlan>, codecs: &ExecutionCodecs) -> Option<Self> {
        if let Some((config, source)) = parquet_scan(node) {
            return Some(Self::Parquet(config, source));
        }
        match codecs.placement(node.as_ref())? {
            ExecutionPlacement::Scan(scan) => Some(Self::Extension(node, scan, scan.predicates()?)),
            ExecutionPlacement::PerPartition => None,
        }
    }

    /// The conjuncts of its predicate.
    pub(crate) fn conjuncts(&self) -> Vec<PhysicalExprRef> {
        match self {
            Self::Parquet(_, source) => source.filter().map_or(vec![], |predicate| {
                split_conjunction(&predicate).into_iter().cloned().collect()
            }),
            Self::Extension(_, _, conjuncts) => conjuncts.to_vec(),
        }
    }

    /// The same scan with `conjuncts` for its predicate.
    pub(crate) fn with_conjuncts(
        &self,
        conjuncts: Vec<PhysicalExprRef>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match self {
            Self::Parquet(config, source) => {
                let predicate = match conjuncts.is_empty() {
                    true => lit(true),
                    false => conjunction(conjuncts),
                };
                let config = FileScanConfigBuilder::from((*config).clone())
                    .with_source(Arc::new(source.with_predicate(predicate)))
                    .build();
                Ok(DataSourceExec::from_data_source(config))
            }
            Self::Extension(node, scan, _) => with_predicates(node.as_ref(), *scan, conjuncts),
        }
    }

    /// The ids of the dynamic filters among its conjuncts.
    pub(crate) fn dynamic_filters(&self) -> Vec<u64> {
        self.conjuncts()
            .iter()
            .filter(|expr| expr.is::<DynamicFilterPhysicalExpr>())
            .filter_map(|expr| expr.expression_id())
            .collect()
    }

    /// `columns` of the scan's output as its predicate reads them: those that a Parquet scan's
    /// projection outputs as they are in the table, and any of another scan's.
    pub(crate) fn predicate_columns(&self, columns: &[usize]) -> Option<Vec<PhysicalExprRef>> {
        match self {
            Self::Parquet(_, source) => {
                let projection = source.projection()?;
                columns
                    .iter()
                    .map(|&c| {
                        let expr = &projection.iter().nth(c)?.expr;
                        expr.is::<Column>().then(|| Arc::clone(expr))
                    })
                    .collect()
            }
            Self::Extension(node, ..) => {
                let schema = node.schema();
                columns
                    .iter()
                    .map(|&c| {
                        let field = schema.fields().get(c)?;
                        Some(Arc::new(Column::new(field.name(), c)) as PhysicalExprRef)
                    })
                    .collect()
            }
        }
    }
}

/// `scan`, which is `node`, with `conjuncts` for its predicate and nothing else changed.
pub(crate) fn with_predicates(
    node: &dyn ExecutionPlan,
    scan: &dyn DistributedScan,
    conjuncts: Vec<PhysicalExprRef>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let filtered = scan.with_predicates(conjuncts)?;
    if filtered.name() != node.name()
        || filtered.schema() != node.schema()
        || filtered.properties().partitioning.partition_count()
            != node.properties().partitioning.partition_count()
    {
        return internal_err!("{} changed with its predicates", node.name());
    }
    Ok(filtered)
}
