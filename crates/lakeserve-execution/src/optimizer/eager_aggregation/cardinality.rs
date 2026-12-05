//! Rows and distinct values of a logical plan's output, from the statistics of the tables it reads.

use std::collections::HashMap;

use datafusion::common::{Column, JoinType};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan};

use super::{kept_rows, source_statistics};

/// The rows a plan makes and the distinct values of its columns that come from table columns.
#[derive(Debug, Clone)]
pub(super) struct Cardinality {
    pub(super) rows: u64,
    distinct: HashMap<Column, u64>,
}

impl Cardinality {
    /// The cardinality of `plan`, if it reads tables with row counts through scans, filters,
    /// projections, aliases, sorts, inner equi-joins, semi and anti joins, and aggregates.
    pub(super) fn of(plan: &LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let statistics = source_statistics(&scan.source)?;
                let rows = kept_rows(*statistics.num_rows.get_value()? as u64, &scan.filters);
                let schema = scan.source.schema();
                let mut distinct = HashMap::new();
                for (qualifier, field) in scan.projected_schema.iter() {
                    let Ok(index) = schema.index_of(field.name()) else {
                        continue;
                    };
                    if let Some(&ndv) = statistics
                        .column_statistics
                        .get(index)
                        .and_then(|column| column.distinct_count.get_value())
                    {
                        distinct.insert(Column::new(qualifier.cloned(), field.name()), ndv as u64);
                    }
                }
                Some(Self { rows, distinct }.capped())
            }
            LogicalPlan::Filter(filter) => {
                let mut input = Self::of(&filter.input)?;
                // A condition the scan below already holds, as pushed down, counts once.
                let held: &[Expr] = match filter.input.as_ref() {
                    LogicalPlan::TableScan(scan) => &scan.filters,
                    _ => &[],
                };
                let conditions: Vec<Expr> = split_conjunction(&filter.predicate)
                    .into_iter()
                    .filter(|condition| {
                        !held
                            .iter()
                            .flat_map(|filter| split_conjunction(filter))
                            .any(|held| held == *condition)
                    })
                    .cloned()
                    .collect();
                input.rows = kept_rows(input.rows, &conditions);
                Some(input.capped())
            }
            LogicalPlan::Projection(projection) => {
                let input = Self::of(&projection.input)?;
                let mut distinct = HashMap::new();
                for (expr, (qualifier, field)) in
                    projection.expr.iter().zip(projection.schema.iter())
                {
                    let source = match expr {
                        Expr::Column(column) => column,
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::Column(column) => column,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    if let Some(&ndv) = input.distinct.get(source) {
                        distinct.insert(Column::new(qualifier.cloned(), field.name()), ndv);
                    }
                }
                Some(Self {
                    rows: input.rows,
                    distinct,
                })
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let input = Self::of(&alias.input)?;
                let distinct = alias
                    .input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(alias.schema.columns())
                    .filter_map(|(inner, outer)| Some((outer, *input.distinct.get(&inner)?)))
                    .collect();
                Some(Self {
                    rows: input.rows,
                    distinct,
                })
            }
            LogicalPlan::Sort(sort) => Self::of(&sort.input),
            LogicalPlan::Join(join) => {
                let left = Self::of(&join.left)?;
                let right = Self::of(&join.right)?;
                match join.join_type {
                    JoinType::Inner => {}
                    JoinType::LeftSemi | JoinType::LeftAnti => return Some(left),
                    JoinType::RightSemi | JoinType::RightAnti => return Some(right),
                    _ => return None,
                }
                // Each key's values on the side with fewer of them are taken to find a match.
                let mut rows = u128::from(left.rows) * u128::from(right.rows);
                for (l, r) in &join.on {
                    let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
                        return None;
                    };
                    let keys = left.distinct.get(l)?.max(right.distinct.get(r)?).max(&1);
                    rows /= u128::from(*keys);
                }
                let rows = u64::try_from(rows).unwrap_or(u64::MAX);
                let rows = match &join.filter {
                    Some(filter) => kept_rows(rows, std::slice::from_ref(filter)),
                    None => rows,
                };
                let mut distinct = left.distinct;
                distinct.extend(right.distinct);
                Some(Self { rows, distinct }.capped())
            }
            LogicalPlan::Aggregate(aggregate) => {
                let input = Self::of(&aggregate.input)?;
                let groups = aggregate
                    .group_expr
                    .iter()
                    .map(|expr| match expr {
                        Expr::Column(column) => Some(column.clone()),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?;
                let rows = input.distinct(&groups)?;
                let distinct = groups
                    .iter()
                    .zip(aggregate.schema.columns())
                    .filter_map(|(group, output)| Some((output, *input.distinct.get(group)?)))
                    .collect();
                Some(Self { rows, distinct })
            }
            _ => None,
        }
    }

    /// The distinct combinations of `columns`, if each has a distinct count, at most the rows.
    pub(super) fn distinct(&self, columns: &[Column]) -> Option<u64> {
        let product = columns.iter().try_fold(1u64, |product, column| {
            Some(product.saturating_mul((*self.distinct.get(column)?).max(1)))
        })?;
        Some(product.min(self.rows))
    }

    /// No column with more distinct values than rows.
    fn capped(mut self) -> Self {
        for ndv in self.distinct.values_mut() {
            *ndv = (*ndv).min(self.rows);
        }
        self
    }
}
