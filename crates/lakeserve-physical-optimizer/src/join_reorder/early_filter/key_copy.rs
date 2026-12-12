//! Project the copy of a dimension join down to the keys of a reduction. Projection pushdown
//! stops at a hash join with its own projection, leaving both scans to read the payload that
//! only the original join returns. Put the projections on its inputs, where the usual rules
//! can carry them down to the scans.

use datafusion::common::JoinSide;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::projection::{update_join_filter, update_join_on};

use super::*;

/// Only the keys are needed from this copy. Keep their original order and repeated keys.
pub(super) fn project(
    plan: &Arc<dyn ExecutionPlan>,
    keys: &[usize],
) -> Result<Arc<dyn ExecutionPlan>> {
    let narrowed = narrow_join(plan, keys)?;
    let input = narrowed.as_ref().unwrap_or(plan);
    let expr = keys.iter().enumerate().map(|(i, &key)| {
        let index = if narrowed.is_some() { i } else { key };
        ProjectionExpr::new(column(input, index), format!("__early_join_key_{i}"))
    });
    Ok(Arc::new(ProjectionExec::try_new(expr, Arc::clone(input))?))
}

fn narrow_join(
    plan: &Arc<dyn ExecutionPlan>,
    outputs: &[usize],
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(None);
    };
    if *join.join_type() != JoinType::Inner || !join.dynamic_expressions_produced().is_empty() {
        return Ok(None);
    }
    // Inner join output positions before its own projection address left then right.
    let width = join.left().schema().fields().len();
    let output = outputs
        .iter()
        .map(|&i| join.projection.as_ref().map_or(i, |p| p[i]))
        .collect::<Vec<_>>();
    let mut needed = output.clone();
    for (left, right) in join.on() {
        needed.extend(collect_columns(left).iter().map(Column::index));
        needed.extend(collect_columns(right).iter().map(|c| width + c.index()));
    }
    if let Some(filter) = join.filter() {
        for c in filter.column_indices() {
            needed.push(match c.side {
                JoinSide::Left => c.index,
                JoinSide::Right => width + c.index,
                JoinSide::None => return Ok(None),
            });
        }
    }
    needed.sort_unstable();
    needed.dedup();
    let split = needed.partition_point(|&i| i < width);
    if split == 0 || split == needed.len() {
        return Ok(None);
    }
    let columns = |input: &Arc<dyn ExecutionPlan>, indices: &[usize], offset: usize| {
        let schema = input.schema();
        indices
            .iter()
            .map(|&i| {
                let name = schema.field(i - offset).name();
                (Column::new(name, i - offset), name.clone())
            })
            .collect::<Vec<_>>()
    };
    let left = columns(join.left(), &needed[..split], 0);
    let right = columns(join.right(), &needed[split..], width);
    let Some(on) = update_join_on(&left, &right, join.on(), 0) else {
        return Ok(None);
    };
    let filter = if let Some(old) = join.filter() {
        let Some(filter) = update_join_filter(&left, &right, old, 0) else {
            return Ok(None);
        };
        Some(filter)
    } else {
        None
    };
    let Some(projection) = output
        .iter()
        .map(|i| needed.binary_search(i).ok())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    join.builder()
        .with_new_children(vec![child(join.left(), left)?, child(join.right(), right)?])?
        .with_on(on)
        .with_filter(filter)
        .with_projection(Some(projection))
        .reset_state()
        .build_exec()
        .map(Some)
}

/// Keep each input's columns in source order. A nested join can narrow its own inputs too.
fn child(
    input: &Arc<dyn ExecutionPlan>,
    fields: Vec<(Column, String)>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if fields.len() == input.schema().fields().len() {
        return Ok(Arc::clone(input));
    }
    let indices = fields.iter().map(|(c, _)| c.index()).collect::<Vec<_>>();
    if let Some(join) = narrow_join(input, &indices)? {
        return Ok(join);
    }
    let expr = fields
        .into_iter()
        .map(|(c, alias)| ProjectionExpr::new(Arc::new(c), alias));
    Ok(Arc::new(ProjectionExec::try_new(expr, Arc::clone(input))?))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};

    use super::*;

    fn input(rows: &[[Option<i64>; 4]]) -> Result<Arc<dyn ExecutionPlan>> {
        let batch = RecordBatch::try_from_iter(
            ["payload", "id", "bound", "key"]
                .into_iter()
                .enumerate()
                .map(|(i, name)| {
                    (
                        name,
                        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row[i]))) as ArrayRef,
                    )
                }),
        )?;
        let schema = batch.schema();
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            schema,
            None,
        )?)
    }

    #[test]
    fn one_sided_keys_narrow_nested_joins_but_stop_at_an_outer_join() -> Result<()> {
        let table = input(&[[Some(1), Some(2), Some(3), Some(4)]])?;
        let join = |right: &Arc<dyn ExecutionPlan>, kind| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(HashJoinExec::try_new(
                Arc::clone(&table),
                Arc::clone(right),
                vec![
                    (column(&table, 1), column(right, 1)),
                    (column(&table, 2), column(right, 2)),
                ],
                None,
                &kind,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )?))
        };
        let nested = join(&table, JoinType::Inner)?;
        let root = join(&nested, JoinType::Inner)?;
        let keys = project(&root, &[11])?;
        let copy = keys.children()[0];
        assert_eq!(copy.children()[0].schema().fields().len(), 2);
        let inner = copy.children()[1];
        assert!(inner.is::<HashJoinExec>());
        assert_eq!(inner.children()[0].schema().fields().len(), 2);
        assert_eq!(inner.children()[1].schema().fields().len(), 3);

        let outer = join(&nested, JoinType::Left)?;
        assert!(Arc::ptr_eq(project(&outer, &[11])?.children()[0], &outer));
        Ok(())
    }

    #[tokio::test]
    async fn the_copy_reads_join_and_filter_columns_and_returns_only_the_requested_keys()
    -> Result<()> {
        let left = input(&[
            [Some(1), None, Some(3), Some(11)],
            [Some(2), None, Some(3), Some(11)],
            [Some(3), None, Some(7), Some(12)],
            [Some(4), Some(1), Some(3), Some(13)],
        ])?;
        let right = input(&[[Some(5), None, Some(5), Some(21)]])?;
        let filter = JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("l", 0)),
                Operator::Lt,
                Arc::new(Column::new("r", 1)),
            )),
            vec![
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Right,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("l", DataType::Int64, true),
                Field::new("r", DataType::Int64, true),
            ])),
        );
        let on = vec![(column(&left, 1), column(&right, 1))];
        let original: Arc<dyn ExecutionPlan> = Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            Some(filter),
            &JoinType::Inner,
            Some(vec![7, 0, 3, 4]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNull,
            false,
        )?);
        let keys = project(&original, &[2, 0, 2])?;
        let copy = &keys.children()[0];
        assert_eq!(copy.schema().fields().len(), 3);
        for input in copy.children() {
            assert_eq!(input.schema().fields().len(), 3);
            assert!(input.schema().field_with_name("payload").is_err());
        }
        let schema = keys.schema();
        let rows = concat_batches(
            &schema,
            &collect(keys, Arc::new(TaskContext::default())).await?,
        )?;
        assert_eq!(rows.num_rows(), 2);
        for (i, expected) in [11, 21, 11].into_iter().enumerate() {
            assert_eq!(
                rows.column(i).as_ref(),
                &Int64Array::from(vec![expected; 2])
            );
        }
        assert_eq!(original.schema().fields().len(), 4);
        assert!(
            original
                .children()
                .iter()
                .all(|child| child.schema().fields().len() == 4)
        );
        Ok(())
    }
}
