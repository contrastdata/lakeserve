use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{DFSchema, DFSchemaRef};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection, cast};
use lakeserve_common::spec;
use lakeserve_logical_optimizer::type_coercion::cast_by_name;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::{NamedExpr, spark_interval_metadata_for_expression};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_values(
        &self,
        values: Vec<Vec<spec::Expr>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = Arc::new(DFSchema::empty());
        let values: Vec<Vec<Expr>> = async {
            let mut results: Vec<Vec<NamedExpr>> = Vec::with_capacity(values.len());
            for value in values {
                let value = self
                    .resolve_named_expressions(value, &schema, state)
                    .await?;
                results.push(value);
            }
            Self::resolve_values_interval_metadata(&mut results, &schema)?;
            let mut results = results
                .into_iter()
                .map(|row| row.into_iter().map(|value| value.expr).collect())
                .collect::<Vec<Vec<Expr>>>();
            let _nan_column_indices = Self::resolve_values_nan_types(&mut results, &schema)?;
            let _map_column_indices = Self::resolve_values_map_types(&mut results, &schema)?;
            Self::resolve_values_struct_names(&mut results, &schema)?;
            Ok::<_, PlanError>(results)
        }
        .await?;
        let plan = LogicalPlanBuilder::values(values)?.build()?;
        let expr = plan
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(i, col)| {
                Expr::Column(col).alias(state.register_field_name(format!("col{}", i + 1)))
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }

    fn resolve_values_interval_metadata(
        values: &mut [Vec<NamedExpr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let Some(column_count) = values.first().map(Vec::len) else {
            return Ok(());
        };
        if values.iter().any(|row| row.len() != column_count) {
            return Ok(());
        }

        for column_index in 0..column_count {
            let mut common_interval = None::<spec::SparkIntervalMetadata>;
            for row in values.iter() {
                let value = &row[column_index];
                let metadata = value
                    .metadata
                    .iter()
                    .find(|(key, _)| key == spec::SPARK_INTERVAL_METADATA_KEY)
                    .map(|(_, value)| spec::SparkIntervalMetadata::from_json(value))
                    .transpose()?
                    .or(spark_interval_metadata_for_expression(&value.expr, schema)?);
                let Some(metadata) = metadata else {
                    continue;
                };
                common_interval = Some(match common_interval {
                    None => metadata,
                    Some(current) => current.wider(metadata).ok_or_else(|| {
                        PlanError::invalid("incompatible interval types in VALUES column")
                    })?,
                });
            }

            let Some(common_interval) = common_interval else {
                continue;
            };
            let serialized = common_interval.to_json()?;
            for row in values.iter_mut() {
                let value = &mut row[column_index];
                let mut metadata: HashMap<String, String> =
                    value.expr.metadata(schema)?.to_hashmap();
                metadata.extend(value.metadata.iter().cloned());
                metadata.insert(
                    spec::SPARK_INTERVAL_METADATA_KEY.to_string(),
                    serialized.clone(),
                );
                let metadata = Some(FieldMetadata::from(metadata));
                let expression = std::mem::take(&mut value.expr);
                value.expr = match expression {
                    Expr::Literal(value, _) => Expr::Literal(value, metadata),
                    expression => expression.alias_with_metadata(
                        format!("__lakeserve_values_interval_{column_index}"),
                        metadata,
                    ),
                };
            }
        }
        Ok(())
    }

    fn resolve_values_nan_types(
        values: &mut Vec<Vec<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<HashSet<usize>> {
        let mut nan_positions = HashSet::new();
        for value in values.iter() {
            value.iter().enumerate().for_each(|(idx, expr)| {
                if let Expr::Cast(cast) = expr
                    && let Expr::Literal(sv, _) = cast.expr.as_ref()
                    && let Some(true) = sv
                        .try_as_str()
                        .flatten()
                        .map(|s| s.to_uppercase() == "NAN" && cast.field.data_type().is_numeric())
                {
                    nan_positions.insert(idx);
                }
            });
        }

        for idx in nan_positions.clone() {
            let override_types = values
                .iter()
                .map(|result| {
                    Ok(match result[idx].get_type(&schema)? {
                        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8,
                        DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                            DataType::Float64
                        }
                        _ => DataType::Float32,
                    })
                })
                .collect::<Result<Vec<_>, PlanError>>()?;

            let target_type = override_types
                .iter()
                .try_fold(false, |has_float64, t| match t {
                    DataType::Utf8 | DataType::LargeUtf8 => Err(PlanError::invalid(format!(
                        "Found incompatible types in column number {idx:?}"
                    ))),
                    DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                        Ok(true)
                    }
                    _ => Ok(has_float64),
                })
                .map(|has_float64| {
                    if has_float64 {
                        DataType::Float64
                    } else {
                        DataType::Float32
                    }
                })?;

            for value in &mut *values {
                value[idx] = cast(value[idx].clone(), target_type.clone());
            }
        }

        Ok(nan_positions)
    }

    fn resolve_values_map_types(
        values: &mut Vec<Vec<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<HashSet<usize>> {
        let mut map_positions = HashSet::new();
        for value in values.iter() {
            value.iter().enumerate().for_each(|(idx, expr)| {
                if matches!(expr.get_type(schema), Ok(DataType::Map(..))) {
                    map_positions.insert(idx);
                }
            });
        }

        for idx in map_positions.clone() {
            let override_types = values
                .iter()
                .map(|result| {
                    let cur_map_type = result[idx].get_type(&schema)?;
                    Ok(
                        if matches!(cur_map_type.clone(), DataType::Map(inner_type, _)
                        if matches!(inner_type.data_type(), DataType::Struct(fields)
                            if matches!(fields.first().map(|f| f.data_type()), Some(DataType::Null))
                        )) {
                            None
                        } else {
                            Some(cur_map_type)
                        },
                    )
                })
                .collect::<Result<Vec<_>, PlanError>>()?;

            if let Some(target_type) = override_types
                .into_iter()
                .flatten()
                .reduce(|left, right| merge_nullability(&left, &right))
            {
                for value in &mut *values {
                    value[idx] = cast(value[idx].clone(), target_type.clone());
                }
            }
        }

        Ok(map_positions)
    }

    /// Gives the structs of each column the names of the first, which Spark lets differ in case.
    fn resolve_values_struct_names(
        values: &mut [Vec<Expr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        for idx in 0..values.first().map_or(0, Vec::len) {
            let mut first = None;
            for value in values.iter_mut().filter_map(|row| row.get_mut(idx)) {
                let data_type = value.get_type(schema)?;
                match &first {
                    None if data_type.is_null() => {}
                    None if data_type.is_nested() => first = Some(data_type),
                    None => break,
                    Some(first) if data_type != *first => {
                        *value = cast_by_name(std::mem::take(value), first, schema)?;
                    }
                    Some(_) => {}
                }
            }
        }
        Ok(())
    }
}

/// Returns `left` with each nested field nullable where it is nullable in `left` or `right`.
fn merge_nullability(left: &DataType, right: &DataType) -> DataType {
    let field = |left: &FieldRef, right: &FieldRef| {
        Arc::new(
            left.as_ref()
                .clone()
                .with_nullable(left.is_nullable() || right.is_nullable())
                .with_data_type(merge_nullability(left.data_type(), right.data_type())),
        )
    };
    match (left, right) {
        (DataType::Null, _) => right.clone(),
        (_, DataType::Null) => left.clone(),
        (DataType::List(l), DataType::List(r)) => DataType::List(field(l, r)),
        (DataType::LargeList(l), DataType::LargeList(r)) => DataType::LargeList(field(l, r)),
        (DataType::FixedSizeList(l, size), DataType::FixedSizeList(r, other)) if size == other => {
            DataType::FixedSizeList(field(l, r), *size)
        }
        (DataType::Map(l, sorted), DataType::Map(r, _)) => DataType::Map(field(l, r), *sorted),
        (DataType::Struct(l), DataType::Struct(r)) if l.len() == r.len() => {
            DataType::Struct(l.iter().zip(r.iter()).map(|(l, r)| field(l, r)).collect())
        }
        _ => left.clone(),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;

    use super::*;

    #[test]
    fn merged_map_types_take_nested_nullability() {
        let map = |item_nullable| {
            let value = DataType::new_list(DataType::Utf8, item_nullable);
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", value, false),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        assert_eq!(merge_nullability(&map(false), &map(true)), map(true));
        assert_eq!(merge_nullability(&map(true), &map(false)), map(true));
    }
}
