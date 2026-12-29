//! Spark compares and unions structs by the position of their fields and ignores their names.
//! DataFusion casts one struct to another by name, so `(a, b) = (b, a)` compared `a` with `a`, and
//! structs without a name in common could not be compared. Structs that meet here are given the
//! same names first.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef, Fields};
use datafusion_common::{Column, DFSchema, Result, plan_err};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarUDF};
use lakeserve_function::scalar::spark_struct_rename::SparkStructRename;

/// `operands`, each with the schema of its columns, ready to be compared with one another by the
/// position of their fields. The result of a comparison holds no names, so that structs whose
/// names differ, or repeat as in `(x.id, y.id)`, get names of their own.
pub(super) fn compare_by_position<const N: usize>(
    operands: [(Expr, &DFSchema); N],
) -> Result<[Expr; N]> {
    let types = operands
        .iter()
        .map(|(expr, schema)| expr.get_type(*schema))
        .collect::<Result<Vec<_>>>()?;
    if have_equal_names(&types.iter().collect::<Vec<_>>()) {
        return Ok(operands.map(|(expr, _)| expr));
    }
    let mut types = types.into_iter();
    Ok(operands.map(|(expr, _)| match types.next() {
        Some(data_type) => with_numbered_names(expr, &data_type),
        None => expr,
    }))
}

/// [`compare_by_position`] for any number of operands over one schema.
pub(super) fn compare_all_by_position(exprs: Vec<Expr>, schema: &DFSchema) -> Result<Vec<Expr>> {
    let types = exprs
        .iter()
        .map(|expr| expr.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    if have_equal_names(&types.iter().collect::<Vec<_>>()) {
        return Ok(exprs);
    }
    Ok(exprs
        .into_iter()
        .zip(&types)
        .map(|(expr, data_type)| with_numbered_names(expr, data_type))
        .collect())
}

/// [`compare_by_position`] for an expression and the one column of a subquery.
pub(super) fn compare_with_subquery_by_position(
    expr: Expr,
    schema: &DFSchema,
    subquery: Arc<LogicalPlan>,
) -> Result<(Expr, Arc<LogicalPlan>)> {
    let data_type = expr.get_type(schema)?;
    let column_type = subquery.schema().field(0).data_type();
    if have_equal_names(&[&data_type, column_type]) {
        return Ok((expr, subquery));
    }
    let column = Expr::Column(Column::from(subquery.schema().qualified_field(0)));
    let column = with_numbered_names(column, column_type);
    let subquery = LogicalPlanBuilder::from(subquery)
        .project([column])?
        .build()?;
    Ok((with_numbered_names(expr, &data_type), Arc::new(subquery)))
}

/// `input`, a later input of a union, with the names of `first`, the union's first input, in the
/// structs of its columns.
pub fn union_by_position(input: Arc<LogicalPlan>, first: &DFSchema) -> Result<Arc<LogicalPlan>> {
    let schema = input.schema();
    if schema.fields().len() != first.fields().len()
        || schema
            .fields()
            .iter()
            .zip(first.fields())
            .all(|(field, first)| equal_names(field.data_type(), first.data_type()))
    {
        return Ok(input);
    }
    let columns = schema
        .iter()
        .zip(first.fields())
        .map(|((qualifier, field), first)| {
            let column = Expr::Column(Column::from((qualifier, field)));
            let renamed = with_names_of(field.data_type(), first.data_type());
            if renamed == *field.data_type() {
                column
            } else {
                rename(column, renamed).alias(field.name())
            }
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(
        LogicalPlanBuilder::from(input).project(columns)?.build()?,
    ))
}

/// The arguments of a function that returns any of them, with the structs of the later ones ready
/// for the cast to the type of the first, as [`cast_by_name`] has them.
pub fn with_names_of_first(arguments: Vec<Expr>, schema: &DFSchema) -> Result<Vec<Expr>> {
    let mut first: Option<DataType> = None;
    arguments
        .into_iter()
        .map(|argument| match &first {
            Some(first) => cast_by_name(argument, first, schema),
            None => {
                first = Some(argument.get_type(schema)?).filter(|x| !x.is_null());
                Ok(argument)
            }
        })
        .collect()
}

/// `expr` with the names of `target` in its structs, whatever their own names, ready for the cast
/// to `target`.
pub fn cast_by_position(expr: Expr, target: &DataType, schema: &DFSchema) -> Result<Expr> {
    if !target.is_nested() {
        return Ok(expr);
    }
    let data_type = expr.get_type(schema)?;
    let renamed = with_names_of(&data_type, target);
    if have_other_fields(&renamed, target) {
        return plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{expr}\" due to data type \
             mismatch: it requires the type {target}, not {data_type}"
        );
    }
    Ok(if renamed == data_type {
        expr
    } else {
        rename(expr, renamed)
    })
}

/// `expr`, a branch of a `CASE` or an argument of a function, ready for the cast to `target`, the
/// type that it shares with the others. As in Spark, structs whose names only differ in case take
/// the names of `target`, and structs with other names are refused. The cast goes by name, so that
/// it would lose fields, and mix those of `(a, b)` and `(b, a)` up.
pub fn cast_by_name(expr: Expr, target: &DataType, schema: &DFSchema) -> Result<Expr> {
    if !target.is_nested() {
        return Ok(expr);
    }
    let data_type = expr.get_type(schema)?;
    let renamed = with_case_of(&data_type, target);
    if have_other_fields(&renamed, target) {
        return plan_err!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{expr}\" due to data type \
             mismatch: its structs and those it meets have fields of different names, \
             {data_type} and {target}"
        );
    }
    Ok(if renamed == data_type {
        expr
    } else {
        rename(expr, renamed)
    })
}

fn rename(expr: Expr, data_type: DataType) -> Expr {
    ScalarUDF::from(SparkStructRename::new(data_type)).call(vec![expr])
}

fn with_numbered_names(expr: Expr, data_type: &DataType) -> Expr {
    let renamed = map_structs(data_type, &|fields| {
        fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let field = field.as_ref().clone().with_name(format!("col{}", i + 1));
                Arc::new(field)
            })
            .collect()
    });
    if renamed == *data_type {
        expr
    } else {
        rename(expr, renamed)
    }
}

/// Whether the structs in all of the types have the same names, none of them twice in a struct.
fn have_equal_names(types: &[&DataType]) -> bool {
    types.windows(2).all(|x| equal_names(x[0], x[1])) && !types.iter().any(|x| repeats_a_name(x))
}

fn equal_names(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() != right.len()
                || left.iter().zip(right).all(|(left, right)| {
                    left.name() == right.name() && equal_names(left.data_type(), right.data_type())
                })
        }
        _ => match (element(left), element(right)) {
            (Some(left), Some(right)) => equal_names(left.data_type(), right.data_type()),
            _ => true,
        },
    }
}

fn repeats_a_name(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::new();
            fields
                .iter()
                .any(|field| !names.insert(field.name()) || repeats_a_name(field.data_type()))
        }
        _ => element(data_type).is_some_and(|field| repeats_a_name(field.data_type())),
    }
}

/// The element of the lists that [`SparkStructRename`] renames.
fn element(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Some(field)
        }
        _ => None,
    }
}

/// `data_type` with `names` applied to the fields of each struct in it, the inner ones first.
fn map_structs(data_type: &DataType, names: &impl Fn(&Fields) -> Fields) -> DataType {
    let inner = |field: &FieldRef| {
        let data_type = map_structs(field.data_type(), names);
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    };
    match data_type {
        DataType::Struct(fields) => DataType::Struct(names(&fields.iter().map(inner).collect())),
        DataType::List(field) => DataType::List(inner(field)),
        DataType::LargeList(field) => DataType::LargeList(inner(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(inner(field), *size),
        _ => data_type.clone(),
    }
}

/// `data_type` with the names in `names` wherever both have structs of as many fields.
fn with_names_of(data_type: &DataType, names: &DataType) -> DataType {
    let inner = |field: &FieldRef, name: &str, names: &FieldRef| {
        let data_type = with_names_of(field.data_type(), names.data_type());
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(name)
                .with_data_type(data_type),
        )
    };
    match (data_type, names) {
        (DataType::Struct(fields), DataType::Struct(names)) if fields.len() == names.len() => {
            DataType::Struct(
                fields
                    .iter()
                    .zip(names)
                    .map(|(field, names)| inner(field, names.name(), names))
                    .collect(),
            )
        }
        (DataType::List(field), DataType::List(names)) => {
            DataType::List(inner(field, field.name(), names))
        }
        (DataType::LargeList(field), DataType::LargeList(names)) => {
            DataType::LargeList(inner(field, field.name(), names))
        }
        (DataType::FixedSizeList(field, size), DataType::FixedSizeList(names, _)) => {
            DataType::FixedSizeList(inner(field, field.name(), names), *size)
        }
        _ => data_type.clone(),
    }
}

/// `data_type` with the names in `target` wherever both have structs whose names only differ in
/// case.
pub(super) fn with_case_of(data_type: &DataType, target: &DataType) -> DataType {
    let inner = |field: &FieldRef, name: &str, target: &FieldRef| {
        let data_type = with_case_of(field.data_type(), target.data_type());
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(name)
                .with_data_type(data_type),
        )
    };
    match (data_type, target) {
        (DataType::Struct(fields), DataType::Struct(targets)) => {
            let same = fields.len() == targets.len()
                && fields
                    .iter()
                    .zip(targets)
                    .all(|(field, target)| same_but_for_case(field.name(), target.name()));
            DataType::Struct(if same {
                let fields = fields.iter().zip(targets);
                fields
                    .map(|(field, target)| inner(field, target.name(), target))
                    .collect()
            } else {
                let fields = fields.iter();
                fields
                    .map(|field| match targets.find(field.name()) {
                        Some((_, target)) => inner(field, field.name(), target),
                        None => Arc::clone(field),
                    })
                    .collect()
            })
        }
        (DataType::List(field), DataType::List(target)) => {
            DataType::List(inner(field, field.name(), target))
        }
        (DataType::LargeList(field), DataType::LargeList(target)) => {
            DataType::LargeList(inner(field, field.name(), target))
        }
        (DataType::Map(field, sorted), DataType::Map(target, _)) => {
            DataType::Map(inner(field, field.name(), target), *sorted)
        }
        _ => data_type.clone(),
    }
}

fn same_but_for_case(left: &str, right: &str) -> bool {
    left == right || left.to_lowercase() == right.to_lowercase()
}

/// Whether the types have structs that meet with other fields or an other order of them.
fn have_other_fields(left: &DataType, right: &DataType) -> bool {
    match (left, right) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() != right.len()
                || left.iter().zip(right).any(|(left, right)| {
                    left.name() != right.name()
                        || have_other_fields(left.data_type(), right.data_type())
                })
        }
        (DataType::Map(left, _), DataType::Map(right, _)) => {
            match (left.data_type(), right.data_type()) {
                // The names of a map's entries, key and value are not the user's.
                (DataType::Struct(left), DataType::Struct(right)) => left
                    .iter()
                    .zip(right)
                    .any(|(left, right)| have_other_fields(left.data_type(), right.data_type())),
                _ => false,
            }
        }
        _ => match (element(left), element(right)) {
            (Some(left), Some(right)) => have_other_fields(left.data_type(), right.data_type()),
            _ => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Field;
    use datafusion_expr::col;

    use super::*;

    /// DataFusion asserts in debug builds that no struct repeats a name, which `(a, a)` does.
    #[test]
    fn structs_that_repeat_a_name_get_others() -> Result<()> {
        let fields = |names: [&str; 2]| {
            DataType::Struct(
                names
                    .map(|name| Field::new(name, DataType::Int32, true))
                    .to_vec()
                    .into(),
            )
        };
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("repeated", fields(["a", "a"]), true),
                Field::new("other", fields(["a", "a"]), true),
                Field::new("distinct", fields(["a", "b"]), true),
            ]
            .into(),
            std::collections::HashMap::<String, String>::new(),
        )?;
        let [left, right] =
            compare_by_position([(col("repeated"), &schema), (col("other"), &schema)])?;
        assert_eq!(left.get_type(&schema)?, fields(["col1", "col2"]));
        assert_eq!(right.get_type(&schema)?, fields(["col1", "col2"]));
        let kept = compare_by_position([(col("distinct"), &schema), (col("distinct"), &schema)])?;
        assert_eq!(kept, [col("distinct"), col("distinct")]);
        Ok(())
    }
}
