use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, lit};
use datafusion_spark::expr_fn::json_tuple as df_json_tuple;
use lakeserve_common_datafusion::type_name::{
    is_same_spark_type, spark_sql_type, spark_type_to_string,
};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::array::arrays_zip::ArraysZip;
use lakeserve_function::scalar::array::spark_array::SparkArray;
use lakeserve_function::scalar::explode::{Explode, ExplodeKind};
use lakeserve_function::scalar::variant::spark_variant_explode::SparkVariantExplodeUdf;

use crate::PlanResult;
use crate::error::PlanError;
use crate::function::common::{ScalarFunction, ScalarFunctionInput, evaluate_constant};

fn stack(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let schema = function_context.schema;

    let (rows, mut args) = arguments.at_least_one()?;
    if args.is_empty() {
        return Err(PlanError::analysis(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `stack` requires > 1 parameters but the actual number is 1.",
        ));
    }
    let rows_type = rows.get_type(schema)?;
    if !rows.column_refs().is_empty()
        || !matches!(
            rows_type,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Null
        )
    {
        return Err(PlanError::analysis(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"stack\" due to data type mismatch: The first parameter requires a foldable \"INT\" type, however \"{rows}\" has the type \"{}\".",
            spark_type_to_string(&rows_type)?.to_uppercase()
        )));
    }
    let n = match evaluate_constant(rows, schema)?.cast_to(&DataType::Int32)? {
        ScalarValue::Int32(Some(n)) if n > 0 => n as usize,
        value => {
            return Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"stack\" due to data type mismatch: The `n` must be between (0, 2147483647] (current value = {value})."
            )));
        }
    };

    let num_cols = args.len().div_ceil(n);
    // A column has the type of its first value that is not a NULL without a type.
    let mut columns: Vec<Option<(usize, FieldRef)>> = vec![None; num_cols];
    for (index, argument) in args.iter().enumerate() {
        let (_, field) = argument.to_field(schema)?;
        if field.data_type().is_null() {
            continue;
        }
        match &columns[index % num_cols] {
            Some((first, column)) if !is_same_spark_type(column, &field) => {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES] Cannot resolve \"stack\" due to data type mismatch: The data type of the column (`{}`) do not have the same type: \"{}\" (`{}`) <> \"{}\" (`{}`).",
                    index % num_cols,
                    spark_sql_type(column),
                    first + 1,
                    spark_sql_type(&field),
                    index + 1,
                )));
            }
            Some(_) => {}
            None => columns[index % num_cols] = Some((index, field)),
        }
    }
    args.resize(num_cols * n, lit(ScalarValue::Null));

    let field_names = (0..num_cols).map(|i| format!("col{i}")).collect::<Vec<_>>();

    let arrays = (0..num_cols)
        .map(|i| args.iter().skip(i).step_by(num_cols).cloned().collect())
        .map(|col| ScalarUDF::from(SparkArray::new()).call(col))
        .collect::<Vec<_>>();

    let zipped = ScalarUDF::from(ArraysZip::new(field_names)).call(arrays);

    Ok(ScalarUDF::from(Explode::new(ExplodeKind::Inline)).call(vec![zipped]))
}

fn variant_explode(input: ScalarFunctionInput, kind: ExplodeKind) -> PlanResult<Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let arg = arguments.one()?;
    let explode_arr = ScalarUDF::from(SparkVariantExplodeUdf::new()).call(vec![arg]);
    Ok(ScalarUDF::from(Explode::new(kind)).call(vec![explode_arr]))
}

fn json_tuple(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let Some((_, field_names)) = arguments.split_first() else {
        return Err(PlanError::invalid(
            "json_tuple requires at least 2 arguments (json string and at least one field name)",
        ));
    };
    if !field_names
        .iter()
        .all(|expr| matches!(expr, Expr::Literal(ScalarValue::Utf8(Some(_)), _)))
    {
        return Err(PlanError::invalid(
            "json_tuple field names must be string literals",
        ));
    }
    let tuple = ScalarUDF::from(SparkArray::new()).call(vec![df_json_tuple(arguments)]);
    Ok(ScalarUDF::from(Explode::new(ExplodeKind::Inline)).call(vec![tuple]))
}

pub(super) fn list_built_in_generator_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("explode", F::udf(Explode::new(ExplodeKind::Explode))),
        (
            "explode_outer",
            F::udf(Explode::new(ExplodeKind::ExplodeOuter)),
        ),
        ("inline", F::udf(Explode::new(ExplodeKind::Inline))),
        (
            "inline_outer",
            F::udf(Explode::new(ExplodeKind::InlineOuter)),
        ),
        ("posexplode", F::udf(Explode::new(ExplodeKind::PosExplode))),
        (
            "posexplode_outer",
            F::udf(Explode::new(ExplodeKind::PosExplodeOuter)),
        ),
        ("json_tuple", F::custom(json_tuple)),
        ("stack", F::custom(stack)),
        (
            "variant_explode",
            F::custom(|input| variant_explode(input, ExplodeKind::Inline)),
        ),
        (
            "variant_explode_outer",
            F::custom(|input| variant_explode(input, ExplodeKind::InlineOuter)),
        ),
    ]
}

pub fn get_outer_built_in_generator_functions(name: &str) -> &str {
    match name.to_lowercase().as_str() {
        "explode" => "explode_outer",
        "inline" => "inline_outer",
        "posexplode" => "posexplode_outer",
        "variant_explode" => "variant_explode_outer",
        _ => name,
    }
}
