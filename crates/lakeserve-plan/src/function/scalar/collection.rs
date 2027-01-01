use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use datafusion_functions::core::expr_fn::coalesce;
use datafusion_functions::math::expr_fn::abs;
use datafusion_functions_nested::expr_fn;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::collection::spark_concat::SparkConcat;
use lakeserve_function::scalar::collection::spark_reverse::SparkReverse;
use lakeserve_function::scalar::misc::raise_error::RaiseError;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::resolver::{Unified, with_units_of, with_units_of_value};

fn concat(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    let schema = function_context.schema;
    let is_list = |x: &expr::Expr| Ok(matches!(x.get_type(schema)?, DataType::List(_)));
    let are_lists = arguments
        .iter()
        .map(is_list)
        .collect::<PlanResult<Vec<_>>>()?;
    let concat = ScalarUDF::from(SparkConcat::new());
    if !are_lists.contains(&true) {
        return Ok(concat.call(arguments));
    }
    let Unified { values, field } = function_context.unify("concat", arguments)?;
    Ok(with_units_of(concat.call(values), field))
}

fn size(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let value = input.arguments.one()?;

    let result = match value.get_type(input.function_context.schema)? {
        DataType::Null => Ok(lit(ScalarValue::Int32(None))),
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => Ok(cast(expr_fn::array_length(value), DataType::Int32)),
        DataType::Map(..) => Ok(cast(expr_fn::cardinality(value), DataType::Int32)),
        wrong_type => Err(PlanError::InvalidArgument(format!(
            "size expects List or Map as argument, got {wrong_type:?}"
        ))),
    }?;

    let config = input.function_context.plan_config;
    if config.legacy_size_of_null && !config.ansi_mode {
        Ok(coalesce(vec![result, lit(-1_i32)]))
    } else {
        // TODO: Preserve input nullability in nonlegacy mode; see the size/cardinality schema tests.
        Ok(result)
    }
}

fn element_at(input: ScalarFunctionInput, is_try: bool) -> PlanResult<expr::Expr> {
    let (collection, element) = input.arguments.two()?;
    let name = if is_try {
        "try_element_at"
    } else {
        "element_at"
    };
    let null_or_out_of_bounds = if is_try || !input.function_context.plan_config.ansi_mode {
        lit(ScalarValue::Null)
    } else {
        ScalarUDF::from(RaiseError::new()).call(vec![lit("element_at: the index is out of bounds")])
    };

    Ok(match collection.get_type(input.function_context.schema)? {
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(..)
        | DataType::LargeList(_)
        | DataType::LargeListView(_) => {
            when(element.clone().eq(lit(0)), ScalarUDF::from(RaiseError::new()).call(
            vec![lit(format!("{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"))]
                )).when( abs(element.clone()).not_between(lit(1), expr_fn::array_length(collection.clone())),
                null_or_out_of_bounds
                )
                .when(lit(true), expr_fn::array_element(collection, element)).end()?
        }
        DataType::Map(entries, _) => {
            let value = expr_fn::array_element(expr_fn::map_extract(collection, element), lit(1));
            with_units_of_value(value, &entries)
        }
        wrong_type => ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
            "{name} expects List or Map type as first argument, got {wrong_type:?}",
        ))]),
    })
}

pub(super) fn list_built_in_collection_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("cardinality", F::custom(size)),
        ("deep_size", F::unary(expr_fn::cardinality)),
        ("element_at", F::custom(|input| element_at(input, false))),
        ("size", F::custom(size)),
        ("array_concat", F::custom(concat)),
        ("concat", F::custom(concat)),
        ("reverse", F::udf(SparkReverse::new())),
        ("try_element_at", F::custom(|input| element_at(input, true))),
    ]
}
