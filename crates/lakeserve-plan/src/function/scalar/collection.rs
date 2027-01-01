use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit};
use datafusion_functions::core::expr_fn::coalesce;
use datafusion_functions_nested::expr_fn;
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::array::array_item::ArrayIndexing;
use lakeserve_function::scalar::collection::spark_concat::SparkConcat;
use lakeserve_function::scalar::collection::spark_reverse::SparkReverse;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};
use crate::function::scalar::array::array_item;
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
    let context = input.function_context;
    let (collection, element) = input.arguments.two()?;
    if let DataType::Map(entries, _) = collection.get_type(context.schema)? {
        let value = expr_fn::array_element(expr_fn::map_extract(collection, element), lit(1));
        return Ok(with_units_of_value(value, &entries));
    }
    let (name, indexing) = match (is_try, context.plan_config.ansi_mode) {
        (true, _) => ("try_element_at", ArrayIndexing::TryElementAt),
        (false, true) => ("element_at", ArrayIndexing::ElementAt),
        (false, false) => ("element_at", ArrayIndexing::TryElementAt),
    };
    array_item(name, indexing, collection, element, context.schema)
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
