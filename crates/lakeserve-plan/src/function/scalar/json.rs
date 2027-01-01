use datafusion::arrow::datatypes::DataType;
use datafusion_expr::{ScalarUDF, cast, expr};
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_function::scalar::json::{
    SparkFromJson, SparkGetJsonObject, SparkSchemaOfJson, SparkToJson, json_length_udf,
    json_object_keys_udf,
};

use crate::error::PlanResult;
use crate::function::common::{
    ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput, require_constant,
};

/// Spark's `get_json_object`, evaluated as Spark's `GetJsonObjectEvaluator` does: the value at
/// the path written as Jackson writes it, so numbers and nested values come out as in Spark.
fn get_json_object(expr: expr::Expr, path: expr::Expr) -> PlanResult<expr::Expr> {
    Ok(ScalarUDF::from(SparkGetJsonObject::new()).call(vec![expr, path]))
}

fn json_array_length(json_data: expr::Expr) -> expr::Expr {
    cast(json_length_udf().call(vec![json_data]), DataType::Int32)
}

fn json_object_keys(json_data: expr::Expr) -> expr::Expr {
    json_object_keys_udf().call(vec![json_data])
}

/// Takes a VARIANT too, for which Spark has no other function that writes JSON.
pub(super) fn to_json(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput {
        arguments,
        function_context,
    } = input;
    require_constant("to_json", "options", arguments.get(1))?;
    let timezone = function_context.plan_config.session_timezone.clone();
    Ok(ScalarUDF::from(SparkToJson::new(timezone)).call(arguments))
}

fn from_json(
    ScalarFunctionInput {
        mut arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<expr::Expr> {
    require_constant("from_json", "options", arguments.get(2))?;
    let tz = function_context.plan_config.session_timezone.clone();
    // Try to constant-fold the schema argument (index 1) if it's not already a literal.
    // This handles cases like `from_json(col, schema_of_json(lit(...)))` where the schema
    // is a constant expression that can be evaluated at planning time.
    if arguments.len() >= 2 && !matches!(&arguments[1], expr::Expr::Literal(_, _)) {
        let evaluator = LiteralEvaluator::new();
        if let Ok(scalar) = evaluator.evaluate(&arguments[1]) {
            arguments[1] = expr::Expr::Literal(scalar, None);
        }
    }
    let udf = ScalarUDF::from(SparkFromJson::new(tz));
    Ok(udf.call(arguments))
}

pub(super) fn list_built_in_json_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![
        ("from_json", F::custom(from_json)),
        ("get_json_object", F::binary(get_json_object)),
        ("json_array_length", F::unary(json_array_length)),
        ("json_object_keys", F::unary(json_object_keys)),
        ("schema_of_json", F::udf(SparkSchemaOfJson::new())),
        ("to_json", F::custom(to_json)),
    ]
}
