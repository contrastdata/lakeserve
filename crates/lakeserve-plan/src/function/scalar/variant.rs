use datafusion_expr::{Expr, expr};
use lakeserve_function::scalar::variant::spark_is_valid_variant::SparkIsValidVariant;
use lakeserve_function::scalar::variant::spark_is_variant_null::SparkIsVariantNullUdf;
use lakeserve_function::scalar::variant::spark_parse_json::SparkParseJson;
use lakeserve_function::scalar::variant::spark_schema_of_variant::SparkSchemaOfVariantUdf;
use lakeserve_function::scalar::variant::spark_to_variant_object::SparkToVariantObjectUdf;
use lakeserve_function::scalar::variant::spark_variant_get::{
    SparkVariantGet, parse_variant_get_type,
};
use lakeserve_function::scalar::variant::spark_variant_to_json::SparkVariantToJsonUdf;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

pub(super) fn list_built_in_variant_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("is_valid_variant", F::udf(SparkIsValidVariant::new())),
        ("is_variant_null", F::udf(SparkIsVariantNullUdf::new())),
        ("parse_json", F::udf(SparkParseJson::new(false))),
        ("schema_of_variant", F::udf(SparkSchemaOfVariantUdf::new())),
        // schema_of_variant_agg is registered as an aggregate function
        ("to_variant_object", F::udf(SparkToVariantObjectUdf::new())),
        ("try_parse_json", F::udf(SparkParseJson::new(true))),
        (
            "try_variant_get",
            F::custom(|input| variant_get(input, true)),
        ),
        ("variant_get", F::custom(|input| variant_get(input, false))),
        ("variant_to_json", F::udf(SparkVariantToJsonUdf::new())),
    ]
}

/// `variant_get(variant, path[, type])`. The type is that of the result, so it must be a constant.
fn variant_get(input: ScalarFunctionInput, safe: bool) -> PlanResult<expr::Expr> {
    let name = if safe {
        "try_variant_get"
    } else {
        "variant_get"
    };
    let timezone = input.function_context.plan_config.session_timezone_label();
    let (variant, path, to) = match <[_; 3]>::try_from(input.arguments) {
        Ok([variant, path, to]) => (variant, path, Some(to)),
        Err(arguments) => match <[_; 2]>::try_from(arguments) {
            Ok([variant, path]) => (variant, path, None),
            Err(arguments) => {
                return Err(PlanError::invalid(format!(
                    "{name} takes two or three arguments, got {}",
                    arguments.len()
                )));
            }
        },
    };
    let to = match &to {
        Some(Expr::Literal(to, _)) if let Some(to) = to.try_as_str().flatten() => {
            parse_variant_get_type(to, &timezone)?
        }
        Some(_) => {
            return Err(PlanError::analysis(format!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] the type of {name} must be a constant string"
            )));
        }
        None => None,
    };
    Ok(SparkVariantGet::get(
        variant,
        path,
        to.as_ref(),
        &timezone,
        safe,
    )?)
}
