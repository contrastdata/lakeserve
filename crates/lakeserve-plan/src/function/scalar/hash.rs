use datafusion::arrow::datatypes::DataType;
use datafusion::functions::expr_fn;
use datafusion_common::ScalarValue;
use datafusion_expr::{ScalarUDF, case, cast, expr, lit};
use datafusion_spark::function::hash::expr_fn as hash_fn;
use datafusion_spark::function::hash::murmur3::SparkMurmur3Hash;
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use datafusion_spark::function::math::hex::SparkHex;
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::error::PlanResult;
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn sha2(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let (expr, bit_length) = arguments.two()?;
    let hex = |digest: fn(expr::Expr) -> expr::Expr| {
        let hex = ScalarUDF::from(SparkHex::new()).call(vec![digest(expr.clone())]);
        expr_fn::lower(hex)
    };
    match bit_length {
        expr::Expr::Literal(ScalarValue::Int32(Some(0 | 256)), _) => Ok(hex(expr_fn::sha256)),
        expr::Expr::Literal(ScalarValue::Int32(Some(224)), _) => Ok(hex(expr_fn::sha224)),
        expr::Expr::Literal(ScalarValue::Int32(Some(384)), _) => Ok(hex(expr_fn::sha384)),
        expr::Expr::Literal(ScalarValue::Int32(Some(512)), _) => Ok(hex(expr_fn::sha512)),
        // Spark returns NULL for another length.
        bit_length => Ok(case(cast(bit_length, DataType::Int32))
            .when(lit(0), hex(expr_fn::sha256))
            .when(lit(224), hex(expr_fn::sha224))
            .when(lit(256), hex(expr_fn::sha256))
            .when(lit(384), hex(expr_fn::sha384))
            .when(lit(512), hex(expr_fn::sha512))
            .end()?),
    }
}

pub(super) fn list_built_in_hash_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("crc32", F::unary(hash_fn::crc32)),
        ("hash", F::udf(SparkMurmur3Hash::new())),
        ("md5", F::unary(expr_fn::md5)),
        ("sha", F::unary(hash_fn::sha1)),
        ("sha1", F::unary(hash_fn::sha1)),
        ("sha2", F::custom(sha2)),
        ("xxhash64", F::udf(SparkXxhash64::new())),
    ]
}
