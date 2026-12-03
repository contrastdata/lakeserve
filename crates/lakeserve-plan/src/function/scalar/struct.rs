use std::sync::Arc;

use datafusion_expr::{Expr, ScalarUDF, expr};
use lakeserve_function::scalar::struct_function::StructFunction;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn r#struct(input: ScalarFunctionInput) -> PlanResult<Expr> {
    let field_names: Vec<String> = input
        .arguments
        .iter()
        .zip(input.function_context.argument_display_names)
        .enumerate()
        .map(|(i, (expr, name))| -> PlanResult<_> {
            match expr {
                Expr::Column(_) => Ok(name.clone()),
                Expr::Alias(alias) => Ok(alias.name.clone()),
                #[expect(deprecated)]
                Expr::Wildcard { .. } => Err(PlanError::internal(
                    "wildcard should have been expanded before struct",
                )),
                _ => Ok(format!("col{}", i + 1)),
            }
        })
        .collect::<PlanResult<_>>()?;
    Ok(Expr::ScalarFunction(expr::ScalarFunction {
        func: Arc::new(ScalarUDF::from(StructFunction::new(field_names))),
        args: input.arguments,
    }))
}

fn named_struct(input: ScalarFunctionInput) -> PlanResult<Expr> {
    if !input.arguments.len().is_multiple_of(2) {
        return Err(PlanError::invalid("named_struct requires name/value pairs"));
    }
    let mut names = Vec::with_capacity(input.arguments.len() / 2);
    let mut values = Vec::with_capacity(input.arguments.len() / 2);
    for pair in input.arguments.as_chunks::<2>().0 {
        let Expr::Literal(name, _) = &pair[0] else {
            return Err(PlanError::invalid(
                "named_struct requires constant string field names",
            ));
        };
        let name = name.try_as_str().flatten().ok_or_else(|| {
            PlanError::invalid("named_struct requires non-null string field names")
        })?;
        names.push(name.to_string());
        values.push(pair[1].clone());
    }
    Ok(ScalarUDF::from(StructFunction::new(names)).call(values))
}

pub(super) fn list_built_in_struct_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("named_struct", F::custom(named_struct)),
        ("struct", F::custom(r#struct)),
    ]
}
