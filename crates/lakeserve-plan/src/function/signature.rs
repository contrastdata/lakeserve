//! The parameters of the built-in functions that Spark calls with named arguments.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/plans/logical/FunctionBuilderBase.scala>

use lakeserve_common::spec;

use crate::error::{PlanError, PlanResult};

/// A parameter whose default is a `T`.
pub(crate) struct Parameter<'a, T> {
    pub(crate) name: &'a str,
    /// The value without an argument, unless the function requires one.
    pub(crate) default: Option<T>,
}

type BuiltInParameter = Parameter<'static, Option<&'static str>>;

const fn required(name: &'static str) -> BuiltInParameter {
    Parameter {
        name,
        default: None,
    }
}

const fn optional(name: &'static str, default: Option<&'static str>) -> BuiltInParameter {
    Parameter {
        name,
        default: Some(default),
    }
}

fn parameters(function: &str) -> Option<&'static [BuiltInParameter]> {
    Some(match function {
        "count_min_sketch" => {
            const {
                &[
                    required("column"),
                    required("epsilon"),
                    required("confidence"),
                    required("seed"),
                ]
            }
        }
        "explode" | "explode_outer" | "posexplode" | "posexplode_outer" => {
            const { &[required("collection")] }
        }
        "inline" | "inline_outer" | "variant_explode" | "variant_explode_outer" => {
            const { &[required("input")] }
        }
        "mask" => {
            const {
                &[
                    required("str"),
                    optional("upperChar", Some("X")),
                    optional("lowerChar", Some("x")),
                    optional("digitChar", Some("n")),
                    optional("otherChar", None),
                ]
            }
        }
        _ => return None,
    })
}

/// The arguments of the built-in function `function` in the order of its parameters, given the
/// positional ones and then those of `named`, with the defaults of the parameters between them.
pub(crate) fn arrange_named_arguments(
    function: &str,
    arguments: Vec<spec::Expr>,
    named: Vec<(String, spec::Expr)>,
) -> PlanResult<Vec<spec::Expr>> {
    if named.is_empty() {
        return Ok(arguments);
    }
    let Some(parameters) = parameters(function) else {
        return Err(PlanError::analysis(format!(
            "[NAMED_PARAMETERS_NOT_SUPPORTED] Named parameters are not supported for function \
             `{function}`; please retry the query with positional arguments to the function call \
             instead."
        )));
    };
    arrange_arguments(function, parameters, arguments, named, |default| {
        Ok(spec::Expr::Literal(spec::Literal::Utf8 {
            value: default.map(str::to_string),
        }))
    })
}

/// The arguments of a function that has `parameters`, as [`arrange_named_arguments`] gives them.
pub(crate) fn arrange_arguments<T>(
    function: &str,
    parameters: &[Parameter<'_, T>],
    mut arguments: Vec<spec::Expr>,
    named: Vec<(String, spec::Expr)>,
    default_value: impl Fn(&T) -> PlanResult<spec::Expr>,
) -> PlanResult<Vec<spec::Expr>> {
    let is = |parameter: &Parameter<'_, T>, name: &str| parameter.name.eq_ignore_ascii_case(name);
    for (name, _) in &named {
        let Some(index) = parameters.iter().position(|x| is(x, name)) else {
            let names = parameters
                .iter()
                .map(|parameter| format!("`{}`", parameter.name))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(PlanError::analysis(format!(
                "[UNRECOGNIZED_PARAMETER_NAME] Cannot invoke routine `{function}` because the \
                 routine call included a named argument reference for the argument named `{name}`, \
                 but this routine does not include any signature containing an argument with this \
                 name. Did you mean one of the following? [{names}]."
            )));
        };
        if index < arguments.len() {
            return Err(PlanError::analysis(format!(
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED] Call to \
                 routine `{function}` is invalid because it includes multiple argument assignments \
                 to the same parameter name `{name}`. A positional argument and named argument \
                 both referred to the same parameter. Please remove the named argument referring \
                 to this parameter."
            )));
        }
    }
    let mut named = named;
    for (index, parameter) in parameters.iter().enumerate().skip(arguments.len()) {
        if named.is_empty() && parameter.default.is_some() {
            break;
        }
        let argument = match named.iter().position(|(name, _)| is(parameter, name)) {
            Some(at) => named.remove(at).1,
            None => {
                let Some(default) = &parameter.default else {
                    return Err(PlanError::analysis(format!(
                        "[REQUIRED_PARAMETER_NOT_FOUND] Cannot invoke routine `{function}` \
                         because the parameter named `{}` is required, but the routine call did \
                         not supply a value. Please update the routine call to supply an argument \
                         value (either positionally at index {index} or by name) and retry the \
                         query again.",
                        parameter.name
                    )));
                };
                default_value(default)?
            }
        };
        arguments.push(argument);
    }
    Ok(arguments)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: Option<&str>) -> spec::Expr {
        spec::Expr::Literal(spec::Literal::Utf8 {
            value: value.map(str::to_string),
        })
    }

    fn arrange(
        function: &str,
        arguments: &[&str],
        named: &[(&str, &str)],
    ) -> PlanResult<Vec<spec::Expr>> {
        arrange_named_arguments(
            function,
            arguments.iter().map(|x| text(Some(x))).collect(),
            named
                .iter()
                .map(|(name, x)| (name.to_string(), text(Some(x))))
                .collect(),
        )
    }

    #[test]
    fn arguments_take_the_places_of_their_parameters() -> PlanResult<()> {
        assert_eq!(
            arrange("mask", &["s"], &[("digitChar", "d"), ("LOWERCHAR", "l")])?,
            [Some("s"), Some("X"), Some("l"), Some("d")].map(text)
        );
        assert_eq!(
            arrange("mask", &[], &[("lowerChar", "l"), ("str", "s")])?,
            [Some("s"), Some("X"), Some("l")].map(text)
        );
        assert_eq!(arrange("upper", &["s"], &[])?, [text(Some("s"))]);
        Ok(())
    }

    #[test]
    fn arguments_without_a_place_are_errors() {
        for (function, arguments, named, class) in [
            (
                "upper",
                &[][..],
                ("str", "s"),
                "NAMED_PARAMETERS_NOT_SUPPORTED",
            ),
            (
                "mask",
                &["s"],
                ("other", "o"),
                "UNRECOGNIZED_PARAMETER_NAME",
            ),
            (
                "mask",
                &["s", "X"],
                ("upperChar", "u"),
                "BOTH_POSITIONAL_AND_NAMED",
            ),
            (
                "mask",
                &[],
                ("upperChar", "u"),
                "REQUIRED_PARAMETER_NOT_FOUND",
            ),
        ] {
            let error = arrange(function, arguments, &[named]).map_err(|error| error.to_string());
            assert!(
                matches!(&error, Err(error) if error.contains(class)),
                "{function}: {error:?}"
            );
        }
    }
}
