//! Python UDF support for inline UDFs is a work in progress and not reachable from any public
//! API: see `lakeserve_common::unsupported`.
use datafusion_common::DFSchemaRef;
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::function::unsupported_udf;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_common_inline_udf(
        &self,
        function: spec::CommonInlineUserDefinedFunction,
        _schema: &DFSchemaRef,
        _state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        Err(unsupported_udf(&function.function))
    }

    /// Splits a list of spec expressions into positional expressions and a parallel
    /// vector of optional kwarg names. `NamedArgument` variants are unwrapped; all
    /// other expressions get `None` in the kwarg slot.
    pub(crate) fn extract_kwargs(
        arguments: Vec<spec::Expr>,
    ) -> (Vec<spec::Expr>, Vec<Option<String>>) {
        let mut exprs = Vec::with_capacity(arguments.len());
        let mut kwargs = Vec::with_capacity(arguments.len());
        for arg in arguments {
            match arg {
                spec::Expr::NamedArgument { key, value } => {
                    kwargs.push(Some(key));
                    exprs.push(*value);
                }
                other => {
                    kwargs.push(None);
                    exprs.push(other);
                }
            }
        }
        (exprs, kwargs)
    }
}
