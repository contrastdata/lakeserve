use std::borrow::Cow;

use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::config::SessionConfigService;
use lakeserve_sql_analyzer::variables::substitute_variables;

use crate::error::PlanResult;

const SUBSTITUTE: &str = "spark.sql.variable.substitute";

/// The text of a statement as the session of `ctx` runs it: with its settings in place of each
/// `${name}`, unless `spark.sql.variable.substitute` is off.
pub fn statement_text<'a>(ctx: &SessionContext, text: &'a str) -> PlanResult<Cow<'a, str>> {
    if !text.contains("${") {
        return Ok(Cow::Borrowed(text));
    }
    let Ok(settings) = ctx.extension::<SessionConfigService>() else {
        return Ok(Cow::Borrowed(text));
    };
    let substitute = settings.get_option(SUBSTITUTE)?;
    if substitute.is_some_and(|value| value.eq_ignore_ascii_case("false")) {
        return Ok(Cow::Borrowed(text));
    }
    substitute_variables(text, |name| Ok(settings.get_option(name)?))
}
