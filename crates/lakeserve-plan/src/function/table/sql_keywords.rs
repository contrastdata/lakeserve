use std::sync::Arc;

use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::datasource::ViewTable;
use datafusion_common::{Result, plan_err};
use datafusion_expr::{Expr, LogicalPlanBuilder, ident, lit};

/// `sql_keywords()`: the keywords of the SQL dialect, and whether each is reserved.
#[derive(Debug)]
pub struct SqlKeywordsTableFunction;

impl TableFunctionImpl for SqlKeywordsTableFunction {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        if !args.is_empty() {
            return plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `sql_keywords` requires 0 parameters but the actual number is {}.",
                args.len()
            );
        }
        let rows = lakeserve_sql_analyzer::keywords()
            .iter()
            .map(|keyword| vec![lit(*keyword), lit(false)])
            .collect();
        let plan = LogicalPlanBuilder::values(rows)?
            .project([
                ident("column1").alias("keyword"),
                ident("column2").alias("reserved"),
            ])?
            .build()?;
        Ok(Arc::new(ViewTable::new(plan, None)))
    }
}
