use std::sync::Arc;

use datafusion::catalog::{TableFunction, TableFunctionImpl};

use crate::function::table::range::RangeTableFunction;
use crate::function::table::sql_keywords::SqlKeywordsTableFunction;

mod range;
mod sql_keywords;

pub(super) fn list_built_in_table_functions() -> Vec<(&'static str, Arc<TableFunction>)> {
    let functions: Vec<(_, Arc<dyn TableFunctionImpl>)> = vec![
        ("range", Arc::new(RangeTableFunction::new())),
        ("sql_keywords", Arc::new(SqlKeywordsTableFunction)),
    ];
    functions
        .into_iter()
        .map(|(name, func)| (name, Arc::new(TableFunction::new(name.to_string(), func))))
        .collect()
}
