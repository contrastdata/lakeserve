//! Spark SQL text to [`lakeserve_common::spec`] plans: [`parser`] parses statements,
//! expressions and types with `lakeserve-sql-parser`, and [`statement`], [`query`] and
//! [`expression`] convert the syntax tree into spec types.

pub mod data_type;
pub mod error;
pub mod expression;
pub mod literal;
mod nesting;
mod parse_checks;
pub mod parser;
pub mod query;
pub mod schema_text;
pub mod statement;
mod value;
pub mod variables;

/// The keywords of the SQL dialect. None of them is reserved.
pub fn keywords() -> &'static [&'static str] {
    lakeserve_sql_parser::token::KEYWORDS
}
