use serde::{Deserialize, Serialize};

use crate::spec::DataType;

/// A function that a session or a catalog has by its SQL. Its body is text, which is parsed
/// and resolved for each call, as that of a view.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqlFunction {
    pub name: String,
    pub parameters: Vec<SqlFunctionParameter>,
    pub returns: SqlFunctionReturns,
    pub body: SqlFunctionBody,
    pub comment: Option<String>,
    /// What the statement says of it, which nothing relies on.
    pub deterministic: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SqlFunctionParameter {
    pub name: String,
    pub data_type: DataType,
    /// The expression for a call without the argument.
    pub default: Option<String>,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SqlFunctionReturns {
    /// A value, of the type of the body unless one is given.
    Scalar(Option<DataType>),
    /// The rows of a query, with its columns unless some are given.
    Table(Option<Vec<(String, DataType)>>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SqlFunctionBody {
    Expression(String),
    Query(String),
}

impl SqlFunctionBody {
    pub fn text(&self) -> &str {
        match self {
            Self::Expression(text) | Self::Query(text) => text,
        }
    }
}
