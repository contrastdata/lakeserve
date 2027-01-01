use num_enum::{IntoPrimitive, TryFromPrimitive};
use serde::{Deserialize, Serialize};

use crate::error::CommonError;
use crate::spec::data_type::DataType;
use crate::spec::literal::Literal;
use crate::spec::{QueryPlan, TimestampType};

pub const DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID: &str = "__lakeserve_default_column_value__";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Expr {
    Literal(Literal),
    UnresolvedAttribute {
        name: ObjectName,
        plan_id: Option<i64>,
        is_metadata_column: bool,
    },
    UnresolvedFunction(UnresolvedFunction),
    UnresolvedStar {
        target: Option<ObjectName>,
        plan_id: Option<i64>,
        wildcard_options: WildcardOptions,
    },
    Alias {
        expr: Box<Expr>,
        /// A single identifier, or multiple identifiers for multi-alias.
        name: Vec<Identifier>,
        metadata: Option<Vec<(String, String)>>,
    },
    Cast {
        expr: Box<Expr>,
        cast_to_type: DataType,
        /// Whether to rename the expression to `CAST(... AS ...)`.
        rename: bool,
        is_try: bool,
    },
    UnresolvedRegex {
        /// The regular expression to match column names.
        col_name: String,
        plan_id: Option<i64>,
    },
    SortOrder(SortOrder),
    LambdaFunction {
        function: Box<Expr>,
        arguments: Vec<UnresolvedNamedLambdaVariable>,
    },
    Window {
        window_function: Box<Expr>,
        window: Window,
    },
    UnresolvedExtractValue {
        child: Box<Expr>,
        extraction: Box<Expr>,
    },
    UpdateFields {
        struct_expression: Box<Expr>,
        field_name: ObjectName,
        value_expression: Option<Box<Expr>>,
    },
    UnresolvedNamedLambdaVariable(UnresolvedNamedLambdaVariable),
    /// A UDF that a client ships with a request. It belongs to Python UDF support, which is a work
    /// in progress and not reachable from any public API: see [`crate::unsupported`].
    CommonInlineUserDefinedFunction(CommonInlineUserDefinedFunction),
    CallFunction {
        function_name: ObjectName,
        arguments: Vec<Expr>,
    },
    /// A named argument expression (e.g., `func(key=value)` in Python UDF kwargs)
    NamedArgument {
        key: String,
        value: Box<Expr>,
    },
    // extensions
    DefaultColumnValue,
    Placeholder(String),
    Rollup(Vec<Expr>),
    Cube(Vec<Expr>),
    GroupingSets(Vec<Vec<Expr>>),
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<QueryPlan>,
        negated: bool,
    },
    ScalarSubquery {
        subquery: Box<QueryPlan>,
    },
    Exists {
        subquery: Box<QueryPlan>,
        negated: bool,
    },
    /// Subquery reference from WithRelations.
    Subquery {
        /// The plan_id referencing a plan in WithRelations.references.
        plan_id: i64,
        /// The subquery type.
        subquery_type: SubqueryType,
        /// Values for IN subquery (the left-side expressions).
        in_subquery_values: Vec<Expr>,
        negated: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    IsFalse(Box<Expr>),
    IsNotFalse(Box<Expr>),
    IsTrue(Box<Expr>),
    IsNotTrue(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    IsUnknown(Box<Expr>),
    IsNotUnknown(Box<Expr>),
    Between {
        expr: Box<Expr>,
        negated: bool,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    IsDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    IsNotDistinctFrom {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    SimilarTo {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        escape_char: Option<char>,
        case_insensitive: bool,
    },
    Table {
        expr: Box<Expr>,
    },
    UnresolvedDate {
        value: String,
    },
    UnresolvedTime {
        value: String,
    },
    UnresolvedTimestamp {
        value: String,
        timestamp_type: TimestampType,
    },
    IdentifierClause {
        expr: Box<Expr>,
    },
}

/// An identifier with only one part.
/// It is the raw value without quotes or escape characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Identifier(String);

impl From<String> for Identifier {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for Identifier {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<Identifier> for String {
    fn from(id: Identifier) -> Self {
        id.0
    }
}

impl AsRef<str> for Identifier {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// An object name with potentially multiple parts.
/// Each part is a raw value without quotes or escape characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ObjectName(Vec<Identifier>);

impl ObjectName {
    pub fn bare(name: impl Into<Identifier>) -> Self {
        Self(vec![name.into()])
    }

    pub fn child(self, name: impl Into<Identifier>) -> Self {
        let mut names = self.0;
        names.push(name.into());
        Self(names)
    }

    pub fn parts(&self) -> &[Identifier] {
        &self.0
    }
}

impl<T, S> From<T> for ObjectName
where
    T: IntoIterator<Item = S>,
    S: Into<Identifier>,
{
    fn from(value: T) -> Self {
        Self(value.into_iter().map(|x| x.into()).collect())
    }
}

impl From<ObjectName> for Vec<String> {
    fn from(name: ObjectName) -> Self {
        name.0.into_iter().map(String::from).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SortOrder {
    pub child: Box<Expr>,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SortDirection {
    Unspecified,
    Ascending,
    Descending,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NullOrdering {
    Unspecified,
    NullsFirst,
    NullsLast,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnresolvedFunction {
    pub function_name: ObjectName,
    /// A list of positional arguments.
    pub arguments: Vec<Expr>,
    /// A list of named arguments, which must come after positional arguments.
    pub named_arguments: Vec<(Identifier, Expr)>,
    pub is_distinct: bool,
    pub is_user_defined_function: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<Box<Expr>>,
    pub order_by: Option<Vec<SortOrder>>,
}

/// The most terms of a chain of one operator that are nested as Spark nests them. The terms of a
/// longer one are kept in a list, as whatever recurses over a statement takes stack for each level.
pub const MAX_NESTED_CHAIN: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalOperator {
    And,
    Or,
}

impl LogicalOperator {
    /// The operator that the function `name` is.
    pub fn from_function_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("and") {
            Some(Self::And)
        } else if name.eq_ignore_ascii_case("or") {
            Some(Self::Or)
        } else {
            None
        }
    }

    pub fn function_name(self) -> &'static str {
        match self {
            Self::And => "and",
            Self::Or => "or",
        }
    }
}

impl UnresolvedFunction {
    /// A call of a built-in function with positional arguments only.
    pub fn built_in(name: &str, arguments: Vec<Expr>) -> Self {
        Self {
            function_name: ObjectName::bare(name),
            arguments,
            named_arguments: vec![],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        }
    }

    /// The operator of a chain that [`Expr::logical_chain`] keeps in a list: the arguments `a`,
    /// `b` and `c` are the terms of `(a OR b) OR c`. No client can write an internal function of
    /// this name with as many arguments.
    pub fn as_logical_chain(&self) -> Option<LogicalOperator> {
        if self.is_internal != Some(true) || self.arguments.len() <= MAX_NESTED_CHAIN {
            return None;
        }
        match self.function_name.parts() {
            [name] => LogicalOperator::from_function_name(name.as_ref()),
            _ => None,
        }
    }
}

fn push_sort_keys<'a>(
    orders: impl IntoIterator<Item = &'a SortOrder>,
    children: &mut Vec<&'a Expr>,
) {
    children.extend(orders.into_iter().map(|order| order.child.as_ref()));
}

impl Expr {
    /// This expression and all below it, from left to right, each before those in it. They do not
    /// include those of the query of a [`Self::subquery`]. Nothing recurses, so that an expression
    /// can be nested as deeply as a statement allows.
    pub fn descendants(&self) -> impl Iterator<Item = &Self> {
        let mut rest = vec![self];
        std::iter::from_fn(move || {
            let expr = rest.pop()?;
            let start = rest.len();
            expr.push_children(&mut rest);
            rest[start..].reverse();
            Some(expr)
        })
    }

    /// The query in this expression, if it is a subquery.
    pub fn subquery(&self) -> Option<&QueryPlan> {
        match self {
            Self::InSubquery { subquery, .. }
            | Self::ScalarSubquery { subquery }
            | Self::Exists { subquery, .. } => Some(subquery),
            _ => None,
        }
    }

    /// Adds the expressions right below this one.
    fn push_children<'a>(&'a self, children: &mut Vec<&'a Self>) {
        match self {
            Self::Literal(_)
            | Self::UnresolvedAttribute { .. }
            | Self::UnresolvedRegex { .. }
            | Self::UnresolvedNamedLambdaVariable(_)
            | Self::DefaultColumnValue
            | Self::Placeholder(_)
            | Self::ScalarSubquery { .. }
            | Self::Exists { .. }
            | Self::UnresolvedDate { .. }
            | Self::UnresolvedTime { .. }
            | Self::UnresolvedTimestamp { .. } => {}
            Self::Alias { expr, .. }
            | Self::Cast { expr, .. }
            | Self::LambdaFunction { function: expr, .. }
            | Self::NamedArgument { value: expr, .. }
            | Self::InSubquery { expr, .. }
            | Self::IsFalse(expr)
            | Self::IsNotFalse(expr)
            | Self::IsTrue(expr)
            | Self::IsNotTrue(expr)
            | Self::IsNull(expr)
            | Self::IsNotNull(expr)
            | Self::IsUnknown(expr)
            | Self::IsNotUnknown(expr)
            | Self::Table { expr }
            | Self::IdentifierClause { expr } => children.push(expr),
            Self::SortOrder(order) => children.push(&order.child),
            Self::UnresolvedStar {
                wildcard_options, ..
            } => {
                let replaced = wildcard_options.replace_columns.iter().flatten();
                children.extend(replaced.map(|column| column.expression.as_ref()));
            }
            Self::UnresolvedFunction(function) => {
                children.extend(&function.arguments);
                children.extend(function.named_arguments.iter().map(|(_, value)| value));
                children.extend(function.filter.as_deref());
                push_sort_keys(function.order_by.iter().flatten(), children);
            }
            Self::Window {
                window_function,
                window,
            } => {
                children.push(window_function);
                if let Window::Unnamed {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                } = window
                {
                    children.extend(cluster_by.iter().chain(partition_by));
                    push_sort_keys(order_by, children);
                    for bound in frame.iter().flat_map(|frame| [&frame.lower, &frame.upper]) {
                        children.extend(bound.value());
                    }
                }
            }
            Self::UnresolvedExtractValue { child, extraction } => {
                children.extend([child.as_ref(), extraction.as_ref()]);
            }
            Self::UpdateFields {
                struct_expression,
                value_expression,
                ..
            } => {
                children.push(struct_expression);
                children.extend(value_expression.as_deref());
            }
            Self::CommonInlineUserDefinedFunction(function) => {
                children.extend(&function.arguments);
            }
            Self::CallFunction { arguments, .. }
            | Self::Rollup(arguments)
            | Self::Cube(arguments)
            | Self::Subquery {
                in_subquery_values: arguments,
                ..
            } => children.extend(arguments),
            Self::GroupingSets(sets) => children.extend(sets.iter().flatten()),
            Self::InList { expr, list, .. } => {
                children.push(expr);
                children.extend(list);
            }
            Self::Between {
                expr, low, high, ..
            } => children.extend([expr.as_ref(), low.as_ref(), high.as_ref()]),
            Self::IsDistinctFrom { left, right } | Self::IsNotDistinctFrom { left, right } => {
                children.extend([left.as_ref(), right.as_ref()]);
            }
            Self::SimilarTo { expr, pattern, .. } => {
                children.extend([expr.as_ref(), pattern.as_ref()]);
            }
        }
    }

    /// The terms joined by `operator` from the left, as `(a OR b) OR c`.
    pub fn logical_chain(operator: LogicalOperator, terms: Vec<Expr>) -> Self {
        let name = operator.function_name();
        if terms.len() > MAX_NESTED_CHAIN {
            return Self::UnresolvedFunction(UnresolvedFunction {
                is_internal: Some(true),
                ..UnresolvedFunction::built_in(name, terms)
            });
        }
        terms
            .into_iter()
            .reduce(|left, right| {
                Self::UnresolvedFunction(UnresolvedFunction::built_in(name, vec![left, right]))
            })
            // The value of no terms at all.
            .unwrap_or(Self::Literal(Literal::Boolean {
                value: Some(operator == LogicalOperator::And),
            }))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Window {
    Named(Identifier),
    Unnamed {
        cluster_by: Vec<Expr>,
        partition_by: Vec<Expr>,
        order_by: Vec<SortOrder>,
        frame: Option<WindowFrame>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowFrame {
    pub frame_type: WindowFrameType,
    pub lower: WindowFrameBoundary,
    pub upper: WindowFrameBoundary,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WindowFrameType {
    Row,
    Range,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WindowFrameBoundary {
    CurrentRow,
    UnboundedPreceding,
    UnboundedFollowing,
    Preceding(Box<Expr>),
    Following(Box<Expr>),
    /// An alternative way to specify a window frame boundary, where
    /// a negative value is a preceding boundary and a positive value is a following boundary.
    Value(Box<Expr>),
}

impl WindowFrameBoundary {
    fn value(&self) -> Option<&Expr> {
        match self {
            Self::CurrentRow | Self::UnboundedPreceding | Self::UnboundedFollowing => None,
            Self::Preceding(value) | Self::Following(value) | Self::Value(value) => Some(value),
        }
    }
}

/// A UDF that a client ships with a request. It belongs to Python UDF support, which is a work
/// in progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonInlineUserDefinedFunction {
    pub function_name: Identifier,
    pub deterministic: bool,
    pub is_distinct: bool,
    pub arguments: Vec<Expr>,
    #[serde(flatten)]
    pub function: FunctionDefinition,
}

/// The code of a [`CommonInlineUserDefinedFunction`]. It belongs to Python UDF support, which is
/// a work in progress and not reachable from any public API: see [`crate::unsupported`].
#[expect(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum FunctionDefinition {
    PythonUdf {
        output_type: DataType,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
        additional_includes: Vec<String>,
    },
    ScalarScalaUdf {
        payload: Vec<u8>,
        input_types: Vec<DataType>,
        output_type: DataType,
        nullable: bool,
        aggregate: bool,
    },
    JavaUdf {
        class_name: String,
        output_type: Option<DataType>,
        aggregate: bool,
    },
}

/// A UDTF that a client ships with a request. It belongs to Python UDF support, which is a work
/// in progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommonInlineUserDefinedTableFunction {
    pub function_name: Identifier,
    pub deterministic: bool,
    pub arguments: Vec<Expr>,
    #[serde(flatten)]
    pub function: TableFunctionDefinition,
}

/// The code of a [`CommonInlineUserDefinedTableFunction`]. It belongs to Python UDF support,
/// which is a work in progress and not reachable from any public API: see
/// [`crate::unsupported`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum TableFunctionDefinition {
    PythonUdtf {
        /// The return type of the UDTF. When `None`, the UDTF uses an `analyze` static method
        /// to determine the return type dynamically at query analysis time.
        return_type: Option<DataType>,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
    },
}

/// The PySpark evaluation type of a Python UDF or UDTF. It belongs to Python UDF support, which
/// is a work in progress and not reachable from any public API: see [`crate::unsupported`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Serialize,
    Deserialize,
    TryFromPrimitive,
    IntoPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = PySparkUdfType::invalid))]
#[repr(i32)]
pub enum PySparkUdfType {
    None = 0,
    Batched = 100,
    ArrowBatched = 101,
    ScalarPandas = 200,
    GroupedMapPandas = 201,
    GroupedAggPandas = 202,
    WindowAggPandas = 203,
    ScalarPandasIter = 204,
    MapPandasIter = 205,
    CogroupedMapPandas = 206,
    MapArrowIter = 207,
    GroupedMapPandasWithState = 208,
    GroupedMapArrow = 209,
    CogroupedMapArrow = 210,
    TransformWithStatePandas = 211,
    TransformWithStatePandasInitState = 212,
    TransformWithStatePythonRow = 213,
    TransformWithStatePythonRowInitState = 214,
    GroupedMapArrowIter = 215,
    GroupedMapPandasIter = 216,
    GroupedAggPandasIter = 217,
    // Spark 4.0 Arrow-native UDF types (Arrow in, Arrow out, with no Pandas conversion)
    ScalarArrow = 250,
    ScalarArrowIter = 251,
    GroupedAggArrow = 252,
    WindowAggArrow = 253,
    GroupedAggArrowIter = 254,
    Table = 300,
    ArrowTable = 301,
    ArrowUdtf = 302,
}

impl PySparkUdfType {
    fn invalid(v: i32) -> CommonError {
        CommonError::invalid(format!("invalid PySpark UDF type: {v}"))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnresolvedNamedLambdaVariable {
    pub name: ObjectName,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WildcardOptions {
    pub ilike_pattern: Option<String>,
    pub exclude_columns: Option<Vec<Identifier>>,
    pub except_columns: Option<Vec<Identifier>>,
    pub replace_columns: Option<Vec<WildcardReplaceColumn>>,
    pub rename_columns: Option<Vec<IdentifierWithAlias>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WildcardReplaceColumn {
    pub expression: Box<Expr>,
    pub column_name: Identifier,
    pub as_keyword: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentifierWithAlias {
    pub identifier: Identifier,
    pub alias: Identifier,
}

/// The type of subquery expression.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubqueryType {
    In,
    Scalar,
    Exists,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str) -> Expr {
        Expr::UnresolvedAttribute {
            name: ObjectName::bare(name),
            plan_id: None,
            is_metadata_column: false,
        }
    }

    #[test]
    fn an_expression_comes_before_those_in_it() {
        let sum = UnresolvedFunction {
            filter: Some(Box::new(Expr::IsNull(Box::new(column("b"))))),
            ..UnresolvedFunction::built_in("sum", vec![column("a")])
        };
        let between = Expr::Between {
            expr: Box::new(Expr::UnresolvedFunction(sum)),
            negated: false,
            low: Box::new(column("c")),
            high: Box::new(column("d")),
        };
        let names = between
            .descendants()
            .filter_map(|expr| match expr {
                Expr::UnresolvedAttribute { name, .. } => Some(name.parts()[0].as_ref()),
                Expr::UnresolvedFunction(function) => {
                    Some(function.function_name.parts()[0].as_ref())
                }
                Expr::IsNull(_) => Some("null"),
                _ => None,
            })
            .collect::<Vec<&str>>();
        assert_eq!(names, ["sum", "a", "null", "b", "c", "d"]);
    }
}
