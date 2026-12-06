//! An evaluator of PostgreSQL queries over the system catalogs, which answers the catalog
//! queries of clients.
//!
//! A query is first bound: every name is resolved and every expression typed from the schemas
//! of the catalog tables and the signatures of functions, without reading any row, so that the
//! types a statement describes are the types its execution sends. Binding also checks what
//! PostgreSQL checks, as grouping and the shape of subqueries, and rejects what the evaluator
//! does not implement with `feature_not_supported` rather than answering otherwise.
//!
//! The bound query is then evaluated over the rows of the catalog. Relations are read with the
//! predicates that select from them (`oid = x`, `relname = 'x'`, the keys of a join), so that
//! the catalog is asked only for the objects a query names; equi-joins are hash joins, and work
//! is bounded and checked for cancellation as it proceeds.

use std::cell::{Cell as Counter, RefCell};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use regex::{Regex, RegexBuilder};
use sqlparser::ast::{
    AccessExpr, BinaryOperator, CastKind, DataType as SqlType, DateTimeField, Distinct,
    DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause,
    FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, LimitClause, ObjectName,
    ObjectNamePart, OrderByExpr, OrderByKind, Query, Select, SelectItem,
    SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, Statement, Subscript,
    TableAlias, TableFactor, TableWithJoins, UnaryOperator, Value, WindowType,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::catalog::pg_type;
use crate::error::{PgError, code};

/// A PostgreSQL type, by OID.
pub(crate) type Ty = u32;

/// The OIDs of the types the evaluator gives values.
pub(crate) mod ty {
    pub const BOOL: u32 = 16;
    pub const CHAR: u32 = 18;
    pub const NAME: u32 = 19;
    pub const INT8: u32 = 20;
    pub const INT2: u32 = 21;
    pub const INT2VECTOR: u32 = 22;
    pub const INT4: u32 = 23;
    pub const REGPROC: u32 = 24;
    pub const TEXT: u32 = 25;
    pub const OID: u32 = 26;
    pub const XID: u32 = 28;
    pub const OIDVECTOR: u32 = 30;
    pub const JSON: u32 = 114;
    pub const PG_NODE_TREE: u32 = 194;
    pub const FLOAT4: u32 = 700;
    pub const FLOAT8: u32 = 701;
    pub const UNKNOWN: u32 = 705;
    pub const INT2_ARRAY: u32 = 1005;
    #[cfg(test)]
    pub const INT4_ARRAY: u32 = 1007;
    pub const TEXT_ARRAY: u32 = 1009;
    pub const OID_ARRAY: u32 = 1028;
    pub const ACLITEM: u32 = 1033;
    pub const BPCHAR: u32 = 1042;
    pub const VARCHAR: u32 = 1043;
    pub const TIMESTAMP: u32 = 1114;
    pub const TIMESTAMPTZ: u32 = 1184;
    pub const NUMERIC: u32 = 1700;
    pub const REGPROCEDURE: u32 = 2202;
    pub const REGOPER: u32 = 2203;
    pub const REGCLASS: u32 = 2205;
    pub const REGTYPE: u32 = 2206;
    pub const RECORD: u32 = 2249;
    pub const REGNAMESPACE: u32 = 4089;
    pub const VOID: u32 = 2278;
    pub const REGROLE: u32 = 4096;
    /// A row of `information_schema._pg_expandarray`, `(x, n)`, whose `x` is of the type that
    /// this is or'ed with.
    pub const EXPANDED: u32 = 0x8000_0000;
    /// A row of `aclexplode`, `(grantor, grantee, privilege_type, is_grantable)`.
    pub const ACL_ROW: u32 = 0x7fff_0001;
}

/// Whether values of `t` are integers.
pub(crate) fn is_integer(t: Ty) -> bool {
    matches!(
        t,
        ty::INT2
            | ty::INT4
            | ty::INT8
            | ty::OID
            | ty::XID
            | ty::REGPROC
            | ty::REGPROCEDURE
            | ty::REGOPER
            | ty::REGCLASS
            | ty::REGTYPE
            | ty::REGNAMESPACE
            | ty::REGROLE
    )
}

/// Whether `t` names an object by its OID, and is written as its name.
pub(crate) fn is_reg(t: Ty) -> bool {
    matches!(
        t,
        ty::REGPROC
            | ty::REGPROCEDURE
            | ty::REGOPER
            | ty::REGCLASS
            | ty::REGTYPE
            | ty::REGNAMESPACE
            | ty::REGROLE
    )
}

fn is_float(t: Ty) -> bool {
    matches!(t, ty::FLOAT4 | ty::FLOAT8 | ty::NUMERIC)
}

fn is_text(t: Ty) -> bool {
    matches!(
        t,
        ty::TEXT | ty::NAME | ty::CHAR | ty::VARCHAR | ty::BPCHAR | ty::UNKNOWN
    )
}

/// The type of the elements of the array type `t`, if it is one.
pub(crate) fn element_of(t: Ty) -> Option<Ty> {
    match t {
        ty::INT2VECTOR => Some(ty::INT2),
        ty::OIDVECTOR => Some(ty::OID),
        _ => pg_type(t)
            .filter(|p| p.category == 'A')
            .map(|p| p.elem)
            .filter(|e| *e != 0),
    }
}

/// The array type of elements of `t`.
pub(crate) fn array_of(t: Ty) -> Option<Ty> {
    let t = if t == ty::UNKNOWN { ty::TEXT } else { t };
    pg_type(t).map(|p| p.array).filter(|a| *a != 0)
}

/// The lowest subscript of arrays of `t`: 0 for `int2vector` and `oidvector`, as PostgreSQL's.
fn lower_bound(t: Ty) -> i64 {
    if matches!(t, ty::INT2VECTOR | ty::OIDVECTOR) {
        0
    } else {
        1
    }
}

/// The name of `t`, for messages.
pub(crate) fn type_name(t: Ty) -> String {
    if t & ty::EXPANDED != 0 || t == ty::ACL_ROW {
        return "record".to_string();
    }
    pg_type(t).map_or_else(|| t.to_string(), |p| p.name.to_string())
}

/// The type a type name in a cast names.
pub(crate) fn type_by_name(name: &str) -> Option<Ty> {
    let name = name.trim();
    if let Some(element) = name.strip_suffix("[]") {
        return array_of(type_by_name(element)?);
    }
    let name = name
        .strip_prefix("pg_catalog.")
        .or_else(|| name.strip_prefix("information_schema."))
        .unwrap_or(name);
    let name = match name.find('(') {
        Some(i) => {
            let rest = name[name.find(')').map_or(name.len(), |j| j + 1)..].trim();
            return type_by_name(&format!("{}{rest}", name[..i].trim()));
        }
        None => name,
    };
    Some(match name {
        "int" | "integer" | "int4" | "cardinal_number" => ty::INT4,
        "smallint" | "int2" => ty::INT2,
        "bigint" | "int8" => ty::INT8,
        "bool" | "boolean" | "yes_or_no" => ty::BOOL,
        "real" | "float4" => ty::FLOAT4,
        "double precision" | "float8" | "float" => ty::FLOAT8,
        "numeric" | "decimal" => ty::NUMERIC,
        "text" | "character_data" => ty::TEXT,
        "varchar" | "character varying" => ty::VARCHAR,
        "char" | "character" | "bpchar" => ty::BPCHAR,
        "\"char\"" => ty::CHAR,
        "name" | "sql_identifier" => ty::NAME,
        "oid" => ty::OID,
        "xid" => ty::XID,
        "regclass" => ty::REGCLASS,
        "regtype" => ty::REGTYPE,
        "regproc" => ty::REGPROC,
        "regprocedure" => ty::REGPROCEDURE,
        "regoper" => ty::REGOPER,
        "regnamespace" => ty::REGNAMESPACE,
        "regrole" => ty::REGROLE,
        "timestamptz" | "timestamp with time zone" | "time_stamp" => ty::TIMESTAMPTZ,
        "timestamp" | "timestamp without time zone" => ty::TIMESTAMP,
        "json" => ty::JSON,
        "int2vector" => ty::INT2VECTOR,
        "oidvector" => ty::OIDVECTOR,
        "pg_node_tree" => ty::PG_NODE_TREE,
        other => return pg_type_by_name(other),
    })
}

fn pg_type_by_name(name: &str) -> Option<Ty> {
    crate::catalog::pg_type_named(name).map(|p| p.oid)
}

/// The type `data_type` names.
fn sql_type(data_type: &SqlType) -> Result<Ty, PgError> {
    let name = data_type.to_string().to_lowercase();
    type_by_name(&name).ok_or_else(|| {
        PgError::new(
            code::UNDEFINED_OBJECT,
            format!("type \"{name}\" does not exist"),
        )
    })
}

/// A value of a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Cell {
    Null,
    Int(i64),
    Float(f64),
    /// A value of `numeric`, exact.
    Numeric(Dec),
    Bool(bool),
    Text(String),
    List(Vec<Cell>),
    /// A row of `_pg_expandarray`.
    Record(Vec<Cell>),
}

impl Cell {
    pub fn is_null(&self) -> bool {
        matches!(self, Cell::Null)
    }

    /// The value as PostgreSQL writes it as text.
    pub fn to_text(&self) -> Option<String> {
        Some(match self {
            Cell::Null => return None,
            Cell::Int(v) => v.to_string(),
            Cell::Float(v) => v.to_string(),
            Cell::Numeric(v) => v.to_string(),
            Cell::Bool(v) => if *v { "t" } else { "f" }.to_string(),
            Cell::Text(v) => v.clone(),
            Cell::List(values) => format!(
                "{{{}}}",
                values
                    .iter()
                    .map(|v| match v.to_text() {
                        None => "NULL".to_string(),
                        Some(t) if needs_quotes(&t) => {
                            format!("\"{}\"", t.replace('\\', "\\\\").replace('"', "\\\""))
                        }
                        Some(t) => t,
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            Cell::Record(values) => format!(
                "({})",
                values
                    .iter()
                    .map(|v| v.to_text().unwrap_or_default())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        })
    }

    pub fn to_int(&self) -> Option<i64> {
        match self {
            Cell::Int(v) => Some(*v),
            Cell::Float(v) => Some(v.round() as i64),
            Cell::Numeric(v) => v.to_i64(),
            Cell::Bool(v) => Some(i64::from(*v)),
            Cell::Text(v) => v.trim().parse().ok(),
            _ => None,
        }
    }

    pub fn to_float(&self) -> Option<f64> {
        match self {
            Cell::Int(v) => Some(*v as f64),
            Cell::Float(v) => Some(*v),
            Cell::Numeric(v) => Some(v.to_f64()),
            Cell::Text(v) => v.trim().parse().ok(),
            _ => None,
        }
    }

    /// The value as an exact decimal, if it is a number.
    pub fn to_dec(&self) -> Option<Dec> {
        match self {
            Cell::Int(v) => Some(Dec::from_int(*v)),
            Cell::Numeric(v) => Some(*v),
            Cell::Float(v) => Dec::from_float(*v).ok(),
            Cell::Text(v) => Dec::parse(v).ok(),
            _ => None,
        }
    }

    fn to_bool(&self) -> Option<bool> {
        match self {
            Cell::Bool(v) => Some(*v),
            Cell::Int(v) => Some(*v != 0),
            Cell::Text(v) => parse_bool(v),
            _ => None,
        }
    }
}

fn needs_quotes(text: &str) -> bool {
    text.is_empty()
        || text.eq_ignore_ascii_case("null")
        || text
            .chars()
            .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace())
}

fn parse_bool(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "on" | "1" => Some(true),
        "f" | "false" | "n" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

/// The values of one row.
pub(crate) type Row = Vec<Cell>;

/// A relation of the catalog that a query reads: its schema, name and columns.
#[derive(Clone, Debug)]
pub(crate) struct RelationRef {
    /// The OID of the relation, as its system column `tableoid` tells it.
    pub oid: u32,
    pub schema: &'static str,
    pub name: &'static str,
    pub columns: Vec<(String, Ty)>,
}

/// The values a scan may keep of some of its columns: a row whose value of any of them is not
/// among its values is not wanted. A source may return rows that the filter does not want, but
/// it must return every row that it does.
#[derive(Clone, Debug, Default)]
pub(crate) struct Filter {
    pub columns: Vec<(usize, Vec<Cell>)>,
}

impl Filter {
    /// The values the column `index` may have, if the filter limits it.
    pub fn values(&self, index: usize) -> Option<&[Cell]> {
        self.columns
            .iter()
            .find(|(i, _)| *i == index)
            .map(|(_, values)| values.as_slice())
    }
}

/// What a query reads: the catalog tables and the functions that are not PostgreSQL's general
/// ones.
pub(crate) trait Source {
    /// The catalog table `name`, in `schema` if the query names one.
    fn relation(&self, schema: Option<&str>, name: &str) -> Option<RelationRef>;
    /// The rows of `relation` that `filter` wants, and maybe others.
    fn scan(&self, relation: &RelationRef, filter: &Filter) -> Result<Vec<Row>, PgError>;
    /// The type of the result of the function `name` with arguments of `args`, if there is
    /// such a function.
    fn function_type(&self, name: &str, args: &[Ty]) -> Option<Ty>;
    /// The types of the parameters of the function `name` with arguments of `args`, which its
    /// untyped arguments take.
    fn function_params(&self, name: &str, args: &[Ty]) -> Option<Vec<Ty>> {
        let _ = name;
        Some(vec![ty::TEXT; args.len()])
    }
    /// The value of the function `name`, of arguments of the types `types`.
    fn call(&self, name: &str, args: &[Cell], types: &[Ty]) -> Result<Cell, PgError>;
    /// The columns of the set-returning function `name` of the catalog, with arguments of
    /// `args`, if there is such a function.
    fn table_function(&self, name: &str, args: &[Ty]) -> Option<Output> {
        let _ = (name, args);
        None
    }
    /// The rows of the set-returning function `name` of the catalog.
    fn call_table(&self, name: &str, args: &[Cell]) -> Result<Vec<Row>, PgError> {
        let _ = args;
        Err(undefined_function(name))
    }
    /// Whether a scan of `relation` with `filter` reads only about the rows the filter wants,
    /// not the whole relation.
    fn selective(&self, relation: &RelationRef, filter: &Filter) -> bool {
        let _ = (relation, filter);
        true
    }
    /// The OID of the object of `name`, as a cast of it to the type `t` (`regclass`, ...).
    fn reg_in(&self, t: Ty, name: &str) -> Result<i64, PgError>;
    /// The name of the object of `oid`, as a value of `t` writes it.
    fn reg_out(&self, t: Ty, oid: i64) -> String;
    /// Fails if the query is canceled or out of time.
    fn check(&self) -> Result<(), PgError>;
}

/// The most operators of a query. The parser nests what parentheses and calls hold no deeper
/// than its recursion limit, but chains operators into trees as deep as they are long, which
/// are read by recursion and so are bounded before they are built.
const MAX_OPERATORS: usize = 2000;

/// Parses `sql`, which must be one query.
pub(crate) fn parse(sql: &str) -> Result<Query, PgError> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .map_err(|e| PgError::syntax(e.to_string()))?;
    if tokens.iter().filter(|t| chains(t)).count() > MAX_OPERATORS {
        return Err(PgError::new(
            "54001",
            format!(
                "stack depth limit exceeded: a query of the system catalogs may hold at most {MAX_OPERATORS} operators"
            ),
        ));
    }
    let mut statements = Parser::new(&PostgreSqlDialect {})
        .with_tokens(tokens)
        .parse_statements()
        .map_err(|e| PgError::syntax(e.to_string()))?;
    match (statements.pop(), statements.is_empty()) {
        (Some(Statement::Query(query)), true) => Ok(*query),
        _ => Err(PgError::syntax("expected one query")),
    }
}

/// Whether `token` may join an expression or query to the one before it, making a tree one
/// level deeper: an operator, or a word such as `AND`, `IS` or `UNION`.
fn chains(token: &Token) -> bool {
    match token {
        Token::Word(word) => matches!(
            word.keyword,
            Keyword::AND
                | Keyword::OR
                | Keyword::IS
                | Keyword::NOT
                | Keyword::LIKE
                | Keyword::ILIKE
                | Keyword::SIMILAR
                | Keyword::BETWEEN
                | Keyword::IN
                | Keyword::COLLATE
                | Keyword::AT
                | Keyword::OPERATOR
                | Keyword::UNION
                | Keyword::INTERSECT
                | Keyword::EXCEPT
        ),
        Token::EOF
        | Token::Whitespace(_)
        | Token::Comma
        | Token::Period
        | Token::LParen
        | Token::RParen
        | Token::SemiColon
        | Token::Number(..)
        | Token::Placeholder(_)
        | Token::SingleQuotedString(_)
        | Token::DoubleQuotedString(_)
        | Token::TripleSingleQuotedString(_)
        | Token::TripleDoubleQuotedString(_)
        | Token::DollarQuotedString(_)
        | Token::SingleQuotedByteStringLiteral(_)
        | Token::DoubleQuotedByteStringLiteral(_)
        | Token::TripleSingleQuotedByteStringLiteral(_)
        | Token::TripleDoubleQuotedByteStringLiteral(_)
        | Token::SingleQuotedRawStringLiteral(_)
        | Token::DoubleQuotedRawStringLiteral(_)
        | Token::TripleSingleQuotedRawStringLiteral(_)
        | Token::TripleDoubleQuotedRawStringLiteral(_)
        | Token::NationalStringLiteral(_)
        | Token::QuoteDelimitedStringLiteral(_)
        | Token::NationalQuoteDelimitedStringLiteral(_)
        | Token::EscapedStringLiteral(_)
        | Token::UnicodeStringLiteral(_)
        | Token::HexStringLiteral(_) => false,
        _ => true,
    }
}

/// The most rows that a query may hold at once.
const MAX_ROWS: usize = 5_000_000;
/// The most bytes of rows, and of the keys they are sorted, grouped and joined by, that a query
/// may hold at once.
const MAX_BYTES: usize = 256 << 20;

const _: () = assert!(std::mem::size_of::<Cell>() == 32);

/// The bytes `cell` holds: itself, in a row, and its text or elements.
fn cell_bytes(cell: &Cell) -> usize {
    std::mem::size_of::<Cell>()
        + match cell {
            Cell::Text(t) => t.len(),
            Cell::List(items) | Cell::Record(items) => items.iter().map(cell_bytes).sum(),
            _ => 0,
        }
}

/// The bytes `row` holds: each of its cells, null or not, and the row itself.
fn row_bytes(row: &[Cell]) -> usize {
    std::mem::size_of::<Row>() + row.iter().map(cell_bytes).sum::<usize>()
}

fn rows_bytes(rows: &[Row]) -> usize {
    rows.iter().map(|r| row_bytes(r)).sum()
}

/// The bytes of a key of a hash table of the evaluator.
fn key_bytes(key: &Key) -> usize {
    std::mem::size_of::<Key>()
        + match key {
            Key::Text(t) => t.len(),
            Key::List(items) => items.iter().map(key_bytes).sum(),
            _ => 0,
        }
}

fn keys_bytes(keys: &[Key]) -> usize {
    std::mem::size_of::<Vec<Key>>() + keys.iter().map(key_bytes).sum::<usize>()
}

/// The most iterations of a recursive query.
const MAX_RECURSION: usize = 10_000;

pub(crate) fn too_large() -> PgError {
    PgError::new(
        "54000",
        format!(
            "a query of the system catalogs may hold at most {MAX_ROWS} rows; filter it by schema or table name"
        ),
    )
}

pub(crate) fn ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_lowercase()
    }
}

pub(crate) fn object_name(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(i) => ident(i),
            other => other.to_string(),
        })
        .collect()
}

/// The name of a function, without its schema `pg_catalog` or `information_schema`.
fn function_name(function: &Function) -> Result<String, PgError> {
    let parts = object_name(&function.name);
    match parts.as_slice() {
        [name] => Ok(name.clone()),
        [schema, name] if schema == "pg_catalog" || schema == "information_schema" => {
            Ok(name.clone())
        }
        _ => Err(undefined_function(&parts.join("."))),
    }
}

/// Whether `name` takes or releases an advisory lock, which Lakeserve cannot take; releasing all
/// of them, `pg_advisory_unlock_all`, has nothing to do and is not one of these.
fn is_advisory_lock(name: &str) -> bool {
    (name.starts_with("pg_advisory_") || name.starts_with("pg_try_advisory_"))
        && name != "pg_advisory_unlock_all"
}

fn undefined_function(name: &str) -> PgError {
    PgError::new(
        code::UNDEFINED_FUNCTION,
        format!("function {name} does not exist"),
    )
}

fn unsupported(what: impl std::fmt::Display) -> PgError {
    PgError::unsupported(format!(
        "{what} is not supported in queries of the system catalogs"
    ))
}

fn grouping_error(name: &str) -> PgError {
    PgError::new(
        "42803",
        format!(
            "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
        ),
    )
}

const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "string_agg",
    "array_agg",
    "bool_and",
    "bool_or",
    "every",
    "json_agg",
];

const WINDOW_FUNCTIONS: &[&str] = &["row_number", "rank", "dense_rank"];

/// The fields of a row of `aclexplode`.
const ACL_ROW_FIELDS: [(&str, Ty); 4] = [
    ("grantor", ty::OID),
    ("grantee", ty::OID),
    ("privilege_type", ty::TEXT),
    ("is_grantable", ty::BOOL),
];

const SET_RETURNING: &[&str] = &[
    "unnest",
    "generate_series",
    "generate_subscripts",
    "_pg_expandarray",
    "aclexplode",
];

fn is_aggregate_name(name: &str) -> bool {
    AGGREGATES.contains(&name)
}

fn plain_name(function: &Function) -> String {
    object_name(&function.name)
        .last()
        .cloned()
        .unwrap_or_default()
}

fn is_aggregate(function: &Function) -> bool {
    function.over.is_none() && is_aggregate_name(&plain_name(function))
}

fn is_set_returning(function: &Function) -> bool {
    SET_RETURNING.contains(&plain_name(function).as_str())
}

fn function_args(function: &Function) -> Vec<&Expr> {
    match &function.args {
        FunctionArguments::List(list) => list
            .args
            .iter()
            .filter_map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
                | FunctionArg::Named {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                }
                | FunctionArg::ExprNamed {
                    arg: FunctionArgExpr::Expr(e),
                    ..
                } => Some(e),
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

fn table_function_args(args: &[FunctionArg]) -> Result<Vec<&Expr>, PgError> {
    args.iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
            other => Err(unsupported(format!("the argument {other}"))),
        })
        .collect()
}

fn ptr<T>(value: &T) -> usize {
    value as *const T as usize
}

/// The conjuncts of `expr`.
#[recursive::recursive]
fn conjuncts(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let mut out = conjuncts(left);
            out.extend(conjuncts(right));
            out
        }
        Expr::Nested(inner) => conjuncts(inner),
        other => vec![other],
    }
}

/// A column of a relation in a `FROM` clause.
#[derive(Clone, Debug)]
struct Col {
    qualifier: Option<String>,
    name: String,
    ty: Ty,
    /// A column of the right side of `JOIN ... USING` that only its qualified name names.
    hidden: bool,
    /// A system column, as `tableoid`, which `*` does not select.
    system: bool,
}

type Columns = Vec<Col>;

/// The name and type of each column of a result.
pub(crate) type Output = Vec<(String, Ty)>;

/// What a factor of a `FROM` clause reads, its columns, and whether it reads the factors before
/// it.
type FactorBinding = (FactorKind, Output, bool);

/// What a factor of a `FROM` clause reads.
#[derive(Clone, Debug)]
enum FactorKind {
    /// A relation of the catalog, of which a query reads `columns`, the positions of the
    /// relation's columns that its rows hold: those the query can name.
    Catalog {
        relation: RelationRef,
        columns: Arc<Vec<usize>>,
    },
    Cte(usize),
    Derived,
    Function {
        ordinality: bool,
    },
    /// A function of the catalog that returns rows.
    Table {
        ordinality: bool,
    },
    /// A function that returns one value, as a relation of one row.
    Scalar {
        ordinality: bool,
    },
    Unnest {
        ordinality: bool,
    },
    Nested,
}

/// Where the columns of a factor are in the rows of its `FROM` clause.
#[derive(Clone, Debug)]
struct FactorLayout {
    start: usize,
    width: usize,
    kind: FactorKind,
    /// Whether the factor reads the columns of the factors before it.
    lateral: bool,
}

/// How an `ORDER BY` key is evaluated.
#[derive(Clone, Copy, Debug)]
enum OrderTarget {
    /// The output column of this index.
    Output(usize),
    /// An expression of the input row (or of the output row, for a set operation).
    Input,
}

/// What binding tells of a query, by the address of its parts.
#[derive(Default)]
pub(crate) struct Bound {
    /// The query's result.
    pub columns: Vec<(String, Ty)>,
    /// The types of its parameters, as the client is told them: a parameter of an OID alias
    /// type, as `CAST($1 AS regclass)`, is a name, which a client sends as text.
    pub params: Vec<Ty>,
    /// The types of its parameters, as the query reads them.
    param_types: Vec<Ty>,
    /// The type of each expression.
    exprs: HashMap<usize, Ty>,
    /// The column that a column reference reads: how many scopes out, and its index.
    refs: HashMap<usize, (usize, usize)>,
    /// How many elements of a `CompoundFieldAccess` name its column.
    access_prefix: HashMap<usize, usize>,
    /// The lowest subscript of the array that a subscript reads.
    lower: HashMap<usize, i64>,
    /// The field of a record that a `.field` reads.
    fields: HashMap<usize, usize>,
    /// The type that an untyped literal takes from where it is.
    coerce: HashMap<usize, Ty>,
    /// The columns of the `FROM` clause of each `SELECT`.
    layouts: HashMap<usize, Arc<Columns>>,
    /// Where each factor's columns are.
    factors: HashMap<usize, FactorLayout>,
    /// The result of each query and set expression.
    outputs: HashMap<usize, Arc<Vec<(String, Ty)>>>,
    order: HashMap<usize, OrderTarget>,
    grouped: HashSet<usize>,
    /// The CTEs that are recursive.
    recursive: HashSet<usize>,
    /// The columns each `JOIN ... USING` joins on, of its left and right sides, and the
    /// column that merges them for a right or full join.
    using: HashMap<usize, Vec<(usize, usize, Option<usize>)>>,
    /// The columns that `*` selects, in order, of each table with joins and `SELECT` whose
    /// `JOIN ... USING` puts its merged columns first.
    stars: HashMap<usize, Vec<usize>>,
    /// The columns of each `SELECT` that are untyped literals, which a set operation reads
    /// as values of its columns' types.
    unknown: HashMap<usize, Vec<bool>>,
    /// The catalog relations and columns the query names, as a source decides what to read.
    pub names: HashSet<String>,
    /// The rows that a whole-row reference such as `row_to_json(t)` reads: how many scopes
    /// out, and the name and index of each column of its relation.
    whole_rows: HashMap<usize, (usize, Vec<(String, usize)>)>,
}

impl Bound {
    fn ty(&self, expr: &Expr) -> Ty {
        self.exprs.get(&ptr(expr)).copied().unwrap_or(ty::UNKNOWN)
    }
}

/// The scope an expression is bound in.
struct TScope<'a> {
    columns: &'a Columns,
    parent: Option<&'a TScope<'a>>,
    group: Option<&'a GroupInfo<'a>>,
    /// Whether the expression is an argument of an aggregate of this scope.
    in_aggregate: bool,
}

struct GroupInfo<'a> {
    exprs: Vec<&'a Expr>,
    columns: HashSet<usize>,
}

/// Binds `query` with parameters of `given` types (0 where the client gave none): `None` if
/// it reads a relation that is not a catalog table, which makes it a query of Lakeserve's.
pub(crate) fn bind(
    query: &Query,
    source: &dyn Source,
    given: &[Ty],
) -> Result<Option<Bound>, PgError> {
    let binder = Binder {
        source,
        bound: RefCell::new(Bound::default()),
        params: RefCell::new(given.to_vec()),
        ctes: RefCell::new(Vec::new()),
        user_table: Counter::new(false),
        srf_allowed: RefCell::new(HashSet::new()),
        windows_allowed: Counter::new(false),
        words: words(query),
        star: Counter::new(false),
    };
    let result = binder.query(query, None);
    if binder.user_table.get() {
        return Ok(None);
    }
    let columns = result?;
    let mut bound = binder.bound.into_inner();
    bound.columns = columns.iter().cloned().collect();
    bound.param_types = binder
        .params
        .into_inner()
        .into_iter()
        .map(|t| {
            if t == 0 || t == ty::UNKNOWN {
                ty::TEXT
            } else {
                t
            }
        })
        .collect();
    bound.params = bound
        .param_types
        .iter()
        .zip(given.iter().copied().chain(std::iter::repeat(0)))
        .map(|(t, given)| {
            if is_reg(*t) && given == 0 {
                ty::TEXT
            } else {
                *t
            }
        })
        .collect();
    Ok(Some(bound))
}

struct Binder<'a> {
    source: &'a dyn Source,
    bound: RefCell<Bound>,
    params: RefCell<Vec<Ty>>,
    /// The CTEs in scope: their name, address and columns.
    ctes: RefCell<Vec<(String, usize, Arc<Output>)>>,
    user_table: Counter<bool>,
    /// The set-returning functions at the top of a select list.
    srf_allowed: RefCell<HashSet<usize>>,
    /// Whether window functions may be where the binder is.
    windows_allowed: Counter<bool>,
    /// The words of the query, by which it may name a column, and how many times each is not
    /// followed by a period, as a relation is named for its whole row.
    words: HashMap<String, usize>,
    /// Whether the select list of the `SELECT` whose `FROM` is bound selects `*`.
    star: Counter<bool>,
}

/// The common type of values of `types`, as `CASE` and `UNION` resolve it.
fn common_type(types: &[Ty]) -> Ty {
    let known: Vec<Ty> = types
        .iter()
        .copied()
        .filter(|t| *t != ty::UNKNOWN)
        .collect();
    let Some(first) = known.first().copied() else {
        return ty::UNKNOWN;
    };
    if known.iter().all(|t| *t == first) {
        return first;
    }
    if known.iter().all(|t| is_integer(*t) || is_float(*t)) {
        let rank = |t: Ty| match t {
            ty::INT2 => 1,
            ty::INT4 => 2,
            ty::OID => 3,
            ty::INT8 => 4,
            ty::NUMERIC => 5,
            ty::FLOAT4 => 6,
            ty::FLOAT8 => 7,
            _ => 3,
        };
        return known.into_iter().max_by_key(|t| rank(*t)).unwrap_or(first);
    }
    if known.iter().all(|t| is_text(*t)) {
        return ty::TEXT;
    }
    first
}

impl Binder<'_> {
    fn note(&self, expr: &Expr, t: Ty) -> Ty {
        self.bound.borrow_mut().exprs.insert(ptr(expr), t);
        t
    }

    fn param_index(n: &str) -> Option<usize> {
        n.trim_start_matches('$')
            .parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
    }

    /// Gives `expr`, if it is untyped, the type `t`: a parameter takes it, and a string literal
    /// is read as a value of it.
    #[recursive::recursive]
    fn coerce(&self, expr: &Expr, t: Ty) {
        if t == ty::UNKNOWN || t == 0 {
            return;
        }
        match expr {
            Expr::Nested(inner) => self.coerce(inner, t),
            Expr::Value(v) => match &v.value {
                Value::Placeholder(n) => {
                    if let Some(i) = Self::param_index(n) {
                        let mut params = self.params.borrow_mut();
                        if params.len() <= i {
                            params.resize(i + 1, 0);
                        }
                        if params[i] == 0 || params[i] == ty::UNKNOWN {
                            params[i] = t;
                        }
                        let t = params[i];
                        drop(params);
                        self.note(expr, t);
                    }
                }
                Value::SingleQuotedString(_)
                | Value::EscapedStringLiteral(_)
                | Value::DollarQuotedString(_)
                | Value::UnicodeStringLiteral(_)
                    if self.bound.borrow().ty(expr) == ty::UNKNOWN =>
                {
                    self.bound.borrow_mut().coerce.insert(ptr(expr), t);
                    self.note(expr, t);
                }
                _ => {}
            },
            _ => {}
        }
    }

    fn query(
        &self,
        query: &Query,
        parent: Option<&TScope<'_>>,
    ) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
        if !query.locks.is_empty() {
            return Err(unsupported("FOR UPDATE and FOR SHARE"));
        }
        if query.for_clause.is_some()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
        {
            return Err(unsupported("this clause"));
        }
        if let Some(fetch) = &query.fetch {
            if fetch.with_ties {
                return Err(unsupported("FETCH ... WITH TIES"));
            }
            if fetch.percent {
                return Err(unsupported("FETCH ... PERCENT"));
            }
            // `OFFSET n ROWS FETCH FIRST m ROWS ONLY` is one limit and its offset.
            if matches!(
                &query.limit_clause,
                Some(LimitClause::LimitOffset { limit: Some(_), .. })
                    | Some(LimitClause::OffsetCommaLimit { .. })
            ) {
                return Err(PgError::syntax("multiple LIMIT clauses not allowed"));
            }
        }
        let depth = self.ctes.borrow().len();
        let result = self.query_body(query, parent);
        self.ctes.borrow_mut().truncate(depth);
        let columns = result?;
        self.bound
            .borrow_mut()
            .outputs
            .insert(ptr(query), Arc::clone(&columns));
        Ok(columns)
    }

    fn query_body(
        &self,
        query: &Query,
        parent: Option<&TScope<'_>>,
    ) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                if cte.materialized.is_some() || cte.from.is_some() {
                    return Err(unsupported("this form of WITH"));
                }
                let name = ident(&cte.alias.name);
                let recursive = with.recursive && references_name(&cte.query, &name);
                let columns = if recursive {
                    self.recursive_cte(cte, &name, parent)?
                } else {
                    let columns = self.query(&cte.query, parent)?;
                    rename(&columns, &cte.alias)?
                };
                self.ctes
                    .borrow_mut()
                    .push((name, ptr(cte), Arc::clone(&columns)));
            }
        }
        let order = match &query.order_by {
            Some(order) => match &order.kind {
                OrderByKind::Expressions(exprs) => exprs.as_slice(),
                OrderByKind::All(_) => return Err(unsupported("ORDER BY ALL")),
            },
            None => &[],
        };
        let columns = self.set_expr(&query.body, parent, order)?;
        let empty = Vec::new();
        let scope = TScope {
            columns: &empty,
            parent,
            group: None,
            in_aggregate: false,
        };
        let mut limits: Vec<&Expr> = Vec::new();
        match &query.limit_clause {
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => {
                if !limit_by.is_empty() {
                    return Err(unsupported("LIMIT BY"));
                }
                limits.extend(limit.iter());
                limits.extend(offset.iter().map(|o| &o.value));
            }
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
                limits.push(offset);
                limits.push(limit);
            }
            None => {}
        }
        if let Some(quantity) = query.fetch.as_ref().and_then(|f| f.quantity.as_ref()) {
            limits.push(quantity);
        }
        for limit in limits {
            let t = self.expr(limit, &scope)?;
            self.coerce(limit, ty::INT8);
            if !is_integer(t) && !is_float(t) && t != ty::UNKNOWN {
                return Err(PgError::new(
                    code::DATATYPE_MISMATCH,
                    format!(
                        "argument of LIMIT must be type bigint, not type {}",
                        type_name(t)
                    ),
                ));
            }
        }
        Ok(columns)
    }

    fn recursive_cte(
        &self,
        cte: &sqlparser::ast::Cte,
        name: &str,
        parent: Option<&TScope<'_>>,
    ) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
        let query = &cte.query;
        let SetExpr::SetOperation {
            left,
            op: SetOperator::Union,
            right,
            ..
        } = query.body.as_ref()
        else {
            return Err(PgError::syntax(format!(
                "recursive query \"{name}\" does not have the form non-recursive-term UNION [ALL] recursive-term"
            )));
        };
        if query.order_by.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
            return Err(unsupported("ORDER BY or LIMIT in a recursive query"));
        }
        if query.with.is_some() {
            return Err(unsupported("WITH in a recursive query"));
        }
        let anchor = self.set_expr(left, parent, &[])?;
        let anchor: Vec<(String, Ty)> = anchor
            .iter()
            .map(|(n, t)| (n.clone(), if *t == ty::UNKNOWN { ty::TEXT } else { *t }))
            .collect();
        let columns = rename(&Arc::new(anchor), &cte.alias)?;
        self.ctes
            .borrow_mut()
            .push((name.to_string(), ptr(cte), Arc::clone(&columns)));
        let recursive = self.set_expr(right, parent, &[]);
        self.ctes.borrow_mut().pop();
        let recursive = recursive?;
        if recursive.len() != columns.len() {
            return Err(PgError::syntax(
                "each UNION query must have the same number of columns",
            ));
        }
        let mut bound = self.bound.borrow_mut();
        bound.recursive.insert(ptr(cte));
        bound
            .outputs
            .insert(ptr(query.as_ref()), Arc::clone(&columns));
        bound
            .outputs
            .insert(ptr(query.body.as_ref()), Arc::clone(&columns));
        Ok(columns)
    }

    #[recursive::recursive]
    fn set_expr(
        &self,
        body: &SetExpr,
        parent: Option<&TScope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
        let columns = match body {
            SetExpr::Select(select) => return self.select(select, body, parent, order),
            SetExpr::Query(query) => self.query(query, parent)?,
            SetExpr::SetOperation {
                left, op, right, ..
            } => {
                let l = self.set_expr(left, parent, &[])?;
                let r = self.set_expr(right, parent, &[])?;
                if l.len() != r.len() {
                    let what = match op {
                        SetOperator::Union => "UNION",
                        SetOperator::Intersect => "INTERSECT",
                        _ => "EXCEPT",
                    };
                    return Err(PgError::syntax(format!(
                        "each {what} query must have the same number of columns"
                    )));
                }
                let what = match op {
                    SetOperator::Union => "UNION",
                    SetOperator::Intersect => "INTERSECT",
                    _ => "EXCEPT",
                };
                // A column of a branch that is an untyped literal takes the other's type.
                let (lu, ru) = {
                    let bound = self.bound.borrow();
                    (
                        bound
                            .unknown
                            .get(&ptr(left.as_ref()))
                            .cloned()
                            .unwrap_or_default(),
                        bound
                            .unknown
                            .get(&ptr(right.as_ref()))
                            .cloned()
                            .unwrap_or_default(),
                    )
                };
                let mut columns = Vec::new();
                for (i, ((name, a), (_, b))) in l.iter().zip(r.iter()).enumerate() {
                    let a = if lu.get(i) == Some(&true) {
                        ty::UNKNOWN
                    } else {
                        *a
                    };
                    let b = if ru.get(i) == Some(&true) {
                        ty::UNKNOWN
                    } else {
                        *b
                    };
                    columns.push((name.clone(), output_of(unify(&[a, b], what)?)));
                }
                Arc::new(columns)
            }
            SetExpr::Values(values) => {
                let empty = Vec::new();
                let scope = TScope {
                    columns: &empty,
                    parent,
                    group: None,
                    in_aggregate: false,
                };
                let width = values.rows.first().map_or(0, |r| r.content.len());
                let mut types = vec![Vec::new(); width];
                for row in &values.rows {
                    if row.content.len() != width {
                        return Err(PgError::syntax("VALUES lists must all be the same length"));
                    }
                    for (i, e) in row.content.iter().enumerate() {
                        types[i].push(self.expr(e, &scope)?);
                    }
                }
                let types: Vec<Ty> = types
                    .iter()
                    .map(|t| unify(t, "VALUES"))
                    .collect::<Result<_, _>>()?;
                for row in &values.rows {
                    for (e, t) in row.content.iter().zip(&types) {
                        self.coerce(e, *t);
                    }
                }
                Arc::new(
                    types
                        .into_iter()
                        .enumerate()
                        .map(|(i, t)| (format!("column{}", i + 1), t))
                        .collect(),
                )
            }
            other => return Err(unsupported(format!("{other}"))),
        };
        self.bound
            .borrow_mut()
            .outputs
            .insert(ptr(body), Arc::clone(&columns));
        // The keys of a set operation's order name its output columns.
        let output: Columns = columns
            .iter()
            .map(|(name, t)| Col {
                qualifier: None,
                name: name.clone(),
                ty: *t,
                hidden: false,
                system: false,
            })
            .collect();
        let scope = TScope {
            columns: &output,
            parent,
            group: None,
            in_aggregate: false,
        };
        for o in order {
            match ordinal(&o.expr) {
                Some(i) if i < columns.len() => {
                    self.bound
                        .borrow_mut()
                        .order
                        .insert(ptr(&o.expr), OrderTarget::Output(i));
                }
                Some(i) => {
                    return Err(PgError::new(
                        "42P10",
                        format!("ORDER BY position {} is not in select list", i + 1),
                    ));
                }
                None => {
                    self.expr(&o.expr, &scope)?;
                    self.bound
                        .borrow_mut()
                        .order
                        .insert(ptr(&o.expr), OrderTarget::Input);
                }
            }
        }
        Ok(columns)
    }

    fn select(
        &self,
        select: &Select,
        body: &SetExpr,
        parent: Option<&TScope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
        if select.into.is_some() {
            return Err(unsupported("SELECT INTO"));
        }
        if select.top.is_some()
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || !select.connect_by.is_empty()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || !select.named_window.is_empty()
            || select.qualify.is_some()
            || select.value_table_mode.is_some()
            || select.exclude.is_some()
            || select.select_modifiers.is_some()
            || !select.optimizer_hints.is_empty()
        {
            return Err(unsupported("this clause of SELECT"));
        }
        let selects_star = select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        });
        let outer_star = self.star.replace(selects_star);
        let from = self.from(&select.from, parent);
        self.star.set(outer_star);
        let (columns, star) = from?;
        let columns = Arc::new(columns);
        self.bound
            .borrow_mut()
            .layouts
            .insert(ptr(select), Arc::clone(&columns));
        if star
            .iter()
            .copied()
            .ne((0..columns.len()).filter(|i| !columns[*i].hidden && !columns[*i].system))
        {
            self.bound
                .borrow_mut()
                .stars
                .insert(ptr(select), star.clone());
        }
        let scope = TScope {
            columns: &columns,
            parent,
            group: None,
            in_aggregate: false,
        };
        if let Some(selection) = &select.selection {
            if contains_aggregate(selection) {
                return Err(PgError::new(
                    "42803",
                    "aggregate functions are not allowed in WHERE",
                ));
            }
            let t = self.expr(selection, &scope)?;
            self.condition(selection, t, "WHERE")?;
        }
        let group_by: Vec<&Expr> = match &select.group_by {
            GroupByExpr::Expressions(exprs, modifiers) => {
                if !modifiers.is_empty() {
                    return Err(unsupported("GROUP BY modifiers"));
                }
                exprs.iter().collect()
            }
            GroupByExpr::All(_) => return Err(unsupported("GROUP BY ALL")),
        };
        let projected = |i: usize| match select.projection.get(i) {
            Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) => Ok(e),
            _ => Err(PgError::new(
                "42P10",
                format!("GROUP BY position {} is not in select list", i + 1),
            )),
        };
        let mut group_exprs = Vec::new();
        for e in group_by {
            let e = match ordinal(e) {
                Some(i) => projected(i)?,
                None => match e {
                    // A name that only an output column has names it.
                    Expr::Identifier(id) if !columns.iter().any(|c| c.name == ident(id)) => select
                        .projection
                        .iter()
                        .find_map(|item| match item {
                            SelectItem::ExprWithAlias { expr, alias }
                                if ident(alias) == ident(id) =>
                            {
                                Some(expr)
                            }
                            _ => None,
                        })
                        .unwrap_or(e),
                    e => e,
                },
            };
            if contains_aggregate(e) {
                return Err(PgError::new(
                    "42803",
                    "aggregate functions are not allowed in GROUP BY",
                ));
            }
            self.expr(e, &scope)?;
            group_exprs.push(e);
        }
        let has_aggregate = select.projection.iter().any(|item| match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                contains_aggregate(e)
            }
            _ => false,
        }) || select.having.is_some()
            || order.iter().any(|o| contains_aggregate(&o.expr));
        let grouped = !group_exprs.is_empty() || has_aggregate;
        let group_columns: HashSet<usize> = {
            let bound = self.bound.borrow();
            group_exprs
                .iter()
                .filter_map(|e| match bound.refs.get(&ptr(*e)) {
                    Some((0, i)) if is_column(e) => Some(*i),
                    _ => None,
                })
                .collect()
        };
        let group = GroupInfo {
            exprs: group_exprs,
            columns: group_columns,
        };
        if grouped {
            self.bound.borrow_mut().grouped.insert(ptr(select));
        }
        let pscope = TScope {
            columns: &columns,
            parent,
            group: grouped.then_some(&group),
            in_aggregate: false,
        };
        let mut output: Vec<(String, Ty)> = Vec::new();
        let mut output_exprs: Vec<Option<&Expr>> = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(options) => {
                    if wildcard_has_options(options) {
                        return Err(unsupported("options of *"));
                    }
                    if columns.is_empty() {
                        return Err(PgError::syntax(
                            "SELECT * with no tables specified is not valid",
                        ));
                    }
                    for &i in &star {
                        let c = &columns[i];
                        self.bound.borrow_mut().names.insert(c.name.clone());
                        if let Some(g) = pscope.group
                            && !g.columns.contains(&i)
                        {
                            return Err(grouping_error(&c.name));
                        }
                        output.push((c.name.clone(), c.ty));
                        output_exprs.push(None);
                    }
                }
                SelectItem::QualifiedWildcard(kind, options) => {
                    if wildcard_has_options(options) {
                        return Err(unsupported("options of *"));
                    }
                    let qualifier = match kind {
                        SelectItemQualifiedWildcardKind::ObjectName(name) => {
                            object_name(name).last().cloned()
                        }
                        SelectItemQualifiedWildcardKind::Expr(_) => {
                            return Err(unsupported("(expression).*"));
                        }
                    };
                    let mut any = false;
                    for (i, c) in columns.iter().enumerate() {
                        if c.qualifier != qualifier || c.system {
                            continue;
                        }
                        self.bound.borrow_mut().names.insert(c.name.clone());
                        any = true;
                        if let Some(g) = pscope.group
                            && !g.columns.contains(&i)
                        {
                            return Err(grouping_error(&c.name));
                        }
                        output.push((c.name.clone(), c.ty));
                        output_exprs.push(None);
                    }
                    if !any {
                        return Err(PgError::new(
                            code::UNDEFINED_TABLE,
                            format!(
                                "missing FROM-clause entry for table \"{}\"",
                                qualifier.unwrap_or_default()
                            ),
                        ));
                    }
                }
                SelectItem::UnnamedExpr(e) => {
                    let t = self.output_expr(e, &pscope)?;
                    output.push((column_name(e), t));
                    output_exprs.push(Some(e));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let t = self.output_expr(expr, &pscope)?;
                    output.push((ident(alias), t));
                    output_exprs.push(Some(expr));
                }
                SelectItem::ExprWithAliases { .. } => return Err(unsupported("multiple aliases")),
            }
        }
        if let Some(having) = &select.having {
            let t = self.expr(having, &pscope)?;
            self.condition(having, t, "HAVING")?;
        }
        for o in order {
            if o.with_fill.is_some() {
                return Err(unsupported("WITH FILL"));
            }
            let target = match ordinal(&o.expr) {
                Some(i) if i < output.len() => OrderTarget::Output(i),
                Some(i) => {
                    return Err(PgError::new(
                        "42P10",
                        format!("ORDER BY position {} is not in select list", i + 1),
                    ));
                }
                None => {
                    let by_name = match &o.expr {
                        Expr::Identifier(id) => {
                            let name = ident(id);
                            let found: Vec<usize> = output
                                .iter()
                                .enumerate()
                                .filter(|(_, (n, _))| *n == name)
                                .map(|(i, _)| i)
                                .collect();
                            match found.as_slice() {
                                [] => None,
                                [i] => Some(*i),
                                _ => {
                                    return Err(PgError::new(
                                        "42702",
                                        format!("ORDER BY \"{name}\" is ambiguous"),
                                    ));
                                }
                            }
                        }
                        _ => None,
                    };
                    match by_name {
                        Some(i) => OrderTarget::Output(i),
                        None => {
                            let same = output_exprs
                                .iter()
                                .position(|e| e.is_some_and(|e| *e == o.expr));
                            match same {
                                Some(i) => {
                                    self.output_expr(&o.expr, &pscope)?;
                                    OrderTarget::Output(i)
                                }
                                None if matches!(select.distinct, Some(Distinct::Distinct)) => {
                                    return Err(PgError::new(
                                        "42P10",
                                        "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                                    ));
                                }
                                None => {
                                    self.output_expr(&o.expr, &pscope)?;
                                    OrderTarget::Input
                                }
                            }
                        }
                    }
                }
            };
            self.bound.borrow_mut().order.insert(ptr(&o.expr), target);
        }
        if let Some(Distinct::On(on)) = &select.distinct {
            self.distinct_on(on, order, &output, &output_exprs, &pscope)?;
        }
        self.bound.borrow_mut().unknown.insert(
            ptr(body),
            output.iter().map(|(_, t)| *t == ty::UNKNOWN).collect(),
        );
        let output: Vec<(String, Ty)> = output
            .into_iter()
            .map(|(n, t)| (n, if t == ty::UNKNOWN { ty::TEXT } else { t }))
            .collect();
        for (e, (_, t)) in output_exprs.iter().zip(&output) {
            if let Some(e) = e {
                self.coerce(e, *t);
            }
        }
        let output = Arc::new(output);
        self.bound
            .borrow_mut()
            .outputs
            .insert(ptr(body), Arc::clone(&output));
        Ok(output)
    }

    /// Binds the expressions of `DISTINCT ON`, which name output columns as `ORDER BY` does,
    /// and must be those that the query's order starts with.
    fn distinct_on(
        &self,
        on: &[Expr],
        order: &[OrderByExpr],
        output: &[(String, Ty)],
        output_exprs: &[Option<&Expr>],
        scope: &TScope<'_>,
    ) -> Result<(), PgError> {
        // What an expression of `DISTINCT ON` or `ORDER BY` names: an output column, or an
        // expression of the input.
        let target = |e: &Expr| -> Option<usize> {
            match ordinal(e) {
                Some(i) => Some(i),
                None => match e {
                    Expr::Identifier(id)
                        if output.iter().filter(|(n, _)| *n == ident(id)).count() == 1 =>
                    {
                        output.iter().position(|(n, _)| *n == ident(id))
                    }
                    e => output_exprs.iter().position(|o| o.is_some_and(|o| o == e)),
                },
            }
        };
        for e in on {
            let t = match ordinal(e) {
                Some(i) if i >= output.len() => {
                    return Err(PgError::new(
                        "42P10",
                        format!(
                            "SELECT DISTINCT ON position {} is not in select list",
                            i + 1
                        ),
                    ));
                }
                Some(i) => OrderTarget::Output(i),
                None => match target(e) {
                    Some(i) => OrderTarget::Output(i),
                    None => {
                        self.output_expr(e, scope)?;
                        OrderTarget::Input
                    }
                },
            };
            self.bound.borrow_mut().order.insert(ptr(e), t);
        }
        let same = |a: &Expr, b: &Expr| match (target(a), target(b)) {
            (Some(x), Some(y)) => x == y,
            _ => a == b,
        };
        for o in order.iter().take(on.len()) {
            if !on.iter().any(|e| same(e, &o.expr)) {
                return Err(PgError::new(
                    "42P10",
                    "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
                ));
            }
        }
        Ok(())
    }

    fn condition(&self, expr: &Expr, t: Ty, clause: &str) -> Result<(), PgError> {
        self.coerce(expr, ty::BOOL);
        if t == ty::BOOL || t == ty::UNKNOWN {
            Ok(())
        } else {
            Err(PgError::new(
                code::DATATYPE_MISMATCH,
                format!(
                    "argument of {clause} must be type boolean, not type {}",
                    type_name(t)
                ),
            ))
        }
    }

    /// Binds an expression of a select list or `ORDER BY`, where window functions and, at its
    /// top, set-returning functions may be.
    fn output_expr(&self, expr: &Expr, scope: &TScope<'_>) -> Result<Ty, PgError> {
        if let Some(f) = srf_call(expr) {
            self.srf_allowed.borrow_mut().insert(ptr(f));
        }
        let before = self.windows_allowed.replace(true);
        let result = self.expr(expr, scope);
        self.windows_allowed.set(before);
        result
    }

    /// The positions of the columns of `relation` that the query can read: those it names by
    /// a word, unless it selects `*`, renames them or may name the relation for its whole row.
    fn read_columns(
        &self,
        relation: &RelationRef,
        alias: Option<&TableAlias>,
        table_name: &str,
    ) -> Vec<usize> {
        // A word that declares an alias is not counted, but a table named without one is
        // counted where the `FROM` clause names it.
        let (qualifier, declared) = match alias {
            Some(a) => (ident(&a.name), 0),
            None => (table_name.to_string(), 1),
        };
        let all = self.star.get()
            || alias.is_some_and(|a| !a.columns.is_empty())
            || self.words.get(&qualifier).copied().unwrap_or(0) > declared;
        (0..relation.columns.len())
            .filter(|i| all || self.words.contains_key(&relation.columns[*i].0))
            .collect()
    }

    /// The columns of a `FROM` clause, and those that `*` selects of them, in order.
    fn from(
        &self,
        from: &[TableWithJoins],
        parent: Option<&TScope<'_>>,
    ) -> Result<(Columns, Vec<usize>), PgError> {
        let mut columns = Columns::new();
        let mut star = Vec::new();
        for item in from {
            let start = columns.len();
            self.table_with_joins(item, &mut columns, parent)?;
            match self.bound.borrow().stars.get(&ptr(item)) {
                Some(order) => star.extend(order),
                None => star.extend(
                    (start..columns.len()).filter(|i| !columns[*i].hidden && !columns[*i].system),
                ),
            }
        }
        Ok((columns, star))
    }

    /// The columns that `*` selects of the columns from `start` to `end` of a factor, or of
    /// the table with joins that the factor is.
    fn star_of(&self, factor: &TableFactor, columns: &Columns, start: usize) -> Vec<usize> {
        if let TableFactor::NestedJoin {
            table_with_joins, ..
        } = factor
            && let Some(order) = self
                .bound
                .borrow()
                .stars
                .get(&ptr(table_with_joins.as_ref()))
        {
            return order.clone();
        }
        (start..columns.len())
            .filter(|i| !columns[*i].hidden && !columns[*i].system)
            .collect()
    }

    fn table_with_joins(
        &self,
        item: &TableWithJoins,
        columns: &mut Columns,
        parent: Option<&TScope<'_>>,
    ) -> Result<(), PgError> {
        let first = columns.len();
        self.factor(&item.relation, columns, parent)?;
        // The columns that `*` selects: those of `USING` first, then the others of each side.
        let mut star = self.star_of(&item.relation, columns, first);
        let mut reordered = self.bound.borrow().stars.contains_key(&ptr(item));
        for join in &item.joins {
            let start = columns.len();
            self.factor(&join.relation, columns, parent)?;
            let right_star = self.star_of(&join.relation, columns, start);
            let mut keys: Vec<usize> = Vec::new();
            let constraint = match &join.join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::CrossJoin(c) => c,
                other => {
                    return Err(unsupported(
                        format!("{other:?}")
                            .split('(')
                            .next()
                            .unwrap_or("this join")
                            .to_string(),
                    ));
                }
            };
            match constraint {
                JoinConstraint::On(on) => {
                    if contains_aggregate(on) {
                        return Err(PgError::new(
                            "42803",
                            "aggregate functions are not allowed in JOIN conditions",
                        ));
                    }
                    let scope = TScope {
                        columns,
                        parent,
                        group: None,
                        in_aggregate: false,
                    };
                    let t = self.expr(on, &scope)?;
                    self.condition(on, t, "JOIN/ON")?;
                }
                JoinConstraint::Using(names) => {
                    // A right or full join has a column of each name of its own, of the value
                    // of either side.
                    let merged = matches!(
                        join.join_operator,
                        JoinOperator::Right(_)
                            | JoinOperator::RightOuter(_)
                            | JoinOperator::FullOuter(_)
                    );
                    for name in names {
                        let name = object_name(name).join(".");
                        let left: Vec<usize> = (0..start)
                            .filter(|i| columns[*i].name == name && !columns[*i].hidden)
                            .collect();
                        let right: Vec<usize> = (start..columns.len())
                            .filter(|i| columns[*i].name == name)
                            .collect();
                        match (left.as_slice(), right.as_slice()) {
                            ([l], [r]) => {
                                let (l, r) = (*l, *r);
                                columns[r].hidden = true;
                                let m = if merged {
                                    let t = unify(&[columns[l].ty, columns[r].ty], "JOIN/USING")?;
                                    columns[l].hidden = true;
                                    columns.push(Col {
                                        qualifier: None,
                                        name: name.clone(),
                                        ty: t,
                                        hidden: false,
                                        system: false,
                                    });
                                    Some(columns.len() - 1)
                                } else {
                                    comparable(columns[l].ty, columns[r].ty, "=")?;
                                    None
                                };
                                keys.push(m.unwrap_or(l));
                                self.bound
                                    .borrow_mut()
                                    .using
                                    .entry(ptr(join))
                                    .or_default()
                                    .push((l, r, m));
                            }
                            ([], _) | (_, []) => {
                                return Err(PgError::new(
                                    code::UNDEFINED_COLUMN,
                                    format!(
                                        "column \"{name}\" specified in USING clause does not exist in {} table",
                                        if left.is_empty() { "left" } else { "right" }
                                    ),
                                ));
                            }
                            _ => {
                                return Err(PgError::new(
                                    "42702",
                                    format!("common column name \"{name}\" appears more than once"),
                                ));
                            }
                        }
                    }
                }
                JoinConstraint::Natural => return Err(unsupported("NATURAL JOIN")),
                JoinConstraint::None => {}
            }
            if keys.is_empty() {
                star.extend(right_star);
            } else {
                reordered = true;
                let mut next = keys.clone();
                next.extend(
                    star.iter()
                        .chain(&right_star)
                        .filter(|i| !keys.contains(i) && !columns[**i].hidden),
                );
                star = next;
            }
        }
        if reordered {
            self.bound.borrow_mut().stars.insert(ptr(item), star);
        }
        Ok(())
    }

    fn factor(
        &self,
        factor: &TableFactor,
        columns: &mut Columns,
        parent: Option<&TScope<'_>>,
    ) -> Result<(), PgError> {
        let start = columns.len();
        let prefix = columns.clone();
        let lateral_scope = TScope {
            columns: &prefix,
            parent,
            group: None,
            in_aggregate: false,
        };
        let (kind, names, alias, default_qualifier, lateral): (
            FactorKind,
            Output,
            Option<&TableAlias>,
            Option<String>,
            bool,
        ) = match factor {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                if !with_hints.is_empty()
                    || version.is_some()
                    || !partitions.is_empty()
                    || json_path.is_some()
                    || sample.is_some()
                    || !index_hints.is_empty()
                {
                    return Err(unsupported(format!("this reference to {name}")));
                }
                let parts = object_name(name);
                if let Some(args) = args {
                    let fname = match parts.as_slice() {
                        [n] => n.clone(),
                        [s, n] if s == "pg_catalog" || s == "information_schema" => n.clone(),
                        _ => return Err(undefined_function(&parts.join("."))),
                    };
                    let args = table_function_args(&args.args)?;
                    let (kind, names, lateral) = self.function_factor(
                        &fname,
                        &args,
                        *with_ordinality,
                        alias.as_ref(),
                        &lateral_scope,
                    )?;
                    (kind, names, alias.as_ref(), Some(fname), lateral)
                } else {
                    if *with_ordinality {
                        return Err(PgError::syntax("WITH ORDINALITY of a table"));
                    }
                    let table_name = parts.last().cloned().unwrap_or_default();
                    let cte = (parts.len() == 1)
                        .then(|| {
                            self.ctes
                                .borrow()
                                .iter()
                                .rev()
                                .find(|(n, _, _)| *n == table_name)
                                .map(|(_, p, c)| (*p, Arc::clone(c)))
                        })
                        .flatten();
                    match cte {
                        Some((cte, cols)) => (
                            FactorKind::Cte(cte),
                            cols.iter().cloned().collect(),
                            alias.as_ref(),
                            Some(table_name),
                            false,
                        ),
                        None => {
                            let schema =
                                (parts.len() >= 2).then(|| parts[parts.len() - 2].as_str());
                            if parts.len() > 3 {
                                return Err(PgError::syntax(format!(
                                    "improper qualified name (too many dotted names): {}",
                                    parts.join(".")
                                )));
                            }
                            match self.source.relation(schema, &table_name) {
                                Some(relation) => {
                                    self.bound
                                        .borrow_mut()
                                        .names
                                        .insert(relation.name.to_string());
                                    let kept =
                                        self.read_columns(&relation, alias.as_ref(), &table_name);
                                    let names =
                                        kept.iter().map(|i| relation.columns[*i].clone()).collect();
                                    (
                                        FactorKind::Catalog {
                                            relation,
                                            columns: Arc::new(kept),
                                        },
                                        names,
                                        alias.as_ref(),
                                        Some(table_name),
                                        false,
                                    )
                                }
                                None => {
                                    if !matches!(schema, Some("pg_catalog" | "information_schema"))
                                    {
                                        self.user_table.set(true);
                                    }
                                    return Err(PgError::new(
                                        code::UNDEFINED_TABLE,
                                        format!("relation \"{}\" does not exist", parts.join(".")),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if sample.is_some() {
                    return Err(unsupported("TABLESAMPLE"));
                }
                let names = if *lateral {
                    self.query(subquery, Some(&lateral_scope))?
                } else {
                    self.query(subquery, parent)?
                };
                (
                    FactorKind::Derived,
                    names.iter().cloned().collect(),
                    alias.as_ref(),
                    None,
                    *lateral,
                )
            }
            TableFactor::Function {
                name,
                args,
                with_ordinality,
                alias,
                ..
            } => {
                let parts = object_name(name);
                let fname = parts.last().cloned().unwrap_or_default();
                let args = table_function_args(args)?;
                let (kind, names, lateral) = self.function_factor(
                    &fname,
                    &args,
                    *with_ordinality,
                    alias.as_ref(),
                    &lateral_scope,
                )?;
                (kind, names, alias.as_ref(), Some(fname), lateral)
            }
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset,
                with_ordinality,
                ..
            } => {
                if *with_offset {
                    return Err(unsupported("WITH OFFSET"));
                }
                let args: Vec<&Expr> = array_exprs.iter().collect();
                let (kind, names, lateral) = self.function_factor(
                    "unnest",
                    &args,
                    *with_ordinality,
                    alias.as_ref(),
                    &lateral_scope,
                )?;
                (
                    kind,
                    names,
                    alias.as_ref(),
                    Some("unnest".to_string()),
                    lateral,
                )
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                if alias.is_some() {
                    return Err(unsupported("an alias of a parenthesized join"));
                }
                self.table_with_joins(table_with_joins, columns, parent)?;
                let width = columns.len() - start;
                self.bound.borrow_mut().factors.insert(
                    ptr(factor),
                    FactorLayout {
                        start,
                        width,
                        kind: FactorKind::Nested,
                        lateral: false,
                    },
                );
                return Ok(());
            }
            other => return Err(unsupported(format!("{other}"))),
        };
        let qualifier = alias.map(|a| ident(&a.name)).or(default_qualifier);
        if let Some(alias) = alias {
            if alias.columns.len() > names.len() {
                return Err(PgError::syntax(format!(
                    "table \"{}\" has {} columns available but {} columns specified",
                    ident(&alias.name),
                    names.len(),
                    alias.columns.len()
                )));
            }
            if alias.columns.iter().any(|c| c.data_type.is_some()) {
                return Err(unsupported("a column definition list"));
            }
        }
        let renamed: Vec<String> = alias
            .map(|a| a.columns.iter().map(|c| ident(&c.name)).collect())
            .unwrap_or_default();
        let mut width = names.len();
        for (i, (name, t)) in names.into_iter().enumerate() {
            columns.push(Col {
                qualifier: qualifier.clone(),
                name: renamed.get(i).cloned().unwrap_or(name),
                ty: t,
                hidden: false,
                system: false,
            });
        }
        // A table of the catalog has the system column `tableoid`.
        if matches!(kind, FactorKind::Catalog { .. }) {
            columns.push(Col {
                qualifier: qualifier.clone(),
                name: "tableoid".to_string(),
                ty: ty::OID,
                hidden: false,
                system: true,
            });
            width += 1;
        }
        self.bound.borrow_mut().factors.insert(
            ptr(factor),
            FactorLayout {
                start,
                width,
                kind,
                lateral: lateral && start > 0,
            },
        );
        Ok(())
    }

    /// Binds a set-returning function in `FROM`: what it is, its columns, and whether its
    /// arguments read the columns of the factors before it.
    fn function_factor(
        &self,
        name: &str,
        args: &[&Expr],
        ordinality: bool,
        alias: Option<&TableAlias>,
        scope: &TScope<'_>,
    ) -> Result<FactorBinding, PgError> {
        let mut types = Vec::new();
        for arg in args {
            types.push(self.expr(arg, scope)?);
        }
        let lateral = {
            let bound = self.bound.borrow();
            args.iter().any(|a| reads_scope(a, &bound, 0))
        };
        // A function of one column names it after its alias.
        let single = |default: &str| {
            alias
                .filter(|a| a.columns.is_empty())
                .map_or_else(|| default.to_string(), |a| ident(&a.name))
        };
        let mut names: Vec<(String, Ty)> = match name {
            "unnest" => {
                if args.is_empty() {
                    return Err(undefined_function("unnest()"));
                }
                let mut names = Vec::new();
                for (arg, t) in args.iter().zip(&types) {
                    let element = self.array_argument(arg, *t, "unnest")?;
                    names.push((
                        if args.len() == 1 {
                            single("unnest")
                        } else {
                            "unnest".to_string()
                        },
                        element,
                    ));
                }
                let kind = FactorKind::Unnest { ordinality };
                if ordinality {
                    names.push(("ordinality".to_string(), ty::INT8));
                }
                return Ok((kind, names, lateral));
            }
            "generate_series" => {
                let t = self.series_type(args, &types)?;
                vec![(single("generate_series"), t)]
            }
            "generate_subscripts" => {
                self.subscripts_args(args, &types)?;
                vec![(single("generate_subscripts"), ty::INT4)]
            }
            "_pg_expandarray" => {
                let [arg] = args else {
                    return Err(undefined_function("_pg_expandarray"));
                };
                let element = self.array_argument(arg, types[0], "_pg_expandarray")?;
                vec![("x".to_string(), element), ("n".to_string(), ty::INT4)]
            }
            "aclexplode" => {
                let [arg] = args else {
                    return Err(undefined_function("aclexplode"));
                };
                self.array_argument(arg, types[0], "aclexplode")?;
                ACL_ROW_FIELDS
                    .iter()
                    .map(|(name, t)| ((*name).to_string(), *t))
                    .collect()
            }
            other => {
                if is_aggregate_name(other) || WINDOW_FUNCTIONS.contains(&other) {
                    return Err(PgError::new(
                        "42803",
                        "aggregate functions are not allowed in functions in FROM",
                    ));
                }
                let (kind, mut names) = match self.source.table_function(other, &types) {
                    Some(columns) => {
                        self.bound.borrow_mut().names.insert(other.to_string());
                        (FactorKind::Table { ordinality }, columns)
                    }
                    // A function of one value is a relation of one row, named after it.
                    None => {
                        let t = self.scalar_type(other, args, &types)?;
                        (
                            FactorKind::Scalar { ordinality },
                            vec![(single(other), output_of(t))],
                        )
                    }
                };
                if names.len() == 1 && alias.is_some_and(|a| a.columns.is_empty()) {
                    names[0].0 = single(other);
                }
                if ordinality {
                    names.push(("ordinality".to_string(), ty::INT8));
                }
                return Ok((kind, names, lateral));
            }
        };
        if ordinality {
            names.push(("ordinality".to_string(), ty::INT8));
        }
        Ok((FactorKind::Function { ordinality }, names, lateral))
    }

    fn array_argument(&self, arg: &Expr, t: Ty, function: &str) -> Result<Ty, PgError> {
        if t == ty::UNKNOWN {
            self.coerce(arg, ty::TEXT_ARRAY);
            return Ok(ty::TEXT);
        }
        element_of(t).ok_or_else(|| undefined_function(&format!("{function}({})", type_name(t))))
    }

    fn series_type(&self, args: &[&Expr], types: &[Ty]) -> Result<Ty, PgError> {
        if !(2..=3).contains(&args.len()) {
            return Err(undefined_function("generate_series"));
        }
        let t = common_type(types);
        let t = match t {
            ty::UNKNOWN | ty::INT2 | ty::INT4 => ty::INT4,
            ty::INT8 => ty::INT8,
            other => {
                return Err(unsupported(format!(
                    "generate_series of {}",
                    type_name(other)
                )));
            }
        };
        for arg in args {
            self.coerce(arg, t);
        }
        Ok(t)
    }

    fn subscripts_args(&self, args: &[&Expr], types: &[Ty]) -> Result<(), PgError> {
        if !(2..=3).contains(&args.len()) || element_of(types[0]).is_none() {
            return Err(undefined_function("generate_subscripts"));
        }
        self.coerce(args[1], ty::INT4);
        if let Some(reverse) = args.get(2) {
            self.coerce(reverse, ty::BOOL);
        }
        Ok(())
    }

    #[recursive::recursive]
    fn expr(&self, e: &Expr, scope: &TScope<'_>) -> Result<Ty, PgError> {
        if let Some(group) = scope.group
            && !scope.in_aggregate
            && !is_column(e)
            && group.exprs.contains(&e)
        {
            let free = TScope {
                columns: scope.columns,
                parent: scope.parent,
                group: None,
                in_aggregate: false,
            };
            return self.expr(e, &free);
        }
        let t = match e {
            Expr::Identifier(id) => {
                let name = ident(id);
                match self.column(e, scope, None, &name) {
                    Ok(t) => t,
                    Err(error) => match keyword_function(&name) {
                        Some(t) => t,
                        None if error.code == code::UNDEFINED_COLUMN
                            && self.whole_row(e, scope, &name) =>
                        {
                            ty::RECORD
                        }
                        None => return Err(error),
                    },
                }
            }
            Expr::CompoundIdentifier(ids) => {
                let parts: Vec<String> = ids.iter().map(ident).collect();
                match parts.as_slice() {
                    [.., q, n] => self.column(e, scope, Some(q), n)?,
                    _ => return Err(PgError::syntax("invalid column reference")),
                }
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                self.access(e, root, access_chain, scope)?
            }
            Expr::Value(v) => match &v.value {
                Value::Number(n, _) => {
                    if let Ok(i) = n.parse::<i64>() {
                        if i32::try_from(i).is_ok() {
                            ty::INT4
                        } else {
                            ty::INT8
                        }
                    } else {
                        Dec::parse(n)?;
                        ty::NUMERIC
                    }
                }
                Value::SingleQuotedString(_)
                | Value::EscapedStringLiteral(_)
                | Value::UnicodeStringLiteral(_)
                | Value::DollarQuotedString(_) => {
                    let coerced = self.bound.borrow().coerce.get(&ptr(e)).copied();
                    coerced.unwrap_or(ty::UNKNOWN)
                }
                Value::Boolean(_) => ty::BOOL,
                Value::Null => ty::UNKNOWN,
                Value::Placeholder(n) => {
                    let i = Self::param_index(n).ok_or_else(|| {
                        PgError::new(
                            code::UNDEFINED_PARAMETER,
                            format!("there is no parameter {n}"),
                        )
                    })?;
                    let mut params = self.params.borrow_mut();
                    if params.len() <= i {
                        params.resize(i + 1, 0);
                    }
                    match params[i] {
                        0 => ty::UNKNOWN,
                        t => t,
                    }
                }
                other => return Err(unsupported(format!("the literal {other}"))),
            },
            Expr::TypedString(typed) => {
                let t = sql_type(&typed.data_type)?;
                self.bound.borrow_mut().coerce.insert(ptr(e), t);
                t
            }
            Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => self.expr(inner, scope)?,
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                self.expr(inner, scope)?;
                ty::BOOL
            }
            Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner) => {
                let t = self.expr(inner, scope)?;
                self.condition(inner, t, "IS TRUE")?;
                ty::BOOL
            }
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                let ta = self.expr(a, scope)?;
                let tb = self.expr(b, scope)?;
                comparable(ta, tb, "=")?;
                self.coerce(a, tb);
                self.coerce(b, ta);
                ty::BOOL
            }
            Expr::UnaryOp { op, expr: inner } => {
                let t = self.expr(inner, scope)?;
                match op {
                    UnaryOperator::Not => {
                        self.condition(inner, t, "NOT")?;
                        ty::BOOL
                    }
                    UnaryOperator::Minus | UnaryOperator::Plus => {
                        if !(is_integer(t) || is_float(t)) {
                            return Err(PgError::new(
                                code::UNDEFINED_FUNCTION,
                                format!("operator does not exist: {op} {}", type_name(t)),
                            ));
                        }
                        t
                    }
                    other => return Err(unsupported(format!("the operator {other}"))),
                }
            }
            Expr::BinaryOp { left, op, right } => self.binary(left, op, right, scope)?,
            Expr::InList { expr, list, .. } => {
                let t = self.expr(expr, scope)?;
                let mut types = vec![t];
                for item in list {
                    types.push(self.expr(item, scope)?);
                }
                for item in &types[1..] {
                    comparable(t, *item, "=")?;
                }
                let common = unify(&types, "IN")?;
                self.coerce(expr, common);
                for item in list {
                    self.coerce(item, common);
                }
                ty::BOOL
            }
            Expr::InSubquery { expr, subquery, .. } => {
                let t = self.expr(expr, scope)?;
                let columns = self.query(subquery, Some(scope))?;
                let width = match expr.as_ref() {
                    Expr::Tuple(items) => items.len(),
                    _ => 1,
                };
                if columns.len() != width {
                    return Err(PgError::syntax(if columns.len() > width {
                        "subquery has too many columns"
                    } else {
                        "subquery has too few columns"
                    }));
                }
                if width == 1 {
                    comparable(t, columns[0].1, "=")?;
                    self.coerce(expr, columns[0].1);
                }
                ty::BOOL
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                let t = self.expr(expr, scope)?;
                let tl = self.expr(low, scope)?;
                let th = self.expr(high, scope)?;
                comparable(t, tl, ">=")?;
                comparable(t, th, "<=")?;
                let common = common_type(&[t, tl, th]);
                for e in [expr, low, high] {
                    self.coerce(e, common);
                }
                ty::BOOL
            }
            Expr::Like {
                any,
                expr,
                pattern,
                escape_char,
                ..
            }
            | Expr::ILike {
                any,
                expr,
                pattern,
                escape_char,
                ..
            } => {
                if *any {
                    return Err(unsupported("LIKE ANY"));
                }
                self.expr(expr, scope)?;
                self.expr(pattern, scope)?;
                self.coerce(expr, ty::TEXT);
                self.coerce(pattern, ty::TEXT);
                if let Some(escape) = escape_char {
                    escape_of(Some(&escape.value))?;
                }
                ty::BOOL
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            }
            | Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                comparison(compare_op)?;
                let t = self.expr(left, scope)?;
                let element = match right.as_ref() {
                    Expr::Subquery(q) => {
                        let columns = self.query(q, Some(scope))?;
                        if columns.len() != 1 {
                            return Err(PgError::syntax("subquery has too many columns"));
                        }
                        columns[0].1
                    }
                    other => {
                        let rt = self.expr(other, scope)?;
                        if rt == ty::UNKNOWN {
                            let array = array_of(t).unwrap_or(ty::TEXT_ARRAY);
                            self.coerce(other, array);
                            element_of(array).unwrap_or(ty::TEXT)
                        } else {
                            element_of(rt).ok_or_else(|| {
                                PgError::new(
                                    "42809",
                                    "op ANY/ALL (array) requires array on right side",
                                )
                            })?
                        }
                    }
                };
                if matches!(
                    normalize_operator(compare_op)?,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) {
                    comparable(t, element, &compare_op.to_string())?;
                }
                self.coerce(left, element);
                ty::BOOL
            }
            Expr::Cast {
                kind,
                expr,
                data_type,
                format,
                ..
            } => {
                if format.is_some() {
                    return Err(unsupported("CAST ... FORMAT"));
                }
                if matches!(kind, CastKind::TryCast | CastKind::SafeCast) {
                    return Err(unsupported("TRY_CAST"));
                }
                let t = sql_type(data_type)?;
                self.expr(expr, scope)?;
                if let Expr::Value(v) = expr.as_ref()
                    && matches!(v.value, Value::Placeholder(_))
                {
                    self.coerce(expr, t);
                }
                t
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand_type = match operand {
                    Some(o) => Some(self.expr(o, scope)?),
                    None => None,
                };
                let mut results = Vec::new();
                let mut when_types = Vec::new();
                for when in conditions {
                    let t = self.expr(&when.condition, scope)?;
                    match operand_type {
                        Some(_) => when_types.push(t),
                        None => self.condition(&when.condition, t, "CASE/WHEN")?,
                    }
                    results.push(self.expr(&when.result, scope)?);
                }
                if let Some(e) = else_result {
                    results.push(self.expr(e, scope)?);
                }
                if let (Some(o), Some(ot)) = (operand, operand_type) {
                    let mut all = when_types.clone();
                    all.push(ot);
                    let common = unify(&all, "CASE/WHEN")?;
                    self.coerce(o, common);
                    for when in conditions {
                        self.coerce(&when.condition, common);
                    }
                }
                let common = match unify(&results, "CASE")? {
                    ty::UNKNOWN => ty::TEXT,
                    t => t,
                };
                for when in conditions {
                    self.coerce(&when.result, common);
                }
                if let Some(e) = else_result {
                    self.coerce(e, common);
                }
                common
            }
            Expr::Exists { subquery, .. } => {
                self.query(subquery, Some(scope))?;
                ty::BOOL
            }
            Expr::Subquery(q) => {
                let columns = self.query(q, Some(scope))?;
                if columns.len() != 1 {
                    return Err(PgError::syntax("subquery must return only one column"));
                }
                columns[0].1
            }
            Expr::Array(array) => {
                let mut types = Vec::new();
                for item in &array.elem {
                    types.push(self.expr(item, scope)?);
                }
                let common = match unify(&types, "ARRAY")? {
                    ty::UNKNOWN => ty::TEXT,
                    t => t,
                };
                for item in &array.elem {
                    self.coerce(item, common);
                }
                array_of(common)
                    .ok_or_else(|| unsupported(format!("arrays of {}", type_name(common))))?
            }
            Expr::Tuple(items) => {
                for item in items {
                    self.expr(item, scope)?;
                }
                ty::RECORD
            }
            Expr::Function(f) => self.function(e, f, scope)?,
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                self.expr(expr, scope)?;
                self.coerce(expr, ty::TEXT);
                // `FROM` a string is a regular expression whose match, or whose first
                // parenthesized part, is the substring.
                if let Some(from) = substring_from {
                    let pattern = is_text(self.expr(from, scope)?);
                    if pattern && substring_for.is_some() {
                        return Err(unsupported(
                            "SUBSTRING with a SQL regular expression and an escape character",
                        ));
                    }
                    self.coerce(from, if pattern { ty::TEXT } else { ty::INT4 });
                }
                if let Some(e) = substring_for {
                    self.expr(e, scope)?;
                    self.coerce(e, ty::INT4);
                }
                ty::TEXT
            }
            Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                if trim_characters.is_some() {
                    return Err(unsupported("TRIM with a list of characters"));
                }
                self.expr(expr, scope)?;
                self.coerce(expr, ty::TEXT);
                if let Some(what) = trim_what {
                    self.expr(what, scope)?;
                    self.coerce(what, ty::TEXT);
                }
                ty::TEXT
            }
            Expr::Position { expr, r#in } => {
                self.expr(expr, scope)?;
                self.expr(r#in, scope)?;
                self.coerce(expr, ty::TEXT);
                self.coerce(r#in, ty::TEXT);
                ty::INT4
            }
            Expr::Extract {
                field: DateTimeField::Epoch,
                expr: inner,
                ..
            } => {
                // The seconds of a time, or between two, as pgAdmin's dashboard reads them.
                let times = match epoch_operands(inner) {
                    (a, Some(b)) => vec![a, b],
                    (a, None) => vec![a],
                };
                for time in times {
                    let t = self.expr(time, scope)?;
                    if !matches!(t, ty::TIMESTAMP | ty::TIMESTAMPTZ | ty::UNKNOWN) {
                        return Err(unsupported(format!("EXTRACT(EPOCH FROM {})", type_name(t))));
                    }
                    self.coerce(time, ty::TIMESTAMPTZ);
                }
                ty::NUMERIC
            }
            other => return Err(unsupported(format!("the expression {other}"))),
        };
        Ok(self.note(e, t))
    }

    /// Resolves a column reference.
    /// Binds `e`, a reference to the relation `name` as a whole, as `row_to_json(t)` reads
    /// one: whether a relation of the scope has that name.
    fn whole_row(&self, e: &Expr, scope: &TScope<'_>, name: &str) -> bool {
        let mut level = Some(scope);
        let mut depth = 0;
        while let Some(s) = level {
            let columns: Vec<(String, usize)> = s
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.qualifier.as_deref() == Some(name) && !c.system)
                .map(|(i, c)| (c.name.clone(), i))
                .collect();
            if !columns.is_empty() {
                self.bound
                    .borrow_mut()
                    .whole_rows
                    .insert(ptr(e), (depth, columns));
                return true;
            }
            level = s.parent;
            depth += 1;
        }
        false
    }

    fn column(
        &self,
        e: &Expr,
        scope: &TScope<'_>,
        qualifier: Option<&str>,
        name: &str,
    ) -> Result<Ty, PgError> {
        let mut level = Some(scope);
        let mut depth = 0;
        let mut qualifier_seen = false;
        while let Some(s) = level {
            let found: Vec<usize> = s
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    c.name == name
                        && match qualifier {
                            Some(q) => c.qualifier.as_deref() == Some(q),
                            None => !c.hidden,
                        }
                })
                .map(|(i, _)| i)
                .collect();
            match found.as_slice() {
                [i] => {
                    if let Some(group) = s.group
                        && !s.in_aggregate
                        && !group.columns.contains(i)
                    {
                        return Err(grouping_error(&match qualifier {
                            Some(q) => format!("{q}.{name}"),
                            None => name.to_string(),
                        }));
                    }
                    let mut bound = self.bound.borrow_mut();
                    bound.refs.insert(ptr(e), (depth, *i));
                    bound.names.insert(name.to_string());
                    return Ok(s.columns[*i].ty);
                }
                [] => {}
                _ => {
                    return Err(match qualifier {
                        Some(q) => PgError::new(
                            "42712",
                            format!("table name \"{q}\" specified more than once"),
                        ),
                        None => PgError::new(
                            "42702",
                            format!("column reference \"{name}\" is ambiguous"),
                        ),
                    });
                }
            }
            if let Some(q) = qualifier
                && s.columns.iter().any(|c| c.qualifier.as_deref() == Some(q))
            {
                qualifier_seen = true;
                break;
            }
            level = s.parent;
            depth += 1;
        }
        Err(match qualifier {
            Some(q) if !qualifier_seen => PgError::new(
                code::UNDEFINED_TABLE,
                format!("missing FROM-clause entry for table \"{q}\""),
            ),
            Some(q) => PgError::new(
                code::UNDEFINED_COLUMN,
                format!("column {q}.{name} does not exist"),
            ),
            None => PgError::new(
                code::UNDEFINED_COLUMN,
                format!("column \"{name}\" does not exist"),
            ),
        })
    }

    fn access(
        &self,
        e: &Expr,
        root: &Expr,
        chain: &[AccessExpr],
        scope: &TScope<'_>,
    ) -> Result<Ty, PgError> {
        let mut parts: Vec<String> = match root {
            Expr::Identifier(id) => vec![ident(id)],
            Expr::CompoundIdentifier(ids) => ids.iter().map(ident).collect(),
            _ => vec![],
        };
        let mut consumed = 0;
        let mut t = if parts.is_empty() {
            self.expr(root, scope)?
        } else {
            while let Some(AccessExpr::Dot(Expr::Identifier(id))) = chain.get(consumed) {
                parts.push(ident(id));
                consumed += 1;
            }
            let t = match parts.as_slice() {
                [name] => self.column(e, scope, None, name)?,
                [.., q, n] => self.column(e, scope, Some(q), n)?,
                [] => unreachable!("parts are not empty"),
            };
            self.bound
                .borrow_mut()
                .access_prefix
                .insert(ptr(e), consumed);
            t
        };
        for element in &chain[consumed..] {
            match element {
                AccessExpr::Subscript(Subscript::Index { index }) => {
                    self.expr(index, scope)?;
                    self.coerce(index, ty::INT4);
                    let element_type = element_of(t).ok_or_else(|| {
                        PgError::new(
                            code::DATATYPE_MISMATCH,
                            format!(
                                "cannot subscript type {} because it does not support subscripting",
                                type_name(t)
                            ),
                        )
                    })?;
                    self.bound
                        .borrow_mut()
                        .lower
                        .insert(ptr(element), lower_bound(t));
                    t = element_type;
                }
                AccessExpr::Dot(Expr::Identifier(field)) if t == ty::ACL_ROW => {
                    let name = ident(field);
                    let index = ACL_ROW_FIELDS
                        .iter()
                        .position(|(n, _)| *n == name)
                        .ok_or_else(|| {
                            PgError::new(
                                code::UNDEFINED_COLUMN,
                                format!("column \"{name}\" not found in data type record"),
                            )
                        })?;
                    self.bound.borrow_mut().fields.insert(ptr(element), index);
                    t = ACL_ROW_FIELDS[index].1;
                }
                AccessExpr::Dot(Expr::Identifier(field)) if t & ty::EXPANDED != 0 => {
                    let (index, field_type) = match ident(field).as_str() {
                        "x" => (0, t & !ty::EXPANDED),
                        "n" => (1, ty::INT4),
                        other => {
                            return Err(PgError::new(
                                code::UNDEFINED_COLUMN,
                                format!("column \"{other}\" not found in data type record"),
                            ));
                        }
                    };
                    self.bound.borrow_mut().fields.insert(ptr(element), index);
                    t = field_type;
                }
                other => return Err(unsupported(format!("the access {other}"))),
            }
        }
        Ok(t)
    }

    fn binary(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        scope: &TScope<'_>,
    ) -> Result<Ty, PgError> {
        let op = normalize_operator(op)?;
        let lt = self.expr(left, scope)?;
        let rt = self.expr(right, scope)?;
        let no_operator = || {
            PgError::new(
                code::UNDEFINED_FUNCTION,
                format!(
                    "operator does not exist: {} {op} {}",
                    type_name(lt),
                    type_name(rt)
                ),
            )
        };
        Ok(match op {
            BinaryOperator::And | BinaryOperator::Or => {
                let clause = if op == BinaryOperator::And {
                    "AND"
                } else {
                    "OR"
                };
                self.condition(left, lt, clause)?;
                self.condition(right, rt, clause)?;
                ty::BOOL
            }
            BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq => {
                let common = comparable(lt, rt, &op.to_string())?;
                self.coerce(left, common);
                self.coerce(right, common);
                ty::BOOL
            }
            BinaryOperator::PGRegexMatch
            | BinaryOperator::PGRegexIMatch
            | BinaryOperator::PGRegexNotMatch
            | BinaryOperator::PGRegexNotIMatch
            | BinaryOperator::PGLikeMatch
            | BinaryOperator::PGILikeMatch
            | BinaryOperator::PGNotLikeMatch
            | BinaryOperator::PGNotILikeMatch => {
                self.coerce(left, ty::TEXT);
                self.coerce(right, ty::TEXT);
                ty::BOOL
            }
            BinaryOperator::StringConcat => {
                if element_of(lt).is_some() && lt != ty::INT2VECTOR && lt != ty::OIDVECTOR {
                    self.coerce(
                        right,
                        if element_of(rt).is_some() {
                            lt
                        } else {
                            element_of(lt).unwrap_or(ty::TEXT)
                        },
                    );
                    lt
                } else if element_of(rt).is_some() && rt != ty::INT2VECTOR && rt != ty::OIDVECTOR {
                    self.coerce(left, element_of(rt).unwrap_or(ty::TEXT));
                    rt
                } else {
                    self.coerce(left, ty::TEXT);
                    self.coerce(right, ty::TEXT);
                    ty::TEXT
                }
            }
            BinaryOperator::BitwiseAnd
            | BinaryOperator::BitwiseOr
            | BinaryOperator::PGBitwiseXor
            | BinaryOperator::PGBitwiseShiftLeft
            | BinaryOperator::PGBitwiseShiftRight => {
                let shift = matches!(
                    op,
                    BinaryOperator::PGBitwiseShiftLeft | BinaryOperator::PGBitwiseShiftRight
                );
                let (lt, rt) = match (lt, rt) {
                    (ty::UNKNOWN, ty::UNKNOWN) => return Err(no_operator()),
                    (ty::UNKNOWN, t) => {
                        self.coerce(left, t);
                        (t, t)
                    }
                    (t, ty::UNKNOWN) => {
                        let r = if shift { ty::INT4 } else { t };
                        self.coerce(right, r);
                        (t, r)
                    }
                    pair => pair,
                };
                let integer = |t: Ty| is_integer(t) && !is_reg(t) && t != ty::OID && t != ty::XID;
                if !integer(lt) || !integer(rt) {
                    return Err(no_operator());
                }
                let rank = |t: Ty| match t {
                    ty::INT2 => 1,
                    ty::INT4 => 2,
                    _ => 3,
                };
                match if shift {
                    rank(lt)
                } else {
                    rank(lt).max(rank(rt))
                } {
                    1 => ty::INT2,
                    2 => ty::INT4,
                    _ => ty::INT8,
                }
            }
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                let (lt, rt) = match (lt, rt) {
                    (ty::UNKNOWN, ty::UNKNOWN) => return Err(no_operator()),
                    (ty::UNKNOWN, t) => {
                        self.coerce(left, t);
                        (t, t)
                    }
                    (t, ty::UNKNOWN) => {
                        self.coerce(right, t);
                        (t, t)
                    }
                    pair => pair,
                };
                let numeric = |t: Ty| is_integer(t) && !is_reg(t) || is_float(t);
                if !numeric(lt) || !numeric(rt) {
                    return Err(no_operator());
                }
                if is_float(lt) || is_float(rt) {
                    if matches!(lt, ty::FLOAT4 | ty::FLOAT8)
                        || matches!(rt, ty::FLOAT4 | ty::FLOAT8)
                    {
                        ty::FLOAT8
                    } else {
                        ty::NUMERIC
                    }
                } else {
                    let rank = |t: Ty| match t {
                        ty::INT2 => 1,
                        ty::INT4 => 2,
                        _ => 3,
                    };
                    match rank(lt).max(rank(rt)) {
                        1 => ty::INT2,
                        2 => ty::INT4,
                        _ => ty::INT8,
                    }
                }
            }
            BinaryOperator::AtArrow | BinaryOperator::ArrowAt | BinaryOperator::PGOverlap => {
                if lt == ty::UNKNOWN {
                    self.coerce(left, rt);
                }
                if rt == ty::UNKNOWN {
                    self.coerce(right, lt);
                }
                if element_of(common_type(&[lt, rt])).is_none() {
                    return Err(no_operator());
                }
                ty::BOOL
            }
            other => return Err(unsupported(format!("the operator {other}"))),
        })
    }

    #[recursive::recursive]
    fn function(&self, e: &Expr, f: &Function, scope: &TScope<'_>) -> Result<Ty, PgError> {
        let name = function_name(f)?;
        if f.null_treatment.is_some() || !f.within_group.is_empty() {
            return Err(unsupported(format!("this call of {name}")));
        }
        if !matches!(f.parameters, FunctionArguments::None) {
            return Err(unsupported(format!("parameters of {name}")));
        }
        let aggregate = is_aggregate_name(&name) || WINDOW_FUNCTIONS.contains(&name.as_str());
        let (distinct, clauses) = match &f.args {
            FunctionArguments::List(list) => (
                matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                list.clauses.as_slice(),
            ),
            _ => (false, &[][..]),
        };
        if !aggregate && (distinct || !clauses.is_empty() || f.filter.is_some()) {
            return Err(PgError::syntax(format!(
                "DISTINCT, ORDER BY or FILTER specified, but {name} is not an aggregate function"
            )));
        }
        if clauses
            .iter()
            .any(|c| !matches!(c, FunctionArgumentClause::OrderBy(_)))
        {
            return Err(unsupported(format!("this clause of {name}")));
        }
        if let FunctionArguments::List(list) = &f.args
            && list
                .args
                .iter()
                .any(|a| !matches!(a, FunctionArg::Unnamed(_)))
        {
            return Err(unsupported("named arguments"));
        }
        if let Some(over) = &f.over {
            return self.window(f, &name, over, scope);
        }
        if WINDOW_FUNCTIONS.contains(&name.as_str()) {
            return Err(PgError::new(
                "42809",
                format!("window function {name} requires an OVER clause"),
            ));
        }
        if is_set_returning(f) && !self.srf_allowed.borrow().contains(&ptr(f)) {
            return Err(unsupported(format!(
                "the set-returning function {name} outside of FROM and the top of a select list"
            )));
        }
        if let FunctionArguments::Subquery(q) = &f.args {
            if name != "array" {
                return Err(unsupported(format!("{name}(subquery)")));
            }
            let columns = self.query(q, Some(scope))?;
            if columns.len() != 1 {
                return Err(PgError::syntax("subquery must return only one column"));
            }
            let element = match columns[0].1 {
                ty::UNKNOWN => ty::TEXT,
                t => t,
            };
            return array_of(element)
                .ok_or_else(|| unsupported(format!("arrays of {}", type_name(element))));
        }
        if is_aggregate_name(&name) {
            return self.aggregate(f, &name, scope);
        }
        let args = function_args(f);
        let mut types = Vec::new();
        for arg in &args {
            types.push(self.expr(arg, scope)?);
        }
        let _ = e;
        self.scalar_type(&name, &args, &types)
    }

    /// The type of the function `name` of one value, with `args` of `types`, which it
    /// coerces as the function reads them.
    fn scalar_type(&self, name: &str, args: &[&Expr], types: &[Ty]) -> Result<Ty, PgError> {
        let name = name.to_string();
        Ok(match name.as_str() {
            "coalesce" | "greatest" | "least" => {
                if args.is_empty() {
                    return Err(PgError::syntax(format!("{name} needs arguments")));
                }
                let common = unify(types, &name.to_uppercase())?;
                for arg in args {
                    self.coerce(arg, common);
                }
                if common == ty::UNKNOWN {
                    ty::TEXT
                } else {
                    common
                }
            }
            "nullif" => {
                let [a, b] = args else {
                    return Err(undefined_function("nullif"));
                };
                let common = comparable(types[0], types[1], "=")?;
                self.coerce(a, common);
                self.coerce(b, common);
                if types[0] == ty::UNKNOWN {
                    ty::TEXT
                } else {
                    types[0]
                }
            }
            "unnest" => {
                let [arg] = args else {
                    return Err(unsupported(
                        "unnest of more than one array in a select list",
                    ));
                };
                self.array_argument(arg, types[0], "unnest")?
            }
            "generate_series" => self.series_type(args, types)?,
            "generate_subscripts" => {
                self.subscripts_args(args, types)?;
                ty::INT4
            }
            "_pg_expandarray" => {
                let [arg] = args else {
                    return Err(undefined_function("_pg_expandarray"));
                };
                ty::EXPANDED | self.array_argument(arg, types[0], "_pg_expandarray")?
            }
            "aclexplode" => {
                let [arg] = args else {
                    return Err(undefined_function("aclexplode"));
                };
                self.array_argument(arg, types[0], "aclexplode")?;
                ty::ACL_ROW
            }
            name if is_advisory_lock(name) => {
                return Err(PgError::unsupported(format!(
                    "{name}: Lakeserve does not support advisory locks"
                )));
            }
            _ => match general_type(&name, types) {
                Some(t) => {
                    let kinds = general_signature(&name, types)?;
                    for (i, (arg, at)) in args.iter().zip(types).enumerate() {
                        if *at == ty::UNKNOWN {
                            self.coerce(arg, kinds.get(i).copied().unwrap_or(ty::TEXT));
                        }
                    }
                    t
                }
                None => match self.source.function_type(&name, types) {
                    Some(t) => {
                        self.bound.borrow_mut().names.insert(name.clone());
                        let params = self.source.function_params(&name, types);
                        for (i, (arg, at)) in args.iter().zip(types).enumerate() {
                            if *at == ty::UNKNOWN {
                                let param = params.as_ref().and_then(|p| p.get(i).copied());
                                self.coerce(arg, param.unwrap_or(ty::TEXT));
                            }
                        }
                        t
                    }
                    None => {
                        return Err(undefined_function(&format!(
                            "{name}({})",
                            types
                                .iter()
                                .map(|t| type_name(*t))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )));
                    }
                },
            },
        })
    }

    fn aggregate(&self, f: &Function, name: &str, scope: &TScope<'_>) -> Result<Ty, PgError> {
        if scope.in_aggregate {
            return Err(PgError::new(
                "42803",
                "aggregate function calls cannot be nested",
            ));
        }
        if scope.group.is_none() {
            return Err(PgError::new(
                "42803",
                format!("aggregate function {name} is not allowed here"),
            ));
        }
        let inner = TScope {
            columns: scope.columns,
            parent: scope.parent,
            group: scope.group,
            in_aggregate: true,
        };
        self.aggregate_type(f, name, &inner)
    }

    fn aggregate_type(&self, f: &Function, name: &str, inner: &TScope<'_>) -> Result<Ty, PgError> {
        let star = matches!(
            &f.args,
            FunctionArguments::List(list)
                if matches!(list.args.first(), Some(FunctionArg::Unnamed(FunctionArgExpr::Wildcard)))
        );
        let args = function_args(f);
        let mut types = Vec::new();
        for arg in &args {
            types.push(self.expr(arg, inner)?);
        }
        if let Some(filter) = &f.filter {
            let t = self.expr(filter, inner)?;
            self.condition(filter, t, "FILTER")?;
        }
        if let FunctionArguments::List(list) = &f.args {
            for clause in &list.clauses {
                if let FunctionArgumentClause::OrderBy(order) = clause {
                    for o in order {
                        self.expr(&o.expr, inner)?;
                    }
                }
            }
        }
        let first = types.first().copied().unwrap_or(ty::UNKNOWN);
        let arity = |n: usize| {
            if args.len() == n {
                Ok(())
            } else {
                Err(undefined_function(name))
            }
        };
        Ok(match name {
            "count" => {
                if !star {
                    arity(1)?;
                }
                ty::INT8
            }
            "sum" | "avg" => {
                arity(1)?;
                match (name, first) {
                    ("sum", ty::INT2 | ty::INT4) => ty::INT8,
                    ("sum", ty::INT8) => ty::NUMERIC,
                    ("sum", ty::FLOAT4) => ty::FLOAT4,
                    (_, ty::FLOAT4 | ty::FLOAT8) => ty::FLOAT8,
                    (_, ty::INT2 | ty::INT4 | ty::INT8 | ty::NUMERIC) => ty::NUMERIC,
                    _ => return Err(undefined_function(&format!("{name}({})", type_name(first)))),
                }
            }
            "min" | "max" => {
                arity(1)?;
                if first == ty::UNKNOWN {
                    self.coerce(args[0], ty::TEXT);
                    ty::TEXT
                } else {
                    first
                }
            }
            "string_agg" => {
                arity(2)?;
                self.coerce(args[0], ty::TEXT);
                self.coerce(args[1], ty::TEXT);
                ty::TEXT
            }
            "array_agg" => {
                arity(1)?;
                let element = if first == ty::UNKNOWN {
                    self.coerce(args[0], ty::TEXT);
                    ty::TEXT
                } else {
                    first
                };
                array_of(element)
                    .ok_or_else(|| unsupported(format!("array_agg of {}", type_name(element))))?
            }
            "bool_and" | "bool_or" | "every" => {
                arity(1)?;
                self.condition(args[0], first, name)?;
                ty::BOOL
            }
            "json_agg" => {
                arity(1)?;
                ty::JSON
            }
            _ => return Err(undefined_function(name)),
        })
    }

    fn window(
        &self,
        f: &Function,
        name: &str,
        over: &WindowType,
        scope: &TScope<'_>,
    ) -> Result<Ty, PgError> {
        if !self.windows_allowed.get() {
            return Err(PgError::new(
                "42P20",
                "window functions are not allowed here",
            ));
        }
        let WindowType::WindowSpec(spec) = over else {
            return Err(unsupported("named windows"));
        };
        if spec.window_name.is_some() {
            return Err(unsupported("named windows"));
        }
        if spec.window_frame.is_some() {
            return Err(unsupported("window frames"));
        }
        let before = self.windows_allowed.replace(false);
        let result = (|| {
            for e in &spec.partition_by {
                self.expr(e, scope)?;
            }
            for o in &spec.order_by {
                self.expr(&o.expr, scope)?;
            }
            if WINDOW_FUNCTIONS.contains(&name) {
                if !function_args(f).is_empty() {
                    return Err(undefined_function(name));
                }
                return Ok(ty::INT8);
            }
            if !is_aggregate_name(name) || matches!(name, "string_agg" | "array_agg" | "json_agg") {
                return Err(unsupported(format!("{name} as a window function")));
            }
            if !spec.order_by.is_empty() {
                return Err(unsupported(format!("{name} over an ordered window")));
            }
            let has_distinct = matches!(&f.args, FunctionArguments::List(l) if l.duplicate_treatment.is_some() || !l.clauses.is_empty());
            if has_distinct {
                return Err(unsupported("DISTINCT or ORDER BY in a window aggregate"));
            }
            let inner = TScope {
                columns: scope.columns,
                parent: scope.parent,
                group: scope.group,
                in_aggregate: false,
            };
            self.aggregate_type(f, name, &inner)
        })();
        self.windows_allowed.set(before);
        result
    }
}

/// The type of a function that SQL writes as a keyword, as `current_user`.
fn keyword_function(name: &str) -> Option<Ty> {
    Some(match name {
        "current_user" | "session_user" | "user" | "current_role" | "current_catalog"
        | "current_schema" => ty::NAME,
        "current_timestamp" | "now" => ty::TIMESTAMPTZ,
        "localtimestamp" => ty::TIMESTAMP,
        _ => return None,
    })
}

fn is_column(e: &Expr) -> bool {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Nested(inner) => is_column(inner),
        _ => false,
    }
}

fn wildcard_has_options(options: &sqlparser::ast::WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
}

/// The set-returning function at the top of an expression of a select list, under casts and
/// field selections.
fn srf_call(e: &Expr) -> Option<&Function> {
    match e {
        Expr::Function(f) if is_set_returning(f) && f.over.is_none() => Some(f),
        Expr::Cast { expr, .. } | Expr::Nested(expr) => srf_call(expr),
        Expr::CompoundFieldAccess { root, .. } => srf_call(root),
        _ => None,
    }
}

/// The expressions directly within `e`, without those of subqueries.
fn children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::BinaryOp { left, right, .. } => vec![left, right],
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::Collate { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr)
        | Expr::InSubquery { expr, .. } => vec![expr],
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => vec![a, b],
        Expr::InList { expr, list, .. } => {
            let mut out: Vec<&Expr> = vec![expr];
            out.extend(list.iter());
            out
        }
        Expr::Between {
            expr, low, high, ..
        } => vec![expr, low, high],
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            vec![expr, pattern]
        }
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
            if matches!(right.as_ref(), Expr::Subquery(_)) {
                vec![left]
            } else {
                vec![left, right]
            }
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut out: Vec<&Expr> = operand.iter().map(|o| o.as_ref()).collect();
            for when in conditions {
                out.push(&when.condition);
                out.push(&when.result);
            }
            out.extend(else_result.iter().map(|e| e.as_ref()));
            out
        }
        Expr::Array(array) => array.elem.iter().collect(),
        Expr::Tuple(items) => items.iter().collect(),
        Expr::Function(f) => {
            let mut out = function_args(f);
            out.extend(f.filter.iter().map(|e| e.as_ref()));
            if let FunctionArguments::List(list) = &f.args {
                for clause in &list.clauses {
                    if let FunctionArgumentClause::OrderBy(order) = clause {
                        out.extend(order.iter().map(|o| &o.expr));
                    }
                }
            }
            if let Some(WindowType::WindowSpec(spec)) = &f.over {
                out.extend(spec.partition_by.iter());
                out.extend(spec.order_by.iter().map(|o| &o.expr));
            }
            out
        }
        Expr::CompoundFieldAccess { root, access_chain } => {
            let mut out: Vec<&Expr> = vec![root];
            for element in access_chain {
                if let AccessExpr::Subscript(Subscript::Index { index }) = element {
                    out.push(index);
                }
            }
            out
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut out: Vec<&Expr> = vec![expr];
            out.extend(substring_from.iter().map(|e| e.as_ref()));
            out.extend(substring_for.iter().map(|e| e.as_ref()));
            out
        }
        Expr::Trim {
            expr, trim_what, ..
        } => {
            let mut out: Vec<&Expr> = vec![expr];
            out.extend(trim_what.iter().map(|e| e.as_ref()));
            out
        }
        Expr::Position { expr, r#in } => vec![expr, r#in],
        _ => vec![],
    }
}

#[recursive::recursive]
fn has_subquery(e: &Expr) -> bool {
    match e {
        Expr::Exists { .. } | Expr::Subquery(_) | Expr::InSubquery { .. } => true,
        Expr::AnyOp { right, .. } | Expr::AllOp { right, .. }
            if matches!(right.as_ref(), Expr::Subquery(_)) =>
        {
            true
        }
        Expr::Function(f) if matches!(f.args, FunctionArguments::Subquery(_)) => true,
        other => children(other).into_iter().any(has_subquery),
    }
}

#[recursive::recursive]
fn contains_aggregate(e: &Expr) -> bool {
    match e {
        Expr::Function(f) if is_aggregate(f) => true,
        other => children(other).into_iter().any(contains_aggregate),
    }
}

/// The window functions of `e`, outside of subqueries.
#[recursive::recursive]
fn window_functions<'e>(e: &'e Expr, out: &mut Vec<&'e Function>) {
    match e {
        Expr::Function(f) if f.over.is_some() => out.push(f),
        other => {
            for child in children(other) {
                window_functions(child, out);
            }
        }
    }
}

/// Whether `e` reads a column of the scope `depth` scopes out of it, or has a subquery.
#[recursive::recursive]
fn reads_scope(e: &Expr, bound: &Bound, depth: usize) -> bool {
    if has_subquery(e) {
        return true;
    }
    if bound.refs.get(&ptr(e)).is_some_and(|(d, _)| *d == depth) {
        return true;
    }
    children(e)
        .into_iter()
        .any(|c| reads_scope(c, bound, depth))
}

/// The columns of this scope that `e` reads, or `None` if it has a subquery.
#[recursive::recursive]
fn local_columns(e: &Expr, bound: &Bound, out: &mut Vec<usize>) -> bool {
    if has_subquery(e) {
        return false;
    }
    if let Some((0, i)) = bound.refs.get(&ptr(e)) {
        out.push(*i);
    }
    children(e)
        .into_iter()
        .all(|c| local_columns(c, bound, out))
}

/// Whether the query names `name` as a relation, as a recursive CTE refers to itself.
fn references_name(query: &Query, name: &str) -> bool {
    #[recursive::recursive]
    fn in_set(body: &SetExpr, name: &str) -> bool {
        match body {
            SetExpr::Select(select) => select.from.iter().any(|t| {
                in_factor(&t.relation, name) || t.joins.iter().any(|j| in_factor(&j.relation, name))
            }),
            SetExpr::Query(q) => references_name(q, name),
            SetExpr::SetOperation { left, right, .. } => in_set(left, name) || in_set(right, name),
            _ => false,
        }
    }
    fn in_factor(factor: &TableFactor, name: &str) -> bool {
        match factor {
            TableFactor::Table {
                name: n,
                args: None,
                ..
            } => {
                let parts = object_name(n);
                parts.len() == 1 && parts[0] == name
            }
            TableFactor::Derived { subquery, .. } => references_name(subquery, name),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                in_factor(&table_with_joins.relation, name)
                    || table_with_joins
                        .joins
                        .iter()
                        .any(|j| in_factor(&j.relation, name))
            }
            _ => false,
        }
    }
    in_set(&query.body, name)
}

/// `columns` renamed by the column names of `alias`.
fn rename(
    columns: &Arc<Vec<(String, Ty)>>,
    alias: &TableAlias,
) -> Result<Arc<Vec<(String, Ty)>>, PgError> {
    if alias.columns.is_empty() {
        return Ok(Arc::clone(columns));
    }
    if alias.columns.len() > columns.len() {
        return Err(PgError::syntax(format!(
            "WITH query \"{}\" has {} columns available but {} columns specified",
            ident(&alias.name),
            columns.len(),
            alias.columns.len()
        )));
    }
    Ok(Arc::new(
        columns
            .iter()
            .enumerate()
            .map(|(i, (name, t))| {
                (
                    alias
                        .columns
                        .get(i)
                        .map_or_else(|| name.clone(), |c| ident(&c.name)),
                    *t,
                )
            })
            .collect(),
    ))
}

/// A user-defined operator spelled `OPERATOR(pg_catalog.op)`, as its built-in one.
/// Whether `e` selects rows by constants: a column compared with an expression that reads no
/// column, as `relname = 'x'` or `oid IN (...)`.
fn is_selection(e: &Expr) -> bool {
    match e {
        Expr::Nested(inner) => is_selection(inner),
        Expr::BinaryOp { left, op, right } => {
            matches!(
                normalize_operator(op),
                Ok(BinaryOperator::Eq | BinaryOperator::PGRegexMatch)
            ) && is_column(left) != is_column(right)
        }
        Expr::InList {
            expr,
            negated: false,
            ..
        }
        | Expr::Like {
            expr,
            negated: false,
            ..
        } => is_column(expr),
        Expr::AnyOp { left, .. } => is_column(left),
        _ => false,
    }
}

fn normalize_operator(op: &BinaryOperator) -> Result<BinaryOperator, PgError> {
    Ok(match op {
        BinaryOperator::PGCustomBinaryOperator(parts) => match parts.last().map(String::as_str) {
            Some("~") => BinaryOperator::PGRegexMatch,
            Some("~*") => BinaryOperator::PGRegexIMatch,
            Some("!~") => BinaryOperator::PGRegexNotMatch,
            Some("!~*") => BinaryOperator::PGRegexNotIMatch,
            Some("~~") => BinaryOperator::PGLikeMatch,
            Some("~~*") => BinaryOperator::PGILikeMatch,
            Some("!~~") => BinaryOperator::PGNotLikeMatch,
            Some("!~~*") => BinaryOperator::PGNotILikeMatch,
            Some("=") => BinaryOperator::Eq,
            Some("<>") => BinaryOperator::NotEq,
            Some("<") => BinaryOperator::Lt,
            Some(">") => BinaryOperator::Gt,
            Some("<=") => BinaryOperator::LtEq,
            Some(">=") => BinaryOperator::GtEq,
            Some("||") => BinaryOperator::StringConcat,
            Some("+") => BinaryOperator::Plus,
            Some("-") => BinaryOperator::Minus,
            Some("*") => BinaryOperator::Multiply,
            Some("/") => BinaryOperator::Divide,
            Some("%") => BinaryOperator::Modulo,
            Some("&") => BinaryOperator::BitwiseAnd,
            Some("|") => BinaryOperator::BitwiseOr,
            Some("#") => BinaryOperator::PGBitwiseXor,
            Some("<<") => BinaryOperator::PGBitwiseShiftLeft,
            Some(">>") => BinaryOperator::PGBitwiseShiftRight,
            _ => return Err(unsupported(format!("the operator {}", parts.join(".")))),
        },
        other => other.clone(),
    })
}

/// Fails unless `op` compares, as `ANY` and `ALL` need.
fn comparison(op: &BinaryOperator) -> Result<(), PgError> {
    match normalize_operator(op)? {
        BinaryOperator::Eq
        | BinaryOperator::NotEq
        | BinaryOperator::Lt
        | BinaryOperator::LtEq
        | BinaryOperator::Gt
        | BinaryOperator::GtEq
        | BinaryOperator::PGRegexMatch
        | BinaryOperator::PGRegexIMatch
        | BinaryOperator::PGRegexNotMatch
        | BinaryOperator::PGRegexNotIMatch
        | BinaryOperator::PGLikeMatch
        | BinaryOperator::PGILikeMatch
        | BinaryOperator::PGNotLikeMatch
        | BinaryOperator::PGNotILikeMatch => Ok(()),
        other => Err(unsupported(format!("{other} ANY/ALL"))),
    }
}

/// The escape character of `LIKE ... ESCAPE`: `\` by default, none for `''`.
fn escape_of(value: Option<&Value>) -> Result<Option<char>, PgError> {
    let Some(value) = value else {
        return Ok(Some('\\'));
    };
    let text = match value {
        Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => s.clone(),
        Value::Null => return Ok(None),
        other => return Err(unsupported(format!("the escape {other}"))),
    };
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(None),
        (Some(c), None) => Ok(Some(c)),
        _ => Err(PgError::new("22025", "invalid escape string")),
    }
}

/// `t`, or `text` for a value of no type, as a result column takes it.
fn output_of(t: Ty) -> Ty {
    if t == ty::UNKNOWN { ty::TEXT } else { t }
}

/// The category of a type, as PostgreSQL's `typcategory`, of those whose values the
/// evaluator tells apart; `None` for others.
fn category(t: Ty) -> Option<char> {
    match t {
        ty::BOOL => Some('B'),
        t if is_integer(t) || is_float(t) => Some('N'),
        t if is_text(t) && t != ty::UNKNOWN => Some('S'),
        ty::TIMESTAMP | ty::TIMESTAMPTZ | 1082 => Some('D'),
        ty::INT2VECTOR | ty::OIDVECTOR => Some('A'),
        t if element_of(t).is_some() => Some('A'),
        _ => None,
    }
}

/// The common type of values of `types` that `what` (`UNION`, `CASE`, ...) resolves, or an
/// error if they have none, as PostgreSQL's.
fn unify(types: &[Ty], what: &str) -> Result<Ty, PgError> {
    let known: Vec<Ty> = types
        .iter()
        .copied()
        .filter(|t| *t != ty::UNKNOWN)
        .collect();
    if let Some(first) = known.first() {
        for t in &known[1..] {
            if let (Some(a), Some(b)) = (category(*first), category(*t))
                && a != b
            {
                return Err(PgError::new(
                    code::DATATYPE_MISMATCH,
                    format!(
                        "{what} types {} and {} cannot be matched",
                        type_name(*first),
                        type_name(*t)
                    ),
                ));
            }
        }
    }
    Ok(common_type(types))
}

/// The type that `a op b` compares values of `a` and `b` as, or an error if there is no such
/// operator.
fn comparable(a: Ty, b: Ty, op: &str) -> Result<Ty, PgError> {
    if let (Some(x), Some(y)) = (category(a), category(b))
        && x != y
    {
        return Err(PgError::new(
            code::UNDEFINED_FUNCTION,
            format!(
                "operator does not exist: {} {op} {}",
                type_name(a),
                type_name(b)
            ),
        ));
    }
    Ok(common_type(&[a, b]))
}

/// The types that the arguments of PostgreSQL's function `name` take, as an untyped literal
/// is read as: an error if there is no function of `name` and arguments of `types`.
fn general_signature(name: &str, types: &[Ty]) -> Result<Vec<Ty>, PgError> {
    // What an argument may be: text, an integer, a number, an array, a boolean or anything.
    const T: u8 = b'T';
    const I: u8 = b'I';
    const N: u8 = b'N';
    const A: u8 = b'A';
    const B: u8 = b'B';
    const X: u8 = b'X';
    let (min, kinds, variadic): (usize, &[u8], bool) = match name {
        "lower" | "upper" | "initcap" | "reverse" | "quote_ident" | "length" | "char_length"
        | "character_length" | "octet_length" | "ascii" => (1, &[T], false),
        "btrim" | "ltrim" | "rtrim" => (1, &[T, T], false),
        "replace" | "translate" => (3, &[T, T, T], false),
        "left" | "right" | "repeat" => (2, &[T, I], false),
        "substr" | "substring" => (2, &[T, I, I], false),
        "concat" | "num_nulls" | "num_nonnulls" | "json_build_object" | "json_build_array" => {
            (0, &[X], true)
        }
        "concat_ws" | "format" => (1, &[T, X], true),
        "split_part" => (3, &[T, T, I], false),
        "regexp_replace" => (3, &[T, T, T, T], false),
        "array_to_string" => (2, &[A, T, T], false),
        "quote_literal" | "quote_nullable" | "to_json" | "row_to_json" | "pg_typeof" => {
            (1, &[X], false)
        }
        "lpad" | "rpad" => (2, &[T, I, T], false),
        "chr" => (1, &[I], false),
        "strpos" | "starts_with" => (2, &[T, T], false),
        "string_to_array" | "regexp_split_to_array" => (2, &[T, T, T], false),
        "array_length" | "array_upper" | "array_lower" => (2, &[A, I], false),
        "cardinality" | "array_ndims" => (1, &[A], false),
        "array_position" => (2, &[A, X, I], false),
        "array_append" | "array_remove" => (2, &[A, X], false),
        "array_prepend" => (2, &[X, A], false),
        "array_cat" => (2, &[A, A], false),
        "abs" | "ceil" | "ceiling" | "floor" => (1, &[N], false),
        "mod" => (2, &[N, N], false),
        "round" | "trunc" => (1, &[N, I], false),
        "now" | "statement_timestamp" | "transaction_timestamp" | "clock_timestamp" => {
            (0, &[], false)
        }
        "parse_ident" => (1, &[T, B], false),
        _ => (0, &[X], true),
    };
    let kind = |i: usize| kinds.get(i).or(kinds.last()).copied().unwrap_or(X);
    let fits = types.len() >= min
        && (variadic || types.len() <= kinds.len())
        && types.iter().enumerate().all(|(i, t)| {
            *t == ty::UNKNOWN
                || match kind(i) {
                    T => is_text(*t) || *t == ty::PG_NODE_TREE,
                    I => is_integer(*t) && !is_reg(*t) && *t != ty::OID,
                    N => (is_integer(*t) && !is_reg(*t)) || is_float(*t),
                    A => element_of(*t).is_some(),
                    B => *t == ty::BOOL,
                    _ => true,
                }
        });
    if !fits {
        return Err(undefined_function(&format!(
            "{name}({})",
            types
                .iter()
                .map(|t| type_name(*t))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok((0..types.len())
        .map(|i| match kind(i) {
            I => ty::INT4,
            N => ty::NUMERIC,
            A => ty::TEXT_ARRAY,
            B => ty::BOOL,
            _ => ty::TEXT,
        })
        .collect())
}

/// Whether an argument of `arg` is passed to a parameter of `param` without an explicit cast.
fn implicitly(arg: Ty, param: Ty) -> bool {
    let int = |t: Ty| matches!(t, ty::INT2 | ty::INT4 | ty::INT8);
    arg == param
        || arg == ty::UNKNOWN
        || (is_text(param) && is_text(arg))
        || (param == ty::INT4 && arg == ty::INT2)
        || (param == ty::INT8 && matches!(arg, ty::INT2 | ty::INT4))
        || (param == ty::NUMERIC && int(arg))
        // As PostgreSQL's implicit cast of `text` to `regclass`, by the relation's name.
        || (param == ty::REGCLASS && is_text(arg))
        // `oid` and its alias types are the same values, and integers become them.
        || (is_integer(param) && !int(param) && param != ty::XID)
            && (int(arg) || (is_integer(arg) && arg != ty::XID))
}

/// The parameters of the overload of `overloads` that arguments of `args` call, as PostgreSQL
/// resolves them: the one of the most arguments of exactly their types, preferring text for
/// untyped arguments; `None` if none takes them.
pub(crate) fn resolve_overload(overloads: &[&[Ty]], args: &[Ty]) -> Option<Vec<Ty>> {
    overloads
        .iter()
        .filter(|params| {
            params.len() == args.len() && params.iter().zip(args).all(|(p, a)| implicitly(*a, *p))
        })
        .map(|params| {
            let exact = params.iter().zip(args).filter(|(p, a)| p == a).count();
            let text = params
                .iter()
                .zip(args)
                .filter(|(p, a)| **a == ty::UNKNOWN && is_text(**p))
                .count();
            (exact, text, *params)
        })
        .fold(
            None::<(usize, usize, &[Ty])>,
            |best, candidate| match best {
                Some(b) if (b.0, b.1) >= (candidate.0, candidate.1) => Some(b),
                _ => Some(candidate),
            },
        )
        .map(|(_, _, params)| params.to_vec())
}

/// The type of the result of PostgreSQL's function `name` that does not read the catalog.
fn general_type(name: &str, args: &[Ty]) -> Option<Ty> {
    let first = args.first().copied().unwrap_or(ty::UNKNOWN);
    Some(match name {
        "lower" | "upper" | "btrim" | "ltrim" | "rtrim" | "replace" | "left" | "right"
        | "substr" | "substring" | "concat" | "concat_ws" | "split_part" | "regexp_replace"
        | "array_to_string" | "quote_ident" | "quote_literal" | "quote_nullable" | "repeat"
        | "lpad" | "rpad" | "initcap" | "translate" | "chr" | "reverse" | "format" => ty::TEXT,
        "length" | "char_length" | "character_length" | "octet_length" | "strpos" | "ascii"
        | "array_length" | "array_upper" | "array_lower" | "cardinality" | "array_position"
        | "array_ndims" | "num_nulls" | "num_nonnulls" => ty::INT4,
        "string_to_array" | "regexp_split_to_array" | "parse_ident" => ty::TEXT_ARRAY,
        "array_append" | "array_cat" | "array_remove" => {
            if element_of(first).is_some() {
                first
            } else {
                return None;
            }
        }
        "array_prepend" => {
            let second = args.get(1).copied().unwrap_or(ty::UNKNOWN);
            if element_of(second).is_some() {
                second
            } else {
                return None;
            }
        }
        "starts_with" => ty::BOOL,
        "abs" | "mod" if is_integer(first) || is_float(first) => first,
        "round" | "trunc" | "ceil" | "ceiling" | "floor" => {
            if first == ty::FLOAT8 || first == ty::FLOAT4 {
                ty::FLOAT8
            } else {
                ty::NUMERIC
            }
        }
        "now" | "statement_timestamp" | "transaction_timestamp" | "clock_timestamp" => {
            ty::TIMESTAMPTZ
        }
        "json_build_object" | "json_build_array" | "to_json" | "row_to_json" => ty::JSON,
        "pg_typeof" => ty::REGTYPE,
        _ => return None,
    })
}

/// The position of the column an `ORDER BY` or `GROUP BY` names by number, if it does.
fn ordinal(expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| n.checked_sub(1)),
            _ => None,
        },
        _ => None,
    }
}

/// The name PostgreSQL gives a column of `expr`.
fn column_name(expr: &Expr) -> String {
    match expr {
        Expr::Identifier(id) => ident(id),
        Expr::CompoundIdentifier(ids) => ids.last().map(ident).unwrap_or_default(),
        Expr::CompoundFieldAccess { root, access_chain } => match access_chain.last() {
            Some(AccessExpr::Dot(Expr::Identifier(id))) => ident(id),
            _ => column_name(root),
        },
        Expr::Function(f) => plain_name(f),
        Expr::Cast {
            expr, data_type, ..
        } => match expr.as_ref() {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Function(_)
            | Expr::CompoundFieldAccess { .. } => column_name(expr),
            _ => {
                let name = data_type.to_string().to_lowercase();
                let name = name.trim_start_matches("pg_catalog.");
                match name.find('(') {
                    Some(i) if !name.ends_with("[]") => name[..i].to_string(),
                    _ => name.to_string(),
                }
            }
        },
        Expr::Nested(e) | Expr::Collate { expr: e, .. } => column_name(e),
        Expr::Case { .. } => "case".to_string(),
        Expr::Exists { .. } => "exists".to_string(),
        Expr::Array(_) => "array".to_string(),
        Expr::Value(v) if matches!(v.value, Value::Boolean(_)) => "bool".to_string(),
        Expr::Substring { .. } => "substring".to_string(),
        Expr::Trim { .. } => "btrim".to_string(),
        Expr::Position { .. } => "position".to_string(),
        _ => "?column?".to_string(),
    }
}

/// The `GROUP BY` expressions of `select`, with positions and output names resolved to the
/// expressions of the select list they name.
fn group_by_exprs<'s>(select: &'s Select, columns: &Columns) -> Result<Vec<&'s Expr>, PgError> {
    let GroupByExpr::Expressions(exprs, _) = &select.group_by else {
        return Err(unsupported("GROUP BY ALL"));
    };
    exprs
        .iter()
        .map(|e| match ordinal(e) {
            Some(i) => match select.projection.get(i) {
                Some(SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) => {
                    Ok(e)
                }
                _ => Err(PgError::new(
                    "42P10",
                    format!("GROUP BY position {} is not in select list", i + 1),
                )),
            },
            None => Ok(match e {
                Expr::Identifier(id) if !columns.iter().any(|c| c.name == ident(id)) => select
                    .projection
                    .iter()
                    .find_map(|item| match item {
                        SelectItem::ExprWithAlias { expr, alias } if ident(alias) == ident(id) => {
                            Some(expr)
                        }
                        _ => None,
                    })
                    .unwrap_or(e),
                e => e,
            }),
        })
        .collect()
}

/// A value as a key of a hash table, equal for values that compare equal.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
enum Key {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
    Float(u64),
    Numeric(i128, u32),
    List(Vec<Key>),
}

fn key(cell: &Cell) -> Key {
    match cell {
        Cell::Null => Key::Null,
        Cell::Int(v) => Key::Int(*v),
        Cell::Float(v) if v.fract() == 0.0 && v.abs() < 9.0e15 => Key::Int(*v as i64),
        Cell::Float(v) => Key::Float(v.to_bits()),
        Cell::Numeric(v) => {
            let v = v.normalized();
            match (v.scale, i64::try_from(v.mantissa)) {
                (0, Ok(i)) => Key::Int(i),
                _ => Key::Numeric(v.mantissa, v.scale),
            }
        }
        Cell::Bool(v) => Key::Bool(*v),
        Cell::Text(v) => Key::Text(v.clone()),
        Cell::List(values) | Cell::Record(values) => Key::List(values.iter().map(key).collect()),
    }
}

/// The key that an equi-join compares a value of the type `t` by, or `None` if it never
/// matches, as a null.
fn join_key(cell: &Cell, t: Ty) -> Option<Key> {
    match cell {
        Cell::Null => None,
        _ if is_integer(t) => cell.to_int().map(Key::Int),
        _ if is_text(t) => cell.to_text().map(Key::Text),
        Cell::Bool(b) => Some(Key::Bool(*b)),
        other => Some(key(other)),
    }
}

/// Whether an equi-join may compare values of the types `a` and `b` by their keys.
fn hashable(a: Ty, b: Ty) -> bool {
    (is_integer(a) && is_integer(b))
        || (is_text(a) && is_text(b))
        || (a == ty::BOOL && b == ty::BOOL)
}

fn compare(a: &Cell, b: &Cell) -> Option<Ordering> {
    match (a, b) {
        (Cell::Null, _) | (_, Cell::Null) => None,
        (Cell::Int(x), Cell::Int(y)) => Some(x.cmp(y)),
        (Cell::Bool(x), Cell::Bool(y)) => Some(x.cmp(y)),
        (Cell::Text(x), Cell::Text(y)) => Some(x.cmp(y)),
        (Cell::Bool(x), other) => other.to_bool().map(|y| x.cmp(&y)),
        (other, Cell::Bool(y)) => other.to_bool().map(|x| x.cmp(y)),
        (Cell::List(x), Cell::List(y)) | (Cell::Record(x), Cell::Record(y)) => {
            for (x, y) in x.iter().zip(y) {
                match compare(x, y) {
                    Some(Ordering::Equal) => {}
                    other => return other,
                }
            }
            Some(x.len().cmp(&y.len()))
        }
        (Cell::List(_) | Cell::Record(_), _) | (_, Cell::List(_) | Cell::Record(_)) => None,
        (Cell::Numeric(_) | Cell::Int(_), Cell::Numeric(_) | Cell::Int(_)) => {
            Some(a.to_dec()?.cmp(b.to_dec()?))
        }
        _ => match (a.to_float(), b.to_float()) {
            (Some(x), Some(y)) => x.partial_cmp(&y),
            _ => Some(a.to_text()?.cmp(&b.to_text()?)),
        },
    }
}

/// The words of `query` as PostgreSQL reads identifiers, each with how many times it is not
/// followed by a period, nor declares an alias: follows `AS`, a closing parenthesis or a
/// word that is not a keyword.
fn words(query: &Query) -> HashMap<String, usize> {
    let text = query.to_string();
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, &text)
        .tokenize()
        .unwrap_or_default();
    let mut out: HashMap<String, usize> = HashMap::new();
    let significant: Vec<&Token> = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    for (i, token) in significant.iter().enumerate() {
        if let Token::Word(word) = token {
            let name = if word.quote_style.is_some() {
                word.value.clone()
            } else {
                word.value.to_lowercase()
            };
            let bare = !matches!(significant.get(i + 1), Some(Token::Period));
            let declared = match i.checked_sub(1).and_then(|j| significant.get(j)) {
                Some(Token::RParen) => true,
                Some(Token::Word(before)) => {
                    before.keyword == Keyword::AS
                        || before.keyword == Keyword::NoKeyword
                        || before.quote_style.is_some()
                }
                _ => false,
            };
            *out.entry(name).or_default() += usize::from(bare && !declared);
        }
    }
    out
}

/// The `SELECT` of `query`, if a filter of the values of its columns may select from the
/// relations of its `FROM` clause: a select of no grouping, window, set-returning function,
/// `DISTINCT ON` or limit, which keeps a row only for itself. For each of its columns, the
/// column of its `FROM` clause that it is, if it is one.
fn pushable<'q>(query: &'q Query, bound: &Bound) -> Option<(&'q Select, Vec<Option<usize>>)> {
    if query.limit_clause.is_some() || query.fetch.is_some() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if bound.grouped.contains(&ptr(select.as_ref()))
        || select.having.is_some()
        || matches!(select.distinct, Some(Distinct::On(_)))
    {
        return None;
    }
    let mut sources = Vec::new();
    for item in &select.projection {
        let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = item else {
            return None;
        };
        let mut windows = Vec::new();
        window_functions(e, &mut windows);
        if !windows.is_empty() || srf_call(e).is_some() || contains_aggregate(e) {
            return None;
        }
        sources.push(match bound.refs.get(&ptr(e)) {
            Some((0, j)) if is_column(e) => Some(*j),
            _ => None,
        });
    }
    Some((select, sources))
}

/// Narrows `filter` to the values that `other` also allows.
fn narrow(filter: &mut Filter, other: Filter) {
    for (i, values) in other.columns {
        match filter.columns.iter_mut().find(|(c, _)| *c == i) {
            Some((_, existing)) => {
                let keep: HashSet<Key> = values.iter().map(key).collect();
                existing.retain(|v| keep.contains(&key(v)));
            }
            None => filter.columns.push((i, values)),
        }
    }
}

/// The order of two rows by their keys.
fn order_keys(order: &[OrderByExpr], a: &[Cell], b: &[Cell]) -> Ordering {
    for (i, o) in order.iter().enumerate() {
        let asc = o.options.asc.unwrap_or(true);
        let nulls_first = o.options.nulls_first.unwrap_or(!asc);
        let (x, y) = (&a[i], &b[i]);
        let ordering = match (x.is_null(), y.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let o = compare(x, y).unwrap_or(Ordering::Equal);
                if asc { o } else { o.reverse() }
            }
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

/// A `LIKE` pattern as a regular expression.
fn like_regex(pattern: &str, insensitive: bool, escape: Option<char>) -> Result<Regex, PgError> {
    let mut re = String::from("^");
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            match chars.next() {
                Some(next) => re.push_str(&regex::escape(&next.to_string())),
                None => {
                    return Err(PgError::new(
                        "22025",
                        "LIKE pattern must not end with escape character",
                    ));
                }
            }
            continue;
        }
        match c {
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            c => re.push_str(&regex::escape(&c.to_string())),
        }
    }
    re.push('$');
    RegexBuilder::new(&re)
        .case_insensitive(insensitive)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| PgError::new(code::INVALID_PARAMETER_VALUE, e.to_string()))
}

/// The one value a `LIKE` pattern matches, if it has no wildcards.
fn like_literal(pattern: &str, escape: Option<char>) -> Option<String> {
    let mut out = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            out.push(chars.next()?);
        } else if c == '%' || c == '_' {
            return None;
        } else {
            out.push(c);
        }
    }
    Some(out)
}

/// The one value a regular expression matches, if it is `^name$` or `^(name)$` of a plain
/// name, as psql writes patterns.
fn regex_literal(pattern: &str) -> Option<String> {
    let inner = pattern.strip_prefix('^')?.strip_suffix('$')?;
    let inner = inner
        .strip_prefix('(')
        .and_then(|i| i.strip_suffix(')'))
        .unwrap_or(inner);
    (!inner.is_empty() && inner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .then(|| inner.to_string())
}

fn regex(pattern: &str, insensitive: bool) -> Result<Regex, PgError> {
    RegexBuilder::new(pattern)
        .case_insensitive(insensitive)
        .build()
        .map_err(|e| PgError::new("2201B", format!("invalid regular expression: {e}")))
}

/// The elements of an array in PostgreSQL's text form, `{a,"b c",NULL}`.
fn parse_array(text: &str) -> Result<Vec<Cell>, PgError> {
    let invalid = || {
        PgError::new(
            code::INVALID_TEXT_REPRESENTATION,
            format!("malformed array literal: \"{text}\""),
        )
    };
    let trimmed = text.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|t| t.strip_suffix('}'))
        .ok_or_else(invalid)?;
    let mut items = Vec::new();
    if inner.trim().is_empty() {
        return Ok(items);
    }
    let mut chars = inner.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut item = String::new();
        let mut quoted = false;
        if chars.peek() == Some(&'"') {
            quoted = true;
            chars.next();
            loop {
                match chars.next() {
                    Some('\\') => item.push(chars.next().ok_or_else(invalid)?),
                    Some('"') => break,
                    Some(c) => item.push(c),
                    None => return Err(invalid()),
                }
            }
            while chars.peek().is_some_and(|c| c.is_whitespace()) {
                chars.next();
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == ',' {
                    break;
                }
                if c == '{' || c == '}' || c == '"' {
                    return Err(invalid());
                }
                if c == '\\' {
                    chars.next();
                    item.push(chars.next().ok_or_else(invalid)?);
                    continue;
                }
                item.push(c);
                chars.next();
            }
            item = item.trim_end().to_string();
        }
        items.push(if !quoted && item.eq_ignore_ascii_case("null") {
            Cell::Null
        } else {
            Cell::Text(item)
        });
        match chars.next() {
            Some(',') => {}
            None => break,
            Some(_) => return Err(invalid()),
        }
    }
    Ok(items)
}

fn out_of_range(t: Ty) -> PgError {
    PgError::new(
        code::NUMERIC_VALUE_OUT_OF_RANGE,
        format!(
            "{} out of range",
            match t {
                ty::INT2 => "smallint",
                ty::INT4 => "integer",
                ty::OID => "OID",
                _ => "bigint",
            }
        ),
    )
}

/// `value` if it is in the range of `t`.
fn in_range(value: i64, t: Ty) -> Result<i64, PgError> {
    let ok = match t {
        ty::INT2 => i16::try_from(value).is_ok(),
        ty::INT4 => i32::try_from(value).is_ok(),
        ty::OID | ty::XID => (0..=i64::from(u32::MAX)).contains(&value),
        t if is_reg(t) => (0..=i64::from(u32::MAX)).contains(&value),
        _ => true,
    };
    if ok { Ok(value) } else { Err(out_of_range(t)) }
}

/// The type a result column of `t` is sent as: an OID type as its name, an internal type as
/// text.
pub(crate) fn output_type(t: Ty) -> Ty {
    match t {
        ty::INT2VECTOR => ty::INT2_ARRAY,
        ty::OIDVECTOR => ty::OID_ARRAY,
        t if is_reg(t) || t & ty::EXPANDED != 0 => ty::TEXT,
        t if element_of(t).is_some_and(is_reg) => ty::TEXT_ARRAY,
        ty::RECORD | ty::UNKNOWN | ty::PG_NODE_TREE | ty::XID | ty::ACLITEM => ty::TEXT,
        t if crate::types::type_info(t).is_none() => ty::TEXT,
        t => t,
    }
}

/// A value of a result column of `t`, as its type of [`output_type`] holds it.
pub(crate) fn output_cell(cell: Cell, t: Ty, source: &dyn Source) -> Result<Cell, PgError> {
    if cell.is_null() {
        return Ok(cell);
    }
    if is_reg(t) {
        return Ok(match cell.to_int() {
            Some(oid) => Cell::Text(source.reg_out(t, oid)),
            None => cell,
        });
    }
    if let (Some(element), Cell::List(items)) = (element_of(t), &cell)
        && is_reg(element)
    {
        return Ok(Cell::List(
            items
                .iter()
                .map(|item| match item.to_int() {
                    Some(oid) => Cell::Text(source.reg_out(element, oid)),
                    None => Cell::Null,
                })
                .collect(),
        ));
    }
    match (t, &cell) {
        (ty::INT2 | ty::INT4 | ty::INT8 | ty::OID, Cell::Int(v)) => {
            in_range(*v, t)?;
            Ok(cell)
        }
        (ty::INT2 | ty::INT4 | ty::INT8 | ty::OID, other) => {
            let v = other.to_int().ok_or_else(|| {
                PgError::new(
                    code::INVALID_TEXT_REPRESENTATION,
                    format!(
                        "invalid input syntax for type {}: \"{}\"",
                        type_name(t),
                        other.to_text().unwrap_or_default()
                    ),
                )
            })?;
            Ok(Cell::Int(in_range(v, t)?))
        }
        (ty::INT2VECTOR | ty::OIDVECTOR, Cell::List(_)) => Ok(cell),
        (ty::NUMERIC, Cell::Float(f)) => Ok(Cell::Numeric(Dec::from_float(*f)?)),
        (_, Cell::Record(_)) => Ok(Cell::Text(cell.to_text().unwrap_or_default())),
        _ if output_type(t) == ty::TEXT && t != ty::TEXT => {
            Ok(Cell::Text(cell.to_text().unwrap_or_default()))
        }
        _ => Ok(cell),
    }
}

/// The row an expression is evaluated in, the rows of its group if it is grouped, its index
/// among the rows of its select list, and the scopes of the queries around it.
#[derive(Clone, Copy)]
struct Scope<'a> {
    row: &'a [Cell],
    group: Option<&'a [Row]>,
    index: usize,
    parent: Option<&'a Scope<'a>>,
}

impl<'a> Scope<'a> {
    fn new(row: &'a [Cell], parent: Option<&'a Scope<'a>>) -> Self {
        Scope {
            row,
            group: None,
            index: 0,
            parent,
        }
    }

    fn up(&self, depth: usize) -> Option<&Scope<'a>> {
        let mut scope = self;
        for _ in 0..depth {
            scope = scope.parent?;
        }
        Some(scope)
    }
}

/// Evaluates `query`, bound as `bound`, with `params`.
pub(crate) fn run(
    query: &Query,
    bound: &Bound,
    source: &dyn Source,
    params: &[Cell],
) -> Result<Vec<Row>, PgError> {
    let eval = Eval {
        source,
        bound,
        params,
        ctes: RefCell::new(HashMap::new()),
        windows: RefCell::new(HashMap::new()),
        srf: RefCell::new(HashMap::new()),
        pushed: RefCell::new(HashMap::new()),
        patterns: RefCell::new(HashMap::new()),
        ticks: Counter::new(0),
        bytes: Counter::new(0),
    };
    eval.query(query, None)
}

/// A column of the `FROM` clause of a subquery, and the values the query reading it joins it on.
type Pushed = (usize, Vec<Cell>);

/// A pattern, whether it ignores case, its escape, and whether it is of `LIKE` rather than a
/// regular expression.
type PatternKey = (String, bool, Option<char>, bool);

struct Eval<'a> {
    source: &'a dyn Source,
    bound: &'a Bound,
    params: &'a [Cell],
    ctes: RefCell<HashMap<usize, Arc<Vec<Row>>>>,
    windows: RefCell<HashMap<usize, Arc<Vec<Cell>>>>,
    srf: RefCell<HashMap<usize, Cell>>,
    /// The values that columns of the `FROM` clause of a `SELECT` may have, as a query that
    /// reads it as a subquery joins it on them.
    pushed: RefCell<HashMap<usize, Vec<Pushed>>>,
    /// The regular expressions of the patterns read, as a pattern is matched row by row.
    patterns: RefCell<HashMap<PatternKey, Regex>>,
    ticks: Counter<u64>,
    /// The bytes of the rows and keys the query holds, which [`MAX_BYTES`] bounds.
    bytes: Counter<usize>,
}

/// A part of a `FROM` clause that is joined as one: a factor of a chain of inner joins, or a
/// table with outer joins.
#[derive(Clone, Copy)]
enum Unit<'q> {
    Factor(&'q TableFactor),
    Item(&'q TableWithJoins),
}

/// What a `FROM` clause is evaluated with.
struct FromContext<'s, 'p> {
    width: usize,
    columns: &'s Columns,
    parent: Option<&'s Scope<'p>>,
}

impl Eval<'_> {
    /// Counts the bytes of `rows` against the query's budget, before they are kept.
    fn charge(&self, rows: &[Row]) -> Result<(), PgError> {
        self.charge_bytes(rows_bytes(rows))
    }

    fn charge_row(&self, row: &[Cell]) -> Result<(), PgError> {
        self.charge_bytes(row_bytes(row))
    }

    /// Counts that the query holds `bytes` more.
    fn charge_bytes(&self, bytes: usize) -> Result<(), PgError> {
        let bytes = self.bytes.get().saturating_add(bytes);
        self.bytes.set(bytes);
        if bytes > MAX_BYTES {
            return Err(PgError::new(
                "54000",
                format!(
                    "a query of the system catalogs may hold at most {} MiB of rows; filter it by schema or table name",
                    MAX_BYTES >> 20
                ),
            ));
        }
        Ok(())
    }

    /// The first of each of `rows` that are equal, with the keys it tells them by.
    fn distinct(&self, rows: Vec<Row>) -> Result<Vec<Row>, PgError> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for row in rows {
            self.tick()?;
            let k: Vec<Key> = row.iter().map(key).collect();
            let bytes = keys_bytes(&k);
            if seen.insert(k) {
                self.charge_bytes(bytes)?;
                out.push(row);
            }
        }
        Ok(out)
    }

    /// The regular expression of the `LIKE` pattern `pattern`, compiled once per query.
    fn like(
        &self,
        pattern: &str,
        insensitive: bool,
        escape: Option<char>,
    ) -> Result<Regex, PgError> {
        self.pattern(pattern, insensitive, escape, true)
    }

    /// The regular expression `pattern`, compiled once per query.
    fn regex(&self, pattern: &str, insensitive: bool) -> Result<Regex, PgError> {
        self.pattern(pattern, insensitive, None, false)
    }

    fn pattern(
        &self,
        pattern: &str,
        insensitive: bool,
        escape: Option<char>,
        like: bool,
    ) -> Result<Regex, PgError> {
        let key = (pattern.to_string(), insensitive, escape, like);
        if let Some(re) = self.patterns.borrow().get(&key) {
            return Ok(re.clone());
        }
        let re = if like {
            like_regex(pattern, insensitive, escape)?
        } else {
            regex(pattern, insensitive)?
        };
        let mut patterns = self.patterns.borrow_mut();
        // Patterns that differ row by row are compiled each time, not kept.
        if patterns.len() >= 256 {
            patterns.clear();
        }
        patterns.insert(key, re.clone());
        Ok(re)
    }

    /// Counts that the query holds `bytes` less, as what held them is dropped.
    fn release(&self, bytes: usize) {
        self.bytes.set(self.bytes.get().saturating_sub(bytes));
    }

    /// Counts that the query holds what it held at `base` and `rows`, and `extra` bytes more:
    /// what it made since is dropped.
    fn settle(&self, base: usize, rows: &[Row], extra: usize) -> Result<(), PgError> {
        self.bytes.set(base);
        self.charge_bytes(rows_bytes(rows).saturating_add(extra))
    }

    /// The rows of a subquery that an expression reads and drops.
    fn subquery(&self, query: &Query, scope: &Scope<'_>) -> Result<Vec<Row>, PgError> {
        let base = self.bytes.get();
        let rows = self.query(query, Some(scope))?;
        self.bytes.set(base);
        Ok(rows)
    }

    /// Sorts `items` by `compare`, stably, stopping as soon as the query is canceled or out of
    /// time.
    fn sort<T>(
        &self,
        items: &mut Vec<T>,
        compare: impl Fn(&T, &T) -> Ordering,
    ) -> Result<(), PgError> {
        let n = items.len();
        let held = 2 * n * std::mem::size_of::<usize>();
        self.charge_bytes(held)?;
        // A merge sort of the positions of the items, which can stop between comparisons.
        let mut order: Vec<usize> = (0..n).collect();
        let mut merged = vec![0usize; n];
        let mut width = 1;
        while width < n {
            let mut start = 0;
            while start < n {
                let middle = (start + width).min(n);
                let end = (start + 2 * width).min(n);
                let (mut a, mut b) = (start, middle);
                for slot in &mut merged[start..end] {
                    let take_b = if a == middle {
                        true
                    } else if b == end {
                        false
                    } else {
                        self.tick()?;
                        compare(&items[order[b]], &items[order[a]]) == Ordering::Less
                    };
                    if take_b {
                        *slot = order[b];
                        b += 1;
                    } else {
                        *slot = order[a];
                        a += 1;
                    }
                }
                start = end;
            }
            std::mem::swap(&mut order, &mut merged);
            width *= 2;
        }
        let mut slots: Vec<Option<T>> = items.drain(..).map(Some).collect();
        items.extend(order.into_iter().filter_map(|i| slots[i].take()));
        self.release(held);
        Ok(())
    }

    fn tick(&self) -> Result<(), PgError> {
        let n = self.ticks.get() + 1;
        self.ticks.set(n);
        if n.is_multiple_of(1024) {
            self.source.check()?;
        }
        Ok(())
    }

    #[recursive::recursive]
    fn query(&self, query: &Query, parent: Option<&Scope<'_>>) -> Result<Vec<Row>, PgError> {
        let base = self.bytes.get();
        let result = self.query_rows(query, parent);
        // The query's CTEs are read only within it.
        if let Some(with) = &query.with {
            let mut ctes = self.ctes.borrow_mut();
            for cte in &with.cte_tables {
                ctes.remove(&ptr(cte));
            }
        }
        let rows = result?;
        self.settle(base, &rows, 0)?;
        Ok(rows)
    }

    fn query_rows(&self, query: &Query, parent: Option<&Scope<'_>>) -> Result<Vec<Row>, PgError> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let rows = if self.bound.recursive.contains(&ptr(cte)) {
                    self.recursive(cte, parent)?
                } else {
                    self.query(&cte.query, parent)?
                };
                self.ctes.borrow_mut().insert(ptr(cte), Arc::new(rows));
            }
        }
        let order = match &query.order_by {
            Some(order) => match &order.kind {
                OrderByKind::Expressions(exprs) => exprs.as_slice(),
                OrderByKind::All(_) => return Err(unsupported("ORDER BY ALL")),
            },
            None => &[],
        };
        let (mut rows, keys) = self.set_expr(&query.body, parent, order)?;
        if !order.is_empty() {
            let mut indexed: Vec<(Vec<Cell>, Row)> = keys.into_iter().zip(rows).collect();
            self.sort(&mut indexed, |(a, _), (b, _)| order_keys(order, a, b))?;
            let distinct_on = matches!(
                query.body.as_ref(),
                SetExpr::Select(select) if matches!(select.distinct, Some(Distinct::On(_)))
            );
            let (sorted, keys): (Vec<Row>, Vec<Vec<Cell>>) =
                indexed.into_iter().map(|(k, row)| (row, k)).unzip();
            rows = if distinct_on {
                distinct_on_rows(sorted, keys, order.len()).0
            } else {
                sorted
            };
        }
        let empty = Scope::new(&[], parent);
        let (mut limit, mut offset) = (None, None);
        match &query.limit_clause {
            Some(LimitClause::LimitOffset {
                limit: l,
                offset: o,
                ..
            }) => {
                if let Some(l) = l {
                    limit = Some(self.eval(l, &empty)?);
                }
                if let Some(o) = o {
                    offset = Some(self.eval(&o.value, &empty)?);
                }
            }
            Some(LimitClause::OffsetCommaLimit {
                offset: o,
                limit: l,
            }) => {
                limit = Some(self.eval(l, &empty)?);
                offset = Some(self.eval(o, &empty)?);
            }
            None => {}
        }
        if let Some(fetch) = &query.fetch {
            limit = Some(match &fetch.quantity {
                Some(q) => self.eval(q, &empty)?,
                None => Cell::Int(1),
            });
        }
        // A null limit or offset is none; a value that is not an integer is an error, not
        // the absence of a limit.
        let integer = |value: Option<Cell>, what: &str| -> Result<Option<i64>, PgError> {
            match value {
                None | Some(Cell::Null) => Ok(None),
                Some(value) => value.to_int().map(Some).ok_or_else(|| {
                    PgError::new(
                        code::INVALID_TEXT_REPRESENTATION,
                        format!(
                            "invalid input syntax for type bigint in {what}: \"{}\"",
                            value.to_text().unwrap_or_default()
                        ),
                    )
                }),
            }
        };
        if let Some(offset) = integer(offset, "OFFSET")? {
            if offset < 0 {
                return Err(PgError::new("2201X", "OFFSET must not be negative"));
            }
            rows = rows.into_iter().skip(offset as usize).collect();
        }
        if let Some(limit) = integer(limit, "LIMIT")? {
            if limit < 0 {
                return Err(PgError::new("2201W", "LIMIT must not be negative"));
            }
            rows.truncate(limit as usize);
        }
        Ok(rows)
    }

    fn recursive(
        &self,
        cte: &sqlparser::ast::Cte,
        parent: Option<&Scope<'_>>,
    ) -> Result<Vec<Row>, PgError> {
        let SetExpr::SetOperation {
            left,
            right,
            set_quantifier,
            ..
        } = cte.query.body.as_ref()
        else {
            return Err(PgError::internal("a recursive query is a union"));
        };
        let all = matches!(set_quantifier, SetQuantifier::All);
        let base = self.bytes.get();
        let (anchor, _) = self.set_expr(left, parent, &[])?;
        let mut seen: HashSet<Vec<Key>> = HashSet::new();
        // The bytes of the result, and of the keys of its rows that are seen.
        let mut held = 0usize;
        let mut result = Vec::new();
        let mut working = Vec::new();
        for row in anchor {
            let k: Vec<Key> = if all {
                vec![]
            } else {
                row.iter().map(key).collect()
            };
            let size = if all { 0 } else { keys_bytes(&k) };
            if all || seen.insert(k) {
                held += size + row_bytes(&row);
                result.push(row.clone());
                working.push(row);
            }
        }
        self.settle(base, &working, held)?;
        let mut iterations = 0;
        while !working.is_empty() {
            iterations += 1;
            if iterations > MAX_RECURSION {
                return Err(PgError::new(
                    "54001",
                    format!("a recursive query may run at most {MAX_RECURSION} iterations"),
                ));
            }
            self.ctes
                .borrow_mut()
                .insert(ptr(cte), Arc::new(std::mem::take(&mut working)));
            let (next, _) = self.set_expr(right, parent, &[])?;
            for row in next {
                self.tick()?;
                let k: Vec<Key> = if all {
                    vec![]
                } else {
                    row.iter().map(key).collect()
                };
                let size = if all { 0 } else { keys_bytes(&k) };
                if all || seen.insert(k) {
                    let bytes = size + row_bytes(&row);
                    held += bytes;
                    self.charge_bytes(bytes)?;
                    result.push(row.clone());
                    working.push(row);
                }
            }
            self.settle(base, &working, held)?;
            if result.len() > MAX_ROWS {
                return Err(too_large());
            }
        }
        Ok(result)
    }

    /// The rows of `body`, with the keys of `order` for each.
    #[recursive::recursive]
    fn set_expr(
        &self,
        body: &SetExpr,
        parent: Option<&Scope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<(Vec<Row>, Vec<Vec<Cell>>), PgError> {
        let rows = match body {
            SetExpr::Select(select) => return self.select(select, parent, order),
            SetExpr::Query(query) => self.query(query, parent)?,
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                let left_rows = self.set_expr(left, parent, &[])?.0;
                let left_rows = self.as_output(left, body, left_rows)?;
                let right_rows = self.set_expr(right, parent, &[])?.0;
                let right_rows = self.as_output(right, body, right_rows)?;
                let (left, right) = (left_rows, right_rows);
                let all = matches!(set_quantifier, SetQuantifier::All);
                match op {
                    SetOperator::Union => {
                        let mut rows = left;
                        rows.extend(right);
                        if all { rows } else { self.distinct(rows)? }
                    }
                    SetOperator::Intersect | SetOperator::Except | SetOperator::Minus => {
                        let mut counts: HashMap<Vec<Key>, usize> = HashMap::new();
                        for row in &right {
                            let k: Vec<Key> = row.iter().map(key).collect();
                            self.charge_bytes(keys_bytes(&k))?;
                            *counts.entry(k).or_default() += 1;
                        }
                        let intersect = matches!(op, SetOperator::Intersect);
                        let mut out = Vec::new();
                        for row in left {
                            let k: Vec<Key> = row.iter().map(key).collect();
                            let count = counts.get_mut(&k);
                            let present = count.as_ref().is_some_and(|c| **c > 0);
                            if all {
                                if present && let Some(c) = count {
                                    *c -= 1;
                                    if intersect {
                                        out.push(row);
                                    }
                                    continue;
                                }
                                if !intersect {
                                    out.push(row);
                                }
                            } else if present == intersect {
                                out.push(row);
                            }
                        }
                        if all { out } else { self.distinct(out)? }
                    }
                }
            }
            SetExpr::Values(values) => {
                let empty = Scope::new(&[], parent);
                values
                    .rows
                    .iter()
                    .map(|row| {
                        row.content
                            .iter()
                            .map(|e| self.eval(e, &empty))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
            other => return Err(unsupported(format!("{other}"))),
        };
        let keys = if order.is_empty() {
            vec![vec![]; rows.len()]
        } else {
            rows.iter()
                .map(|row| {
                    let scope = Scope::new(row, parent);
                    order
                        .iter()
                        .map(|o| match self.bound.order.get(&ptr(&o.expr)) {
                            Some(OrderTarget::Output(i)) => Ok(row[*i].clone()),
                            _ => self.eval(&o.expr, &scope),
                        })
                        .collect()
                })
                .collect::<Result<Vec<Row>, PgError>>()?
        };
        self.charge(&keys)?;
        Ok((rows, keys))
    }

    /// The rows of the branch `branch` of the set operation `body`, as values of its columns.
    fn as_output(
        &self,
        branch: &SetExpr,
        body: &SetExpr,
        rows: Vec<Row>,
    ) -> Result<Vec<Row>, PgError> {
        let (Some(from), Some(to)) = (
            self.bound.outputs.get(&ptr(branch)),
            self.bound.outputs.get(&ptr(body)),
        ) else {
            return Ok(rows);
        };
        let unknown = self.bound.unknown.get(&ptr(branch));
        let casts: Vec<Option<(Ty, Ty)>> = from
            .iter()
            .zip(to.iter())
            .enumerate()
            .map(|(i, ((_, f), (_, t)))| {
                let f = if unknown.and_then(|u| u.get(i)) == Some(&true) {
                    ty::UNKNOWN
                } else {
                    *f
                };
                (f != *t).then_some((f, *t))
            })
            .collect();
        if casts.iter().all(Option::is_none) {
            return Ok(rows);
        }
        rows.into_iter()
            .map(|row| {
                self.tick()?;
                row.into_iter()
                    .zip(&casts)
                    .map(|(value, cast)| match cast {
                        Some((f, t)) => self.cast(value, *f, *t),
                        None => Ok(value),
                    })
                    .collect()
            })
            .collect()
    }

    fn select(
        &self,
        select: &Select,
        parent: Option<&Scope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<(Vec<Row>, Vec<Vec<Cell>>), PgError> {
        let columns = self
            .bound
            .layouts
            .get(&ptr(select))
            .cloned()
            .ok_or_else(|| PgError::internal("an unbound SELECT"))?;
        let context = FromContext {
            width: columns.len(),
            columns: &columns,
            parent,
        };
        let base = self.bytes.get();
        let mut rows = self.from(select, &context)?;
        if let Some(selection) = &select.selection {
            rows = self.keep_where(rows, selection, parent)?;
            self.settle(base, &rows, 0)?;
        }
        let groups: Vec<(Row, Option<Vec<Row>>)> = if self.bound.grouped.contains(&ptr(select)) {
            let group_by = group_by_exprs(select, &columns)?;
            let mut index: HashMap<Vec<Key>, usize> = HashMap::new();
            let mut groups: Vec<(Row, Vec<Row>)> = Vec::new();
            for row in rows {
                self.tick()?;
                let scope = Scope::new(&row, parent);
                let k = group_by
                    .iter()
                    .map(|e| self.eval(e, &scope).map(|c| key(&c)))
                    .collect::<Result<Vec<_>, _>>()?;
                match index.get(&k) {
                    Some(i) => groups[*i].1.push(row),
                    None => {
                        self.charge_bytes(keys_bytes(&k) + row_bytes(&row))?;
                        index.insert(k, groups.len());
                        groups.push((row.clone(), vec![row]));
                    }
                }
            }
            if groups.is_empty() && group_by.is_empty() {
                groups.push((vec![Cell::Null; columns.len()], vec![]));
            }
            groups
                .into_iter()
                .map(|(row, members)| (row, Some(members)))
                .collect()
        } else {
            rows.into_iter().map(|row| (row, None)).collect()
        };

        // `HAVING` keeps groups before window functions are computed over those kept.
        let groups: Vec<(Row, Option<Vec<Row>>)> = match &select.having {
            Some(having) => {
                let mut kept = Vec::new();
                for (index, (row, group)) in groups.into_iter().enumerate() {
                    self.tick()?;
                    let scope = Scope {
                        row: &row,
                        group: group.as_deref(),
                        index,
                        parent,
                    };
                    if self.eval(having, &scope)?.to_bool() == Some(true) {
                        kept.push((row, group));
                    }
                }
                kept
            }
            None => groups,
        };
        let mut windows = Vec::new();
        for item in &select.projection {
            if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } = item {
                window_functions(e, &mut windows);
            }
        }
        for o in order {
            window_functions(&o.expr, &mut windows);
        }
        for f in windows {
            let values = self.window(f, &groups, parent)?;
            self.windows.borrow_mut().insert(ptr(f), Arc::new(values));
        }

        let srfs: Vec<Option<&Function>> = select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    srf_call(e)
                }
                _ => None,
            })
            .collect();
        let has_srf = srfs.iter().any(Option::is_some);
        let distinct_on: &[Expr] = match &select.distinct {
            Some(Distinct::On(on)) => on,
            _ => &[],
        };
        let mut out_rows = Vec::new();
        let mut keys = Vec::new();
        for (index, (row, group)) in groups.iter().enumerate() {
            self.tick()?;
            let scope = Scope {
                row,
                group: group.as_deref(),
                index,
                parent,
            };
            let count = if has_srf {
                let mut count = 0;
                let mut sets = Vec::new();
                for f in srfs.iter().flatten() {
                    let set = self.set_values(f, &scope)?;
                    count = count.max(set.len());
                    sets.push((ptr(*f), set));
                }
                for k in 0..count {
                    for (f, set) in &sets {
                        self.srf
                            .borrow_mut()
                            .insert(*f, set.get(k).cloned().unwrap_or(Cell::Null));
                    }
                    let out = self.project(select, &columns, &scope)?;
                    let k = self.row_keys(order, distinct_on, &out, &scope)?;
                    self.charge_bytes(row_bytes(&out) + row_bytes(&k))?;
                    keys.push(k);
                    out_rows.push(out);
                }
                for (f, _) in &sets {
                    self.srf.borrow_mut().remove(f);
                }
                if out_rows.len() > MAX_ROWS {
                    return Err(too_large());
                }
                continue;
            } else {
                1
            };
            for _ in 0..count {
                let out = self.project(select, &columns, &scope)?;
                let k = self.row_keys(order, distinct_on, &out, &scope)?;
                self.charge_bytes(row_bytes(&out) + row_bytes(&k))?;
                keys.push(k);
                out_rows.push(out);
            }
        }
        if matches!(select.distinct, Some(Distinct::Distinct)) {
            let mut seen = HashSet::new();
            let mut kept_rows = Vec::new();
            let mut kept_keys = Vec::new();
            for (row, k) in out_rows.into_iter().zip(keys) {
                let distinct: Vec<Key> = row.iter().map(key).collect();
                let bytes = keys_bytes(&distinct);
                if seen.insert(distinct) {
                    self.charge_bytes(bytes)?;
                    kept_rows.push(row);
                    kept_keys.push(k);
                }
            }
            out_rows = kept_rows;
            keys = kept_keys;
        }
        // Without an order, `DISTINCT ON` keeps any row of each of its values; with one, the
        // query keeps the first once it has sorted them.
        if !distinct_on.is_empty() && order.is_empty() {
            let (rows, kept) = distinct_on_rows(out_rows, keys, 0);
            out_rows = rows;
            keys = kept;
        }
        // What the select made but its rows and their keys is dropped.
        drop(groups);
        self.settle(base, &out_rows, rows_bytes(&keys))?;
        Ok((out_rows, keys))
    }

    /// The keys of a row: those of `order`, then the values of `DISTINCT ON`.
    fn row_keys(
        &self,
        order: &[OrderByExpr],
        distinct_on: &[Expr],
        out: &[Cell],
        scope: &Scope<'_>,
    ) -> Result<Vec<Cell>, PgError> {
        let mut keys = self.select_keys(order, out, scope)?;
        for e in distinct_on {
            keys.push(match self.bound.order.get(&ptr(e)) {
                Some(OrderTarget::Output(i)) => out.get(*i).cloned().unwrap_or(Cell::Null),
                _ => self.eval(e, scope)?,
            });
        }
        Ok(keys)
    }

    fn project(
        &self,
        select: &Select,
        columns: &Columns,
        scope: &Scope<'_>,
    ) -> Result<Row, PgError> {
        let mut out = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(_) => match self.bound.stars.get(&ptr(select)) {
                    Some(star) => out.extend(star.iter().map(|i| scope.row[*i].clone())),
                    None => out.extend(
                        columns
                            .iter()
                            .zip(scope.row)
                            .filter(|(c, _)| !c.hidden && !c.system)
                            .map(|(_, v)| v.clone()),
                    ),
                },
                SelectItem::QualifiedWildcard(kind, _) => {
                    let qualifier = match kind {
                        SelectItemQualifiedWildcardKind::ObjectName(name) => {
                            object_name(name).last().cloned()
                        }
                        SelectItemQualifiedWildcardKind::Expr(_) => None,
                    };
                    out.extend(
                        columns
                            .iter()
                            .zip(scope.row)
                            .filter(|(c, _)| c.qualifier == qualifier && !c.system)
                            .map(|(_, v)| v.clone()),
                    );
                }
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    out.push(self.eval(e, scope)?);
                }
                SelectItem::ExprWithAliases { .. } => {}
            }
        }
        Ok(out)
    }

    fn select_keys(
        &self,
        order: &[OrderByExpr],
        out: &[Cell],
        scope: &Scope<'_>,
    ) -> Result<Vec<Cell>, PgError> {
        order
            .iter()
            .map(|o| match self.bound.order.get(&ptr(&o.expr)) {
                Some(OrderTarget::Output(i)) => Ok(out.get(*i).cloned().unwrap_or(Cell::Null)),
                _ => self.eval(&o.expr, scope),
            })
            .collect()
    }

    /// The values of the window function `f` for each of `rows`.
    fn window(
        &self,
        f: &Function,
        rows: &[(Row, Option<Vec<Row>>)],
        parent: Option<&Scope<'_>>,
    ) -> Result<Vec<Cell>, PgError> {
        let Some(WindowType::WindowSpec(spec)) = &f.over else {
            return Err(unsupported("named windows"));
        };
        let name = function_name(f)?;
        let mut partitions: Vec<Vec<usize>> = Vec::new();
        let mut index: HashMap<Vec<Key>, usize> = HashMap::new();
        let mut order_keys_of = Vec::with_capacity(rows.len());
        let mut held = 0usize;
        for (i, (row, group)) in rows.iter().enumerate() {
            self.tick()?;
            let scope = Scope {
                row,
                group: group.as_deref(),
                index: i,
                parent,
            };
            let k = spec
                .partition_by
                .iter()
                .map(|e| self.eval(e, &scope).map(|c| key(&c)))
                .collect::<Result<Vec<_>, _>>()?;
            let order: Vec<Cell> = spec
                .order_by
                .iter()
                .map(|o| self.eval(&o.expr, &scope))
                .collect::<Result<_, _>>()?;
            let mut bytes = row_bytes(&order) + std::mem::size_of::<usize>();
            order_keys_of.push(order);
            match index.get(&k) {
                Some(p) => partitions[*p].push(i),
                None => {
                    bytes += keys_bytes(&k);
                    index.insert(k, partitions.len());
                    partitions.push(vec![i]);
                }
            }
            held += bytes;
            self.charge_bytes(bytes)?;
        }
        let mut values = vec![Cell::Null; rows.len()];
        for mut partition in partitions {
            self.sort(&mut partition, |a, b| {
                order_keys(&spec.order_by, &order_keys_of[*a], &order_keys_of[*b])
            })?;
            match name.as_str() {
                "row_number" | "rank" | "dense_rank" => {
                    let mut rank = 0i64;
                    let mut dense = 0i64;
                    for (position, i) in partition.iter().enumerate() {
                        let peer = position > 0
                            && order_keys(
                                &spec.order_by,
                                &order_keys_of[partition[position - 1]],
                                &order_keys_of[*i],
                            ) == Ordering::Equal;
                        if !peer {
                            rank = position as i64 + 1;
                            dense += 1;
                        }
                        values[*i] = Cell::Int(match name.as_str() {
                            "row_number" => position as i64 + 1,
                            "rank" => rank,
                            _ => dense,
                        });
                    }
                }
                _ => {
                    // Each row of the window is a group of a grouped query, whose aggregates
                    // its arguments may read.
                    let inputs: Vec<(&[Cell], Option<&[Row]>)> = partition
                        .iter()
                        .map(|i| (rows[*i].0.as_slice(), rows[*i].1.as_deref()))
                        .collect();
                    let value = self.aggregate_inputs(
                        f,
                        &name,
                        &inputs,
                        partition[0],
                        parent,
                        ty::UNKNOWN,
                    )?;
                    for i in &partition {
                        values[*i] = value.clone();
                    }
                }
            }
        }
        self.release(held);
        Ok(values)
    }

    fn from(&self, select: &Select, context: &FromContext<'_, '_>) -> Result<Vec<Row>, PgError> {
        let pushed = self.pushed.borrow_mut().remove(&ptr(select));
        if select.from.is_empty() {
            return Ok(vec![vec![]]);
        }
        let mut pool: Vec<&Expr> = select.selection.as_ref().map(conjuncts).unwrap_or_default();
        let mut on_pool: Vec<&Expr> = Vec::new();
        let mut units: Vec<Unit<'_>> = Vec::new();
        for item in &select.from {
            let inner = item.joins.iter().all(|j| {
                matches!(
                    &j.join_operator,
                    JoinOperator::Join(JoinConstraint::On(_) | JoinConstraint::None)
                        | JoinOperator::Inner(JoinConstraint::On(_) | JoinConstraint::None)
                        | JoinOperator::CrossJoin(JoinConstraint::None)
                )
            });
            if inner {
                units.push(Unit::Factor(&item.relation));
                for join in &item.joins {
                    units.push(Unit::Factor(&join.relation));
                    if let JoinOperator::Join(JoinConstraint::On(on))
                    | JoinOperator::Inner(JoinConstraint::On(on)) = &join.join_operator
                    {
                        on_pool.extend(conjuncts(on));
                    }
                }
            } else {
                units.push(Unit::Item(item));
            }
        }
        pool.extend(on_pool.iter().copied());
        let ranges: Vec<(usize, usize, bool)> = units
            .iter()
            .map(|unit| self.unit_range(*unit))
            .collect::<Result<_, _>>()?;
        let lateral = ranges.iter().skip(1).any(|(_, _, l)| *l);
        let local: Vec<Option<Vec<usize>>> = pool
            .iter()
            .map(|c| {
                let mut out = Vec::new();
                local_columns(c, self.bound, &mut out).then_some(out)
            })
            .collect();
        let within = |cols: &[usize], (start, width, _): (usize, usize, bool)| {
            cols.iter().all(|c| *c >= start && *c < start + width)
        };
        // The order of the units: the one a constant selects first, then those its equalities
        // reach, so that each is read with the keys of those before it.
        let order: Vec<usize> = if lateral || units.len() == 1 {
            (0..units.len()).collect()
        } else {
            let selected = |u: usize| {
                pool.iter().zip(&local).any(|(c, l)| {
                    l.as_ref()
                        .is_some_and(|l| !l.is_empty() && within(l, ranges[u]))
                        && is_selection(c)
                })
            };
            let mut remaining: Vec<usize> = (0..units.len()).collect();
            let first = remaining
                .iter()
                .position(|u| selected(*u) && matches!(units[*u], Unit::Factor(_)))
                .unwrap_or(0);
            let mut order = vec![remaining.remove(first)];
            while !remaining.is_empty() {
                let joined: Vec<(usize, usize, bool)> = order.iter().map(|u| ranges[*u]).collect();
                let in_joined = |c: usize| joined.iter().any(|r| within(&[c], *r));
                let next = remaining
                    .iter()
                    .position(|u| {
                        pool.iter().zip(&local).any(|(c, l)| {
                            let Some(l) = l else { return false };
                            matches!(
                                c,
                                Expr::BinaryOp {
                                    op: BinaryOperator::Eq,
                                    ..
                                }
                            ) && l.iter().any(|c| within(&[*c], ranges[*u]))
                                && l.iter().any(|c| in_joined(*c))
                                && l.iter().all(|c| within(&[*c], ranges[*u]) || in_joined(*c))
                        })
                    })
                    .unwrap_or(0);
                order.push(remaining.remove(next));
            }
            order
        };
        let base = self.bytes.get();
        // The units that constants select and an equality joins to the first, read before it
        // so that the keys of their rows select from it too, as SQLAlchemy names tables of
        // every schema and the schema apart.
        let mut read_first: HashMap<usize, Vec<Row>> = HashMap::new();
        let mut first_keys = Filter::default();
        let mut pending = 0usize;
        if !lateral && units.len() > 1 {
            let u0 = order[0];
            let nothing = vec![false; context.width];
            for &v in &order[1..] {
                let Unit::Factor(factor) = units[v] else {
                    continue;
                };
                let linked = pool.iter().zip(&local).any(|(c, l)| {
                    let Some(l) = l else { return false };
                    matches!(
                        c,
                        Expr::BinaryOp {
                            op: BinaryOperator::Eq,
                            ..
                        }
                    ) && l.iter().any(|c| within(&[*c], ranges[v]))
                        && l.iter().any(|c| within(&[*c], ranges[u0]))
                        && l.iter()
                            .all(|c| within(&[*c], ranges[v]) || within(&[*c], ranges[u0]))
                });
                if !linked {
                    continue;
                }
                let selection = self.factor_filter(factor, &pool, &nothing, &[], context, false)?;
                if selection.columns.is_empty() || !self.selective(factor, &selection) {
                    continue;
                }
                let mut own = vec![false; context.width];
                for flag in &mut own[ranges[v].0..ranges[v].0 + ranges[v].1] {
                    *flag = true;
                }
                let mut read = self.factor_rows(factor, None, &selection, context)?;
                for (c, l) in pool.iter().zip(&local) {
                    if l.as_ref()
                        .is_some_and(|l| !l.is_empty() && l.iter().all(|c| own[*c]))
                    {
                        read = self.keep_where(read, c, context.parent)?;
                    }
                }
                narrow(
                    &mut first_keys,
                    self.unit_filter(units[u0], &pool, &own, &read, context)?,
                );
                pending += rows_bytes(&read);
                read_first.insert(v, read);
                self.settle(base, &[], pending)?;
            }
        }
        let mut rows: Vec<Row> = vec![vec![Cell::Null; context.width]];
        let mut joined = vec![false; context.width];
        let mut applied = vec![false; pool.len()];
        let where_count = pool.len() - on_pool.len();
        for u in order {
            // The units are joined as inner joins: once none of the rows is kept, the units
            // left would join nothing, and are not read.
            if rows.is_empty() {
                return Ok(rows);
            }
            let range = ranges[u];
            let unit = units[u];
            if range.2 && u != 0 {
                let mut next = Vec::new();
                for row in &rows {
                    self.tick()?;
                    let extended =
                        self.unit_rows(unit, Some(row), &Filter::default(), &pool, context)?;
                    self.charge(&extended)?;
                    next.extend(extended);
                    if next.len() > MAX_ROWS {
                        return Err(too_large());
                    }
                }
                rows = next;
            } else {
                let mut narrow_right = false;
                let right = match read_first.remove(&u) {
                    Some(right) => {
                        // Still held, now as the right side of the join.
                        pending -= rows_bytes(&right);
                        right
                    }
                    None => {
                        let mut filter = self.unit_filter(unit, &pool, &joined, &rows, context)?;
                        narrow(&mut filter, std::mem::take(&mut first_keys));
                        if let Some(pushed) = &pushed {
                            let factor = match unit {
                                Unit::Factor(f) => f,
                                Unit::Item(item) => &item.relation,
                            };
                            narrow(&mut filter, self.pushed_filter(factor, pushed));
                        }
                        // A relation of the catalog joined onto rows is read as its own columns,
                        // which the join places in its rows.
                        let layout = match unit {
                            Unit::Factor(f) if joined.iter().any(|j| *j) => {
                                self.bound.factors.get(&ptr(f))
                            }
                            _ => None,
                        };
                        match layout.map(|l| self.catalog_rows(l, &filter)).transpose()? {
                            Some(Some(own)) => {
                                narrow_right = true;
                                own
                            }
                            _ => self.unit_rows(unit, None, &filter, &pool, context)?,
                        }
                    }
                };
                // The equalities of a column of the unit and of those joined before it.
                let mut pairs = Vec::new();
                for c in &pool {
                    if let Expr::BinaryOp {
                        left,
                        op: BinaryOperator::Eq,
                        right: r,
                    } = c
                    {
                        let side = |e: &Expr| {
                            let mut cols = Vec::new();
                            if !local_columns(e, self.bound, &mut cols) || cols.is_empty() {
                                return None;
                            }
                            if within(&cols, range) {
                                Some(true)
                            } else if cols.iter().all(|c| joined[*c]) {
                                Some(false)
                            } else {
                                None
                            }
                        };
                        let (lt, rt) = (self.bound.ty(left), self.bound.ty(r));
                        if !hashable(lt, rt) {
                            continue;
                        }
                        match (side(left), side(r)) {
                            (Some(false), Some(true)) => pairs.push((left.as_ref(), r.as_ref())),
                            (Some(true), Some(false)) => pairs.push((r.as_ref(), left.as_ref())),
                            _ => {}
                        }
                    }
                }
                // The first unit's rows, of nothing else, are the rows so far.
                rows = if joined.iter().any(|j| *j) {
                    self.hash_join(
                        rows,
                        right,
                        &pairs,
                        None,
                        (range.0, range.1, narrow_right.then_some(context.width)),
                        false,
                        false,
                        context.parent,
                    )?
                } else {
                    right
                };
            }
            for flag in &mut joined[range.0..range.0 + range.1] {
                *flag = true;
            }
            // The conditions of inner joins and of the `WHERE` clause, once what they read is
            // joined, so that the units joined next are read with the keys of the rows kept.
            for (i, c) in pool.iter().enumerate() {
                if applied[i] {
                    continue;
                }
                let mut cols = Vec::new();
                if local_columns(c, self.bound, &mut cols) && cols.iter().all(|c| joined[*c]) {
                    applied[i] = true;
                    rows = self.keep_where(rows, c, context.parent)?;
                }
            }
            self.settle(base, &rows, pending)?;
        }
        for (i, c) in on_pool.iter().enumerate() {
            if !applied[where_count + i] {
                rows = self.keep_where(rows, c, context.parent)?;
            }
        }
        self.settle(base, &rows, 0)?;
        Ok(rows)
    }

    /// Whether reading `factor` with `filter` reads only what the filter selects, so that it
    /// may be read before what joins it: a subquery, or a relation its source reads so.
    fn selective(&self, factor: &TableFactor, filter: &Filter) -> bool {
        match self.bound.factors.get(&ptr(factor)).map(|l| &l.kind) {
            Some(FactorKind::Catalog { relation, .. }) => self.source.selective(relation, filter),
            Some(FactorKind::Derived) => true,
            _ => false,
        }
    }

    /// The filter of the values `pushed` that columns of `factor`, a catalog relation, may have.
    fn pushed_filter(&self, factor: &TableFactor, pushed: &[(usize, Vec<Cell>)]) -> Filter {
        let Some(layout) = self.bound.factors.get(&ptr(factor)) else {
            return Filter::default();
        };
        let FactorKind::Catalog { relation, columns } = &layout.kind else {
            return Filter::default();
        };
        let mut filter = Filter::default();
        for (j, values) in pushed {
            if *j < layout.start || *j >= layout.start + layout.width {
                continue;
            }
            let Some(i) = columns.get(*j - layout.start).copied() else {
                continue;
            };
            let Some((_, t)) = relation.columns.get(i) else {
                continue;
            };
            let values = values
                .iter()
                .filter_map(|v| match v {
                    Cell::Null => None,
                    v if is_integer(*t) => v.to_int().map(Cell::Int),
                    v if is_text(*t) => v.to_text().map(Cell::Text),
                    v => Some(v.clone()),
                })
                .collect();
            narrow(
                &mut filter,
                Filter {
                    columns: vec![(i, values)],
                },
            );
        }
        filter
    }

    /// Where a unit's columns are, and whether it reads the units before it.
    fn unit_range(&self, unit: Unit<'_>) -> Result<(usize, usize, bool), PgError> {
        let layout = |f: &TableFactor| {
            self.bound
                .factors
                .get(&ptr(f))
                .cloned()
                .ok_or_else(|| PgError::internal("an unbound FROM item"))
        };
        Ok(match unit {
            Unit::Factor(f) => {
                let l = layout(f)?;
                (l.start, l.width, l.lateral)
            }
            Unit::Item(item) => {
                let first = layout(&item.relation)?;
                let mut end = first.start + first.width;
                let mut lateral = first.lateral;
                for join in &item.joins {
                    let l = layout(&join.relation)?;
                    end = end.max(l.start + l.width);
                    lateral |= l.lateral;
                    for (_, _, merged) in self.bound.using.get(&ptr(join)).into_iter().flatten() {
                        if let Some(m) = merged {
                            end = end.max(m + 1);
                        }
                    }
                }
                (first.start, end - first.start, lateral)
            }
        })
    }

    /// The filter that reads a unit's first relation with the constants and the keys of the
    /// rows joined before it that select from it.
    fn unit_filter(
        &self,
        unit: Unit<'_>,
        pool: &[&Expr],
        joined: &[bool],
        rows: &[Row],
        context: &FromContext<'_, '_>,
    ) -> Result<Filter, PgError> {
        let factor = match unit {
            Unit::Factor(f) => f,
            Unit::Item(item) => &item.relation,
        };
        self.factor_filter(factor, pool, joined, rows, context, false)
    }

    /// The filter that reads `factor` with the values that `conditions` select from it: those
    /// of constants, and of the expressions of `rows` of the columns `joined`. If `strict`, as
    /// for a factor whose rows a join keeps unmatched, the expressions of `rows` are only their
    /// columns, which are null in a row of the factor that matches none.
    fn factor_filter(
        &self,
        factor: &TableFactor,
        conditions: &[&Expr],
        joined: &[bool],
        rows: &[Row],
        context: &FromContext<'_, '_>,
        strict: bool,
    ) -> Result<Filter, PgError> {
        let Some(layout) = self.bound.factors.get(&ptr(factor)) else {
            return Ok(Filter::default());
        };
        // A catalog relation is read with the filter; a subquery passes it to the select it
        // is, if it may.
        let column_type = match (&layout.kind, factor) {
            (FactorKind::Catalog { relation, columns }, _) => columns
                .iter()
                .map(|i| relation.columns[*i].1)
                .collect::<Vec<Ty>>(),
            (FactorKind::Derived, TableFactor::Derived { subquery, .. })
                if !layout.lateral && pushable(subquery, self.bound).is_some() =>
            {
                (0..layout.width)
                    .map(|i| context.columns[layout.start + i].ty)
                    .collect()
            }
            _ => return Ok(Filter::default()),
        };
        let (start, width) = (layout.start, layout.width);
        let column_of = |e: &Expr| -> Option<usize> {
            let e = match e {
                Expr::Nested(inner) => inner,
                e => e,
            };
            if !is_column(e) {
                return None;
            }
            match self.bound.refs.get(&ptr(e)) {
                Some((0, i)) if *i >= start && *i < start + width => Some(*i - start),
                _ => None,
            }
        };
        // The values of `e` for the rows joined so far, if it reads only them and constants.
        let values_of = |e: &Expr| -> Result<Option<Vec<Cell>>, PgError> {
            let mut cols = Vec::new();
            if !local_columns(e, self.bound, &mut cols) {
                return Ok(None);
            }
            if cols.is_empty() {
                return Ok(Some(vec![self.eval(e, &Scope::new(&[], context.parent))?]));
            }
            if !cols.iter().all(|c| joined[*c]) || rows.len() > 100_000 {
                return Ok(None);
            }
            if strict && !is_column(e) {
                return Ok(None);
            }
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for row in rows {
                self.tick()?;
                let value = self.eval(e, &Scope::new(row, context.parent))?;
                if seen.insert(key(&value)) {
                    out.push(value);
                }
            }
            Ok(Some(out))
        };
        let mut filter: Vec<(usize, Vec<Cell>)> = Vec::new();
        for c in conditions {
            let found: Option<(usize, Vec<Cell>)> = match c {
                Expr::BinaryOp { left, op, right } => match normalize_operator(op)? {
                    BinaryOperator::Eq => {
                        if let Some(i) = column_of(left) {
                            values_of(right)?.map(|v| (i, v))
                        } else if let Some(i) = column_of(right) {
                            values_of(left)?.map(|v| (i, v))
                        } else {
                            None
                        }
                    }
                    BinaryOperator::PGRegexMatch => match column_of(left) {
                        Some(i) => match values_of(right)? {
                            Some(v) if v.len() == 1 => v[0]
                                .to_text()
                                .and_then(|p| regex_literal(&p))
                                .map(|name| (i, vec![Cell::Text(name)])),
                            _ => None,
                        },
                        None => None,
                    },
                    _ => None,
                },
                Expr::InList {
                    expr,
                    list,
                    negated: false,
                } => match column_of(expr) {
                    Some(i) => {
                        let mut values = Vec::new();
                        let mut all = true;
                        for item in list {
                            let mut cols = Vec::new();
                            if !local_columns(item, self.bound, &mut cols) || !cols.is_empty() {
                                all = false;
                                break;
                            }
                            values.push(self.eval(item, &Scope::new(&[], context.parent))?);
                        }
                        all.then_some((i, values))
                    }
                    None => None,
                },
                Expr::AnyOp {
                    left,
                    compare_op,
                    right,
                    ..
                } if matches!(normalize_operator(compare_op)?, BinaryOperator::Eq)
                    && !matches!(right.as_ref(), Expr::Subquery(_)) =>
                {
                    match (column_of(left), values_of(right)?) {
                        (Some(i), Some(arrays)) => {
                            let mut values = Vec::new();
                            for array in arrays {
                                match array {
                                    Cell::List(items) => values.extend(items),
                                    Cell::Null => {}
                                    _ => {}
                                }
                            }
                            Some((i, values))
                        }
                        _ => None,
                    }
                }
                Expr::Like {
                    negated: false,
                    expr,
                    pattern,
                    escape_char,
                    any: false,
                } => match (column_of(expr), values_of(pattern)?) {
                    (Some(i), Some(v)) if v.len() == 1 => {
                        let escape = escape_of(escape_char.as_ref().map(|e| &e.value))?;
                        v[0].to_text()
                            .and_then(|p| like_literal(&p, escape))
                            .map(|name| (i, vec![Cell::Text(name)]))
                    }
                    _ => None,
                },
                _ => None,
            };
            if let Some((i, values)) = found {
                let t = column_type.get(i).copied().unwrap_or(ty::TEXT);
                // A value is asked for once, however many times the condition names it.
                let mut seen = HashSet::new();
                let values: Vec<Cell> = values
                    .into_iter()
                    .filter_map(|v| match v {
                        Cell::Null => None,
                        v if is_integer(t) => v.to_int().map(Cell::Int),
                        v if is_text(t) => v.to_text().map(Cell::Text),
                        v => Some(v),
                    })
                    .filter(|v| seen.insert(key(v)))
                    .collect();
                match filter.iter_mut().find(|(c, _)| *c == i) {
                    Some((_, existing)) => {
                        let keep: HashSet<Key> = values.iter().map(key).collect();
                        existing.retain(|v| keep.contains(&key(v)));
                    }
                    None => filter.push((i, values)),
                }
            }
        }
        // The source reads a relation's columns by their positions in it.
        if let FactorKind::Catalog { relation, columns } = &layout.kind {
            for (i, _) in &mut filter {
                *i = columns.get(*i).copied().unwrap_or(relation.columns.len());
            }
        }
        Ok(Filter { columns: filter })
    }

    /// Joins `left` and `right` rows, of the full width of their `FROM` clause, on `pairs` of
    /// equal expressions of each and the condition `on`. With `full`, the rows of `right` are
    /// only their columns from `start`, of rows `full` wide. The rows of `left` and `right`
    /// are counted as held until the join drops them.
    #[expect(clippy::too_many_arguments)]
    fn hash_join(
        &self,
        left: Vec<Row>,
        right: Vec<Row>,
        pairs: &[(&Expr, &Expr)],
        on: Option<&Expr>,
        (start, width, full): (usize, usize, Option<usize>),
        keep_left: bool,
        keep_right: bool,
        parent: Option<&Scope<'_>>,
    ) -> Result<Vec<Row>, PgError> {
        // Where the columns of a row of `right` are in it.
        let from = if full.is_some() { 0 } else { start };
        let merge = |l: &Row, r: &Row| {
            let mut row = l.clone();
            row[start..start + width].clone_from_slice(&r[from..from + width]);
            row
        };
        let mut wide = full.map(|n| vec![Cell::Null; n]);
        let mut out = Vec::new();
        let mut right_matched = vec![false; right.len()];
        let keep = |row: &Row| -> Result<bool, PgError> {
            Ok(match on {
                Some(on) => self.eval(on, &Scope::new(row, parent))?.to_bool() == Some(true),
                None => true,
            })
        };
        let mut table: HashMap<Vec<Key>, Vec<usize>> = HashMap::new();
        let mut table_bytes = 0usize;
        if !pairs.is_empty() {
            'rows: for (j, r) in right.iter().enumerate() {
                self.tick()?;
                let r: &[Cell] = match &mut wide {
                    Some(wide) => {
                        wide[start..start + width].clone_from_slice(r);
                        wide
                    }
                    None => r,
                };
                let scope = Scope::new(r, parent);
                let mut k = Vec::with_capacity(pairs.len());
                for (_, re) in pairs {
                    match join_key(&self.eval(re, &scope)?, self.bound.ty(re)) {
                        Some(key) => k.push(key),
                        None => continue 'rows,
                    }
                }
                let mut bytes = std::mem::size_of::<usize>();
                match table.get_mut(&k) {
                    Some(candidates) => candidates.push(j),
                    None => {
                        bytes += keys_bytes(&k) + std::mem::size_of::<Vec<usize>>();
                        table.insert(k, vec![j]);
                    }
                }
                table_bytes += bytes;
                self.charge_bytes(bytes)?;
            }
        }
        for l in left {
            self.tick()?;
            let held = row_bytes(&l);
            let mut matched = false;
            let mut left_row = Some(l);
            if pairs.is_empty() {
                let Some(l) = left_row.as_ref() else {
                    continue;
                };
                for (j, r) in right.iter().enumerate() {
                    self.tick()?;
                    let row = merge(l, r);
                    if keep(&row)? {
                        matched = true;
                        right_matched[j] = true;
                        self.charge_row(&row)?;
                        out.push(row);
                        if out.len() > MAX_ROWS {
                            return Err(too_large());
                        }
                    }
                }
            } else {
                let Some(l) = left_row.as_ref() else {
                    continue;
                };
                let scope = Scope::new(l, parent);
                let mut k = Some(Vec::with_capacity(pairs.len()));
                for (le, _) in pairs {
                    match join_key(&self.eval(le, &scope)?, self.bound.ty(le)) {
                        Some(key) => {
                            if let Some(k) = &mut k {
                                k.push(key);
                            }
                        }
                        None => {
                            k = None;
                            break;
                        }
                    }
                }
                if let Some(candidates) = k.and_then(|k| table.get(&k)) {
                    for (n, j) in candidates.iter().enumerate() {
                        self.tick()?;
                        let Some(current) = left_row.as_ref() else {
                            break;
                        };
                        if n + 1 < candidates.len() {
                            let row = merge(current, &right[*j]);
                            if keep(&row)? {
                                matched = true;
                                right_matched[*j] = true;
                                self.charge_row(&row)?;
                                out.push(row);
                            }
                            continue;
                        }
                        // The last match takes the left row itself rather than a copy, which
                        // is restored if the condition rejects it.
                        let saved = current[start..start + width].to_vec();
                        let Some(mut row) = left_row.take() else {
                            break;
                        };
                        row[start..start + width].clone_from_slice(&right[*j][from..from + width]);
                        if keep(&row)? {
                            matched = true;
                            right_matched[*j] = true;
                            self.charge_row(&row)?;
                            out.push(row);
                        } else {
                            row[start..start + width].clone_from_slice(&saved);
                            left_row = Some(row);
                        }
                    }
                }
                if out.len() > MAX_ROWS {
                    return Err(too_large());
                }
            }
            match left_row {
                Some(l) if keep_left && !matched => out.push(l),
                _ => self.release(held),
            }
        }
        drop(table);
        self.release(table_bytes);
        if let (Some(n), true) = (full, keep_right) {
            for (j, r) in right.into_iter().enumerate() {
                self.release(row_bytes(&r));
                if !right_matched[j] {
                    let mut row = vec![Cell::Null; n];
                    row[start..start + width].clone_from_slice(&r);
                    self.charge_row(&row)?;
                    out.push(row);
                }
            }
            return Ok(out);
        }
        self.drop_right(right, &right_matched, keep_right, &mut out);
        Ok(out)
    }

    /// Keeps the rows of `right` that match none if `keep_right`, and drops the others.
    fn drop_right(&self, right: Vec<Row>, matched: &[bool], keep_right: bool, out: &mut Vec<Row>) {
        for (j, r) in right.into_iter().enumerate() {
            if keep_right && !matched[j] {
                out.push(r);
            } else {
                self.release(row_bytes(&r));
            }
        }
    }

    /// The rows of a unit, of the full width of its `FROM` clause, extending `base` if it reads
    /// the units before it.
    fn unit_rows(
        &self,
        unit: Unit<'_>,
        base: Option<&Row>,
        filter: &Filter,
        pool: &[&Expr],
        context: &FromContext<'_, '_>,
    ) -> Result<Vec<Row>, PgError> {
        match unit {
            Unit::Factor(f) => self.factor_rows(f, base, filter, context),
            Unit::Item(item) => self.item_rows(item, base, filter, pool, context),
        }
    }

    /// The rows of a table with joins, its factors read with what selects from them: the
    /// conditions of their joins, and `pool`, the conditions of the `WHERE` clause and inner
    /// joins around it. A condition of the pool may select from any factor, as the rows it
    /// does not select are removed when it is applied after the join. A factor that an inner
    /// join selects by constants is read first, so that the keys of its rows select from the
    /// factors before it, and a condition of the pool is applied as soon as what it reads is
    /// joined: both only where no later join keeps the rows of its side that match none, whose
    /// other columns are null.
    fn item_rows(
        &self,
        item: &TableWithJoins,
        base: Option<&Row>,
        filter: &Filter,
        pool: &[&Expr],
        context: &FromContext<'_, '_>,
    ) -> Result<Vec<Row>, PgError> {
        let mut sides = Vec::with_capacity(item.joins.len());
        for join in &item.joins {
            sides.push(match &join.join_operator {
                JoinOperator::Join(c) | JoinOperator::Inner(c) | JoinOperator::CrossJoin(c) => {
                    (c, false, false)
                }
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (c, true, false),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (c, false, true),
                JoinOperator::FullOuter(c) => (c, true, true),
                _ => return Err(unsupported("this kind of join")),
            });
        }
        let factors: Vec<&TableFactor> = std::iter::once(&item.relation)
            .chain(item.joins.iter().map(|j| &j.relation))
            .collect();
        let layouts: Vec<FactorLayout> = factors
            .iter()
            .map(|f| {
                self.bound
                    .factors
                    .get(&ptr(*f))
                    .cloned()
                    .ok_or_else(|| PgError::internal("an unbound FROM item"))
            })
            .collect::<Result<_, _>>()?;
        // Whether the columns of the factors up to `k` are those of the item's rows: no join
        // after `k` keeps the rows of its side that match none.
        let settled = |k: usize| sides[k..].iter().all(|(_, _, keep_right)| !keep_right);
        let mark = |joined: &mut Vec<bool>, layout: &FactorLayout| {
            for flag in &mut joined[layout.start..layout.start + layout.width] {
                *flag = true;
            }
        };
        // The factors that inner joins select by constants, read first; the keys of their rows
        // select from the factors before them, whose rows that match none the join removes.
        let held = self.bytes.get();
        let mut reductions: Vec<Filter> = vec![Filter::default(); factors.len()];
        let mut read_first: HashMap<usize, Vec<Row>> = HashMap::new();
        // The bytes of the rows read first, which are held until they are joined.
        let mut pending = 0usize;
        if base.is_none() {
            let nothing = vec![false; context.width];
            for k in 1..factors.len() {
                let (constraint, keep_left, keep_right) = sides[k - 1];
                if keep_left
                    || keep_right
                    || layouts[k].lateral
                    || !settled(k)
                    || !matches!(constraint, JoinConstraint::On(_) | JoinConstraint::None)
                {
                    continue;
                }
                let mut conditions: Vec<&Expr> = match constraint {
                    JoinConstraint::On(on) => conjuncts(on),
                    _ => Vec::new(),
                };
                conditions.extend(pool.iter().copied());
                let selection =
                    self.factor_filter(factors[k], &conditions, &nothing, &[], context, false)?;
                if selection.columns.is_empty() || !self.selective(factors[k], &selection) {
                    continue;
                }
                let mut rows = self.factor_rows(factors[k], None, &selection, context)?;
                let mut own = vec![false; context.width];
                mark(&mut own, &layouts[k]);
                for c in &conditions {
                    let mut cols = Vec::new();
                    if local_columns(c, self.bound, &mut cols)
                        && !cols.is_empty()
                        && cols.iter().all(|c| own[*c])
                    {
                        rows = self.keep_where(rows, c, context.parent)?;
                    }
                }
                for (i, reduction) in reductions.iter_mut().enumerate().take(k) {
                    let keys =
                        self.factor_filter(factors[i], &conditions, &own, &rows, context, false)?;
                    narrow(reduction, keys);
                }
                pending += rows_bytes(&rows);
                read_first.insert(k, rows);
                self.settle(held, &[], pending)?;
            }
        }
        let mut first = filter.clone();
        narrow(&mut first, std::mem::take(&mut reductions[0]));
        let mut rows = self.factor_rows(&item.relation, base, &first, context)?;
        let mut joined = vec![false; context.width];
        if let Some(base) = base {
            for (i, c) in base.iter().enumerate() {
                if !c.is_null() {
                    joined[i] = true;
                }
            }
        }
        mark(&mut joined, &layouts[0]);
        let mut applied = vec![false; pool.len()];
        if settled(0) {
            rows = self.apply_joined(rows, pool, &mut applied, &joined, context)?;
        }
        self.settle(held, &rows, pending)?;
        for (j, join) in item.joins.iter().enumerate() {
            let k = j + 1;
            let (constraint, keep_left, keep_right) = sides[j];
            let layout = &layouts[k];
            let range = (layout.start, layout.width);
            let on = match constraint {
                JoinConstraint::On(on) => Some(on),
                _ => None,
            };
            let on_conjuncts: Vec<&Expr> = on.map(conjuncts).unwrap_or_default();
            let mut pairs: Vec<(&Expr, &Expr)> = Vec::new();
            for c in &on_conjuncts {
                if let Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Eq,
                    right,
                } = c
                {
                    let side = |e: &Expr| {
                        let mut cols = Vec::new();
                        if !local_columns(e, self.bound, &mut cols) || cols.is_empty() {
                            return None;
                        }
                        if cols.iter().all(|c| *c >= range.0 && *c < range.0 + range.1) {
                            Some(true)
                        } else if cols.iter().all(|c| joined[*c]) {
                            Some(false)
                        } else {
                            None
                        }
                    };
                    if !hashable(self.bound.ty(left), self.bound.ty(right)) {
                        continue;
                    }
                    match (side(left), side(right)) {
                        (Some(false), Some(true)) => pairs.push((left.as_ref(), right.as_ref())),
                        (Some(true), Some(false)) => pairs.push((right.as_ref(), left.as_ref())),
                        _ => {}
                    }
                }
            }
            let merged: Vec<(usize, usize, Option<usize>)> = self
                .bound
                .using
                .get(&ptr(join))
                .cloned()
                .unwrap_or_default();
            let using: Vec<(usize, usize, Ty)> = merged
                .iter()
                .map(|(l, r, _)| {
                    (
                        *l,
                        *r,
                        common_type(&[context.columns[*l].ty, context.columns[*r].ty]),
                    )
                })
                .collect();
            if layout.lateral {
                let mut next = Vec::new();
                for row in &rows {
                    self.tick()?;
                    let right =
                        self.factor_rows(&join.relation, Some(row), &Filter::default(), context)?;
                    self.charge_row(row)?;
                    let joined_rows = self.hash_join(
                        vec![row.clone()],
                        right,
                        &[],
                        on,
                        (range.0, range.1, None),
                        keep_left,
                        false,
                        context.parent,
                    )?;
                    next.extend(joined_rows);
                }
                rows = next;
            } else {
                let mut narrow_right = false;
                let right = match read_first.remove(&k) {
                    Some(right) => {
                        // Still held, now as the right side of the join.
                        pending -= rows_bytes(&right);
                        right
                    }
                    None => {
                        // The right side of an inner or left join is read with what selects
                        // from it; the conditions of the pool select from any side, but from
                        // a side whose rows that match none the join keeps, only by values
                        // that are null in those rows.
                        let mut conditions: Vec<&Expr> = if keep_right {
                            Vec::new()
                        } else {
                            on_conjuncts.clone()
                        };
                        conditions.extend(pool.iter().copied());
                        let mut filter = self.factor_filter(
                            &join.relation,
                            &conditions,
                            &joined,
                            &rows,
                            context,
                            keep_right,
                        )?;
                        narrow(&mut filter, std::mem::take(&mut reductions[k]));
                        let own = match self.bound.factors.get(&ptr(&join.relation)) {
                            Some(layout) if using.is_empty() => {
                                self.catalog_rows(layout, &filter)?
                            }
                            _ => None,
                        };
                        match own {
                            Some(own) => {
                                narrow_right = true;
                                own
                            }
                            None => self.factor_rows(&join.relation, None, &filter, context)?,
                        }
                    }
                };
                if using.is_empty() {
                    rows = self.hash_join(
                        rows,
                        right,
                        &pairs,
                        on,
                        (range.0, range.1, narrow_right.then_some(context.width)),
                        keep_left,
                        keep_right,
                        context.parent,
                    )?;
                } else {
                    rows = self.using_join(rows, right, &using, range, keep_left, keep_right)?;
                    for (l, r, m) in &merged {
                        if let Some(m) = m {
                            for row in &mut rows {
                                row[*m] = if row[*l].is_null() {
                                    row[*r].clone()
                                } else {
                                    row[*l].clone()
                                };
                            }
                            joined[*m] = true;
                        }
                    }
                }
            }
            mark(&mut joined, layout);
            if settled(k) {
                rows = self.apply_joined(rows, pool, &mut applied, &joined, context)?;
            }
            self.settle(held, &rows, pending)?;
        }
        Ok(rows)
    }

    /// Applies the conditions of `pool` not yet `applied` that read only columns `joined`.
    fn apply_joined(
        &self,
        mut rows: Vec<Row>,
        pool: &[&Expr],
        applied: &mut [bool],
        joined: &[bool],
        context: &FromContext<'_, '_>,
    ) -> Result<Vec<Row>, PgError> {
        for (i, c) in pool.iter().enumerate() {
            if applied[i] {
                continue;
            }
            let mut cols = Vec::new();
            if local_columns(c, self.bound, &mut cols)
                && !cols.is_empty()
                && cols.iter().all(|c| joined[*c])
            {
                applied[i] = true;
                rows = self.keep_where(rows, c, context.parent)?;
            }
        }
        Ok(rows)
    }

    /// The rows for which `condition` is true.
    fn keep_where(
        &self,
        rows: Vec<Row>,
        condition: &Expr,
        parent: Option<&Scope<'_>>,
    ) -> Result<Vec<Row>, PgError> {
        let mut kept = Vec::with_capacity(rows.len());
        for row in rows {
            self.tick()?;
            if self.eval(condition, &Scope::new(&row, parent))?.to_bool() == Some(true) {
                kept.push(row);
            }
        }
        Ok(kept)
    }

    fn using_join(
        &self,
        left: Vec<Row>,
        right: Vec<Row>,
        cols: &[(usize, usize, Ty)],
        (start, width): (usize, usize),
        keep_left: bool,
        keep_right: bool,
    ) -> Result<Vec<Row>, PgError> {
        let mut table: HashMap<Vec<Key>, Vec<usize>> = HashMap::new();
        let mut table_bytes = 0usize;
        'rows: for (j, r) in right.iter().enumerate() {
            self.tick()?;
            let mut k = Vec::new();
            for (_, ri, t) in cols {
                match join_key(&r[*ri], *t) {
                    Some(key) => k.push(key),
                    None => continue 'rows,
                }
            }
            let mut bytes = std::mem::size_of::<usize>();
            match table.get_mut(&k) {
                Some(candidates) => candidates.push(j),
                None => {
                    bytes += keys_bytes(&k) + std::mem::size_of::<Vec<usize>>();
                    table.insert(k, vec![j]);
                }
            }
            table_bytes += bytes;
            self.charge_bytes(bytes)?;
        }
        let mut out = Vec::new();
        let mut right_matched = vec![false; right.len()];
        for l in left {
            self.tick()?;
            let held = row_bytes(&l);
            let k: Option<Vec<Key>> = cols
                .iter()
                .map(|(li, _, t)| join_key(&l[*li], *t))
                .collect();
            let mut matched = false;
            if let Some(candidates) = k.and_then(|k| table.get(&k)) {
                for j in candidates {
                    let mut row = l.clone();
                    row[start..start + width].clone_from_slice(&right[*j][start..start + width]);
                    self.charge_row(&row)?;
                    out.push(row);
                    right_matched[*j] = true;
                    matched = true;
                }
            }
            if keep_left && !matched {
                out.push(l);
            } else {
                self.release(held);
            }
            if out.len() > MAX_ROWS {
                return Err(too_large());
            }
        }
        drop(table);
        self.release(table_bytes);
        self.drop_right(right, &right_matched, keep_right, &mut out);
        Ok(out)
    }

    /// The rows of a relation of the catalog that a factor reads, if it is one: only its own
    /// columns that the query reads, then `tableoid`, rather than rows of the full width of
    /// the `FROM` clause.
    fn catalog_rows(
        &self,
        layout: &FactorLayout,
        filter: &Filter,
    ) -> Result<Option<Vec<Row>>, PgError> {
        let FactorKind::Catalog { relation, columns } = &layout.kind else {
            return Ok(None);
        };
        let rows = self.source.scan(relation, filter)?;
        if rows.len() > MAX_ROWS {
            return Err(too_large());
        }
        self.charge(&rows)?;
        let mut out = Vec::with_capacity(rows.len());
        for mut row in rows {
            let scanned = row_bytes(&row);
            let mut values: Row = Vec::with_capacity(columns.len() + 1);
            for i in columns.iter() {
                values.push(
                    row.get_mut(*i)
                        .map_or(Cell::Null, |c| std::mem::replace(c, Cell::Null)),
                );
            }
            values.push(Cell::Int(i64::from(relation.oid)));
            values.truncate(layout.width);
            drop(row);
            self.charge_row(&values)?;
            self.release(scanned);
            out.push(values);
        }
        Ok(Some(out))
    }

    /// The rows of a factor, of the full width of its `FROM` clause.
    fn factor_rows(
        &self,
        factor: &TableFactor,
        base: Option<&Row>,
        filter: &Filter,
        context: &FromContext<'_, '_>,
    ) -> Result<Vec<Row>, PgError> {
        let layout = self
            .bound
            .factors
            .get(&ptr(factor))
            .cloned()
            .ok_or_else(|| PgError::internal("an unbound FROM item"))?;
        let empty = vec![Cell::Null; context.width];
        let base_row = base.unwrap_or(&empty);
        let place = |mut values: Row| -> Row {
            values.truncate(layout.width);
            // A factor at the start of rows of nothing else is its own row, widened.
            if base.is_none() && layout.start == 0 {
                values.resize(context.width, Cell::Null);
                return values;
            }
            let mut row = base_row.clone();
            for (i, v) in values.into_iter().enumerate() {
                row[layout.start + i] = v;
            }
            row
        };
        let scope_row = Scope::new(base_row, context.parent);
        let held = self.bytes.get();
        let rows: Vec<Row> = match (&layout.kind, factor) {
            (FactorKind::Catalog { .. }, _) => {
                let rows = self.catalog_rows(&layout, filter)?.unwrap_or_default();
                let mut out = Vec::with_capacity(rows.len());
                for values in rows {
                    let own = row_bytes(&values);
                    let row = place(values);
                    self.charge_row(&row)?;
                    self.release(own);
                    out.push(row);
                }
                out
            }
            (FactorKind::Cte(cte), _) => {
                let rows = self
                    .ctes
                    .borrow()
                    .get(cte)
                    .cloned()
                    .ok_or_else(|| PgError::internal("a CTE that is not evaluated"))?;
                let mut out = Vec::with_capacity(rows.len());
                for row in rows.iter() {
                    let row = place(row.clone());
                    self.charge_row(&row)?;
                    out.push(row);
                }
                out
            }
            (FactorKind::Derived, TableFactor::Derived { subquery, .. }) => {
                let rows = if layout.lateral {
                    self.query(subquery, Some(&scope_row))?
                } else {
                    // The values the subquery's columns may have select from the relations of
                    // its `FROM` clause whose columns they are.
                    if !filter.columns.is_empty()
                        && let Some((select, sources)) = pushable(subquery, self.bound)
                    {
                        let pushed: Vec<(usize, Vec<Cell>)> = filter
                            .columns
                            .iter()
                            .filter_map(|(i, values)| {
                                sources
                                    .get(*i)
                                    .copied()
                                    .flatten()
                                    .map(|j| (j, values.clone()))
                            })
                            .collect();
                        self.pushed.borrow_mut().insert(ptr(select), pushed);
                    }
                    self.query(subquery, context.parent)?
                };
                rows.into_iter().map(place).collect()
            }
            (
                FactorKind::Nested,
                TableFactor::NestedJoin {
                    table_with_joins, ..
                },
            ) => self.item_rows(table_with_joins, base, &Filter::default(), &[], context)?,
            (FactorKind::Unnest { ordinality, .. }, _)
            | (FactorKind::Function { ordinality, .. }, _)
            | (FactorKind::Table { ordinality }, _)
            | (FactorKind::Scalar { ordinality }, _) => {
                let (name, args): (String, Vec<&Expr>) = match factor {
                    TableFactor::Table {
                        name,
                        args: Some(args),
                        ..
                    } => (
                        object_name(name).last().cloned().unwrap_or_default(),
                        table_function_args(&args.args)?,
                    ),
                    TableFactor::Function { name, args, .. } => (
                        object_name(name).last().cloned().unwrap_or_default(),
                        table_function_args(args)?,
                    ),
                    TableFactor::UNNEST { array_exprs, .. } => {
                        ("unnest".to_string(), array_exprs.iter().collect())
                    }
                    _ => return Err(PgError::internal("a function of no call")),
                };
                let values = args
                    .iter()
                    .map(|a| self.eval(a, &scope_row))
                    .collect::<Result<Vec<_>, _>>()?;
                let types: Vec<Ty> = args.iter().map(|a| self.bound.ty(a)).collect();
                let mut rows: Vec<Row> = if let FactorKind::Scalar { .. } = layout.kind {
                    vec![vec![self.scalar_value(&name, values, &types)?]]
                } else if let FactorKind::Table { .. } = layout.kind {
                    let rows = self.source.call_table(&name, &values)?;
                    self.charge(&rows)?;
                    rows
                } else if name == "unnest" {
                    let lists: Vec<Vec<Cell>> = values
                        .into_iter()
                        .map(|v| match v {
                            Cell::List(items) => items,
                            _ => vec![],
                        })
                        .collect();
                    let count = lists.iter().map(Vec::len).max().unwrap_or(0);
                    (0..count)
                        .map(|k| {
                            lists
                                .iter()
                                .map(|l| l.get(k).cloned().unwrap_or(Cell::Null))
                                .collect()
                        })
                        .collect()
                } else {
                    self.series(&name, &values, &types)?
                        .into_iter()
                        .map(|v| match v {
                            Cell::Record(fields) => fields,
                            v => vec![v],
                        })
                        .collect()
                };
                if *ordinality {
                    for (i, row) in rows.iter_mut().enumerate() {
                        row.push(Cell::Int(i as i64 + 1));
                    }
                }
                rows.into_iter().map(place).collect()
            }
            _ => return Err(PgError::internal("a FROM item of another kind")),
        };
        // What the factor read to make its rows is dropped.
        self.settle(held, &rows, 0)?;
        Ok(rows)
    }

    /// The values of a set-returning function at the top of a select list.
    fn set_values(&self, f: &Function, scope: &Scope<'_>) -> Result<Vec<Cell>, PgError> {
        let name = function_name(f)?;
        let args = function_args(f);
        let values = args
            .iter()
            .map(|a| self.eval(a, scope))
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<Ty> = args.iter().map(|a| self.bound.ty(a)).collect();
        if name == "unnest" {
            return Ok(match values.into_iter().next() {
                Some(Cell::List(items)) => items,
                _ => vec![],
            });
        }
        self.series(&name, &values, &types)
    }

    /// The rows of `aclexplode` of `item`, a privilege as `grantee=privileges/grantor` writes
    /// it, in the order of PostgreSQL's privilege bits.
    fn explode_acl(&self, item: &str, out: &mut Vec<Cell>) -> Result<(), PgError> {
        const PRIVILEGES: [(char, &str); 15] = [
            ('a', "INSERT"),
            ('r', "SELECT"),
            ('w', "UPDATE"),
            ('d', "DELETE"),
            ('D', "TRUNCATE"),
            ('x', "REFERENCES"),
            ('t', "TRIGGER"),
            ('X', "EXECUTE"),
            ('U', "USAGE"),
            ('C', "CREATE"),
            ('T', "TEMPORARY"),
            ('c', "CONNECT"),
            ('s', "SET"),
            ('A', "ALTER SYSTEM"),
            ('m', "MAINTAIN"),
        ];
        let invalid = || {
            PgError::new(
                code::INVALID_TEXT_REPRESENTATION,
                format!("invalid input syntax for type aclitem: \"{item}\""),
            )
        };
        let (grantee, rest) = item.split_once('=').ok_or_else(invalid)?;
        let (privileges, grantor) = rest.split_once('/').ok_or_else(invalid)?;
        let role = |name: &str| -> Result<i64, PgError> {
            if name.is_empty() {
                return Ok(0);
            }
            let name = name
                .strip_prefix('"')
                .and_then(|n| n.strip_suffix('"'))
                .map_or_else(|| name.to_string(), |n| n.replace("\"\"", "\""));
            self.source.reg_in(ty::REGROLE, &name)
        };
        let (grantee, grantor) = (role(grantee)?, role(grantor)?);
        let mut granted: Vec<(char, bool)> = Vec::new();
        for c in privileges.chars() {
            match c {
                '*' => match granted.last_mut() {
                    Some(last) => last.1 = true,
                    None => return Err(invalid()),
                },
                c if PRIVILEGES.iter().any(|(p, _)| *p == c) => granted.push((c, false)),
                _ => return Err(invalid()),
            }
        }
        for (c, name) in PRIVILEGES {
            if let Some((_, grantable)) = granted.iter().find(|(p, _)| *p == c) {
                out.push(Cell::Record(vec![
                    Cell::Int(grantor),
                    Cell::Int(grantee),
                    Cell::Text(name.to_string()),
                    Cell::Bool(*grantable),
                ]));
            }
        }
        Ok(())
    }

    /// The values of `generate_series`, `generate_subscripts` and `_pg_expandarray`.
    fn series(&self, name: &str, values: &[Cell], types: &[Ty]) -> Result<Vec<Cell>, PgError> {
        Ok(match name {
            "generate_series" => {
                let (Some(from), Some(to)) = (
                    values.first().and_then(Cell::to_int),
                    values.get(1).and_then(Cell::to_int),
                ) else {
                    return Ok(vec![]);
                };
                let step = match values.get(2) {
                    Some(Cell::Null) => return Ok(vec![]),
                    Some(s) => s.to_int().unwrap_or(1),
                    None => 1,
                };
                if step == 0 {
                    return Err(PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        "step size cannot equal zero",
                    ));
                }
                let count = if (step > 0 && to < from) || (step < 0 && to > from) {
                    0
                } else {
                    ((i128::from(to) - i128::from(from)) / i128::from(step) + 1) as u128
                };
                if count > MAX_ROWS as u128 {
                    return Err(too_large());
                }
                (0..count as i64)
                    .map(|k| Cell::Int(from + k * step))
                    .collect()
            }
            "generate_subscripts" => {
                let Some(Cell::List(items)) = values.first() else {
                    return Ok(vec![]);
                };
                if values.get(1).and_then(Cell::to_int) != Some(1) || items.is_empty() {
                    return Ok(vec![]);
                }
                let lower = lower_bound(types.first().copied().unwrap_or(ty::UNKNOWN));
                let mut out: Vec<Cell> = (0..items.len() as i64)
                    .map(|k| Cell::Int(lower + k))
                    .collect();
                if values.get(2).and_then(Cell::to_bool) == Some(true) {
                    out.reverse();
                }
                out
            }
            "aclexplode" => match values.first() {
                Some(Cell::List(items)) => {
                    let mut out = Vec::new();
                    for item in items.iter().filter_map(Cell::to_text) {
                        self.explode_acl(&item, &mut out)?;
                    }
                    out
                }
                _ => vec![],
            },
            "_pg_expandarray" => {
                let Some(Cell::List(items)) = values.first() else {
                    return Ok(vec![]);
                };
                items
                    .iter()
                    .enumerate()
                    .map(|(i, x)| Cell::Record(vec![x.clone(), Cell::Int(i as i64 + 1)]))
                    .collect()
            }
            other => return Err(unsupported(format!("the function {other} in FROM"))),
        })
    }

    fn param(&self, n: &str) -> Result<Cell, PgError> {
        let index = Binder::param_index(n);
        let value = index
            .and_then(|i| self.params.get(i))
            .cloned()
            .ok_or_else(|| {
                PgError::new(
                    code::UNDEFINED_PARAMETER,
                    format!("there is no parameter {n}"),
                )
            })?;
        let t = index
            .and_then(|i| self.bound.param_types.get(i))
            .copied()
            .unwrap_or(ty::TEXT);
        match value {
            Cell::Text(name) if is_reg(t) => Ok(Cell::Int(self.source.reg_in(t, &name)?)),
            value => Ok(value),
        }
    }

    fn column(&self, e: &Expr, scope: &Scope<'_>) -> Option<Cell> {
        let (depth, index) = self.bound.refs.get(&ptr(e))?;
        Some(
            scope
                .up(*depth)
                .and_then(|s| s.row.get(*index))
                .cloned()
                .unwrap_or(Cell::Null),
        )
    }

    /// The columns of the row that `e`, a whole-row reference, reads, with their names.
    fn whole_row(&self, e: &Expr, scope: &Scope<'_>) -> Option<Vec<(String, Cell)>> {
        let (depth, columns) = self.bound.whole_rows.get(&ptr(e))?;
        let row = scope.up(*depth).map_or(&[][..], |s| s.row);
        Some(
            columns
                .iter()
                .map(|(name, i)| (name.clone(), row.get(*i).cloned().unwrap_or(Cell::Null)))
                .collect(),
        )
    }

    fn condition(&self, e: &Expr, scope: &Scope<'_>) -> Result<Option<bool>, PgError> {
        Ok(self.eval(e, scope)?.to_bool())
    }

    #[recursive::recursive]
    fn eval(&self, e: &Expr, scope: &Scope<'_>) -> Result<Cell, PgError> {
        Ok(match e {
            Expr::Identifier(id) => match self.column(e, scope) {
                Some(value) => value,
                None => match self.whole_row(e, scope) {
                    Some(fields) => Cell::Record(fields.into_iter().map(|(_, v)| v).collect()),
                    None => self.keyword(&ident(id))?,
                },
            },
            Expr::CompoundIdentifier(_) => self
                .column(e, scope)
                .ok_or_else(|| PgError::internal("an unbound column"))?,
            Expr::CompoundFieldAccess { root, access_chain } => {
                let (mut value, skip) = match self.bound.access_prefix.get(&ptr(e)) {
                    Some(skip) => (
                        self.column(e, scope)
                            .ok_or_else(|| PgError::internal("an unbound column"))?,
                        *skip,
                    ),
                    None => (self.eval(root, scope)?, 0),
                };
                for element in &access_chain[skip..] {
                    value = match element {
                        AccessExpr::Subscript(Subscript::Index { index }) => {
                            let i = self.eval(index, scope)?.to_int();
                            let lower = self.bound.lower.get(&ptr(element)).copied().unwrap_or(1);
                            match (value, i) {
                                (Cell::List(items), Some(i)) => i
                                    .checked_sub(lower)
                                    .and_then(|i| usize::try_from(i).ok())
                                    .and_then(|i| items.into_iter().nth(i))
                                    .unwrap_or(Cell::Null),
                                _ => Cell::Null,
                            }
                        }
                        AccessExpr::Dot(_) => {
                            let field = self.bound.fields.get(&ptr(element)).copied().unwrap_or(0);
                            match value {
                                Cell::Record(fields) => {
                                    fields.into_iter().nth(field).unwrap_or(Cell::Null)
                                }
                                _ => Cell::Null,
                            }
                        }
                        other => return Err(unsupported(format!("the access {other}"))),
                    };
                }
                value
            }
            Expr::Value(value) => match &value.value {
                Value::Number(n, _) => match n.parse::<i64>() {
                    Ok(i) => Cell::Int(i),
                    Err(_) => numeric(n)?,
                },
                Value::SingleQuotedString(s)
                | Value::EscapedStringLiteral(s)
                | Value::UnicodeStringLiteral(s) => self.literal(e, s)?,
                Value::DollarQuotedString(s) => self.literal(e, &s.value)?,
                Value::DoubleQuotedString(s) | Value::NationalStringLiteral(s) => {
                    Cell::Text(s.clone())
                }
                Value::Boolean(b) => Cell::Bool(*b),
                Value::Null => Cell::Null,
                Value::Placeholder(n) => self.param(n)?,
                other => return Err(unsupported(format!("the literal {other}"))),
            },
            Expr::TypedString(typed) => {
                let text = typed.value.value.clone().into_string().unwrap_or_default();
                self.literal(e, &text)?
            }
            Expr::Nested(inner) | Expr::Collate { expr: inner, .. } => self.eval(inner, scope)?,
            Expr::IsNull(inner) => Cell::Bool(self.eval(inner, scope)?.is_null()),
            Expr::IsNotNull(inner) => Cell::Bool(!self.eval(inner, scope)?.is_null()),
            Expr::IsTrue(inner) => Cell::Bool(self.condition(inner, scope)? == Some(true)),
            Expr::IsNotTrue(inner) => Cell::Bool(self.condition(inner, scope)? != Some(true)),
            Expr::IsFalse(inner) => Cell::Bool(self.condition(inner, scope)? == Some(false)),
            Expr::IsNotFalse(inner) => Cell::Bool(self.condition(inner, scope)? != Some(false)),
            Expr::IsUnknown(inner) => Cell::Bool(self.condition(inner, scope)?.is_none()),
            Expr::IsNotUnknown(inner) => Cell::Bool(self.condition(inner, scope)?.is_some()),
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                let (x, y) = (self.eval(a, scope)?, self.eval(b, scope)?);
                let same = match (x.is_null(), y.is_null()) {
                    (true, true) => true,
                    (false, false) => compare(&x, &y) == Some(Ordering::Equal),
                    _ => false,
                };
                Cell::Bool(same == matches!(e, Expr::IsNotDistinctFrom(..)))
            }
            Expr::UnaryOp { op, expr: inner } => {
                let value = self.eval(inner, scope)?;
                match op {
                    UnaryOperator::Not => match value.to_bool() {
                        Some(b) => Cell::Bool(!b),
                        None => Cell::Null,
                    },
                    UnaryOperator::Minus => match value {
                        Cell::Int(i) => Cell::Int(in_range(
                            i.checked_neg().ok_or_else(|| out_of_range(ty::INT8))?,
                            self.bound.ty(e),
                        )?),
                        Cell::Float(f) => Cell::Float(-f),
                        Cell::Numeric(d) => Cell::Numeric(d.neg()),
                        Cell::Null => Cell::Null,
                        other => match other.to_float() {
                            Some(f) => Cell::Float(-f),
                            None => Cell::Null,
                        },
                    },
                    UnaryOperator::Plus => value,
                    other => return Err(unsupported(format!("the operator {other}"))),
                }
            }
            Expr::BinaryOp { left, op, right } => self.binary(e, left, op, right, scope)?,
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let value = self.eval(inner, scope)?;
                let mut found = false;
                let mut null = value.is_null();
                for item in list {
                    let item = self.eval(item, scope)?;
                    match compare(&value, &item) {
                        Some(Ordering::Equal) => {
                            found = true;
                            break;
                        }
                        None => null = true,
                        _ => {}
                    }
                }
                if found {
                    Cell::Bool(!negated)
                } else if null {
                    Cell::Null
                } else {
                    Cell::Bool(*negated)
                }
            }
            Expr::InSubquery {
                expr: inner,
                subquery,
                negated,
            } => {
                let value = self.eval(inner, scope)?;
                let rows = self.subquery(subquery, scope)?;
                let tuple = matches!(inner.as_ref(), Expr::Tuple(_));
                let mut found = false;
                let mut null = value.is_null() && !rows.is_empty();
                for row in &rows {
                    let item = if tuple {
                        Cell::List(row.clone())
                    } else {
                        row.first().cloned().unwrap_or(Cell::Null)
                    };
                    match compare(&value, &item) {
                        Some(Ordering::Equal) => {
                            found = true;
                            break;
                        }
                        None => null = true,
                        _ => {}
                    }
                }
                if found {
                    Cell::Bool(!negated)
                } else if null {
                    Cell::Null
                } else {
                    Cell::Bool(*negated)
                }
            }
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let value = self.eval(inner, scope)?;
                let low = self.eval(low, scope)?;
                let high = self.eval(high, scope)?;
                let ge = compare(&value, &low).map(|o| o != Ordering::Less);
                let le = compare(&value, &high).map(|o| o != Ordering::Greater);
                let between = match (ge, le) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                match between {
                    Some(b) => Cell::Bool(b != *negated),
                    None => Cell::Null,
                }
            }
            Expr::Like {
                negated,
                expr: inner,
                pattern,
                escape_char,
                ..
            }
            | Expr::ILike {
                negated,
                expr: inner,
                pattern,
                escape_char,
                ..
            } => {
                let value = self.eval(inner, scope)?;
                let pattern = self.eval(pattern, scope)?;
                let escape = escape_of(escape_char.as_ref().map(|e| &e.value))?;
                match (value.to_text(), pattern.to_text()) {
                    (Some(v), Some(p)) => {
                        let insensitive = matches!(e, Expr::ILike { .. });
                        Cell::Bool(self.like(&p, insensitive, escape)?.is_match(&v) != *negated)
                    }
                    _ => Cell::Null,
                }
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                ..
            }
            | Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                let any = matches!(e, Expr::AnyOp { .. });
                let value = self.eval(left, scope)?;
                let items = match right.as_ref() {
                    Expr::Subquery(q) => self
                        .query(q, Some(scope))?
                        .into_iter()
                        .map(|r| r.into_iter().next().unwrap_or(Cell::Null))
                        .collect(),
                    other => match self.eval(other, scope)? {
                        Cell::List(items) => items,
                        Cell::Null => return Ok(Cell::Null),
                        Cell::Text(text) => parse_array(&text)?,
                        single => vec![single],
                    },
                };
                let op = normalize_operator(compare_op)?;
                let mut null = false;
                let mut result = !any;
                for item in &items {
                    match self.compare_op(&value, &op, item)? {
                        Some(true) if any => {
                            result = true;
                            null = false;
                            break;
                        }
                        Some(false) if !any => {
                            result = false;
                            null = false;
                            break;
                        }
                        None => null = true,
                        _ => {}
                    }
                }
                if null { Cell::Null } else { Cell::Bool(result) }
            }
            Expr::Cast { expr: inner, .. } => {
                let value = self.eval(inner, scope)?;
                self.cast(value, self.bound.ty(inner), self.bound.ty(e))?
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let operand = match operand {
                    Some(o) => Some(self.eval(o, scope)?),
                    None => None,
                };
                for when in conditions {
                    let hit = match &operand {
                        Some(value) => {
                            let candidate = self.eval(&when.condition, scope)?;
                            compare(value, &candidate) == Some(Ordering::Equal)
                        }
                        None => self.condition(&when.condition, scope)? == Some(true),
                    };
                    if hit {
                        return self.eval(&when.result, scope);
                    }
                }
                match else_result {
                    Some(e) => self.eval(e, scope)?,
                    None => Cell::Null,
                }
            }
            Expr::Exists { subquery, negated } => {
                Cell::Bool(self.exists(subquery, scope)? != *negated)
            }
            Expr::Subquery(q) => {
                let rows = self.subquery(q, scope)?;
                if rows.len() > 1 {
                    return Err(PgError::new(
                        "21000",
                        "more than one row returned by a subquery used as an expression",
                    ));
                }
                rows.into_iter()
                    .next()
                    .and_then(|r| r.into_iter().next())
                    .unwrap_or(Cell::Null)
            }
            Expr::Array(array) => Cell::List(
                array
                    .elem
                    .iter()
                    .map(|e| self.eval(e, scope))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Tuple(items) => Cell::List(
                items
                    .iter()
                    .map(|e| self.eval(e, scope))
                    .collect::<Result<_, _>>()?,
            ),
            Expr::Function(f) => self.function(e, f, scope)?,
            Expr::Substring {
                expr: inner,
                substring_from,
                substring_for,
                ..
            } => {
                let text = self.eval(inner, scope)?;
                if let Some(f) = substring_from
                    && is_text(self.bound.ty(f))
                {
                    return match (text.to_text(), self.eval(f, scope)?.to_text()) {
                        (Some(text), Some(pattern)) => regex_substring(&text, &pattern),
                        _ => Ok(Cell::Null),
                    };
                }
                let from = match substring_from {
                    Some(f) => self.eval(f, scope)?.to_int(),
                    None => Some(1),
                };
                let length = match substring_for {
                    Some(f) => match self.eval(f, scope)? {
                        Cell::Null => return Ok(Cell::Null),
                        v => v.to_int(),
                    },
                    None => None,
                };
                match from {
                    Some(from) => substring(&text, from, length)?,
                    None => Cell::Null,
                }
            }
            Expr::Trim {
                expr: inner,
                trim_where,
                trim_what,
                ..
            } => {
                let what = match trim_what {
                    Some(w) => match self.eval(w, scope)?.to_text() {
                        Some(w) => w,
                        None => return Ok(Cell::Null),
                    },
                    None => " ".to_string(),
                };
                let set: Vec<char> = what.chars().collect();
                match self.eval(inner, scope)?.to_text() {
                    Some(t) => {
                        use sqlparser::ast::TrimWhereField;
                        Cell::Text(match trim_where {
                            Some(TrimWhereField::Leading) => {
                                t.trim_start_matches(set.as_slice()).to_string()
                            }
                            Some(TrimWhereField::Trailing) => {
                                t.trim_end_matches(set.as_slice()).to_string()
                            }
                            _ => t.trim_matches(set.as_slice()).to_string(),
                        })
                    }
                    None => Cell::Null,
                }
            }
            Expr::Position { expr: inner, r#in } => {
                match (
                    self.eval(inner, scope)?.to_text(),
                    self.eval(r#in, scope)?.to_text(),
                ) {
                    (Some(needle), Some(hay)) => Cell::Int(
                        hay.find(&needle)
                            .map_or(0, |i| hay[..i].chars().count() as i64 + 1),
                    ),
                    _ => Cell::Null,
                }
            }
            Expr::Extract {
                field: DateTimeField::Epoch,
                expr: inner,
                ..
            } => {
                let (a, b) = epoch_operands(inner);
                let a = self.eval(a, scope)?.to_int();
                let b = match b {
                    Some(b) => match self.eval(b, scope)?.to_int() {
                        Some(b) => Some(b),
                        None => return Ok(Cell::Null),
                    },
                    None => Some(0),
                };
                match (a, b) {
                    (Some(a), Some(b)) => {
                        let micros = i128::from(a) - i128::from(b);
                        let sign = if micros < 0 { "-" } else { "" };
                        let micros = micros.unsigned_abs();
                        Cell::Numeric(Dec::parse(&format!(
                            "{sign}{}.{:06}",
                            micros / 1_000_000,
                            micros % 1_000_000
                        ))?)
                    }
                    _ => Cell::Null,
                }
            }
            other => return Err(unsupported(format!("the expression {other}"))),
        })
    }

    /// Whether `query` has a row, which a plain `SELECT` tells without evaluating its select
    /// list, and stopping at its first row.
    fn exists(&self, query: &Query, parent: &Scope<'_>) -> Result<bool, PgError> {
        if query.with.is_none()
            && query.limit_clause.is_none()
            && query.fetch.is_none()
            && let SetExpr::Select(select) = query.body.as_ref()
            && !self.bound.grouped.contains(&ptr(select.as_ref()))
            && select.having.is_none()
            && select.projection.iter().all(|item| match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    let mut windows = Vec::new();
                    window_functions(e, &mut windows);
                    srf_call(e).is_none() && windows.is_empty()
                }
                _ => true,
            })
            && let Some(columns) = self.bound.layouts.get(&ptr(select.as_ref())).cloned()
        {
            let context = FromContext {
                width: columns.len(),
                columns: &columns,
                parent: Some(parent),
            };
            for row in self.from(select, &context)? {
                self.tick()?;
                match &select.selection {
                    Some(selection) => {
                        if self
                            .eval(selection, &Scope::new(&row, Some(parent)))?
                            .to_bool()
                            == Some(true)
                        {
                            return Ok(true);
                        }
                    }
                    None => return Ok(true),
                }
            }
            return Ok(false);
        }
        Ok(!self.subquery(query, parent)?.is_empty())
    }

    /// A string literal, as a value of the type it takes from where it is.
    fn literal(&self, e: &Expr, text: &str) -> Result<Cell, PgError> {
        match self.bound.coerce.get(&ptr(e)) {
            Some(t) => self.cast(Cell::Text(text.to_string()), ty::UNKNOWN, *t),
            None => Ok(Cell::Text(text.to_string())),
        }
    }

    /// A function that SQL writes as a keyword, as `current_user`.
    fn keyword(&self, name: &str) -> Result<Cell, PgError> {
        match name {
            "current_timestamp" | "now" | "localtimestamp" => {
                Ok(Cell::Int(chrono::Utc::now().timestamp_micros()))
            }
            _ => self.source.call(name, &[], &[]),
        }
    }

    fn compare_op(&self, a: &Cell, op: &BinaryOperator, b: &Cell) -> Result<Option<bool>, PgError> {
        let ordering = compare(a, b);
        Ok(match op {
            BinaryOperator::Eq => ordering.map(|o| o == Ordering::Equal),
            BinaryOperator::NotEq => ordering.map(|o| o != Ordering::Equal),
            BinaryOperator::Lt => ordering.map(|o| o == Ordering::Less),
            BinaryOperator::LtEq => ordering.map(|o| o != Ordering::Greater),
            BinaryOperator::Gt => ordering.map(|o| o == Ordering::Greater),
            BinaryOperator::GtEq => ordering.map(|o| o != Ordering::Less),
            BinaryOperator::PGRegexMatch
            | BinaryOperator::PGRegexIMatch
            | BinaryOperator::PGRegexNotMatch
            | BinaryOperator::PGRegexNotIMatch => match (a.to_text(), b.to_text()) {
                (Some(text), Some(pattern)) => {
                    let insensitive = matches!(
                        op,
                        BinaryOperator::PGRegexIMatch | BinaryOperator::PGRegexNotIMatch
                    );
                    let negated = matches!(
                        op,
                        BinaryOperator::PGRegexNotMatch | BinaryOperator::PGRegexNotIMatch
                    );
                    Some(self.regex(&pattern, insensitive)?.is_match(&text) != negated)
                }
                _ => None,
            },
            BinaryOperator::PGLikeMatch
            | BinaryOperator::PGILikeMatch
            | BinaryOperator::PGNotLikeMatch
            | BinaryOperator::PGNotILikeMatch => match (a.to_text(), b.to_text()) {
                (Some(text), Some(pattern)) => {
                    let insensitive = matches!(
                        op,
                        BinaryOperator::PGILikeMatch | BinaryOperator::PGNotILikeMatch
                    );
                    let negated = matches!(
                        op,
                        BinaryOperator::PGNotLikeMatch | BinaryOperator::PGNotILikeMatch
                    );
                    Some(
                        self.like(&pattern, insensitive, Some('\\'))?
                            .is_match(&text)
                            != negated,
                    )
                }
                _ => None,
            },
            other => return Err(unsupported(format!("the operator {other}"))),
        })
    }

    fn binary(
        &self,
        e: &Expr,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        scope: &Scope<'_>,
    ) -> Result<Cell, PgError> {
        let op = normalize_operator(op)?;
        match op {
            BinaryOperator::And => {
                let l = self.condition(left, scope)?;
                if l == Some(false) {
                    return Ok(Cell::Bool(false));
                }
                let r = self.condition(right, scope)?;
                return Ok(match (l, r) {
                    (_, Some(false)) => Cell::Bool(false),
                    (Some(true), Some(true)) => Cell::Bool(true),
                    _ => Cell::Null,
                });
            }
            BinaryOperator::Or => {
                let l = self.condition(left, scope)?;
                if l == Some(true) {
                    return Ok(Cell::Bool(true));
                }
                let r = self.condition(right, scope)?;
                return Ok(match (l, r) {
                    (_, Some(true)) => Cell::Bool(true),
                    (Some(false), Some(false)) => Cell::Bool(false),
                    _ => Cell::Null,
                });
            }
            _ => {}
        }
        let a = self.eval(left, scope)?;
        let b = self.eval(right, scope)?;
        let t = self.bound.ty(e);
        Ok(match op {
            BinaryOperator::StringConcat => match (&a, &b) {
                (Cell::Null, _) | (_, Cell::Null) if element_of(t).is_none() => Cell::Null,
                (Cell::List(x), Cell::List(y)) => Cell::List(x.iter().chain(y).cloned().collect()),
                (Cell::List(x), item) => {
                    let mut x = x.clone();
                    x.push(item.clone());
                    Cell::List(x)
                }
                (item, Cell::List(y)) => {
                    let mut out = vec![item.clone()];
                    out.extend(y.iter().cloned());
                    Cell::List(out)
                }
                (Cell::Null, other) | (other, Cell::Null) => other.clone(),
                _ => match (a.to_text(), b.to_text()) {
                    (Some(x), Some(y)) => Cell::Text(x + &y),
                    _ => Cell::Null,
                },
            },
            BinaryOperator::BitwiseAnd
            | BinaryOperator::BitwiseOr
            | BinaryOperator::PGBitwiseXor
            | BinaryOperator::PGBitwiseShiftLeft
            | BinaryOperator::PGBitwiseShiftRight => {
                let (Some(x), Some(y)) = (a.to_int(), b.to_int()) else {
                    return Ok(Cell::Null);
                };
                let bits = match t {
                    ty::INT2 => 16,
                    ty::INT4 => 32,
                    _ => 64,
                };
                let value = match op {
                    BinaryOperator::BitwiseAnd => x & y,
                    BinaryOperator::BitwiseOr => x | y,
                    BinaryOperator::PGBitwiseXor => x ^ y,
                    // As PostgreSQL's, a shift is of the bits of the type, modulo its width.
                    BinaryOperator::PGBitwiseShiftLeft => {
                        let shifted =
                            x.wrapping_shl(u32::try_from(y.rem_euclid(bits)).unwrap_or(0));
                        match t {
                            ty::INT2 => i64::from(shifted as i16),
                            ty::INT4 => i64::from(shifted as i32),
                            _ => shifted,
                        }
                    }
                    _ => x.wrapping_shr(u32::try_from(y.rem_euclid(bits)).unwrap_or(0)),
                };
                Cell::Int(value)
            }
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                if a.is_null() || b.is_null() {
                    return Ok(Cell::Null);
                }
                if is_integer(t) {
                    let (Some(x), Some(y)) = (a.to_int(), b.to_int()) else {
                        return Err(PgError::new(
                            code::INVALID_TEXT_REPRESENTATION,
                            "invalid input syntax for type integer",
                        ));
                    };
                    let result = match op {
                        BinaryOperator::Plus => x.checked_add(y),
                        BinaryOperator::Minus => x.checked_sub(y),
                        BinaryOperator::Multiply => x.checked_mul(y),
                        _ if y == 0 => {
                            return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
                        }
                        BinaryOperator::Divide => x.checked_div(y),
                        _ => Some(x.checked_rem(y).unwrap_or(0)),
                    };
                    Cell::Int(in_range(result.ok_or_else(|| out_of_range(t))?, t)?)
                } else if t == ty::NUMERIC {
                    let (Some(x), Some(y)) = (a.to_dec(), b.to_dec()) else {
                        return Err(PgError::new(
                            code::INVALID_TEXT_REPRESENTATION,
                            "invalid input syntax for type numeric",
                        ));
                    };
                    Cell::Numeric(match op {
                        BinaryOperator::Plus => x.add(y)?,
                        BinaryOperator::Minus => x.add(y.neg())?,
                        BinaryOperator::Multiply => x.mul(y)?,
                        BinaryOperator::Divide => x.div(y)?,
                        _ => x.rem(y)?,
                    })
                } else {
                    let (Some(x), Some(y)) = (a.to_float(), b.to_float()) else {
                        return Err(PgError::new(
                            code::INVALID_TEXT_REPRESENTATION,
                            "invalid input syntax for type numeric",
                        ));
                    };
                    if matches!(op, BinaryOperator::Divide | BinaryOperator::Modulo) && y == 0.0 {
                        return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
                    }
                    let result = match op {
                        BinaryOperator::Plus => x + y,
                        BinaryOperator::Minus => x - y,
                        BinaryOperator::Multiply => x * y,
                        BinaryOperator::Divide => x / y,
                        _ => x % y,
                    };
                    if !result.is_finite() {
                        return Err(PgError::new(
                            code::NUMERIC_VALUE_OUT_OF_RANGE,
                            "value out of range: overflow",
                        ));
                    }
                    Cell::Float(result)
                }
            }
            BinaryOperator::AtArrow | BinaryOperator::ArrowAt | BinaryOperator::PGOverlap => {
                let (outer, inner) = if matches!(op, BinaryOperator::ArrowAt) {
                    (&b, &a)
                } else {
                    (&a, &b)
                };
                match (outer, inner) {
                    (Cell::List(o), Cell::List(i)) => {
                        Cell::Bool(if op == BinaryOperator::PGOverlap {
                            i.iter()
                                .any(|x| o.iter().any(|y| compare(x, y) == Some(Ordering::Equal)))
                        } else {
                            i.iter()
                                .all(|x| o.iter().any(|y| compare(x, y) == Some(Ordering::Equal)))
                        })
                    }
                    _ => Cell::Null,
                }
            }
            op => match self.compare_op(&a, &op, &b)? {
                Some(b) => Cell::Bool(b),
                None => Cell::Null,
            },
        })
    }

    /// `value`, of the type `from`, as a value of `to`.
    fn cast(&self, value: Cell, from: Ty, to: Ty) -> Result<Cell, PgError> {
        if value.is_null() || (from == to && from != ty::UNKNOWN) {
            return Ok(value);
        }
        let invalid = |value: &Cell| {
            PgError::new(
                code::INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type {}: \"{}\"",
                    type_name(to),
                    value.to_text().unwrap_or_default()
                ),
            )
        };
        if is_reg(to) {
            return Ok(match &value {
                Cell::Text(name) if !is_integer(from) => Cell::Int(self.source.reg_in(to, name)?),
                other => Cell::Int(in_range(
                    other.to_int().ok_or_else(|| invalid(other))?,
                    ty::OID,
                )?),
            });
        }
        if let Some(element) = element_of(to) {
            let items = match value {
                Cell::Text(text) => parse_array(&text)?,
                Cell::List(items) => items,
                other => return Err(invalid(&other)),
            };
            let from_element = element_of(from).unwrap_or(ty::UNKNOWN);
            return Ok(Cell::List(
                items
                    .into_iter()
                    .map(|v| self.cast(v, from_element, element))
                    .collect::<Result<_, _>>()?,
            ));
        }
        Ok(match to {
            ty::INT2 | ty::INT4 | ty::INT8 | ty::OID | ty::XID => match &value {
                Cell::Int(i) => {
                    Cell::Int(if to == ty::OID && *i < 0 && *i >= i64::from(i32::MIN) {
                        i64::from(*i as u32)
                    } else {
                        in_range(*i, to)?
                    })
                }
                Cell::Float(f) => {
                    if !f.is_finite() || f.abs() > 9.2e18 {
                        return Err(out_of_range(to));
                    }
                    Cell::Int(in_range(f.round() as i64, to)?)
                }
                Cell::Numeric(d) => {
                    Cell::Int(in_range(d.to_i64().ok_or_else(|| out_of_range(to))?, to)?)
                }
                Cell::Bool(b) if to == ty::INT4 => Cell::Int(i64::from(*b)),
                Cell::Text(t) => {
                    let v = t.trim().parse::<i64>().map_err(|_| invalid(&value))?;
                    Cell::Int(if to == ty::OID && v < 0 && v >= i64::from(i32::MIN) {
                        i64::from(v as u32)
                    } else {
                        in_range(v, to)?
                    })
                }
                other => return Err(invalid(other)),
            },
            ty::NUMERIC => match &value {
                Cell::Int(i) => Cell::Numeric(Dec::from_int(*i)),
                Cell::Numeric(_) => value,
                Cell::Float(f) => Cell::Numeric(Dec::from_float(*f)?),
                Cell::Text(t) => Cell::Numeric(Dec::parse(t)?),
                other => return Err(invalid(other)),
            },
            ty::FLOAT4 | ty::FLOAT8 => match &value {
                Cell::Bool(_) | Cell::List(_) | Cell::Record(_) => return Err(invalid(&value)),
                other => Cell::Float(other.to_float().ok_or_else(|| invalid(other))?),
            },
            ty::BOOL => match &value {
                Cell::Bool(_) => value,
                Cell::Int(i) if from == ty::INT4 => Cell::Bool(*i != 0),
                Cell::Text(t) => Cell::Bool(parse_bool(t).ok_or_else(|| invalid(&value))?),
                other => return Err(invalid(other)),
            },
            ty::TEXT
            | ty::VARCHAR
            | ty::NAME
            | ty::BPCHAR
            | ty::CHAR
            | ty::UNKNOWN
            | ty::JSON
            | ty::PG_NODE_TREE => {
                let text = match &value {
                    Cell::Int(oid) if is_reg(from) => self.source.reg_out(from, *oid),
                    Cell::Bool(b) => if *b { "true" } else { "false" }.to_string(),
                    other => other.to_text().unwrap_or_default(),
                };
                Cell::Text(match to {
                    ty::CHAR => text.chars().take(1).collect(),
                    ty::NAME => {
                        let mut end = text.len().min(63);
                        while !text.is_char_boundary(end) {
                            end -= 1;
                        }
                        text[..end].to_string()
                    }
                    _ => text,
                })
            }
            ty::TIMESTAMPTZ | ty::TIMESTAMP => match &value {
                Cell::Int(_) => value,
                Cell::Text(t) => Cell::Int(parse_timestamp(t).ok_or_else(|| {
                    PgError::new(
                        code::INVALID_DATETIME_FORMAT,
                        format!("invalid input syntax for type timestamp: \"{t}\""),
                    )
                })?),
                other => return Err(invalid(other)),
            },
            t if t == ty::RECORD || t & ty::EXPANDED != 0 => value,
            other => {
                return Err(unsupported(format!("a cast to {}", type_name(other))));
            }
        })
    }

    #[recursive::recursive]
    fn function(&self, e: &Expr, f: &Function, scope: &Scope<'_>) -> Result<Cell, PgError> {
        if let Some(value) = self.srf.borrow().get(&ptr(f)) {
            return Ok(value.clone());
        }
        if f.over.is_some() {
            return Ok(self
                .windows
                .borrow()
                .get(&ptr(f))
                .and_then(|values| values.get(scope.index).cloned())
                .unwrap_or(Cell::Null));
        }
        let name = function_name(f)?;
        if let FunctionArguments::Subquery(q) = &f.args {
            let rows = self.subquery(q, scope)?;
            return Ok(Cell::List(
                rows.into_iter()
                    .map(|r| r.into_iter().next().unwrap_or(Cell::Null))
                    .collect(),
            ));
        }
        if is_aggregate_name(&name) {
            return self.aggregate_over(f, &name, scope, self.bound.ty(e));
        }
        let args = function_args(f);
        if let ("row_to_json" | "to_json", [arg]) = (name.as_str(), args.as_slice()) {
            let fields = match self.whole_row(arg, scope) {
                Some(fields) => Some(fields),
                None => match self.eval(arg, scope)? {
                    Cell::Null => return Ok(Cell::Null),
                    Cell::Record(values) if name == "row_to_json" => Some(
                        values
                            .into_iter()
                            .enumerate()
                            .map(|(i, v)| (format!("f{}", i + 1), v))
                            .collect(),
                    ),
                    value if name == "to_json" => return Ok(Cell::Text(json(&value))),
                    _ => {
                        return Err(undefined_function(&format!(
                            "row_to_json({})",
                            type_name(self.bound.ty(arg))
                        )));
                    }
                },
            };
            if let Some(fields) = fields {
                let members: Vec<String> = fields
                    .iter()
                    .map(|(key, value)| {
                        format!("{}:{}", serde_json::Value::String(key.clone()), json(value))
                    })
                    .collect();
                return Ok(Cell::Text(format!("{{{}}}", members.join(","))));
            }
        }
        if name == "coalesce" {
            for arg in &args {
                let value = self.eval(arg, scope)?;
                if !value.is_null() {
                    return Ok(value);
                }
            }
            return Ok(Cell::Null);
        }
        let values = args
            .iter()
            .map(|a| self.eval(a, scope))
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<Ty> = args.iter().map(|a| self.bound.ty(a)).collect();
        if matches!(f.args, FunctionArguments::None) {
            return self.keyword(&name);
        }
        self.scalar_value(&name, values, &types)
    }

    /// The value of the function `name` of one value, of `values` of `types`.
    fn scalar_value(&self, name: &str, values: Vec<Cell>, types: &[Ty]) -> Result<Cell, PgError> {
        match general_function(name, &values, types)? {
            Some(value) => Ok(value),
            None => self.source.call(name, &values, types),
        }
    }

    /// The value of the aggregate `f` over the group of `scope`.
    fn aggregate_over(
        &self,
        f: &Function,
        name: &str,
        scope: &Scope<'_>,
        result: Ty,
    ) -> Result<Cell, PgError> {
        let inputs: Vec<(&[Cell], Option<&[Row]>)> = scope
            .group
            .unwrap_or(&[])
            .iter()
            .map(|row| (row.as_slice(), None))
            .collect();
        self.aggregate_inputs(f, name, &inputs, scope.index, scope.parent, result)
    }

    /// The value of the aggregate `f` over `inputs`, rows each with the group it stands for
    /// if it is a row of a grouped query.
    fn aggregate_inputs(
        &self,
        f: &Function,
        name: &str,
        inputs: &[(&[Cell], Option<&[Row]>)],
        index: usize,
        parent: Option<&Scope<'_>>,
        result: Ty,
    ) -> Result<Cell, PgError> {
        let (distinct, order) = match &f.args {
            FunctionArguments::List(list) => (
                matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                list.clauses.iter().find_map(|c| match c {
                    FunctionArgumentClause::OrderBy(order) => Some(order.as_slice()),
                    _ => None,
                }),
            ),
            _ => (false, None),
        };
        let args = function_args(f);
        let star = args.is_empty();
        let mut values: Vec<(Vec<Cell>, Vec<Cell>)> = Vec::new();
        for (row, group) in inputs {
            self.tick()?;
            let inner = Scope {
                row,
                group: *group,
                index,
                parent,
            };
            if let Some(filter) = &f.filter
                && self.condition(filter, &inner)? != Some(true)
            {
                continue;
            }
            let arguments = args
                .iter()
                .map(|e| self.eval(e, &inner))
                .collect::<Result<Vec<_>, _>>()?;
            let keys = match order {
                Some(order) => order
                    .iter()
                    .map(|o| self.eval(&o.expr, &inner))
                    .collect::<Result<Vec<_>, _>>()?,
                None => vec![],
            };
            values.push((arguments, keys));
        }
        if let Some(order) = order {
            self.sort(&mut values, |(_, a), (_, b)| order_keys(order, a, b))?;
        }
        if distinct {
            let mut seen = HashSet::new();
            values.retain(|(args, _)| seen.insert(args.iter().map(key).collect::<Vec<_>>()));
        }
        let firsts: Vec<Cell> = values
            .iter()
            .map(|(args, _)| args.first().cloned().unwrap_or(Cell::Null))
            .collect();
        let present: Vec<&Cell> = firsts.iter().filter(|v| !v.is_null()).collect();
        Ok(match name {
            "count" => Cell::Int(if star { values.len() } else { present.len() } as i64),
            "sum" => {
                if present.is_empty() {
                    Cell::Null
                } else if present.iter().all(|v| matches!(v, Cell::Int(_))) {
                    let sum: i128 = present
                        .iter()
                        .filter_map(|v| v.to_int())
                        .map(i128::from)
                        .sum();
                    match i64::try_from(sum) {
                        Ok(sum) => Cell::Int(sum),
                        Err(_) if result != ty::INT8 => {
                            Cell::Numeric(Dec::new(sum, 0).map_err(|_| out_of_range(ty::INT8))?)
                        }
                        Err(_) => return Err(out_of_range(ty::INT8)),
                    }
                } else if present.iter().any(|v| matches!(v, Cell::Float(_))) {
                    Cell::Float(present.iter().filter_map(|v| v.to_float()).sum())
                } else {
                    let mut sum = Dec::from_int(0);
                    for v in &present {
                        sum = sum.add(v.to_dec().ok_or_else(numeric_overflow)?)?;
                    }
                    Cell::Numeric(sum)
                }
            }
            "avg" => {
                if present.is_empty() {
                    Cell::Null
                } else if present.iter().any(|v| matches!(v, Cell::Float(_))) {
                    Cell::Float(
                        present.iter().filter_map(|v| v.to_float()).sum::<f64>()
                            / present.len() as f64,
                    )
                } else {
                    let mut sum = Dec::from_int(0);
                    for v in &present {
                        sum = sum.add(v.to_dec().ok_or_else(numeric_overflow)?)?;
                    }
                    Cell::Numeric(sum.div(Dec::from_int(present.len() as i64))?)
                }
            }
            "min" | "max" => present
                .into_iter()
                .cloned()
                .reduce(|a, b| {
                    let ordering = compare(&a, &b).unwrap_or(Ordering::Equal);
                    if (name == "min") == (ordering == Ordering::Greater) {
                        b
                    } else {
                        a
                    }
                })
                .unwrap_or(Cell::Null),
            "string_agg" => {
                let mut out: Option<String> = None;
                for (args, _) in &values {
                    let Some(part) = args.first().and_then(Cell::to_text) else {
                        continue;
                    };
                    match &mut out {
                        None => out = Some(part),
                        Some(out) => {
                            out.push_str(&args.get(1).and_then(Cell::to_text).unwrap_or_default());
                            out.push_str(&part);
                        }
                    }
                }
                out.map_or(Cell::Null, Cell::Text)
            }
            "array_agg" => {
                if firsts.is_empty() {
                    Cell::Null
                } else {
                    Cell::List(firsts)
                }
            }
            "json_agg" => {
                if firsts.is_empty() {
                    Cell::Null
                } else {
                    Cell::Text(format!(
                        "[{}]",
                        firsts.iter().map(json).collect::<Vec<_>>().join(", ")
                    ))
                }
            }
            "bool_and" | "every" => {
                if present.is_empty() {
                    Cell::Null
                } else {
                    Cell::Bool(present.iter().all(|v| v.to_bool() == Some(true)))
                }
            }
            "bool_or" => {
                if present.is_empty() {
                    Cell::Null
                } else {
                    Cell::Bool(present.iter().any(|v| v.to_bool() == Some(true)))
                }
            }
            _ => return Err(undefined_function(name)),
        })
    }
}

/// The first of `rows` of each value of the keys after the first `skip`.
fn distinct_on_rows(
    rows: Vec<Row>,
    keys: Vec<Vec<Cell>>,
    skip: usize,
) -> (Vec<Row>, Vec<Vec<Cell>>) {
    let mut seen = HashSet::new();
    rows.into_iter()
        .zip(keys)
        .filter(|(_, k)| seen.insert(k[skip.min(k.len())..].iter().map(key).collect::<Vec<_>>()))
        .unzip()
}

fn parse_timestamp(text: &str) -> Option<i64> {
    let text = text.trim();
    for format in ["%Y-%m-%d %H:%M:%S%.f%#z", "%Y-%m-%dT%H:%M:%S%.f%#z"] {
        if let Ok(t) = chrono::DateTime::parse_from_str(text, format) {
            return Some(t.timestamp_micros());
        }
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"] {
        if let Ok(t) = chrono::NaiveDateTime::parse_from_str(text, format) {
            return Some(t.and_utc().timestamp_micros());
        }
    }
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc().timestamp_micros())
}

/// A value as JSON.
fn json(cell: &Cell) -> String {
    match cell {
        Cell::Null => "null".to_string(),
        Cell::Int(v) => v.to_string(),
        Cell::Float(v) if v.is_finite() => v.to_string(),
        Cell::Float(v) => format!("\"{v}\""),
        Cell::Numeric(v) => v.to_string(),
        Cell::Bool(v) => v.to_string(),
        Cell::Text(v) => serde_json::Value::String(v.clone()).to_string(),
        Cell::List(values) | Cell::Record(values) => format!(
            "[{}]",
            values.iter().map(json).collect::<Vec<_>>().join(",")
        ),
    }
}

/// The times of `EXTRACT(EPOCH FROM e)`: `e`, or the two that `e` subtracts.
fn epoch_operands(e: &Expr) -> (&Expr, Option<&Expr>) {
    match e {
        Expr::Nested(inner) => epoch_operands(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Minus,
            right,
        } => (left, Some(right)),
        other => (other, None),
    }
}

/// `substring(text FROM pattern)`: the first match of the regular expression `pattern` in
/// `text`, or of its first parenthesized part if it has one, or null.
fn regex_substring(text: &str, pattern: &str) -> Result<Cell, PgError> {
    let re = regex(pattern, false)?;
    Ok(match re.captures(text) {
        Some(captures) => {
            let part = if re.captures_len() > 1 {
                captures.get(1)
            } else {
                captures.get(0)
            };
            part.map_or(Cell::Null, |m| Cell::Text(m.as_str().to_string()))
        }
        None => Cell::Null,
    })
}

fn substring(text: &Cell, from: i64, length: Option<i64>) -> Result<Cell, PgError> {
    let Some(text) = text.to_text() else {
        return Ok(Cell::Null);
    };
    if length.is_some_and(|l| l < 0) {
        return Err(PgError::new(
            "22011",
            "negative substring length not allowed",
        ));
    }
    let chars: Vec<char> = text.chars().collect();
    let start = from.saturating_sub(1);
    let end = length.map_or(chars.len() as i64, |l| start.saturating_add(l));
    let start = start.clamp(0, chars.len() as i64) as usize;
    let end = end.clamp(0, chars.len() as i64) as usize;
    Ok(Cell::Text(chars[start..end.max(start)].iter().collect()))
}

/// PostgreSQL's functions that do not read the catalog; `None` for others.
fn general_function(name: &str, args: &[Cell], types: &[Ty]) -> Result<Option<Cell>, PgError> {
    let text = |i: usize| args.get(i).and_then(Cell::to_text);
    let int = |i: usize| args.get(i).and_then(Cell::to_int);
    let null = args.iter().any(Cell::is_null);
    let map_text = |f: &dyn Fn(String) -> String| text(0).map_or(Cell::Null, |t| Cell::Text(f(t)));
    Ok(Some(match name {
        "coalesce" => args
            .iter()
            .find(|a| !a.is_null())
            .cloned()
            .unwrap_or(Cell::Null),
        "format" => match text(0) {
            Some(template) => Cell::Text(format(&template, &args[1..])?),
            None => Cell::Null,
        },
        "parse_ident" => match text(0) {
            Some(name) => Cell::List(
                parse_ident(&name, args.get(1).and_then(Cell::to_bool).unwrap_or(true))?
                    .into_iter()
                    .map(Cell::Text)
                    .collect(),
            ),
            None => Cell::Null,
        },
        "nullif" => match (args.first(), args.get(1)) {
            (Some(a), Some(b)) if compare(a, b) == Some(Ordering::Equal) => Cell::Null,
            (Some(a), _) => a.clone(),
            _ => Cell::Null,
        },
        "greatest" | "least" => args
            .iter()
            .filter(|a| !a.is_null())
            .cloned()
            .reduce(|a, b| {
                let ordering = compare(&a, &b).unwrap_or(Ordering::Equal);
                if (name == "greatest") == (ordering == Ordering::Less) {
                    b
                } else {
                    a
                }
            })
            .unwrap_or(Cell::Null),
        "pg_typeof" => Cell::Int(i64::from(types.first().copied().map_or(ty::UNKNOWN, |t| {
            if t & ty::EXPANDED != 0 { ty::RECORD } else { t }
        }))),
        "num_nulls" => Cell::Int(args.iter().filter(|a| a.is_null()).count() as i64),
        "num_nonnulls" => Cell::Int(args.iter().filter(|a| !a.is_null()).count() as i64),
        "concat" => Cell::Text(args.iter().filter_map(Cell::to_text).collect()),
        "concat_ws" => match text(0) {
            Some(separator) => Cell::Text(
                args[1..]
                    .iter()
                    .filter_map(Cell::to_text)
                    .collect::<Vec<_>>()
                    .join(&separator),
            ),
            None => Cell::Null,
        },
        "json_build_object" => {
            if !args.len().is_multiple_of(2) {
                return Err(PgError::new(
                    code::INVALID_PARAMETER_VALUE,
                    "argument list must have even number of elements",
                ));
            }
            let mut parts = Vec::new();
            for pair in args.chunks(2) {
                let k = pair[0].to_text().ok_or_else(|| {
                    PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        "null value not allowed for object key",
                    )
                })?;
                parts.push(format!(
                    "{} : {}",
                    serde_json::Value::String(k),
                    json(&pair[1])
                ));
            }
            Cell::Text(format!("{{{}}}", parts.join(", ")))
        }
        "json_build_array" => Cell::Text(format!(
            "[{}]",
            args.iter().map(json).collect::<Vec<_>>().join(", ")
        )),
        "to_json" => match args.first() {
            Some(Cell::Null) | None => Cell::Null,
            Some(v) => Cell::Text(json(v)),
        },
        "array_to_string" => match args.first() {
            Some(Cell::List(items)) => match text(1) {
                Some(separator) => Cell::Text(
                    items
                        .iter()
                        .filter_map(|i| i.to_text().or_else(|| text(2)))
                        .collect::<Vec<_>>()
                        .join(&separator),
                ),
                None => Cell::Null,
            },
            _ => Cell::Null,
        },
        "array_length" | "array_upper" | "array_lower" | "cardinality" | "array_ndims" => {
            let lower = lower_bound(types.first().copied().unwrap_or(ty::UNKNOWN));
            match args.first() {
                Some(Cell::List(items)) => {
                    let dimension_ok =
                        name == "cardinality" || name == "array_ndims" || int(1) == Some(1);
                    match name {
                        "cardinality" => Cell::Int(items.len() as i64),
                        _ if items.is_empty() || !dimension_ok => Cell::Null,
                        "array_ndims" => Cell::Int(1),
                        "array_length" => Cell::Int(items.len() as i64),
                        "array_upper" => Cell::Int(lower + items.len() as i64 - 1),
                        _ => Cell::Int(lower),
                    }
                }
                _ => Cell::Null,
            }
        }
        "array_position" => match args.first() {
            Some(Cell::List(items)) => {
                let lower = lower_bound(types.first().copied().unwrap_or(ty::UNKNOWN));
                let target = args.get(1).cloned().unwrap_or(Cell::Null);
                items
                    .iter()
                    .position(|i| {
                        (i.is_null() && target.is_null())
                            || compare(i, &target) == Some(Ordering::Equal)
                    })
                    .map_or(Cell::Null, |p| Cell::Int(p as i64 + lower))
            }
            _ => Cell::Null,
        },
        "array_append" | "array_prepend" | "array_cat" | "array_remove" => {
            let list = |c: Option<&Cell>| match c {
                Some(Cell::List(items)) => items.clone(),
                _ => vec![],
            };
            match name {
                "array_append" => {
                    let mut items = list(args.first());
                    items.push(args.get(1).cloned().unwrap_or(Cell::Null));
                    Cell::List(items)
                }
                "array_prepend" => {
                    let mut items = vec![args.first().cloned().unwrap_or(Cell::Null)];
                    items.extend(list(args.get(1)));
                    Cell::List(items)
                }
                "array_cat" => {
                    if args.iter().all(Cell::is_null) {
                        Cell::Null
                    } else {
                        let mut items = list(args.first());
                        items.extend(list(args.get(1)));
                        Cell::List(items)
                    }
                }
                _ => match args.first() {
                    Some(Cell::List(items)) => {
                        let target = args.get(1).cloned().unwrap_or(Cell::Null);
                        Cell::List(
                            items
                                .iter()
                                .filter(|i| {
                                    !((i.is_null() && target.is_null())
                                        || compare(i, &target) == Some(Ordering::Equal))
                                })
                                .cloned()
                                .collect(),
                        )
                    }
                    _ => Cell::Null,
                },
            }
        }
        "now" | "statement_timestamp" | "transaction_timestamp" | "clock_timestamp" => {
            Cell::Int(chrono::Utc::now().timestamp_micros())
        }
        _ if null
            && matches!(
                name,
                "lower"
                    | "upper"
                    | "length"
                    | "char_length"
                    | "character_length"
                    | "octet_length"
                    | "substr"
                    | "substring"
                    | "replace"
                    | "btrim"
                    | "ltrim"
                    | "rtrim"
                    | "left"
                    | "right"
                    | "split_part"
                    | "strpos"
                    | "starts_with"
                    | "regexp_replace"
                    | "string_to_array"
                    | "regexp_split_to_array"
                    | "abs"
                    | "mod"
                    | "round"
                    | "trunc"
                    | "ceil"
                    | "ceiling"
                    | "floor"
                    | "quote_ident"
                    | "quote_literal"
                    | "repeat"
                    | "lpad"
                    | "rpad"
                    | "initcap"
                    | "translate"
                    | "chr"
                    | "ascii"
                    | "reverse"
            ) =>
        {
            Cell::Null
        }
        "quote_nullable" => match text(0) {
            Some(t) => Cell::Text(quote_literal(&t)),
            None => Cell::Text("NULL".to_string()),
        },
        "lower" => map_text(&|t| t.to_lowercase()),
        "upper" => map_text(&|t| t.to_uppercase()),
        "initcap" => map_text(&|t| {
            let mut out = String::new();
            let mut start = true;
            for c in t.chars() {
                if c.is_alphanumeric() {
                    if start {
                        out.extend(c.to_uppercase());
                    } else {
                        out.extend(c.to_lowercase());
                    }
                    start = false;
                } else {
                    out.push(c);
                    start = true;
                }
            }
            out
        }),
        "reverse" => map_text(&|t| t.chars().rev().collect()),
        "length" | "char_length" | "character_length" => {
            text(0).map_or(Cell::Null, |t| Cell::Int(t.chars().count() as i64))
        }
        "octet_length" => text(0).map_or(Cell::Null, |t| Cell::Int(t.len() as i64)),
        "substr" | "substring" => match args.first() {
            Some(t) => substring(t, int(1).unwrap_or(1), int(2))?,
            None => Cell::Null,
        },
        "replace" => match (text(0), text(1), text(2)) {
            (Some(t), Some(from), Some(to)) if !from.is_empty() => {
                Cell::Text(t.replace(&from, &to))
            }
            (Some(t), Some(_), Some(_)) => Cell::Text(t),
            _ => Cell::Null,
        },
        "btrim" | "ltrim" | "rtrim" => {
            let set: Vec<char> = text(1).unwrap_or_else(|| " ".to_string()).chars().collect();
            map_text(&|t| match name {
                "ltrim" => t.trim_start_matches(set.as_slice()).to_string(),
                "rtrim" => t.trim_end_matches(set.as_slice()).to_string(),
                _ => t.trim_matches(set.as_slice()).to_string(),
            })
        }
        "left" => match (text(0), int(1)) {
            (Some(t), Some(n)) => {
                let count = t.chars().count() as i64;
                let take = if n < 0 { (count + n).max(0) } else { n };
                Cell::Text(t.chars().take(take as usize).collect())
            }
            _ => Cell::Null,
        },
        "right" => match (text(0), int(1)) {
            (Some(t), Some(n)) => {
                let count = t.chars().count() as i64;
                let skip = if n < 0 {
                    (-n).min(count)
                } else {
                    (count - n).max(0)
                };
                Cell::Text(t.chars().skip(skip as usize).collect())
            }
            _ => Cell::Null,
        },
        "split_part" => match (text(0), text(1), int(2)) {
            (Some(t), Some(d), Some(n)) => {
                if n == 0 {
                    return Err(PgError::new(
                        code::INVALID_PARAMETER_VALUE,
                        "field position must not be zero",
                    ));
                }
                let parts: Vec<&str> = if d.is_empty() {
                    vec![t.as_str()]
                } else {
                    t.split(d.as_str()).collect()
                };
                let index = if n > 0 { n - 1 } else { parts.len() as i64 + n };
                Cell::Text(
                    usize::try_from(index)
                        .ok()
                        .and_then(|i| parts.get(i))
                        .map_or_else(String::new, |s| s.to_string()),
                )
            }
            _ => Cell::Null,
        },
        "strpos" => match (text(0), text(1)) {
            (Some(hay), Some(needle)) => Cell::Int(
                hay.find(&needle)
                    .map_or(0, |i| hay[..i].chars().count() as i64 + 1),
            ),
            _ => Cell::Null,
        },
        "starts_with" => match (text(0), text(1)) {
            (Some(t), Some(p)) => Cell::Bool(t.starts_with(&p)),
            _ => Cell::Null,
        },
        "regexp_replace" => match (text(0), text(1), text(2)) {
            (Some(t), Some(p), Some(r)) => {
                let flags = text(3).unwrap_or_default();
                let re = regex(&p, flags.contains('i'))?;
                let mut replacement = String::new();
                let mut chars = r.chars().peekable();
                while let Some(c) = chars.next() {
                    match (c, chars.peek()) {
                        ('\\', Some(d)) if d.is_ascii_digit() => {
                            replacement.push_str(&format!("${{{d}}}"));
                            chars.next();
                        }
                        ('\\', Some('&')) => {
                            replacement.push_str("${0}");
                            chars.next();
                        }
                        ('$', _) => replacement.push_str("$$"),
                        (c, _) => replacement.push(c),
                    }
                }
                Cell::Text(if flags.contains('g') {
                    re.replace_all(&t, replacement.as_str()).into_owned()
                } else {
                    re.replace(&t, replacement.as_str()).into_owned()
                })
            }
            _ => Cell::Null,
        },
        "string_to_array" | "regexp_split_to_array" => match (text(0), text(1)) {
            (Some(t), Some(d)) => {
                if t.is_empty() {
                    Cell::List(vec![])
                } else if name == "regexp_split_to_array" {
                    Cell::List(
                        regex(&d, false)?
                            .split(&t)
                            .map(|s| Cell::Text(s.to_string()))
                            .collect(),
                    )
                } else if d.is_empty() {
                    Cell::List(vec![Cell::Text(t)])
                } else {
                    Cell::List(
                        t.split(d.as_str())
                            .map(|s| Cell::Text(s.to_string()))
                            .collect(),
                    )
                }
            }
            _ => Cell::Null,
        },
        "quote_ident" => map_text(&|t| quote_ident(&t)),
        "quote_literal" => map_text(&|t| quote_literal(&t)),
        "repeat" => match (text(0), int(1)) {
            (Some(t), Some(n)) => {
                if n.max(0) as u128 * t.len() as u128 > 1 << 28 {
                    return Err(PgError::new("54000", "requested length too large"));
                }
                Cell::Text(t.repeat(n.max(0) as usize))
            }
            _ => Cell::Null,
        },
        "lpad" | "rpad" => match (text(0), int(1)) {
            (Some(t), Some(n)) => {
                if n > 1 << 24 {
                    return Err(PgError::new("54000", "requested length too large"));
                }
                let fill: Vec<char> = text(2).unwrap_or_else(|| " ".to_string()).chars().collect();
                let n = n.max(0) as usize;
                let chars: Vec<char> = t.chars().collect();
                if chars.len() >= n || fill.is_empty() {
                    Cell::Text(chars.into_iter().take(n).collect())
                } else {
                    let pad: String = fill.iter().cycle().take(n - chars.len()).collect();
                    Cell::Text(if name == "lpad" { pad + &t } else { t + &pad })
                }
            }
            _ => Cell::Null,
        },
        "translate" => match (text(0), text(1), text(2)) {
            (Some(t), Some(from), Some(to)) => {
                let from: Vec<char> = from.chars().collect();
                let to: Vec<char> = to.chars().collect();
                Cell::Text(
                    t.chars()
                        .filter_map(|c| match from.iter().position(|f| *f == c) {
                            Some(i) => to.get(i).copied(),
                            None => Some(c),
                        })
                        .collect(),
                )
            }
            _ => Cell::Null,
        },
        "chr" => match int(0) {
            Some(n) => Cell::Text(
                u32::try_from(n)
                    .ok()
                    .filter(|n| *n != 0)
                    .and_then(char::from_u32)
                    .ok_or_else(|| {
                        PgError::new("54000", "requested character too large for encoding")
                    })?
                    .to_string(),
            ),
            None => Cell::Null,
        },
        "ascii" => text(0).map_or(Cell::Null, |t| {
            Cell::Int(t.chars().next().map_or(0, |c| c as i64))
        }),
        "abs" => match args.first() {
            Some(Cell::Int(i)) => Cell::Int(i.checked_abs().ok_or_else(|| out_of_range(ty::INT8))?),
            Some(Cell::Numeric(d)) => Cell::Numeric(d.abs()),
            Some(other) => other
                .to_float()
                .map_or(Cell::Null, |f| Cell::Float(f.abs())),
            None => Cell::Null,
        },
        "mod" => match (args.first(), args.get(1)) {
            (Some(Cell::Int(_)), Some(Cell::Int(0))) => {
                return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
            }
            (Some(Cell::Int(a)), Some(Cell::Int(b))) => Cell::Int(a.checked_rem(*b).unwrap_or(0)),
            (
                Some(a @ (Cell::Int(_) | Cell::Numeric(_))),
                Some(b @ (Cell::Int(_) | Cell::Numeric(_))),
            ) => match (a.to_dec(), b.to_dec()) {
                (Some(x), Some(y)) => Cell::Numeric(x.rem(y)?),
                _ => Cell::Null,
            },
            (Some(a), Some(b)) => match (a.to_float(), b.to_float()) {
                (Some(_), Some(0.0)) => {
                    return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
                }
                (Some(x), Some(y)) => Cell::Float(x % y),
                _ => Cell::Null,
            },
            _ => Cell::Null,
        },
        "round" | "trunc" | "ceil" | "ceiling" | "floor"
            if !matches!(types.first(), Some(&ty::FLOAT4 | &ty::FLOAT8)) =>
        {
            match args.first().and_then(Cell::to_dec) {
                Some(d) => {
                    let digits = int(1).unwrap_or(0);
                    Cell::Numeric(match name {
                        "round" => d.round(digits)?,
                        "trunc" => d.trunc(digits)?,
                        "ceil" | "ceiling" => d.ceil()?,
                        _ => d.floor()?,
                    })
                }
                None => Cell::Null,
            }
        }
        "round" | "trunc" | "ceil" | "ceiling" | "floor" => {
            match args.first().and_then(Cell::to_float) {
                Some(f) => {
                    let scale = int(1).unwrap_or(0).clamp(-20, 20) as i32;
                    let factor = 10f64.powi(scale);
                    let scaled = f * factor;
                    let done = match name {
                        "round" => scaled.round(),
                        "trunc" => scaled.trunc(),
                        "ceil" | "ceiling" => scaled.ceil(),
                        _ => scaled.floor(),
                    };
                    Cell::Float(done / factor)
                }
                None => Cell::Null,
            }
        }
        _ => return Ok(None),
    }))
}

/// An exact decimal, as PostgreSQL's `numeric`: `mantissa / 10^scale`, whose scale is the
/// number of digits it is written with after its point. The evaluator holds at most 38 digits
/// of one, and fails rather than round a value that needs more. Aligned as eight bytes, not as
/// its `i128`'s sixteen, so that a cell of a row holding one is 32 bytes, not 48.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C, packed(8))]
pub(crate) struct Dec {
    mantissa: i128,
    scale: u32,
}

/// The most digits of a decimal of the evaluator.
const DEC_DIGITS: u32 = 38;

fn numeric_overflow() -> PgError {
    PgError::new(
        code::NUMERIC_VALUE_OUT_OF_RANGE,
        format!(
            "value overflows numeric format: queries of the system catalogs hold numbers of at most {DEC_DIGITS} digits"
        ),
    )
}

fn pow10(n: u32) -> Result<i128, PgError> {
    10i128.checked_pow(n).ok_or_else(numeric_overflow)
}

impl Dec {
    pub(crate) fn from_int(value: i64) -> Dec {
        Dec {
            mantissa: i128::from(value),
            scale: 0,
        }
    }

    fn new(mantissa: i128, scale: u32) -> Result<Dec, PgError> {
        if scale > DEC_DIGITS || mantissa.unsigned_abs() >= 10u128.pow(DEC_DIGITS) {
            return Err(numeric_overflow());
        }
        Ok(Dec { mantissa, scale })
    }

    /// A number as PostgreSQL's `numeric_in` reads it: digits, a point and an exponent.
    pub(crate) fn parse(text: &str) -> Result<Dec, PgError> {
        let invalid = || {
            PgError::new(
                code::INVALID_TEXT_REPRESENTATION,
                format!("invalid input syntax for type numeric: \"{text}\""),
            )
        };
        let trimmed = text.trim();
        if [
            "nan",
            "infinity",
            "+infinity",
            "-infinity",
            "inf",
            "+inf",
            "-inf",
        ]
        .contains(&trimmed.to_ascii_lowercase().as_str())
        {
            return Err(PgError::unsupported(
                "special numeric values are not supported in queries of the system catalogs",
            ));
        }
        let (negative, rest) = match trimmed.as_bytes().first() {
            Some(b'-') => (true, &trimmed[1..]),
            Some(b'+') => (false, &trimmed[1..]),
            _ => (false, trimmed),
        };
        let (number, exponent) = match rest.find(['e', 'E']) {
            Some(i) => (
                &rest[..i],
                rest[i + 1..].parse::<i64>().map_err(|_| invalid())?,
            ),
            None => (rest, 0),
        };
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || !fraction.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let digits = format!("{whole}{fraction}");
        let digits = digits.trim_start_matches('0');
        // The precision is checked before the digits are widened by the exponent.
        let mut scale = i64::try_from(fraction.len())
            .ok()
            .and_then(|f| f.checked_sub(exponent))
            .ok_or_else(numeric_overflow)?;
        let mut digits = digits.to_string();
        if scale < 0 {
            let zeros = usize::try_from(scale.unsigned_abs()).map_err(|_| numeric_overflow())?;
            if !digits.is_empty() {
                if digits.len().saturating_add(zeros) > DEC_DIGITS as usize {
                    return Err(numeric_overflow());
                }
                digits.extend(std::iter::repeat_n('0', zeros));
            }
            scale = 0;
        }
        if digits.len() > DEC_DIGITS as usize || scale > i64::from(DEC_DIGITS) {
            return Err(numeric_overflow());
        }
        let mantissa: i128 = if digits.is_empty() {
            0
        } else {
            digits.parse().map_err(|_| invalid())?
        };
        Dec::new(
            if negative { -mantissa } else { mantissa },
            u32::try_from(scale).map_err(|_| numeric_overflow())?,
        )
    }

    /// A `float8` as `numeric`, by the digits that write it.
    pub(crate) fn from_float(value: f64) -> Result<Dec, PgError> {
        if !value.is_finite() {
            return Err(PgError::unsupported(
                "special numeric values are not supported in queries of the system catalogs",
            ));
        }
        Dec::parse(&format!("{value}"))
    }

    pub(crate) fn to_f64(self) -> f64 {
        self.to_string().parse().unwrap_or(f64::NAN)
    }

    /// The value, rounded half away from zero to an integer, if it fits an `int8`.
    pub(crate) fn to_i64(self) -> Option<i64> {
        let rounded = self.round(0).ok()?;
        i64::try_from(rounded.mantissa).ok()
    }

    fn rescale(self, scale: u32) -> Result<Dec, PgError> {
        if scale >= self.scale {
            Dec::new(
                self.mantissa
                    .checked_mul(pow10(scale - self.scale)?)
                    .ok_or_else(numeric_overflow)?,
                scale,
            )
        } else {
            self.round(i64::from(scale))
        }
    }

    pub(crate) fn add(self, other: Dec) -> Result<Dec, PgError> {
        let scale = self.scale.max(other.scale);
        let (a, b) = (self.rescale(scale)?, other.rescale(scale)?);
        Dec::new(
            a.mantissa
                .checked_add(b.mantissa)
                .ok_or_else(numeric_overflow)?,
            scale,
        )
    }

    pub(crate) fn neg(self) -> Dec {
        Dec {
            mantissa: -self.mantissa,
            scale: self.scale,
        }
    }

    pub(crate) fn abs(self) -> Dec {
        Dec {
            mantissa: self.mantissa.abs(),
            scale: self.scale,
        }
    }

    pub(crate) fn mul(self, other: Dec) -> Result<Dec, PgError> {
        Dec::new(
            self.mantissa
                .checked_mul(other.mantissa)
                .ok_or_else(numeric_overflow)?,
            self.scale + other.scale,
        )
    }

    /// The weight of the leading base-10000 digit of PostgreSQL's representation, and the
    /// digit.
    fn weight(self) -> (i64, i128) {
        if self.mantissa == 0 {
            return (0, 0);
        }
        let digits = self.mantissa.unsigned_abs().to_string();
        let exponent = digits.len() as i64 - 1 - i64::from(self.scale);
        let weight = exponent.div_euclid(4);
        let lead = usize::try_from(exponent - 4 * weight + 1).unwrap_or(1);
        let first = digits[..lead.min(digits.len())]
            .parse::<i128>()
            .unwrap_or(0)
            * 10i128.pow(u32::try_from(lead.saturating_sub(digits.len())).unwrap_or(0));
        (weight, first)
    }

    /// `self / other`, with the scale PostgreSQL's `select_div_scale` gives a quotient.
    pub(crate) fn div(self, other: Dec) -> Result<Dec, PgError> {
        if other.mantissa == 0 {
            return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
        }
        let (w1, f1) = self.weight();
        let (w2, f2) = other.weight();
        let mut qweight = w1 - w2;
        if f1 <= f2 {
            qweight -= 1;
        }
        let scale = (16 - qweight * 4)
            .max(i64::from(self.scale))
            .max(i64::from(other.scale))
            .clamp(0, 1000);
        let scale = u32::try_from(scale).map_err(|_| numeric_overflow())?;
        // self / other = (m1 * 10^(scale + s2 - s1)) / m2 / 10^scale, where the scale is at
        // least s1. The numerator may be wider than the quotient, so the division is long.
        let shift =
            u32::try_from(i64::from(scale) + i64::from(other.scale) - i64::from(self.scale))
                .map_err(|_| numeric_overflow())?;
        let quotient = long_divide(
            self.mantissa.unsigned_abs(),
            shift,
            other.mantissa.unsigned_abs(),
        )?;
        let quotient = i128::try_from(quotient).map_err(|_| numeric_overflow())?;
        let negative = (self.mantissa < 0) != (other.mantissa < 0);
        Dec::new(if negative { -quotient } else { quotient }, scale)
    }

    /// The remainder of `self / other` truncated, as PostgreSQL's `numeric_mod`.
    pub(crate) fn rem(self, other: Dec) -> Result<Dec, PgError> {
        if other.mantissa == 0 {
            return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
        }
        let scale = self.scale.max(other.scale);
        let (a, b) = (self.rescale(scale)?, other.rescale(scale)?);
        Dec::new(a.mantissa % b.mantissa, scale)
    }

    /// The value rounded half away from zero to `digits` after its point.
    pub(crate) fn round(self, digits: i64) -> Result<Dec, PgError> {
        self.to_digits(digits, |q, r, d| {
            if 2 * r.unsigned_abs() >= d.unsigned_abs() {
                q + if r < 0 { -1 } else { 1 }
            } else {
                q
            }
        })
    }

    pub(crate) fn trunc(self, digits: i64) -> Result<Dec, PgError> {
        self.to_digits(digits, |q, _, _| q)
    }

    pub(crate) fn floor(self) -> Result<Dec, PgError> {
        self.to_digits(0, |q, r, _| if r < 0 { q - 1 } else { q })
    }

    pub(crate) fn ceil(self) -> Result<Dec, PgError> {
        self.to_digits(0, |q, r, _| if r > 0 { q + 1 } else { q })
    }

    /// The value with `digits` digits after its point (none, and zeros before it, if
    /// negative), its quotient adjusted by `adjust` from the remainder of what is cut.
    fn to_digits(
        self,
        digits: i64,
        adjust: impl Fn(i128, i128, i128) -> i128,
    ) -> Result<Dec, PgError> {
        let digits = digits.clamp(-i64::from(DEC_DIGITS), i64::from(DEC_DIGITS));
        let scale = u32::try_from(digits.max(0)).unwrap_or(0);
        if digits >= i64::from(self.scale) {
            return self.rescale(scale);
        }
        let cut = u32::try_from(i64::from(self.scale) - digits).unwrap_or(0);
        if cut > DEC_DIGITS {
            return Ok(Dec { mantissa: 0, scale });
        }
        let divisor = pow10(cut)?;
        let q = self.mantissa / divisor;
        let r = self.mantissa % divisor;
        let q = adjust(q, r, divisor);
        let restore = u32::try_from((-digits).max(0)).unwrap_or(0);
        Dec::new(
            q.checked_mul(pow10(restore)?)
                .ok_or_else(numeric_overflow)?,
            scale,
        )
    }

    /// The value without the zeros that end its fraction, as values that compare equal have.
    fn normalized(self) -> Dec {
        let mut out = self;
        while out.scale > 0 && out.mantissa % 10 == 0 {
            out.mantissa /= 10;
            out.scale -= 1;
        }
        out
    }

    pub(crate) fn cmp(self, other: Dec) -> Ordering {
        let int = |d: Dec| d.mantissa / 10i128.pow(d.scale);
        let frac =
            |d: Dec, scale: u32| (d.mantissa % 10i128.pow(d.scale)) * 10i128.pow(scale - d.scale);
        match int(self).cmp(&int(other)) {
            Ordering::Equal => {
                let scale = self.scale.max(other.scale);
                frac(self, scale).cmp(&frac(other, scale))
            }
            other => other,
        }
    }
}

/// `n * 10^shift / d`, rounded half away from zero, digit by digit, so that the numerator
/// needs not fit 128 bits; fails if the quotient has more than [`DEC_DIGITS`] digits.
fn long_divide(n: u128, shift: u32, d: u128) -> Result<u128, PgError> {
    let limit = 10u128.pow(DEC_DIGITS);
    let digits = n.to_string();
    let mut quotient: u128 = 0;
    let mut remainder: u128 = 0;
    let lead = digits.bytes().map(|b| u128::from(b - b'0'));
    for digit in lead.chain(std::iter::repeat_n(0, shift as usize)) {
        // remainder * 10 + digit, which may pass 128 bits as the remainder is below d, is
        // at most ten times d: the digit of the quotient is how many times d fits it.
        let (high, low) = widen_ten(remainder, digit);
        let (mut high, mut low) = (high, low);
        let mut q = 0u128;
        while high > 0 || low >= d {
            let (l, borrow) = low.overflowing_sub(d);
            low = l;
            high -= u128::from(borrow);
            q += 1;
        }
        remainder = low;
        quotient = quotient
            .checked_mul(10)
            .and_then(|v| v.checked_add(q))
            .filter(|v| *v < limit)
            .ok_or_else(numeric_overflow)?;
    }
    // `remainder` is below d, which is below 2^127, so that it doubles without overflow.
    if 2 * remainder >= d {
        quotient += 1;
    }
    if quotient >= limit {
        return Err(numeric_overflow());
    }
    Ok(quotient)
}

/// `value * 10 + digit` as its high and low 128 bits.
fn widen_ten(value: u128, digit: u128) -> (u128, u128) {
    let mask = u128::from(u64::MAX);
    let low = (value & mask) * 10 + digit;
    let high = (value >> 64) * 10;
    let (sum, carry) = (high << 64).overflowing_add(low);
    ((high >> 64) + u128::from(carry), sum)
}

impl std::fmt::Display for Dec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let digits = self.mantissa.unsigned_abs().to_string();
        let scale = self.scale as usize;
        let digits = if digits.len() <= scale {
            format!("{}{digits}", "0".repeat(scale + 1 - digits.len()))
        } else {
            digits
        };
        let (whole, fraction) = digits.split_at(digits.len() - scale);
        if self.mantissa < 0 {
            f.write_str("-")?;
        }
        f.write_str(whole)?;
        if scale > 0 {
            write!(f, ".{fraction}")?;
        }
        Ok(())
    }
}

/// A `numeric` written out in digits, as a value.
pub(crate) fn numeric(text: &str) -> Result<Cell, PgError> {
    Ok(Cell::Numeric(Dec::parse(text)?))
}

/// PostgreSQL's `format`: `template` with its `%s`, `%I`, `%L` and `%%` replaced, each of
/// them with an optional position (`%2$s`), the flag `-` and a width.
/// The most bytes that `format()` writes.
const MAX_FORMAT: usize = 1 << 24;

fn format(template: &str, args: &[Cell]) -> Result<String, PgError> {
    let invalid = |message: &str| PgError::new(code::INVALID_PARAMETER_VALUE, message.to_string());
    let too_few = || invalid("too few arguments for format()");
    let mut out = String::new();
    let mut chars = template.chars().peekable();
    let mut next = 0usize;
    // A number of the template, as a position or a width.
    let number =
        |chars: &mut std::iter::Peekable<std::str::Chars<'_>>| -> Result<Option<usize>, PgError> {
            let mut digits = String::new();
            while let Some(c) = chars.peek().copied().filter(char::is_ascii_digit) {
                digits.push(c);
                chars.next();
            }
            if digits.is_empty() {
                return Ok(None);
            }
            digits
                .parse::<usize>()
                .ok()
                .filter(|n| *n <= i32::MAX as usize)
                .map(Some)
                .ok_or_else(|| invalid("number is out of range"))
        };
    while let Some(c) = chars.next() {
        if out.len() >= MAX_FORMAT {
            return Err(PgError::new("54000", "requested length too large"));
        }
        if c != '%' {
            out.push(c);
            continue;
        }
        if chars.peek() == Some(&'%') {
            chars.next();
            out.push('%');
            continue;
        }
        // An argument's position, `n$`.
        let mut position = None;
        let mut width: Option<i64> = None;
        let mut left = false;
        let first = number(&mut chars)?;
        if first.is_some() && chars.peek() == Some(&'$') {
            chars.next();
            position = first;
            if position == Some(0) {
                return Err(invalid(
                    "format specifies argument 0, but arguments are numbered from 1",
                ));
            }
        } else if let Some(w) = first {
            width = Some(w as i64);
        }
        if width.is_none() {
            while chars.peek() == Some(&'-') {
                chars.next();
                left = true;
            }
            if chars.peek() == Some(&'*') {
                chars.next();
                let index = match number(&mut chars)? {
                    // The value is then the argument after the width's, as PostgreSQL's.
                    Some(n) if chars.peek() == Some(&'$') => {
                        chars.next();
                        next = n;
                        n.checked_sub(1).ok_or_else(|| {
                            invalid(
                                "format specifies argument 0, but arguments are numbered from 1",
                            )
                        })?
                    }
                    Some(_) => return Err(invalid("unterminated format() type specifier")),
                    None => {
                        next += 1;
                        next - 1
                    }
                };
                let value = args.get(index).ok_or_else(too_few)?;
                width = match value {
                    Cell::Null => None,
                    v => Some(
                        v.to_int()
                            .ok_or_else(|| invalid("width argument is not an integer"))?,
                    ),
                };
            } else if let Some(w) = number(&mut chars)? {
                width = Some(w as i64);
            }
        }
        let index = match position {
            Some(p) => p - 1,
            None => {
                next += 1;
                next - 1
            }
        };
        let kind = chars
            .next()
            .ok_or_else(|| invalid("unterminated format() type specifier"))?;
        let value = args.get(index).ok_or_else(too_few)?;
        let text = match kind {
            's' => value.to_text().unwrap_or_default(),
            'I' => quote_ident(&value.to_text().ok_or_else(|| {
                PgError::new(
                    "22004",
                    "null values cannot be formatted as an SQL identifier",
                )
            })?),
            'L' => value
                .to_text()
                .map_or_else(|| "NULL".to_string(), |t| quote_literal(&t)),
            other => {
                return Err(invalid(&format!(
                    "unrecognized format() type specifier \"{other}\""
                )));
            }
        };
        if position.is_some() {
            next = index + 1;
        }
        let (left, width) = match width {
            Some(w) if w < 0 => (true, w.unsigned_abs() as usize),
            Some(w) => (left, w as usize),
            None => (left, 0),
        };
        let pad = width.saturating_sub(text.chars().count());
        if out.len().saturating_add(pad).saturating_add(text.len()) > MAX_FORMAT {
            return Err(PgError::new("54000", "requested length too large"));
        }
        if left {
            out.push_str(&text);
            out.extend(std::iter::repeat_n(' ', pad));
        } else {
            out.extend(std::iter::repeat_n(' ', pad));
            out.push_str(&text);
        }
    }
    Ok(out)
}

/// PostgreSQL's `parse_ident`: the parts of a qualified name, unquoted, and lowercased unless
/// quoted; if not `strict`, what follows a valid name is ignored.
fn parse_ident(text: &str, strict: bool) -> Result<Vec<String>, PgError> {
    let invalid = |detail: &str| {
        let mut error = PgError::new(
            code::INVALID_PARAMETER_VALUE,
            format!("string is not a valid identifier: \"{text}\""),
        );
        error.detail = Some(detail.to_string());
        error
    };
    let mut parts = Vec::new();
    let mut chars = text.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut part = String::new();
        match chars.peek().copied() {
            Some('"') => {
                chars.next();
                loop {
                    match chars.next() {
                        Some('"') if chars.peek() == Some(&'"') => {
                            chars.next();
                            part.push('"');
                        }
                        Some('"') => break,
                        Some(c) => part.push(c),
                        None => return Err(invalid("String has unclosed double quotes.")),
                    }
                }
                if part.is_empty() {
                    return Err(invalid("Quoted identifier must not be empty."));
                }
            }
            Some(c) if c.is_alphabetic() || c == '_' => {
                while let Some(c) = chars
                    .peek()
                    .copied()
                    .filter(|c| c.is_alphanumeric() || *c == '_' || *c == '$')
                {
                    part.extend(c.to_lowercase());
                    chars.next();
                }
            }
            _ => {
                return Err(invalid(if parts.is_empty() {
                    "No valid identifier before \".\"."
                } else {
                    "No valid identifier after \".\"."
                }));
            }
        }
        parts.push(part);
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        match chars.peek() {
            Some('.') => {
                chars.next();
            }
            None => break,
            Some(_) if strict => return Err(invalid("")),
            Some(_) => break,
        }
    }
    Ok(parts)
}

/// `name` quoted as an identifier if PostgreSQL would need it to be.
pub(crate) fn quote_ident(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !RESERVED.contains(&name);
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

fn quote_literal(text: &str) -> String {
    if text.contains('\\') {
        format!("E'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
    } else {
        format!("'{}'", text.replace('\'', "''"))
    }
}

/// PostgreSQL's reserved keywords, which an identifier must be quoted to be.
const RESERVED: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "column",
    "constraint",
    "create",
    "current_catalog",
    "current_date",
    "current_role",
    "current_time",
    "current_timestamp",
    "current_user",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "from",
    "grant",
    "group",
    "having",
    "in",
    "initially",
    "intersect",
    "into",
    "lateral",
    "leading",
    "limit",
    "localtime",
    "localtimestamp",
    "not",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "placing",
    "primary",
    "references",
    "returning",
    "select",
    "session_user",
    "some",
    "symmetric",
    "system_user",
    "table",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "variadic",
    "when",
    "where",
    "window",
    "with",
];

/// A relation or function that a query names.
pub(crate) enum Reference {
    Relation(Vec<String>),
    Function(Vec<String>),
}

/// Calls `f` with each relation and function that `query` names, by PostgreSQL's rules for
/// identifiers.
pub(crate) fn references(query: &Query, f: &mut dyn FnMut(Reference)) {
    #[recursive::recursive]
    fn walk_query(query: &Query, f: &mut dyn FnMut(Reference)) {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                walk_query(&cte.query, f);
            }
        }
        walk_set(&query.body, f);
        if let Some(order) = &query.order_by
            && let OrderByKind::Expressions(exprs) = &order.kind
        {
            for o in exprs {
                walk_expr(&o.expr, f);
            }
        }
    }
    #[recursive::recursive]
    fn walk_set(body: &SetExpr, f: &mut dyn FnMut(Reference)) {
        match body {
            SetExpr::Select(select) => {
                for item in &select.projection {
                    if let SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } =
                        item
                    {
                        walk_expr(e, f);
                    }
                }
                for item in &select.from {
                    walk_factor(&item.relation, f);
                    for join in &item.joins {
                        walk_factor(&join.relation, f);
                        if let JoinOperator::Join(JoinConstraint::On(on))
                        | JoinOperator::Inner(JoinConstraint::On(on))
                        | JoinOperator::Left(JoinConstraint::On(on))
                        | JoinOperator::LeftOuter(JoinConstraint::On(on))
                        | JoinOperator::Right(JoinConstraint::On(on))
                        | JoinOperator::RightOuter(JoinConstraint::On(on))
                        | JoinOperator::FullOuter(JoinConstraint::On(on)) = &join.join_operator
                        {
                            walk_expr(on, f);
                        }
                    }
                }
                for e in select.selection.iter().chain(select.having.iter()) {
                    walk_expr(e, f);
                }
                if let GroupByExpr::Expressions(exprs, _) = &select.group_by {
                    for e in exprs {
                        walk_expr(e, f);
                    }
                }
            }
            SetExpr::Query(q) => walk_query(q, f),
            SetExpr::SetOperation { left, right, .. } => {
                walk_set(left, f);
                walk_set(right, f);
            }
            SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in &row.content {
                        walk_expr(e, f);
                    }
                }
            }
            _ => {}
        }
    }
    fn walk_factor(factor: &TableFactor, f: &mut dyn FnMut(Reference)) {
        match factor {
            TableFactor::Table { name, args, .. } => {
                if let Some(args) = args {
                    f(Reference::Function(object_name(name)));
                    for arg in &args.args {
                        if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg {
                            walk_expr(e, f);
                        }
                    }
                } else {
                    f(Reference::Relation(object_name(name)));
                }
            }
            TableFactor::Derived { subquery, .. } => walk_query(subquery, f),
            TableFactor::Function { name, args, .. } => {
                f(Reference::Function(object_name(name)));
                for arg in args {
                    if let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg {
                        walk_expr(e, f);
                    }
                }
            }
            TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    walk_expr(e, f);
                }
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                walk_factor(&table_with_joins.relation, f);
                for join in &table_with_joins.joins {
                    walk_factor(&join.relation, f);
                }
            }
            _ => {}
        }
    }
    #[recursive::recursive]
    fn walk_expr(e: &Expr, f: &mut dyn FnMut(Reference)) {
        match e {
            Expr::Function(function) => {
                f(Reference::Function(object_name(&function.name)));
                if let FunctionArguments::Subquery(q) = &function.args {
                    walk_query(q, f);
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => walk_query(subquery, f),
            Expr::InSubquery { subquery, .. } => walk_query(subquery, f),
            Expr::AnyOp { right, .. } | Expr::AllOp { right, .. } => {
                if let Expr::Subquery(q) = right.as_ref() {
                    walk_query(q, f);
                }
            }
            Expr::Cast { data_type, .. } => {
                let name = data_type.to_string().to_lowercase();
                if name.starts_with("reg") || name.starts_with("pg_catalog.") {
                    f(Reference::Function(vec!["pg_catalog".to_string(), name]));
                }
            }
            _ => {}
        }
        for child in children(e) {
            walk_expr(child, f);
        }
    }
    walk_query(query, f);
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    struct Fixture {
        scans: RefCell<Vec<(String, Filter)>>,
    }

    fn fixture() -> Fixture {
        Fixture {
            scans: RefCell::new(Vec::new()),
        }
    }

    fn table(name: &str) -> Option<(Output, Vec<Row>)> {
        match name {
            "t" => Some((
                vec![
                    ("id".into(), ty::INT4),
                    ("name".into(), ty::TEXT),
                    ("kind".into(), ty::CHAR),
                ],
                vec![
                    vec![Cell::Int(1), Cell::Text("a".into()), Cell::Text("r".into())],
                    vec![Cell::Int(2), Cell::Text("b".into()), Cell::Text("v".into())],
                    vec![Cell::Int(3), Cell::Null, Cell::Text("r".into())],
                ],
            )),
            "u" => Some((
                vec![("t_id".into(), ty::INT4), ("note".into(), ty::TEXT)],
                vec![
                    vec![Cell::Int(1), Cell::Text("x".into())],
                    vec![Cell::Int(1), Cell::Text("y".into())],
                ],
            )),
            "o" => Some((
                vec![
                    ("oid".into(), ty::OID),
                    ("keys".into(), ty::INT2VECTOR),
                    ("small".into(), ty::INT2),
                ],
                vec![vec![
                    Cell::Int(16384),
                    Cell::List(vec![Cell::Int(2), Cell::Int(1)]),
                    Cell::Int(32767),
                ]],
            )),
            "e" => Some((vec![("x".into(), ty::INT4)], vec![])),
            _ => None,
        }
    }

    impl Source for Fixture {
        fn relation(&self, schema: Option<&str>, name: &str) -> Option<RelationRef> {
            if schema.is_some_and(|s| s != "pg_catalog") {
                return None;
            }
            let (columns, _) = table(name)?;
            let name: &'static str = match name {
                "t" => "t",
                "u" => "u",
                "o" => "o",
                _ => "e",
            };
            Some(RelationRef {
                oid: 1,
                schema: "pg_catalog",
                name,
                columns,
            })
        }

        fn scan(&self, relation: &RelationRef, filter: &Filter) -> Result<Vec<Row>, PgError> {
            self.scans
                .borrow_mut()
                .push((relation.name.to_string(), filter.clone()));
            // A scan returns only the rows its filter wants, so that a filter that wants too
            // little loses rows.
            let Some((columns, rows)) = table(relation.name) else {
                return Ok(vec![]);
            };
            Ok(rows
                .into_iter()
                .filter(|row| {
                    filter.columns.iter().all(|(i, values)| {
                        let t = columns[*i].1;
                        join_key(&row[*i], t).is_some_and(|k| {
                            values.iter().any(|v| join_key(v, t).as_ref() == Some(&k))
                        })
                    })
                })
                .collect())
        }

        fn function_type(&self, name: &str, _args: &[Ty]) -> Option<Ty> {
            (name == "answer").then_some(ty::INT4)
        }

        fn call(&self, name: &str, _args: &[Cell], _types: &[Ty]) -> Result<Cell, PgError> {
            match name {
                "answer" => Ok(Cell::Int(42)),
                _ => Err(undefined_function(name)),
            }
        }

        fn reg_in(&self, _t: Ty, name: &str) -> Result<i64, PgError> {
            match name {
                "t" => Ok(16384),
                _ => Err(PgError::new(code::UNDEFINED_TABLE, "no")),
            }
        }

        fn reg_out(&self, _t: Ty, oid: i64) -> String {
            if oid == 16384 {
                "t".to_string()
            } else {
                oid.to_string()
            }
        }

        fn check(&self) -> Result<(), PgError> {
            Ok(())
        }
    }

    fn try_rows(sql: &str, params: &[Cell]) -> Result<Vec<Vec<Cell>>, PgError> {
        let query = parse(sql)?;
        let source = fixture();
        let bound = bind(&query, &source, &[])?.unwrap();
        run(&query, &bound, &source, params)
    }

    fn rows(sql: &str, params: &[Cell]) -> Vec<Vec<Cell>> {
        try_rows(sql, params).unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    }

    fn error(sql: &str) -> &'static str {
        match try_rows(sql, &[]) {
            Ok(rows) => panic!("{sql} returned {rows:?}"),
            Err(e) => e.code,
        }
    }

    fn types(sql: &str) -> Vec<Ty> {
        let query = parse(sql).unwrap();
        bind(&query, &fixture(), &[])
            .unwrap()
            .unwrap()
            .columns
            .iter()
            .map(|(_, t)| *t)
            .collect()
    }

    fn text(value: &str) -> Cell {
        Cell::Text(value.to_string())
    }

    #[test]
    fn joins_filters_and_orders() {
        assert_eq!(
            rows(
                "SELECT t.name, u.note FROM t LEFT JOIN u ON u.t_id = t.id \
                 WHERE t.kind = 'r' ORDER BY t.id DESC, 2",
                &[]
            ),
            vec![
                vec![Cell::Null, Cell::Null],
                vec![text("a"), text("x")],
                vec![text("a"), text("y")],
            ]
        );
    }

    #[test]
    fn correlated_subqueries_and_aggregates() {
        assert_eq!(
            rows(
                "SELECT id, (SELECT count(*) FROM u WHERE u.t_id = t.id) AS notes, \
                 EXISTS (SELECT 1 FROM u WHERE t_id = t.id) FROM t ORDER BY id",
                &[]
            ),
            vec![
                vec![Cell::Int(1), Cell::Int(2), Cell::Bool(true)],
                vec![Cell::Int(2), Cell::Int(0), Cell::Bool(false)],
                vec![Cell::Int(3), Cell::Int(0), Cell::Bool(false)],
            ]
        );
        assert_eq!(
            rows(
                "SELECT kind, count(*), string_agg(name, ',' ORDER BY name) FROM t GROUP BY kind ORDER BY 1",
                &[]
            ),
            vec![
                vec![text("r"), Cell::Int(2), text("a")],
                vec![text("v"), Cell::Int(1), text("b")],
            ]
        );
        assert_eq!(
            rows("SELECT count(*) FROM t WHERE false", &[]),
            vec![vec![Cell::Int(0)]]
        );
    }

    #[test]
    fn postgresql_operators_and_parameters() {
        let query = parse("SELECT name FROM t WHERE id = $1 AND name OPERATOR(pg_catalog.~) '^a' COLLATE pg_catalog.default").unwrap();
        let source = fixture();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        let table = run(&query, &bound, &source, &[Cell::Int(1)]).unwrap();
        assert_eq!(table, vec![vec![text("a")]]);
        assert_eq!(bound.params, vec![ty::INT4]);
        assert_eq!(
            rows(
                "SELECT 1 = ANY(ARRAY[1, 2]), 'x' IN ('a', 'x'), answer(), 'ab' LIKE 'a%'",
                &[]
            ),
            vec![vec![
                Cell::Bool(true),
                Cell::Bool(true),
                Cell::Int(42),
                Cell::Bool(true)
            ]]
        );
        assert_eq!(
            rows("SELECT id::text || '!' FROM t WHERE kind IN ('v')", &[]),
            vec![vec![text("2!")]]
        );
    }

    #[test]
    fn unknown_tables_and_columns_fail_as_postgresql() {
        let source = fixture();
        assert!(
            bind(&parse("SELECT * FROM nope").unwrap(), &source, &[])
                .unwrap()
                .is_none()
        );
        let error = bind(
            &parse("SELECT * FROM pg_catalog.nope").unwrap(),
            &source,
            &[],
        )
        .err()
        .unwrap();
        assert_eq!(error.code, code::UNDEFINED_TABLE);
        let error = bind(&parse("SELECT nope FROM t").unwrap(), &source, &[])
            .err()
            .unwrap();
        assert_eq!(error.code, code::UNDEFINED_COLUMN);
    }

    #[test]
    fn types_are_bound_without_rows() {
        // A function's own type, not one guessed from a value.
        assert_eq!(types("SELECT answer() FROM e"), vec![ty::INT4]);
        assert_eq!(types("SELECT array_agg(oid) FROM o"), vec![ty::OID_ARRAY]);
        assert_eq!(types("SELECT array_agg(x) FROM e"), vec![ty::INT4_ARRAY]);
        assert_eq!(
            types("SELECT max(id), count(*), sum(id) FROM t"),
            vec![ty::INT4, ty::INT8, ty::INT8]
        );
        assert_eq!(types("SELECT x FROM e WHERE x = 1"), vec![ty::INT4]);
        assert_eq!(
            types("SELECT CASE WHEN true THEN 1 ELSE 2.5 END"),
            vec![ty::NUMERIC]
        );
        assert_eq!(types("SELECT 'x', NULL"), vec![ty::TEXT, ty::TEXT]);
        // A parameter takes the type it is compared with.
        let query = parse("SELECT 1 FROM o WHERE oid = $1 AND small = $2").unwrap();
        let bound = bind(&query, &fixture(), &[]).unwrap().unwrap();
        assert_eq!(bound.params, vec![ty::OID, ty::INT2]);
        // A parameter of a name of an object is sent as text, and read as the object's OID.
        let query = parse("SELECT oid FROM o WHERE oid = CAST($1 AS regclass)").unwrap();
        let bound = bind(&query, &fixture(), &[]).unwrap().unwrap();
        assert_eq!(bound.params, vec![ty::TEXT]);
        assert_eq!(
            rows("SELECT CAST($1 AS regclass)::oid", &[text("t")]),
            vec![vec![Cell::Int(16384)]]
        );
        // Values of an OID array are not narrowed.
        assert_eq!(
            rows("SELECT array_agg(oid) FROM o", &[]),
            vec![vec![Cell::List(vec![Cell::Int(16384)])]]
        );
    }

    #[test]
    fn unsupported_sql_is_rejected_rather_than_answered() {
        for sql in [
            "SELECT name INTO TEMP copy FROM t",
            "SELECT name FROM t FOR UPDATE",
            "SELECT name FROM t FETCH FIRST 1 ROW WITH TIES",
            "SELECT sum(id) OVER (ORDER BY id) FROM t",
            "SELECT row_number() OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        ] {
            assert_eq!(error(sql), code::FEATURE_NOT_SUPPORTED, "{sql}");
        }
        assert_eq!(
            rows("SELECT id FROM t ORDER BY id FETCH FIRST 1 ROW ONLY", &[]),
            vec![vec![Cell::Int(1)]]
        );
    }

    #[test]
    fn sql_is_validated_independently_of_rows() {
        // A column of an empty table that does not exist.
        assert_eq!(error("SELECT nope FROM e"), code::UNDEFINED_COLUMN);
        // A column that is neither grouped nor aggregated.
        assert_eq!(error("SELECT name, count(*) FROM t"), "42803");
        assert_eq!(error("SELECT kind, name FROM t GROUP BY kind"), "42803");
        // A scalar subquery of two columns.
        assert_eq!(
            error("SELECT (SELECT id, name FROM t LIMIT 1)"),
            code::SYNTAX_ERROR
        );
        assert_eq!(
            error("SELECT 1 IN (SELECT id, name FROM t)"),
            code::SYNTAX_ERROR
        );
        // As PostgreSQL, a subquery that no row reaches is not evaluated.
        assert!(
            rows(
                "SELECT x FROM e, t WHERE id = 1 AND x = (SELECT 1 FROM t)",
                &[]
            )
            .is_empty()
        );
        assert_eq!(
            error("SELECT id FROM t WHERE id = (SELECT id FROM t)"),
            "21000"
        );
    }

    #[test]
    fn three_valued_logic_and_short_circuits() {
        assert_eq!(
            rows(
                "SELECT 1 NOT IN (SELECT NULL::integer), 1 IN (SELECT NULL::integer), 2 NOT IN (SELECT id FROM t)",
                &[]
            ),
            vec![vec![Cell::Null, Cell::Null, Cell::Bool(false)]]
        );
        assert_eq!(
            rows("SELECT COALESCE(1, 1/0)", &[]),
            vec![vec![Cell::Int(1)]]
        );
        assert_eq!(
            rows("SELECT CASE WHEN true THEN 1 ELSE 1/0 END", &[]),
            vec![vec![Cell::Int(1)]]
        );
        assert_eq!(error("SELECT 1/0"), code::DIVISION_BY_ZERO);
        assert_eq!(
            rows(
                "SELECT 'a_c' LIKE 'a!_c' ESCAPE '!', 'abc' LIKE 'a!_c' ESCAPE '!', 'a%' LIKE 'a\\%'",
                &[]
            ),
            vec![vec![Cell::Bool(true), Cell::Bool(false), Cell::Bool(true)]]
        );
    }

    #[test]
    fn bitwise_operators_are_postgresqls() {
        assert_eq!(
            rows(
                "SELECT 5 & 3, 5 | 3, 5 # 3, 1 << 4, 256 >> 4, small & 1, small << 1 FROM o",
                &[]
            ),
            vec![vec![
                Cell::Int(1),
                Cell::Int(7),
                Cell::Int(6),
                Cell::Int(16),
                Cell::Int(16),
                Cell::Int(1),
                Cell::Int(-2)
            ]]
        );
        assert_eq!(
            types("SELECT small & 1, small << 1 FROM o"),
            vec![ty::INT4, ty::INT2]
        );
        assert_eq!(error("SELECT oid & 1 FROM o"), code::UNDEFINED_FUNCTION);
    }

    #[test]
    fn arithmetic_is_checked() {
        assert_eq!(
            error("SELECT 2147483647 + 1"),
            code::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            error("SELECT (-9223372036854775807 - 1) / -1"),
            code::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            error("SELECT small + small FROM o"),
            code::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            rows("SELECT 2147483647::int8 + 1", &[]),
            vec![vec![Cell::Int(2147483648)]]
        );
    }

    #[test]
    fn set_returning_and_window_functions() {
        assert_eq!(
            rows(
                "SELECT s.r, (ARRAY['a','b','c'])[s.r] FROM generate_series(1, 3) AS s(r) WHERE s.r > 1",
                &[]
            ),
            vec![vec![Cell::Int(2), text("b")], vec![Cell::Int(3), text("c")]]
        );
        assert_eq!(
            rows(
                "SELECT k, n FROM o, unnest(o.keys) WITH ORDINALITY AS u(k, n) ORDER BY n",
                &[]
            ),
            vec![
                vec![Cell::Int(2), Cell::Int(1)],
                vec![Cell::Int(1), Cell::Int(2)]
            ]
        );
        assert_eq!(
            rows(
                "SELECT unnest(keys), generate_subscripts(keys, 1), keys[0] FROM o",
                &[]
            ),
            vec![
                vec![Cell::Int(2), Cell::Int(0), Cell::Int(2)],
                vec![Cell::Int(1), Cell::Int(1), Cell::Int(2)],
            ]
        );
        assert_eq!(
            rows(
                "SELECT (information_schema._pg_expandarray(keys)).n, (information_schema._pg_expandarray(keys)).x FROM o",
                &[]
            ),
            vec![
                vec![Cell::Int(1), Cell::Int(2)],
                vec![Cell::Int(2), Cell::Int(1)]
            ]
        );
        assert_eq!(
            rows(
                "SELECT note, row_number() OVER (PARTITION BY t_id ORDER BY note DESC) AS n FROM u ORDER BY n",
                &[]
            ),
            vec![vec![text("y"), Cell::Int(1)], vec![text("x"), Cell::Int(2)]]
        );
        assert_eq!(
            rows(
                "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT sum(n) FROM r",
                &[]
            ),
            vec![vec![Cell::Int(10)]]
        );
    }

    #[test]
    fn scans_are_read_with_the_predicates_that_select_from_them() {
        let source = fixture();
        let query = parse(
            "SELECT u.note FROM t JOIN u ON u.t_id = t.id WHERE t.name = 'a' AND t.kind IN ('r', 'v')",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        let result = run(&query, &bound, &source, &[]).unwrap();
        assert_eq!(result.len(), 2);
        let scans = source.scans.borrow();
        assert_eq!(scans[0].0, "t");
        assert_eq!(scans[0].1.values(1), Some(&[text("a")][..]));
        assert_eq!(scans[0].1.values(2), Some(&[text("r"), text("v")][..]));
        // The join reads `u` with the keys of the rows of `t`.
        assert_eq!(scans[1].0, "u");
        assert_eq!(scans[1].1.values(0), Some(&[Cell::Int(1)][..]));
    }

    #[test]
    fn relations_joined_to_no_rows_are_not_read() {
        let source = fixture();
        let query = parse(
            "SELECT u.note FROM t, u, t AS t2 WHERE t.name = 'none' AND u.t_id = t.id AND t2.id = u.t_id",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert!(run(&query, &bound, &source, &[]).unwrap().is_empty());
        let scans = source.scans.borrow();
        assert_eq!(scans.len(), 1, "{scans:?}");
        assert_eq!(scans[0].0, "t");
    }

    #[test]
    fn arrays_parse_as_postgresql_writes_them() {
        assert_eq!(
            parse_array("{a,\"b c\",NULL,\"x\\\"y\"}").unwrap(),
            vec![text("a"), text("b c"), Cell::Null, text("x\"y")]
        );
        assert_eq!(
            rows("SELECT '{1,2}'::int4[], ARRAY['a b']::text[]::text", &[]),
            vec![vec![
                Cell::List(vec![Cell::Int(1), Cell::Int(2)]),
                text("{\"a b\"}")
            ]]
        );
    }

    #[test]
    fn numeric_is_exact() {
        let num = |v: &str| Cell::Numeric(Dec::parse(v).unwrap());
        assert_eq!(
            rows(
                "SELECT 0.1::numeric + 0.2::numeric = 0.3::numeric, 0.1 + 0.2, \
                 9007199254740993.0 = 9007199254740992.0, 1.0 / 3, avg(x), round(2.5), \
                 round(-2.5), round(1234.5678, -2), trunc(1.29, 1), 7.5 % 2, sum(x) \
                 FROM (VALUES (1), (2)) v(x)",
                &[]
            ),
            vec![vec![
                Cell::Bool(true),
                num("0.3"),
                Cell::Bool(false),
                num("0.33333333333333333333"),
                num("1.5000000000000000"),
                num("3"),
                num("-3"),
                num("1200"),
                num("1.2"),
                num("1.5"),
                Cell::Int(3),
            ]]
        );
        assert_eq!(num("0.30").to_text().unwrap(), "0.30");
        assert_eq!(error("SELECT 1.0 / 0"), code::DIVISION_BY_ZERO);
        assert_eq!(
            error("SELECT 99999999999999999999999999999999999999.0 * 10"),
            code::NUMERIC_VALUE_OUT_OF_RANGE
        );
    }

    #[test]
    fn format_writes_strings_identifiers_and_literals() {
        assert_eq!(
            rows(
                "SELECT format('%s|%I|%L|%%|%2$s|%-5s|', 'a b', 'Ab', E'o''k\\\\', 'x'), \
                 format('%L', NULL), format('%I.%I', 'public', 'My T'), format('\"%s\".\"%s\"', 'a', 'b'), \
                 format('%s', NULL), format(NULL), format('%3s|', 'a'), format('%s %s', 1, true)",
                &[]
            ),
            vec![vec![
                text("a b|\"Ab\"|E'o''k\\\\'|%|Ab|o'k\\ |"),
                text("NULL"),
                text("public.\"My T\""),
                text("\"a\".\"b\""),
                text(""),
                Cell::Null,
                text("  a|"),
                text("1 t"),
            ]]
        );
        assert_eq!(
            error("SELECT format('%s %s', 'a')"),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(error("SELECT format('%I', NULL)"), "22004");
        assert_eq!(
            error("SELECT format('%x', 1)"),
            code::INVALID_PARAMETER_VALUE
        );
        // Metabase's columns of a table.
        assert_eq!(
            rows(
                "SELECT FORMAT('%s', t.name) AS a, FORMAT('\"%s\".\"%s\"', 'public', t.name) AS b \
                 FROM t WHERE t.id = 1",
                &[]
            ),
            vec![vec![text("a"), text("\"public\".\"a\"")]]
        );
    }

    #[test]
    fn parse_ident_splits_qualified_names() {
        assert_eq!(
            rows(
                "SELECT parse_ident('  \"SomeSchema\" . someTable '), parse_ident('a.b c', false)",
                &[]
            ),
            vec![vec![
                Cell::List(vec![text("SomeSchema"), text("sometable")]),
                Cell::List(vec![text("a"), text("b")]),
            ]]
        );
        assert_eq!(
            error("SELECT parse_ident('a.')"),
            code::INVALID_PARAMETER_VALUE
        );
        assert_eq!(
            error("SELECT parse_ident('a b')"),
            code::INVALID_PARAMETER_VALUE
        );
    }

    #[test]
    fn functions_of_one_value_are_relations_of_one_row() {
        // Grafana's schemas of the search path.
        assert_eq!(
            rows(
                "SELECT CASE WHEN trim(s[i]) = '\"$user\"' THEN 'me' ELSE trim(s[i]) END \
                 FROM generate_series(array_lower(string_to_array('\"$user\", public', ','), 1), \
                 array_upper(string_to_array('\"$user\", public', ','), 1)) AS i, \
                 string_to_array('\"$user\", public', ',') s ORDER BY 1",
                &[]
            ),
            vec![vec![text("me")], vec![text("public")]]
        );
        assert_eq!(
            rows("SELECT x, y.y FROM lower('AB') x, lower('C') y", &[]),
            vec![vec![text("ab"), text("c")]]
        );
        assert_eq!(
            rows("SELECT * FROM answer()", &[]),
            vec![vec![Cell::Int(42)]]
        );
        assert_eq!(error("SELECT * FROM nope()"), code::UNDEFINED_FUNCTION);
        assert_eq!(
            error("SELECT pg_advisory_lock(1)"),
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(
            error("SELECT pg_try_advisory_xact_lock(1, 2)"),
            code::FEATURE_NOT_SUPPORTED
        );
        assert_eq!(error("SELECT * FROM count(1)"), "42803");
    }

    #[test]
    fn incompatible_types_and_signatures_are_errors() {
        assert_eq!(
            error("SELECT true UNION ALL SELECT 'x'::text"),
            code::DATATYPE_MISMATCH
        );
        assert_eq!(error("SELECT true = 123"), code::UNDEFINED_FUNCTION);
        assert_eq!(error("SELECT lower(1, 2)"), code::UNDEFINED_FUNCTION);
        assert_eq!(error("SELECT lower(1)"), code::UNDEFINED_FUNCTION);
        assert_eq!(error("SELECT left('abc')"), code::UNDEFINED_FUNCTION);
        assert_eq!(
            error("SELECT CASE WHEN true THEN 1 ELSE 'x'::text END"),
            code::DATATYPE_MISMATCH
        );
        assert_eq!(error("SELECT 1 IN ('a'::text)"), code::UNDEFINED_FUNCTION);
        // Untyped literals and nulls take the type of the other branch, and each branch's
        // values are of the result's type.
        assert_eq!(
            types("SELECT NULL UNION ALL SELECT id FROM t"),
            vec![ty::INT4]
        );
        assert_eq!(
            rows("SELECT 1 UNION ALL SELECT 2.5 UNION ALL SELECT NULL", &[]),
            vec![
                vec![Cell::Numeric(Dec::from_int(1))],
                vec![Cell::Numeric(Dec::parse("2.5").unwrap())],
                vec![Cell::Null],
            ]
        );
        assert_eq!(
            rows("SELECT 'a' UNION SELECT name FROM t WHERE id = 1", &[]),
            vec![vec![text("a")]]
        );
    }

    #[test]
    fn limits_are_integers_or_errors() {
        assert_eq!(
            rows("SELECT id FROM t ORDER BY id LIMIT 3 / 2", &[]).len(),
            1
        );
        assert_eq!(rows("SELECT id FROM t LIMIT NULL", &[]).len(), 3);
        assert_eq!(
            error("SELECT id FROM t LIMIT 'not an integer'"),
            code::INVALID_TEXT_REPRESENTATION
        );
    }

    #[test]
    fn distinct_on_keeps_the_first_row_of_each_value() {
        assert_eq!(
            rows(
                "SELECT DISTINCT ON (kind) kind, id FROM t ORDER BY kind, id DESC",
                &[]
            ),
            vec![vec![text("r"), Cell::Int(3)], vec![text("v"), Cell::Int(2)]]
        );
        assert_eq!(
            rows("SELECT DISTINCT ON (1) kind FROM t ORDER BY 1", &[]),
            vec![vec![text("r")], vec![text("v")]]
        );
        assert_eq!(
            error("SELECT DISTINCT ON (kind) kind, id FROM t ORDER BY id"),
            "42P10"
        );
    }

    #[test]
    fn windows_read_the_groups_having_keeps() {
        assert_eq!(
            rows(
                "SELECT k, row_number() OVER (ORDER BY k) FROM (VALUES (1), (2)) v(k) \
                 GROUP BY k HAVING k > 1",
                &[]
            ),
            vec![vec![Cell::Int(2), Cell::Int(1)]]
        );
        assert_eq!(
            rows(
                "SELECT k, sum(count(*)) OVER () FROM (VALUES (1), (2), (3)) v(k) GROUP BY k ORDER BY k",
                &[]
            ),
            vec![
                vec![Cell::Int(1), Cell::Int(3)],
                vec![Cell::Int(2), Cell::Int(3)],
                vec![Cell::Int(3), Cell::Int(3)],
            ]
        );
    }

    #[test]
    fn full_joins_using_merge_their_keys() {
        assert_eq!(
            rows(
                "SELECT k, a.k, b.k FROM (VALUES (1)) a(k) FULL JOIN (VALUES (2)) b(k) USING (k) \
                 ORDER BY 1",
                &[]
            ),
            vec![
                vec![Cell::Int(1), Cell::Int(1), Cell::Null],
                vec![Cell::Int(2), Cell::Null, Cell::Int(2)],
            ]
        );
        assert_eq!(
            rows(
                "SELECT * FROM (VALUES (1)) a(k) RIGHT JOIN (VALUES (2)) b(k) USING (k)",
                &[]
            ),
            vec![vec![Cell::Int(2)]]
        );
    }

    #[test]
    fn exists_does_not_evaluate_its_select_list() {
        assert_eq!(
            rows(
                "SELECT EXISTS (SELECT 1 / 0 FROM t), EXISTS (SELECT 1 FROM e)",
                &[]
            ),
            vec![vec![Cell::Bool(true), Cell::Bool(false)]]
        );
    }

    #[test]
    fn a_value_named_twice_is_read_once() {
        assert_eq!(rows("SELECT id FROM t WHERE id IN (1, 1)", &[]).len(), 1);
        let query = parse("SELECT id FROM t WHERE id IN (1, 1, 2)").unwrap();
        let source = fixture();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        run(&query, &bound, &source, &[]).unwrap();
        assert_eq!(
            source.scans.borrow()[0].1.values(0).unwrap(),
            &[Cell::Int(1), Cell::Int(2)]
        );
    }

    #[test]
    fn long_chains_of_operators_are_evaluated_or_refused_before_they_are_built() {
        let chain = |n: usize| format!("SELECT {}1 FROM t WHERE id = 1", "1+".repeat(n));
        assert_eq!(rows(&chain(1500), &[]), vec![vec![Cell::Int(1501)]]);
        assert_eq!(error(&chain(100_000)), "54001");
        let any = |n: usize| {
            format!(
                "SELECT count(*) FROM t WHERE {}",
                vec!["id = 1"; n].join(" OR ")
            )
        };
        assert_eq!(rows(&any(600), &[]), vec![vec![Cell::Int(1)]]);
        let unions = |n: usize| vec!["SELECT id FROM t"; n].join(" UNION ALL ");
        assert_eq!(
            rows(&format!("SELECT count(*) FROM ({}) u", unions(500)), &[]).len(),
            1
        );
        assert_eq!(error(&unions(5000)), "54001");
    }

    #[test]
    fn conditions_on_the_nullable_side_of_outer_joins_filter_after_the_join() {
        assert_eq!(
            rows(
                "SELECT t.id FROM t LEFT JOIN u ON u.t_id = t.id WHERE u.note IS NULL ORDER BY 1",
                &[]
            ),
            vec![vec![Cell::Int(2)], vec![Cell::Int(3)]]
        );
        assert_eq!(
            rows(
                "SELECT t.id, u.note FROM t LEFT JOIN u ON u.t_id = t.id WHERE u.note = 'x'",
                &[]
            ),
            vec![vec![Cell::Int(1), text("x")]]
        );
        assert_eq!(
            rows(
                "SELECT count(*) FROM t JOIN u ON u.t_id = t.id WHERE u.t_id IN (1, 1)",
                &[]
            ),
            vec![vec![Cell::Int(2)]]
        );
        assert_eq!(
            rows(
                "SELECT count(*) FROM u RIGHT JOIN t ON u.t_id = t.id WHERE t.id IN (1, 2, 2)",
                &[]
            ),
            vec![vec![Cell::Int(3)]]
        );
    }

    #[test]
    fn a_side_that_a_join_keeps_is_not_read_by_the_keys_of_the_other() {
        // No row of `l` matches, so every row of `t` is kept, with `l.name` null: the
        // condition is true of the row of `t` named `a`, which a scan of `t` by the names of
        // `l` would have lost.
        assert_eq!(
            rows(
                "SELECT r.id FROM (VALUES ('zz')) l(name) RIGHT JOIN t r ON r.name = l.name \
                 WHERE r.name = coalesce(l.name, 'a')",
                &[]
            ),
            vec![vec![Cell::Int(1)]]
        );
        assert_eq!(
            rows(
                "SELECT r.id FROM (VALUES ('zz')) l(name) FULL JOIN t r ON r.name = l.name \
                 WHERE r.name = coalesce(l.name, 'b')",
                &[]
            ),
            vec![vec![Cell::Int(2)]]
        );
        // A column of the other side is null in the rows the join keeps, so it still selects.
        let source = fixture();
        let query = parse(
            "SELECT r.id FROM (VALUES ('a')) l(name) RIGHT JOIN t r ON true WHERE r.name = l.name",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![Cell::Int(1)]]
        );
        let scans = source.scans.borrow();
        assert_eq!(scans[0].1.values(1), Some(&[text("a")][..]));
    }

    #[test]
    fn outer_joins_read_their_factors_with_what_selects_them() {
        // The condition of the `WHERE` clause on the first factor is applied before the next is
        // read, so that it is read with the keys of the rows kept.
        let source = fixture();
        let query = parse(
            "SELECT u.note, t.name FROM (VALUES (1, 'a'), (2, 'b')) v(id, name) \
             JOIN u ON u.t_id = v.id LEFT JOIN t ON t.id = u.t_id WHERE v.name = 'a' ORDER BY 1",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![text("x"), text("a")], vec![text("y"), text("a")]]
        );
        let scans = source.scans.borrow();
        assert_eq!(scans[0].0, "u");
        assert_eq!(scans[0].1.values(0), Some(&[Cell::Int(1)][..]));
        drop(scans);
        // A factor that an inner join selects by a constant is read first, and selects the
        // factors before it, as SQLAlchemy's columns of a schema join `pg_namespace` last.
        let source = fixture();
        let query = parse(
            "SELECT t.id, u.note FROM t LEFT JOIN u ON u.t_id = t.id \
             JOIN t AS t2 ON t2.id = t.id WHERE t2.name = 'b'",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![Cell::Int(2), Cell::Null]]
        );
        let scans = source.scans.borrow();
        assert_eq!(scans[0].0, "t");
        assert_eq!(scans[0].1.values(1), Some(&[text("b")][..]));
        assert_eq!(scans[1].0, "t");
        assert_eq!(scans[1].1.values(0), Some(&[Cell::Int(2)][..]));
        drop(scans);
        // Not past a later join that keeps the rows of its side that match none.
        assert_eq!(
            rows(
                "SELECT t.id, t2.id FROM t JOIN t AS t2 ON t2.id = t.id \
                 RIGHT JOIN (VALUES (9)) w(id) ON true WHERE t2.name IS NULL",
                &[]
            ),
            vec![vec![Cell::Int(3), Cell::Int(3)]]
        );
    }

    #[test]
    fn a_factor_that_constants_select_selects_the_one_read_first() {
        let source = fixture();
        let query = parse(
            "SELECT t.id FROM t JOIN t AS t2 ON t2.id = t.id \
             WHERE t.name IN ('a', 'b') AND t2.kind = 'v'",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![Cell::Int(2)]]
        );
        let scans = source.scans.borrow();
        assert_eq!(scans.len(), 2, "{scans:?}");
        assert_eq!(scans[0].1.values(2), Some(&[text("v")][..]));
        assert_eq!(scans[1].1.values(0), Some(&[Cell::Int(2)][..]));
        assert_eq!(scans[1].1.values(1), Some(&[text("a"), text("b")][..]));
    }

    #[test]
    fn a_subquery_is_read_with_the_keys_it_is_joined_on() {
        // Metabase's primary keys, a subquery of no schema joined to the columns of one.
        let source = fixture();
        let query = parse(
            "SELECT t.id, d.note FROM t LEFT JOIN (SELECT u.t_id, u.note FROM u) d \
             ON d.t_id = t.id WHERE t.name = 'a' ORDER BY 2",
        )
        .unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![Cell::Int(1), text("x")], vec![Cell::Int(1), text("y")]]
        );
        let scans = source.scans.borrow();
        assert_eq!(scans[1].0, "u");
        assert_eq!(scans[1].1.values(0), Some(&[Cell::Int(1)][..]));
        drop(scans);
        // Not a subquery whose rows depend on the others it reads: a limit, `DISTINCT ON`, a
        // grouping.
        for sql in [
            "SELECT t.id, d.note FROM t JOIN (SELECT u.t_id, u.note FROM u ORDER BY 2 DESC \
             LIMIT 1) d ON d.t_id = t.id",
            "SELECT t.id, d.note FROM t JOIN (SELECT DISTINCT ON (u.note > '') u.t_id, u.note \
             FROM u ORDER BY u.note > '', u.note DESC) d ON d.t_id = t.id",
            "SELECT t.id, d.note FROM t JOIN (SELECT u.t_id, max(u.note) AS note FROM u \
             GROUP BY 1) d ON d.t_id = t.id",
        ] {
            let source = fixture();
            let query = parse(sql).unwrap();
            let bound = bind(&query, &source, &[]).unwrap().unwrap();
            assert_eq!(
                run(&query, &bound, &source, &[]).unwrap(),
                vec![vec![Cell::Int(1), text("y")]],
                "{sql}"
            );
        }
    }

    #[test]
    fn rows_hold_only_the_columns_a_query_can_name() {
        let width = |sql: &str| {
            let query = parse(sql).unwrap();
            let bound = bind(&query, &fixture(), &[]).unwrap().unwrap();
            bound.layouts.values().map(|l| l.len()).max().unwrap()
        };
        // `id` and `kind`, and `tableoid`.
        assert_eq!(width("SELECT id FROM t WHERE kind = 'r'"), 3);
        assert_eq!(width("SELECT * FROM t"), 4);
        assert_eq!(width("SELECT x.* FROM t x"), 4);
        assert_eq!(width("SELECT a FROM t AS x(a, b)"), 4);
        // Declaring an alias, even one declared twice, is not a use of the whole row.
        assert_eq!(
            width("SELECT * FROM (SELECT c.id FROM t c WHERE c.kind = 'r') c"),
            3
        );
        assert_eq!(width("SELECT t.id FROM t WHERE t.kind = 'r'"), 3);
        assert_eq!(
            rows("SELECT id FROM t WHERE kind = 'r' ORDER BY 1", &[]),
            vec![vec![Cell::Int(1)], vec![Cell::Int(3)]]
        );
        assert_eq!(
            rows(
                "SELECT x.name, (SELECT count(*) FROM u WHERE u.t_id = x.id) FROM t x \
                 WHERE x.kind = 'r' ORDER BY 1",
                &[]
            ),
            vec![
                vec![text("a"), Cell::Int(2)],
                vec![Cell::Null, Cell::Int(0)]
            ]
        );
        // A filter is of the relation's columns, whatever the query holds of them.
        let source = fixture();
        let query = parse("SELECT id FROM t WHERE kind = 'v'").unwrap();
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        assert_eq!(
            run(&query, &bound, &source, &[]).unwrap(),
            vec![vec![Cell::Int(2)]]
        );
        assert_eq!(source.scans.borrow()[0].1.values(2), Some(&[text("v")][..]));
    }

    #[test]
    fn relations_joined_onto_rows_are_read_as_their_own_columns() {
        assert_eq!(
            rows(
                "SELECT x.id, u.note, y.name FROM t x JOIN u ON u.t_id = x.id \
                 JOIN t y ON y.id = u.t_id ORDER BY 2",
                &[]
            ),
            vec![
                vec![Cell::Int(1), text("x"), text("a")],
                vec![Cell::Int(1), text("y"), text("a")],
            ]
        );
        assert_eq!(
            rows(
                "SELECT t.id, u.note FROM u RIGHT JOIN t ON u.t_id = t.id ORDER BY 1, 2",
                &[]
            ),
            vec![
                vec![Cell::Int(1), text("x")],
                vec![Cell::Int(1), text("y")],
                vec![Cell::Int(2), Cell::Null],
                vec![Cell::Int(3), Cell::Null],
            ]
        );
        assert_eq!(
            rows(
                "SELECT u.note, t.id, t.kind FROM u FULL JOIN t ON u.t_id = t.id \
                 AND t.kind = 'v' ORDER BY 1, 2",
                &[]
            ),
            vec![
                vec![text("x"), Cell::Null, Cell::Null],
                vec![text("y"), Cell::Null, Cell::Null],
                vec![Cell::Null, Cell::Int(1), text("r")],
                vec![Cell::Null, Cell::Int(2), text("v")],
                vec![Cell::Null, Cell::Int(3), text("r")],
            ]
        );
    }

    #[test]
    fn the_budget_counts_what_a_query_holds_not_what_it_made() {
        // Each level of the query holds its rows only until the next has made its own.
        assert_eq!(
            rows(
                "SELECT count(*) FROM (SELECT a FROM (SELECT a FROM (SELECT a FROM \
                 (SELECT a FROM (SELECT a FROM (SELECT a FROM (SELECT a FROM \
                 generate_series(1, 600000) a) x1) x2) x3) x4) x5) x6) x7",
                &[]
            ),
            vec![vec![Cell::Int(600_000)]]
        );
        // What it holds at once is still bounded.
        assert_eq!(
            error("SELECT count(*) FROM generate_series(1, 2000) a, generate_series(1, 2000) b"),
            "54000"
        );
    }

    #[test]
    fn a_sort_stops_when_the_query_is_canceled() {
        struct Canceled;
        impl Source for Canceled {
            fn relation(&self, _: Option<&str>, _: &str) -> Option<RelationRef> {
                None
            }
            fn scan(&self, _: &RelationRef, _: &Filter) -> Result<Vec<Row>, PgError> {
                Ok(vec![])
            }
            fn function_type(&self, _: &str, _: &[Ty]) -> Option<Ty> {
                None
            }
            fn call(&self, name: &str, _: &[Cell], _: &[Ty]) -> Result<Cell, PgError> {
                Err(undefined_function(name))
            }
            fn reg_in(&self, _: Ty, _: &str) -> Result<i64, PgError> {
                Err(PgError::new(code::UNDEFINED_TABLE, "no"))
            }
            fn reg_out(&self, _: Ty, oid: i64) -> String {
                oid.to_string()
            }
            fn check(&self) -> Result<(), PgError> {
                Err(PgError::canceled())
            }
        }
        let query = parse("SELECT 1").unwrap();
        let source = Canceled;
        let bound = bind(&query, &source, &[]).unwrap().unwrap();
        let eval = Eval {
            source: &source,
            bound: &bound,
            params: &[],
            ctes: RefCell::new(HashMap::new()),
            windows: RefCell::new(HashMap::new()),
            srf: RefCell::new(HashMap::new()),
            pushed: RefCell::new(HashMap::new()),
            patterns: RefCell::new(HashMap::new()),
            ticks: Counter::new(0),
            bytes: Counter::new(0),
        };
        let comparisons = Counter::new(0usize);
        let mut items: Vec<u64> = (0..200_000u64).rev().collect();
        let error = eval
            .sort(&mut items, |a, b| {
                comparisons.set(comparisons.get() + 1);
                a.cmp(b)
            })
            .unwrap_err();
        assert_eq!(error.code, code::QUERY_CANCELED);
        assert!(comparisons.get() < 1024, "{}", comparisons.get());
        // A sort that is not stopped is stable.
        let mut pairs = vec![(2, 'a'), (1, 'b'), (2, 'c'), (1, 'd'), (0, 'e')];
        let fixture = fixture();
        let eval = Eval {
            source: &fixture,
            ..eval
        };
        eval.sort(&mut pairs, |a, b| a.0.cmp(&b.0)).unwrap();
        assert_eq!(
            pairs,
            vec![(0, 'e'), (1, 'b'), (1, 'd'), (2, 'a'), (2, 'c')]
        );
    }

    #[test]
    fn numeric_precision_and_division_are_checked_before_they_overflow() {
        let num = |v: &str| Cell::Numeric(Dec::parse(v).unwrap());
        assert_eq!(
            rows(
                "SELECT 12345678901234567890::numeric / 12345678901234567890::numeric, \
                 99999999999999999999::numeric / 3, -7::numeric / 0.000003",
                &[]
            ),
            vec![vec![
                num("1.00000000000000000000"),
                num("33333333333333333333"),
                num("-2333333.333333333333"),
            ]]
        );
        // An exponent that would take more digits than a value holds fails before they are
        // written, whatever its size.
        for text in [
            "1e1000000000000000",
            "1e9223372036854775807",
            "1e-9223372036854775808",
            "12e37",
        ] {
            assert_eq!(
                Dec::parse(text).unwrap_err().code,
                code::NUMERIC_VALUE_OUT_OF_RANGE,
                "{text}"
            );
        }
        assert_eq!(
            Dec::parse("1e37").unwrap(),
            Dec::parse(&format!("1{}", "0".repeat(37))).unwrap()
        );
        assert_eq!(Dec::parse("0e100").unwrap(), Dec::from_int(0));
    }

    #[test]
    fn format_takes_the_argument_after_a_positioned_width() {
        assert_eq!(
            rows(
                "SELECT format('%*2$s|', 'first', 6, 'third'), format('%*1$s|%s', 3, 'a', 'b')",
                &[]
            ),
            vec![vec![text(" third|"), text("  a|b")]]
        );
        // The whole result is bounded, not each of its paddings.
        assert_eq!(
            error("SELECT format(repeat('%16000000s', 2), 'a', 'b')"),
            "54000"
        );
    }

    #[test]
    fn star_selects_the_columns_of_using_first() {
        assert_eq!(
            rows(
                "SELECT * FROM (VALUES (1, 'L')) a(k, lv) FULL JOIN (VALUES (1, 'R')) b(k, rv) \
                 USING (k)",
                &[]
            ),
            vec![vec![Cell::Int(1), text("L"), text("R")]]
        );
        assert_eq!(
            rows(
                "SELECT * FROM (VALUES ('L', 1, 'x')) a(lv, k, j) JOIN (VALUES (1, 'R')) b(k, rv) \
                 USING (k) JOIN (VALUES ('x', 'C')) c(j, cv) USING (j)",
                &[]
            ),
            vec![vec![
                text("x"),
                Cell::Int(1),
                text("L"),
                text("R"),
                text("C")
            ]]
        );
        assert_eq!(
            types(
                "SELECT * FROM (VALUES ('L', 1)) a(lv, k) RIGHT JOIN (VALUES (1, 'R')) b(k, rv) \
                 USING (k)"
            ),
            vec![ty::INT4, ty::TEXT, ty::TEXT]
        );
    }

    #[test]
    fn an_offset_goes_with_fetch_first() {
        assert_eq!(
            rows(
                "SELECT id FROM t ORDER BY id OFFSET 1 ROWS FETCH NEXT 1 ROW ONLY",
                &[]
            ),
            vec![vec![Cell::Int(2)]]
        );
        assert_eq!(
            error("SELECT id FROM t LIMIT 1 FETCH FIRST 1 ROW ONLY"),
            code::SYNTAX_ERROR
        );
    }

    #[test]
    fn tables_of_the_catalog_have_their_oid() {
        assert_eq!(
            rows("SELECT tableoid, id FROM t WHERE id = 1", &[]),
            vec![vec![Cell::Int(1), Cell::Int(1)]]
        );
        assert_eq!(types("SELECT * FROM t").len(), 3);
    }
}
