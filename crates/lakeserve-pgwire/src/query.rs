//! An evaluator of PostgreSQL queries over small in-memory tables, which answers the catalog
//! queries of clients: joins by nested loops, correlated subqueries by evaluating them per row,
//! grouping, ordering and PostgreSQL's operators and functions on text, numbers and arrays.
//!
//! Catalog tables hold one row per object, so evaluating row by row costs nothing next to the
//! round trip of the query.

use std::cell::RefCell;
use std::cmp::Ordering;

use regex::{Regex, RegexBuilder};
use sqlparser::ast::{
    BinaryOperator, CastKind, DataType as SqlType, Distinct, DuplicateTreatment, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, Ident,
    JoinConstraint, JoinOperator, LimitClause, ObjectName, ObjectNamePart, OrderByExpr,
    OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator,
    SetQuantifier, Statement, TableFactor, TableWithJoins, UnaryOperator, Value,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::error::{PgError, code};

/// A value of a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Cell {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
    List(Vec<Cell>),
}

impl Cell {
    fn is_null(&self) -> bool {
        matches!(self, Cell::Null)
    }

    /// The value as PostgreSQL writes it as text.
    pub fn to_text(&self) -> Option<String> {
        Some(match self {
            Cell::Null => return None,
            Cell::Int(v) => v.to_string(),
            Cell::Float(v) => v.to_string(),
            Cell::Bool(v) => if *v { "t" } else { "f" }.to_string(),
            Cell::Text(v) => v.clone(),
            Cell::List(values) => format!(
                "{{{}}}",
                values
                    .iter()
                    .map(|v| v.to_text().unwrap_or_else(|| "NULL".to_string()))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        })
    }

    pub fn to_int(&self) -> Option<i64> {
        match self {
            Cell::Int(v) => Some(*v),
            Cell::Float(v) => Some(*v as i64),
            Cell::Bool(v) => Some(i64::from(*v)),
            Cell::Text(v) => v.trim().parse().ok(),
            _ => None,
        }
    }

    fn to_float(&self) -> Option<f64> {
        match self {
            Cell::Int(v) => Some(*v as f64),
            Cell::Float(v) => Some(*v),
            Cell::Text(v) => v.trim().parse().ok(),
            _ => None,
        }
    }

    fn to_bool(&self) -> Option<bool> {
        match self {
            Cell::Bool(v) => Some(*v),
            Cell::Int(v) => Some(*v != 0),
            Cell::Text(v) => match v.trim().to_ascii_lowercase().as_str() {
                "t" | "true" | "y" | "yes" | "on" | "1" => Some(true),
                "f" | "false" | "n" | "no" | "off" | "0" => Some(false),
                _ => None,
            },
            _ => None,
        }
    }

    /// The type that a value of no declared type is sent as.
    fn natural_type(&self) -> Option<&'static str> {
        match self {
            Cell::Null => None,
            Cell::Int(_) => Some("int8"),
            Cell::Float(_) => Some("float8"),
            Cell::Bool(_) => Some("bool"),
            Cell::Text(_) => Some("text"),
            Cell::List(values) => Some(
                if values
                    .iter()
                    .all(|v| matches!(v, Cell::Int(_) | Cell::Null))
                    && !values.is_empty()
                {
                    "int2[]"
                } else {
                    "text[]"
                },
            ),
        }
    }
}

/// A table: its columns, with their types by PostgreSQL's names, and its rows.
/// The values of one row.
type Row = Vec<Cell>;

#[derive(Clone, Debug, Default)]
pub(crate) struct Table {
    pub columns: Vec<(String, &'static str)>,
    pub rows: Vec<Vec<Cell>>,
}

/// What a query reads: tables, and the functions that are not PostgreSQL's general ones.
pub(crate) trait Source {
    /// The table `name`, in `schema` if the query names one.
    fn table(&self, schema: Option<&str>, name: &str) -> Option<Table>;
    /// The value of the function `name` with `args`, and its type if it has one: `None` if
    /// there is no such function.
    fn call(&self, name: &str, args: &[Cell]) -> Option<(Cell, Option<&'static str>)>;
}

/// Parses `sql`, which must be one query.
pub(crate) fn parse(sql: &str) -> Result<Query, PgError> {
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .map_err(|e| PgError::syntax(e.to_string()))?;
    match (statements.pop(), statements.is_empty()) {
        (Some(Statement::Query(query)), true) => Ok(*query),
        _ => Err(PgError::syntax("expected one query")),
    }
}

/// Runs `query` with `params` for its parameters: its result, and the types its parameters are
/// compared with, by number, where the query tells them.
pub(crate) fn run(
    query: &Query,
    source: &dyn Source,
    params: &[Cell],
) -> Result<(Table, Vec<Option<&'static str>>), PgError> {
    let eval = Eval {
        source,
        params,
        param_types: RefCell::new(vec![None; params.len()]),
        ctes: RefCell::new(Vec::new()),
    };
    let table = eval.query(query, None)?;
    Ok((table, eval.param_types.into_inner()))
}

/// The columns of a relation in a `FROM` clause: their qualifier, name and type.
type Columns = Vec<(Option<String>, String, Option<&'static str>)>;

struct Relation {
    columns: Columns,
    rows: Vec<Vec<Cell>>,
}

/// The row an expression is evaluated in, the rows of its group if it is grouped, and the
/// scopes of the queries around it.
#[derive(Clone, Copy)]
struct Scope<'a> {
    columns: &'a Columns,
    row: &'a [Cell],
    group: Option<&'a [Vec<Cell>]>,
    parent: Option<&'a Scope<'a>>,
}

impl<'a> Scope<'a> {
    fn find(&self, qualifier: Option<&str>, name: &str) -> Option<(Cell, Option<&'static str>)> {
        let found = self.columns.iter().position(|(q, n, _)| {
            n == name && qualifier.is_none_or(|qualifier| q.as_deref() == Some(qualifier))
        });
        match found {
            Some(i) => Some((
                self.row.get(i).cloned().unwrap_or(Cell::Null),
                self.columns[i].2,
            )),
            None => self.parent.and_then(|p| p.find(qualifier, name)),
        }
    }
}

fn ident(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_lowercase()
    }
}

fn object_name(name: &ObjectName) -> Vec<String> {
    name.0
        .iter()
        .map(|part| match part {
            ObjectNamePart::Identifier(i) => ident(i),
            other => other.to_string(),
        })
        .collect()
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
];

fn is_aggregate(function: &Function) -> bool {
    function.over.is_none()
        && object_name(&function.name)
            .last()
            .is_some_and(|name| AGGREGATES.contains(&name.as_str()))
}

/// Whether `expr` calls an aggregate outside of a subquery.
fn has_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function(f) => is_aggregate(f) || function_args(f).iter().any(|a| has_aggregate(a)),
        Expr::BinaryOp { left, right, .. } => has_aggregate(left) || has_aggregate(right),
        Expr::UnaryOp { expr, .. }
        | Expr::Nested(expr)
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Collate { expr, .. } => has_aggregate(expr),
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(has_aggregate)
                || conditions
                    .iter()
                    .any(|c| has_aggregate(&c.condition) || has_aggregate(&c.result))
                || else_result.as_deref().is_some_and(has_aggregate)
        }
        _ => false,
    }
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
                } => Some(e),
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

fn compare(a: &Cell, b: &Cell) -> Option<Ordering> {
    match (a, b) {
        (Cell::Null, _) | (_, Cell::Null) => None,
        (Cell::Int(x), Cell::Int(y)) => Some(x.cmp(y)),
        (Cell::Bool(x), Cell::Bool(y)) => Some(x.cmp(y)),
        (Cell::Text(x), Cell::Text(y)) => Some(x.cmp(y)),
        (Cell::Bool(x), other) | (other, Cell::Bool(x)) => {
            let y = other.to_bool()?;
            let ordering = x.cmp(&y);
            Some(if matches!(a, Cell::Bool(_)) {
                ordering
            } else {
                ordering.reverse()
            })
        }
        (Cell::List(x), Cell::List(y)) => {
            for (x, y) in x.iter().zip(y) {
                match compare(x, y) {
                    Some(Ordering::Equal) => {}
                    other => return other,
                }
            }
            Some(x.len().cmp(&y.len()))
        }
        (Cell::List(_), _) | (_, Cell::List(_)) => None,
        _ => match (a.to_float(), b.to_float()) {
            (Some(x), Some(y)) => x.partial_cmp(&y),
            _ => Some(a.to_text()?.cmp(&b.to_text()?)),
        },
    }
}

/// A `LIKE` pattern as a regular expression.
fn like_regex(pattern: &str, insensitive: bool) -> Result<Regex, PgError> {
    let mut re = String::from("^");
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            '\\' => {
                if let Some(next) = chars.next() {
                    re.push_str(&regex::escape(&next.to_string()));
                }
            }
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

fn regex(pattern: &str, insensitive: bool) -> Result<Regex, PgError> {
    RegexBuilder::new(pattern)
        .case_insensitive(insensitive)
        .build()
        .map_err(|e| PgError::new("2201B", format!("invalid regular expression: {e}")))
}

/// The type a cast to `data_type` gives, by PostgreSQL's name.
fn cast_type_name(data_type: &SqlType) -> String {
    let name = data_type.to_string().to_lowercase();
    let name = name.trim_start_matches("pg_catalog.");
    let name = match name.find('(') {
        Some(i) if !name.ends_with("[]") => &name[..i],
        _ => name,
    };
    name.trim().to_string()
}

struct Eval<'a> {
    source: &'a dyn Source,
    params: &'a [Cell],
    param_types: RefCell<Vec<Option<&'static str>>>,
    ctes: RefCell<Vec<(String, Table)>>,
}

impl Eval<'_> {
    fn query(&self, query: &Query, parent: Option<&Scope<'_>>) -> Result<Table, PgError> {
        let ctes = self.ctes.borrow().len();
        if let Some(with) = &query.with {
            if with.recursive {
                return Err(unsupported("WITH RECURSIVE"));
            }
            for cte in &with.cte_tables {
                let mut table = self.query(&cte.query, parent)?;
                for (i, column) in cte.alias.columns.iter().enumerate() {
                    if let Some(c) = table.columns.get_mut(i) {
                        c.0 = ident(&column.name);
                    }
                }
                self.ctes.borrow_mut().push((ident(&cte.alias.name), table));
            }
        }
        let order = match &query.order_by {
            Some(order) => match &order.kind {
                OrderByKind::Expressions(exprs) => exprs.as_slice(),
                OrderByKind::All(_) => return Err(unsupported("ORDER BY ALL")),
            },
            None => &[],
        };
        let result = self.set_expr(&query.body, parent, order);
        self.ctes.borrow_mut().truncate(ctes);
        let (mut table, keys) = result?;
        if !order.is_empty() {
            let mut indexed: Vec<(Vec<Cell>, Vec<Cell>)> =
                keys.into_iter().zip(table.rows).collect();
            indexed.sort_by(|(a, _), (b, _)| {
                for (i, order) in order.iter().enumerate() {
                    let asc = order.options.asc.unwrap_or(true);
                    let nulls_first = order.options.nulls_first.unwrap_or(!asc);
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
            });
            table.rows = indexed.into_iter().map(|(_, row)| row).collect();
        }
        if let Some(limit) = &query.limit_clause {
            let empty = Scope {
                columns: &Vec::new(),
                row: &[],
                group: None,
                parent,
            };
            let (limit, offset) = match limit {
                LimitClause::LimitOffset { limit, offset, .. } => (
                    match limit {
                        Some(e) => self.eval(e, &empty)?.to_int(),
                        None => None,
                    },
                    match offset {
                        Some(o) => self.eval(&o.value, &empty)?.to_int(),
                        None => None,
                    },
                ),
                LimitClause::OffsetCommaLimit { offset, limit } => (
                    self.eval(limit, &empty)?.to_int(),
                    self.eval(offset, &empty)?.to_int(),
                ),
            };
            let offset = offset.unwrap_or(0).max(0) as usize;
            table.rows = table
                .rows
                .into_iter()
                .skip(offset)
                .take(limit.map_or(usize::MAX, |l| l.max(0) as usize))
                .collect();
        }
        Ok(table)
    }

    /// The rows of `body`, with the keys of `order` for each.
    fn set_expr(
        &self,
        body: &SetExpr,
        parent: Option<&Scope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<(Table, Vec<Vec<Cell>>), PgError> {
        match body {
            SetExpr::Select(select) => self.select(select, parent, order),
            SetExpr::Query(query) => {
                let table = self.query(query, parent)?;
                let keys = self.output_keys(&table, order, parent)?;
                Ok((table, keys))
            }
            SetExpr::SetOperation {
                left,
                op,
                set_quantifier,
                right,
            } => {
                let (mut left, _) = self.set_expr(left, parent, &[])?;
                let (right, _) = self.set_expr(right, parent, &[])?;
                if left.columns.len() != right.columns.len() {
                    return Err(PgError::syntax(
                        "each UNION query must have the same number of columns",
                    ));
                }
                for (l, r) in left.columns.iter_mut().zip(&right.columns) {
                    if l.1 == "unknown" {
                        l.1 = r.1;
                    }
                }
                let all = matches!(set_quantifier, SetQuantifier::All);
                let rows = match op {
                    SetOperator::Union => {
                        let mut rows = left.rows;
                        rows.extend(right.rows);
                        if all { rows } else { distinct(rows) }
                    }
                    SetOperator::Intersect => distinct(
                        left.rows
                            .into_iter()
                            .filter(|row| right.rows.contains(row))
                            .collect(),
                    ),
                    SetOperator::Except | SetOperator::Minus => distinct(
                        left.rows
                            .into_iter()
                            .filter(|row| !right.rows.contains(row))
                            .collect(),
                    ),
                };
                let table = Table {
                    columns: left.columns,
                    rows,
                };
                let keys = self.output_keys(&table, order, parent)?;
                Ok((table, keys))
            }
            SetExpr::Values(values) => {
                let empty = Scope {
                    columns: &Vec::new(),
                    row: &[],
                    group: None,
                    parent,
                };
                let rows = values
                    .rows
                    .iter()
                    .map(|row| {
                        row.content
                            .iter()
                            .map(|e| self.eval(e, &empty))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let width = rows.first().map_or(0, Vec::len);
                let columns = (0..width)
                    .map(|i| {
                        let ty = rows
                            .iter()
                            .find_map(|r| r.get(i).and_then(Cell::natural_type))
                            .unwrap_or("text");
                        (format!("column{}", i + 1), ty)
                    })
                    .collect();
                let table = Table { columns, rows };
                let keys = self.output_keys(&table, order, parent)?;
                Ok((table, keys))
            }
            other => Err(unsupported(format!("{other}"))),
        }
    }

    /// The keys of `order` for rows of a result, which name its columns by name or position.
    fn output_keys(
        &self,
        table: &Table,
        order: &[OrderByExpr],
        parent: Option<&Scope<'_>>,
    ) -> Result<Vec<Vec<Cell>>, PgError> {
        if order.is_empty() {
            return Ok(vec![vec![]; table.rows.len()]);
        }
        let columns: Columns = table
            .columns
            .iter()
            .map(|(name, ty)| (None, name.clone(), Some(*ty)))
            .collect();
        table
            .rows
            .iter()
            .map(|row| {
                let scope = Scope {
                    columns: &columns,
                    row,
                    group: None,
                    parent,
                };
                order
                    .iter()
                    .map(|o| match ordinal(&o.expr) {
                        Some(i) => Ok(row.get(i).cloned().unwrap_or(Cell::Null)),
                        None => self.eval(&o.expr, &scope),
                    })
                    .collect()
            })
            .collect()
    }

    fn from(
        &self,
        from: &[TableWithJoins],
        parent: Option<&Scope<'_>>,
    ) -> Result<Relation, PgError> {
        let mut relation = Relation {
            columns: vec![],
            rows: vec![vec![]],
        };
        for item in from {
            let mut joined = self.factor(&item.relation, parent)?;
            for join in &item.joins {
                let right = self.factor(&join.relation, parent)?;
                joined = self.join(joined, right, &join.join_operator, parent)?;
            }
            relation = self.join(
                relation,
                joined,
                &JoinOperator::CrossJoin(JoinConstraint::None),
                parent,
            )?;
        }
        Ok(relation)
    }

    fn factor(
        &self,
        factor: &TableFactor,
        parent: Option<&Scope<'_>>,
    ) -> Result<Relation, PgError> {
        let (table, alias, default_qualifier) = match factor {
            TableFactor::Table {
                name, alias, args, ..
            } => {
                if args.is_some() {
                    return Err(unsupported(format!("the table function {name}")));
                }
                let parts = object_name(name);
                let table_name = parts.last().cloned().unwrap_or_default();
                let cte = (parts.len() == 1)
                    .then(|| {
                        self.ctes
                            .borrow()
                            .iter()
                            .rev()
                            .find(|(n, _)| *n == table_name)
                            .map(|(_, t)| t.clone())
                    })
                    .flatten();
                let table = match cte {
                    Some(table) => table,
                    None => {
                        let schema = (parts.len() >= 2).then(|| parts[parts.len() - 2].as_str());
                        self.source.table(schema, &table_name).ok_or_else(|| {
                            PgError::new(
                                code::UNDEFINED_TABLE,
                                format!("relation \"{}\" does not exist", parts.join(".")),
                            )
                        })?
                    }
                };
                (table, alias, Some(table_name))
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => (self.query(subquery, parent)?, alias, None),
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                let relation = self.from(std::slice::from_ref(table_with_joins), parent)?;
                if alias.is_none() {
                    return Ok(relation);
                }
                let table = Table {
                    columns: relation
                        .columns
                        .into_iter()
                        .map(|(_, n, t)| (n, t.unwrap_or("text")))
                        .collect(),
                    rows: relation.rows,
                };
                (table, alias, None)
            }
            other => return Err(unsupported(format!("{other}"))),
        };
        let qualifier = alias.as_ref().map(|a| ident(&a.name)).or(default_qualifier);
        let renamed: Vec<String> = alias
            .as_ref()
            .map(|a| a.columns.iter().map(|c| ident(&c.name)).collect())
            .unwrap_or_default();
        Ok(Relation {
            columns: table
                .columns
                .into_iter()
                .enumerate()
                .map(|(i, (name, ty))| {
                    (
                        qualifier.clone(),
                        renamed.get(i).cloned().unwrap_or(name),
                        Some(ty),
                    )
                })
                .collect(),
            rows: table.rows,
        })
    }

    fn join(
        &self,
        left: Relation,
        right: Relation,
        operator: &JoinOperator,
        parent: Option<&Scope<'_>>,
    ) -> Result<Relation, PgError> {
        let (constraint, keep_left, keep_right) = match operator {
            JoinOperator::Join(c) | JoinOperator::Inner(c) | JoinOperator::CrossJoin(c) => {
                (c, false, false)
            }
            JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => (c, true, false),
            JoinOperator::Right(c) | JoinOperator::RightOuter(c) => (c, false, true),
            JoinOperator::FullOuter(c) => (c, true, true),
            _ => return Err(unsupported("this kind of join")),
        };
        let mut columns = left.columns.clone();
        columns.extend(right.columns.iter().cloned());
        let left_width = left.columns.len();
        let right_width = right.columns.len();
        let mut rows = Vec::new();
        let mut right_matched = vec![false; right.rows.len()];
        for l in &left.rows {
            let mut matched = false;
            for (j, r) in right.rows.iter().enumerate() {
                let mut row = l.clone();
                row.extend(r.iter().cloned());
                let keep = match constraint {
                    JoinConstraint::On(on) => {
                        let scope = Scope {
                            columns: &columns,
                            row: &row,
                            group: None,
                            parent,
                        };
                        self.eval(on, &scope)?.to_bool().unwrap_or(false)
                    }
                    JoinConstraint::Using(names) => names.iter().all(|name| {
                        let name = object_name(name).join(".");
                        let li = left.columns.iter().position(|c| c.1 == name);
                        let ri = right.columns.iter().position(|c| c.1 == name);
                        match (li, ri) {
                            (Some(li), Some(ri)) => {
                                compare(&l[li], &r[ri]) == Some(Ordering::Equal)
                            }
                            _ => false,
                        }
                    }),
                    JoinConstraint::None => true,
                    JoinConstraint::Natural => return Err(unsupported("NATURAL JOIN")),
                };
                if keep {
                    matched = true;
                    right_matched[j] = true;
                    rows.push(row);
                }
            }
            if keep_left && !matched {
                let mut row = l.clone();
                row.extend(std::iter::repeat_n(Cell::Null, right_width));
                rows.push(row);
            }
        }
        if keep_right {
            for (j, r) in right.rows.iter().enumerate() {
                if !right_matched[j] {
                    let mut row = vec![Cell::Null; left_width];
                    row.extend(r.iter().cloned());
                    rows.push(row);
                }
            }
        }
        Ok(Relation { columns, rows })
    }

    fn select(
        &self,
        select: &Select,
        parent: Option<&Scope<'_>>,
        order: &[OrderByExpr],
    ) -> Result<(Table, Vec<Vec<Cell>>), PgError> {
        let relation = self.from(&select.from, parent)?;
        let columns = &relation.columns;
        let mut rows = Vec::new();
        for row in relation.rows {
            let keep = match &select.selection {
                Some(selection) => {
                    let scope = Scope {
                        columns,
                        row: &row,
                        group: None,
                        parent,
                    };
                    self.eval(selection, &scope)?.to_bool().unwrap_or(false)
                }
                None => true,
            };
            if keep {
                rows.push(row);
            }
        }
        let group_by: Vec<&Expr> = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs.iter().collect(),
            GroupByExpr::All(_) => return Err(unsupported("GROUP BY ALL")),
        };
        let projected = |item: &SelectItem| match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                has_aggregate(e)
            }
            _ => false,
        };
        let grouped = !group_by.is_empty()
            || select.projection.iter().any(projected)
            || select.having.is_some();
        // Each output row is evaluated in a row of the input and, if grouped, its group.
        let groups: Vec<(Row, Option<Vec<Row>>)> = if grouped {
            let mut groups: Vec<(Row, Vec<Row>)> = Vec::new();
            for row in rows {
                let scope = Scope {
                    columns,
                    row: &row,
                    group: None,
                    parent,
                };
                let key = group_by
                    .iter()
                    .map(|e| match ordinal(e) {
                        Some(i) => match select.projection.get(i) {
                            Some(
                                SelectItem::UnnamedExpr(e)
                                | SelectItem::ExprWithAlias { expr: e, .. },
                            ) => self.eval(e, &scope),
                            _ => Ok(Cell::Null),
                        },
                        None => self.eval(e, &scope),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                match groups.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, members)) => members.push(row),
                    None => groups.push((key, vec![row])),
                }
            }
            if groups.is_empty() && group_by.is_empty() {
                groups.push((vec![], vec![]));
            }
            groups
                .into_iter()
                .map(|(_, members)| {
                    let first = members
                        .first()
                        .cloned()
                        .unwrap_or_else(|| vec![Cell::Null; columns.len()]);
                    (first, Some(members))
                })
                .collect()
        } else {
            rows.into_iter().map(|row| (row, None)).collect()
        };

        let mut output_columns: Vec<(String, Option<&'static str>)> = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::Wildcard(_) => {
                    output_columns.extend(columns.iter().map(|(_, n, t)| (n.clone(), *t)));
                }
                SelectItem::QualifiedWildcard(kind, _) => {
                    let qualifier = match kind {
                        SelectItemQualifiedWildcardKind::ObjectName(name) => {
                            object_name(name).last().cloned()
                        }
                        SelectItemQualifiedWildcardKind::Expr(_) => None,
                    };
                    output_columns.extend(
                        columns
                            .iter()
                            .filter(|(q, _, _)| *q == qualifier)
                            .map(|(_, n, t)| (n.clone(), *t)),
                    );
                }
                SelectItem::UnnamedExpr(e) => {
                    output_columns.push((column_name(e), self.static_type(e, columns)));
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    output_columns.push((ident(alias), self.static_type(expr, columns)));
                }
                SelectItem::ExprWithAliases { .. } => return Err(unsupported("multiple aliases")),
            }
        }

        let mut out_rows = Vec::new();
        let mut keys = Vec::new();
        for (row, group) in &groups {
            let scope = Scope {
                columns,
                row,
                group: group.as_deref(),
                parent,
            };
            if let Some(having) = &select.having
                && !self.eval(having, &scope)?.to_bool().unwrap_or(false)
            {
                continue;
            }
            let mut out = Vec::with_capacity(output_columns.len());
            for item in &select.projection {
                match item {
                    SelectItem::Wildcard(_) => out.extend(row.iter().cloned()),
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
                                .zip(row.iter())
                                .filter(|((q, _, _), _)| *q == qualifier)
                                .map(|(_, v)| v.clone()),
                        );
                    }
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        out.push(self.eval(e, &scope)?);
                    }
                    SelectItem::ExprWithAliases { .. } => {}
                }
            }
            if !order.is_empty() {
                let key = order
                    .iter()
                    .map(|o| {
                        if let Some(i) = ordinal(&o.expr) {
                            return Ok(out.get(i).cloned().unwrap_or(Cell::Null));
                        }
                        if let Expr::Identifier(id) = &o.expr {
                            let name = ident(id);
                            let in_input = columns.iter().any(|c| c.1 == name);
                            if let Some(i) = output_columns.iter().position(|c| c.0 == name)
                                && !in_input
                            {
                                return Ok(out[i].clone());
                            }
                        }
                        self.eval(&o.expr, &scope)
                    })
                    .collect::<Result<Vec<_>, PgError>>()?;
                keys.push(key);
            } else {
                keys.push(vec![]);
            }
            out_rows.push(out);
        }
        if let Some(distinct_kind) = &select.distinct {
            match distinct_kind {
                Distinct::Distinct | Distinct::All => {
                    if matches!(distinct_kind, Distinct::Distinct) {
                        let mut seen: Vec<Vec<Cell>> = Vec::new();
                        let mut kept_rows = Vec::new();
                        let mut kept_keys = Vec::new();
                        for (row, key) in out_rows.into_iter().zip(keys) {
                            if !seen.contains(&row) {
                                seen.push(row.clone());
                                kept_rows.push(row);
                                kept_keys.push(key);
                            }
                        }
                        out_rows = kept_rows;
                        keys = kept_keys;
                    }
                }
                Distinct::On(_) => return Err(unsupported("DISTINCT ON")),
            }
        }
        let columns = output_columns
            .into_iter()
            .enumerate()
            .map(|(i, (name, ty))| {
                let ty = ty.or_else(|| {
                    out_rows
                        .iter()
                        .find_map(|r| r.get(i).and_then(Cell::natural_type))
                });
                (name, ty.unwrap_or("text"))
            })
            .collect();
        Ok((
            Table {
                columns,
                rows: out_rows,
            },
            keys,
        ))
    }

    /// The type of `expr` where it tells it without its values.
    fn static_type(&self, expr: &Expr, columns: &Columns) -> Option<&'static str> {
        match expr {
            Expr::Identifier(id) => {
                let name = ident(id);
                columns.iter().find(|c| c.1 == name).and_then(|c| c.2)
            }
            Expr::CompoundIdentifier(ids) => {
                let name = ident(ids.last()?);
                let qualifier = ids.len().checked_sub(2).map(|i| ident(&ids[i]));
                columns
                    .iter()
                    .find(|c| c.1 == name && (qualifier.is_none() || c.0 == qualifier))
                    .and_then(|c| c.2)
            }
            Expr::Nested(e) | Expr::Collate { expr: e, .. } => self.static_type(e, columns),
            Expr::Cast {
                data_type, expr, ..
            } => cast_result_type(&cast_type_name(data_type), expr),
            Expr::Function(f) => {
                let name = object_name(&f.name).last().cloned().unwrap_or_default();
                match name.as_str() {
                    "count" => Some("int8"),
                    "string_agg" | "array_to_string" | "lower" | "upper" | "concat"
                    | "format_type" => Some("text"),
                    "min" | "max" | "coalesce" => function_args(f)
                        .first()
                        .and_then(|e| self.static_type(e, columns)),
                    _ => None,
                }
            }
            Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::Exists { .. }
            | Expr::InList { .. }
            | Expr::InSubquery { .. }
            | Expr::Like { .. }
            | Expr::ILike { .. }
            | Expr::Between { .. } => Some("bool"),
            Expr::BinaryOp { op, .. } => match op {
                BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::And
                | BinaryOperator::Or
                | BinaryOperator::PGRegexMatch
                | BinaryOperator::PGRegexIMatch
                | BinaryOperator::PGRegexNotMatch
                | BinaryOperator::PGRegexNotIMatch => Some("bool"),
                BinaryOperator::StringConcat => Some("text"),
                _ => None,
            },
            _ => None,
        }
    }

    fn param(&self, n: &str) -> Result<Cell, PgError> {
        let index = n
            .trim_start_matches('$')
            .parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
            .filter(|i| *i < self.params.len())
            .ok_or_else(|| {
                PgError::new(
                    code::UNDEFINED_PARAMETER,
                    format!("there is no parameter {n}"),
                )
            })?;
        Ok(self.params[index].clone())
    }

    /// Notes the type that the parameter `expr`, if it is one, is compared with.
    fn note_param_type(&self, expr: &Expr, other: &Expr, scope: &Scope<'_>) {
        let Expr::Value(value) = expr else {
            return;
        };
        let Value::Placeholder(n) = &value.value else {
            return;
        };
        let ty = match other {
            Expr::Identifier(id) => scope.find(None, &ident(id)).and_then(|(_, t)| t),
            Expr::CompoundIdentifier(ids) if ids.len() >= 2 => scope
                .find(
                    Some(&ident(&ids[ids.len() - 2])),
                    &ident(&ids[ids.len() - 1]),
                )
                .and_then(|(_, t)| t),
            _ => None,
        };
        if let (Some(ty), Some(i)) = (
            ty,
            n.trim_start_matches('$')
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1)),
        ) && let Some(slot) = self.param_types.borrow_mut().get_mut(i)
            && slot.is_none()
        {
            *slot = Some(ty);
        }
    }

    fn eval(&self, expr: &Expr, scope: &Scope<'_>) -> Result<Cell, PgError> {
        Ok(match expr {
            Expr::Identifier(id) => {
                let name = ident(id);
                match scope.find(None, &name) {
                    Some((value, _)) => value,
                    None => match name.as_str() {
                        "current_user" | "session_user" | "user" | "current_role"
                        | "current_catalog" | "current_schema" => self
                            .source
                            .call(&name, &[])
                            .map(|(v, _)| v)
                            .unwrap_or(Cell::Null),
                        "current_timestamp" | "now" | "localtimestamp" => Cell::Text(
                            chrono::Utc::now()
                                .format("%Y-%m-%d %H:%M:%S%.6f+00")
                                .to_string(),
                        ),
                        _ => {
                            return Err(PgError::new(
                                code::UNDEFINED_COLUMN,
                                format!("column \"{name}\" does not exist"),
                            ));
                        }
                    },
                }
            }
            Expr::CompoundIdentifier(ids) => {
                let parts: Vec<String> = ids.iter().map(ident).collect();
                let (qualifier, name) = match parts.as_slice() {
                    [.., q, n] => (q.as_str(), n.as_str()),
                    _ => return Err(PgError::syntax("invalid column reference")),
                };
                match scope.find(Some(qualifier), name) {
                    Some((value, _)) => value,
                    None => {
                        return Err(PgError::new(
                            code::UNDEFINED_COLUMN,
                            format!("column {qualifier}.{name} does not exist"),
                        ));
                    }
                }
            }
            Expr::Value(value) => match &value.value {
                Value::Number(n, _) => match n.parse::<i64>() {
                    Ok(i) => Cell::Int(i),
                    Err(_) => n
                        .parse::<f64>()
                        .map(Cell::Float)
                        .map_err(|_| PgError::syntax(format!("invalid number {n}")))?,
                },
                Value::SingleQuotedString(s)
                | Value::EscapedStringLiteral(s)
                | Value::UnicodeStringLiteral(s)
                | Value::NationalStringLiteral(s)
                | Value::DoubleQuotedString(s) => Cell::Text(s.clone()),
                Value::DollarQuotedString(s) => Cell::Text(s.value.clone()),
                Value::Boolean(b) => Cell::Bool(*b),
                Value::Null => Cell::Null,
                Value::Placeholder(n) => self.param(n)?,
                other => return Err(unsupported(format!("the literal {other}"))),
            },
            Expr::TypedString(typed) => {
                Cell::Text(typed.value.value.clone().into_string().unwrap_or_default())
            }
            Expr::Nested(e) | Expr::Collate { expr: e, .. } => self.eval(e, scope)?,
            Expr::IsNull(e) => Cell::Bool(self.eval(e, scope)?.is_null()),
            Expr::IsNotNull(e) => Cell::Bool(!self.eval(e, scope)?.is_null()),
            Expr::IsTrue(e) => Cell::Bool(self.eval(e, scope)?.to_bool() == Some(true)),
            Expr::IsNotTrue(e) => Cell::Bool(self.eval(e, scope)?.to_bool() != Some(true)),
            Expr::IsFalse(e) => Cell::Bool(self.eval(e, scope)?.to_bool() == Some(false)),
            Expr::IsNotFalse(e) => Cell::Bool(self.eval(e, scope)?.to_bool() != Some(false)),
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                let (x, y) = (self.eval(a, scope)?, self.eval(b, scope)?);
                let same = match (x.is_null(), y.is_null()) {
                    (true, true) => true,
                    (false, false) => compare(&x, &y) == Some(Ordering::Equal),
                    _ => false,
                };
                Cell::Bool(same == matches!(expr, Expr::IsNotDistinctFrom(..)))
            }
            Expr::UnaryOp { op, expr: e } => {
                let value = self.eval(e, scope)?;
                match op {
                    UnaryOperator::Not => match value.to_bool() {
                        Some(b) => Cell::Bool(!b),
                        None => Cell::Null,
                    },
                    UnaryOperator::Minus => match value {
                        Cell::Int(i) => Cell::Int(-i),
                        Cell::Float(f) => Cell::Float(-f),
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
            Expr::BinaryOp { left, op, right } => {
                self.note_param_type(left, right, scope);
                self.note_param_type(right, left, scope);
                self.binary(left, op, right, scope)?
            }
            Expr::InList {
                expr: e,
                list,
                negated,
            } => {
                let value = self.eval(e, scope)?;
                let mut found = false;
                let mut null = value.is_null();
                for item in list {
                    self.note_param_type(item, e, scope);
                    let item = self.eval(item, scope)?;
                    match compare(&value, &item) {
                        Some(Ordering::Equal) => found = true,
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
                expr: e,
                subquery,
                negated,
            } => {
                let value = self.eval(e, scope)?;
                let table = self.query(subquery, Some(scope))?;
                let found = table.rows.iter().any(|row| {
                    row.first()
                        .is_some_and(|v| compare(&value, v) == Some(Ordering::Equal))
                });
                if value.is_null() {
                    Cell::Null
                } else {
                    Cell::Bool(found != *negated)
                }
            }
            Expr::Between {
                expr: e,
                negated,
                low,
                high,
            } => {
                let value = self.eval(e, scope)?;
                let low = self.eval(low, scope)?;
                let high = self.eval(high, scope)?;
                match (compare(&value, &low), compare(&value, &high)) {
                    (Some(l), Some(h)) => {
                        Cell::Bool((l != Ordering::Less && h != Ordering::Greater) != *negated)
                    }
                    _ => Cell::Null,
                }
            }
            Expr::Like {
                negated,
                expr: e,
                pattern,
                ..
            }
            | Expr::ILike {
                negated,
                expr: e,
                pattern,
                ..
            } => {
                let value = self.eval(e, scope)?;
                let pattern = self.eval(pattern, scope)?;
                match (value.to_text(), pattern.to_text()) {
                    (Some(v), Some(p)) => {
                        let insensitive = matches!(expr, Expr::ILike { .. });
                        Cell::Bool(like_regex(&p, insensitive)?.is_match(&v) != *negated)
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
                let any = matches!(expr, Expr::AnyOp { .. });
                let value = self.eval(left, scope)?;
                let items = match right.as_ref() {
                    Expr::Subquery(q) => self
                        .query(q, Some(scope))?
                        .rows
                        .into_iter()
                        .map(|r| r.into_iter().next().unwrap_or(Cell::Null))
                        .collect(),
                    other => match self.eval(other, scope)? {
                        Cell::List(items) => items,
                        Cell::Null => return Ok(Cell::Null),
                        Cell::Text(text) => parse_array(&text),
                        single => vec![single],
                    },
                };
                let mut null = value.is_null();
                let mut result = !any;
                for item in &items {
                    match self.compare_op(&value, compare_op, item)? {
                        Some(true) if any => {
                            result = true;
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
                if null && result != any {
                    Cell::Null
                } else {
                    Cell::Bool(result)
                }
            }
            Expr::Cast {
                expr: e,
                data_type,
                kind,
                ..
            } => {
                let _ = matches!(kind, CastKind::DoubleColon);
                let value = self.eval(e, scope)?;
                if let Expr::Value(v) = e.as_ref()
                    && let Value::Placeholder(n) = &v.value
                    && let Some(ty) = cast_result_type(&cast_type_name(data_type), e)
                    && let Some(i) = n
                        .trim_start_matches('$')
                        .parse::<usize>()
                        .ok()
                        .and_then(|n| n.checked_sub(1))
                    && let Some(slot) = self.param_types.borrow_mut().get_mut(i)
                    && slot.is_none()
                {
                    *slot = Some(ty);
                }
                self.cast(value, &cast_type_name(data_type))?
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
                        None => self.eval(&when.condition, scope)?.to_bool() == Some(true),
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
                let table = self.query(subquery, Some(scope))?;
                Cell::Bool(table.rows.is_empty() == *negated)
            }
            Expr::Subquery(q) => {
                let table = self.query(q, Some(scope))?;
                if table.rows.len() > 1 {
                    return Err(PgError::new(
                        "21000",
                        "more than one row returned by a subquery used as an expression",
                    ));
                }
                table
                    .rows
                    .into_iter()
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
            Expr::Function(f) => self.function(f, scope)?,
            Expr::Substring {
                expr: e,
                substring_from,
                substring_for,
                ..
            } => {
                let text = self.eval(e, scope)?;
                let from = match substring_from {
                    Some(f) => self.eval(f, scope)?.to_int(),
                    None => Some(1),
                };
                let length = match substring_for {
                    Some(f) => self.eval(f, scope)?.to_int(),
                    None => None,
                };
                substring(&text, from.unwrap_or(1), length)
            }
            Expr::Trim { expr: e, .. } => match self.eval(e, scope)?.to_text() {
                Some(t) => Cell::Text(t.trim().to_string()),
                None => Cell::Null,
            },
            Expr::Position { expr: e, r#in } => {
                match (
                    self.eval(e, scope)?.to_text(),
                    self.eval(r#in, scope)?.to_text(),
                ) {
                    (Some(needle), Some(hay)) => Cell::Int(
                        hay.find(&needle)
                            .map_or(0, |i| hay[..i].chars().count() as i64 + 1),
                    ),
                    _ => Cell::Null,
                }
            }
            other => return Err(unsupported(format!("the expression {other}"))),
        })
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
                    Some(regex(&pattern, insensitive)?.is_match(&text) != negated)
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
                    Some(like_regex(&pattern, insensitive)?.is_match(&text) != negated)
                }
                _ => None,
            },
            other => return Err(unsupported(format!("the operator {other}"))),
        })
    }

    fn binary(
        &self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        scope: &Scope<'_>,
    ) -> Result<Cell, PgError> {
        let op = match op {
            BinaryOperator::PGCustomBinaryOperator(parts) => match parts.last().map(String::as_str)
            {
                Some("~") => BinaryOperator::PGRegexMatch,
                Some("~*") => BinaryOperator::PGRegexIMatch,
                Some("!~") => BinaryOperator::PGRegexNotMatch,
                Some("!~*") => BinaryOperator::PGRegexNotIMatch,
                Some("~~") => BinaryOperator::PGLikeMatch,
                Some("!~~") => BinaryOperator::PGNotLikeMatch,
                Some("=") => BinaryOperator::Eq,
                Some("<>") => BinaryOperator::NotEq,
                Some("<") => BinaryOperator::Lt,
                Some(">") => BinaryOperator::Gt,
                Some("<=") => BinaryOperator::LtEq,
                Some(">=") => BinaryOperator::GtEq,
                _ => return Err(unsupported(format!("the operator {}", parts.join(".")))),
            },
            other => other.clone(),
        };
        match op {
            BinaryOperator::And => {
                let l = self.eval(left, scope)?.to_bool();
                if l == Some(false) {
                    return Ok(Cell::Bool(false));
                }
                let r = self.eval(right, scope)?.to_bool();
                return Ok(match (l, r) {
                    (_, Some(false)) => Cell::Bool(false),
                    (Some(true), Some(true)) => Cell::Bool(true),
                    _ => Cell::Null,
                });
            }
            BinaryOperator::Or => {
                let l = self.eval(left, scope)?.to_bool();
                if l == Some(true) {
                    return Ok(Cell::Bool(true));
                }
                let r = self.eval(right, scope)?.to_bool();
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
        Ok(match op {
            BinaryOperator::StringConcat => match (&a, &b) {
                (Cell::List(x), Cell::List(y)) => Cell::List(x.iter().chain(y).cloned().collect()),
                (Cell::List(x), item) => {
                    let mut x = x.clone();
                    x.push(item.clone());
                    Cell::List(x)
                }
                _ => match (a.to_text(), b.to_text()) {
                    (Some(x), Some(y)) => Cell::Text(x + &y),
                    _ => Cell::Null,
                },
            },
            BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo => {
                if a.is_null() || b.is_null() {
                    return Ok(Cell::Null);
                }
                match (&a, &b) {
                    (Cell::Int(x), Cell::Int(y)) => match op {
                        BinaryOperator::Plus => Cell::Int(x.wrapping_add(*y)),
                        BinaryOperator::Minus => Cell::Int(x.wrapping_sub(*y)),
                        BinaryOperator::Multiply => Cell::Int(x.wrapping_mul(*y)),
                        BinaryOperator::Divide | BinaryOperator::Modulo if *y == 0 => {
                            return Err(PgError::new(code::DIVISION_BY_ZERO, "division by zero"));
                        }
                        BinaryOperator::Divide => Cell::Int(x / y),
                        _ => Cell::Int(x % y),
                    },
                    _ => match (a.to_float(), b.to_float()) {
                        (Some(x), Some(y)) => Cell::Float(match op {
                            BinaryOperator::Plus => x + y,
                            BinaryOperator::Minus => x - y,
                            BinaryOperator::Multiply => x * y,
                            BinaryOperator::Divide => x / y,
                            _ => x % y,
                        }),
                        _ => Cell::Null,
                    },
                }
            }
            BinaryOperator::AtArrow | BinaryOperator::ArrowAt => {
                let (outer, inner) = if matches!(op, BinaryOperator::AtArrow) {
                    (&a, &b)
                } else {
                    (&b, &a)
                };
                match (outer, inner) {
                    (Cell::List(o), Cell::List(i)) => Cell::Bool(
                        i.iter()
                            .all(|x| o.iter().any(|y| compare(x, y) == Some(Ordering::Equal))),
                    ),
                    _ => Cell::Null,
                }
            }
            op => match self.compare_op(&a, &op, &b)? {
                Some(b) => Cell::Bool(b),
                None => Cell::Null,
            },
        })
    }

    fn cast(&self, value: Cell, to: &str) -> Result<Cell, PgError> {
        if value.is_null() {
            return Ok(Cell::Null);
        }
        let invalid = |name: &str| {
            PgError::new(
                code::INVALID_TEXT_REPRESENTATION,
                format!(
                    "invalid input syntax for type {name}: \"{}\"",
                    value.to_text().unwrap_or_default()
                ),
            )
        };
        Ok(match to {
            "regclass" => match &value {
                Cell::Text(name) => self
                    .source
                    .call("regclass_oid", std::slice::from_ref(&value))
                    .map(|(v, _)| v)
                    .filter(|v| !v.is_null())
                    .ok_or_else(|| {
                        PgError::new(
                            code::UNDEFINED_TABLE,
                            format!("relation \"{name}\" does not exist"),
                        )
                    })?,
                _ => self
                    .source
                    .call("regclass_name", std::slice::from_ref(&value))
                    .map(|(v, _)| v)
                    .unwrap_or(value),
            },
            "regtype" => match &value {
                Cell::Text(name) => self
                    .source
                    .call("regtype_oid", std::slice::from_ref(&value))
                    .map(|(v, _)| v)
                    .filter(|v| !v.is_null())
                    .ok_or_else(|| {
                        PgError::new(
                            code::UNDEFINED_OBJECT,
                            format!("type \"{name}\" does not exist"),
                        )
                    })?,
                _ => self
                    .source
                    .call("format_type", &[value.clone(), Cell::Null])
                    .map(|(v, _)| v)
                    .unwrap_or(value),
            },
            "regnamespace" | "regrole" | "regproc" | "regprocedure" | "regoper" => match &value {
                Cell::Int(_) => value,
                _ => Cell::Int(0),
            },
            "int" | "integer" | "int4" | "int2" | "smallint" | "int8" | "bigint" | "oid"
            | "xid" | "cardinal_number" => match &value {
                Cell::Bool(b) => Cell::Int(i64::from(*b)),
                Cell::Float(f) => Cell::Int(f.round() as i64),
                other => Cell::Int(other.to_int().ok_or_else(|| invalid(to))?),
            },
            "real" | "float4" | "float8" | "double precision" | "numeric" | "decimal" | "float" => {
                Cell::Float(value.to_float().ok_or_else(|| invalid(to))?)
            }
            "bool" | "boolean" => Cell::Bool(value.to_bool().ok_or_else(|| invalid(to))?),
            "text[]"
            | "name[]"
            | "varchar[]"
            | "oid[]"
            | "int2[]"
            | "int4[]"
            | "int8[]"
            | "character varying[]" => match value {
                Cell::Text(text) => Cell::List(parse_array(&text)),
                other => other,
            },
            _ => match value {
                Cell::Bool(b) => Cell::Text(if b { "true" } else { "false" }.to_string()),
                Cell::List(_) => value,
                other => Cell::Text(other.to_text().unwrap_or_default()),
            },
        })
    }

    fn function(&self, f: &Function, scope: &Scope<'_>) -> Result<Cell, PgError> {
        let name = object_name(&f.name).last().cloned().unwrap_or_default();
        if f.over.is_some() {
            return Err(unsupported("window functions"));
        }
        if let FunctionArguments::Subquery(q) = &f.args {
            if name == "array" {
                let table = self.query(q, Some(scope))?;
                return Ok(Cell::List(
                    table
                        .rows
                        .into_iter()
                        .map(|r| r.into_iter().next().unwrap_or(Cell::Null))
                        .collect(),
                ));
            }
            return Err(unsupported(format!("{name}(subquery)")));
        }
        if is_aggregate(f) {
            return self.aggregate(f, &name, scope);
        }
        let args = function_args(f)
            .into_iter()
            .map(|e| self.eval(e, scope))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(value) = general_function(&name, &args)? {
            return Ok(value);
        }
        self.source
            .call(&name, &args)
            .map(|(v, _)| v)
            .ok_or_else(|| undefined_function(&name))
    }

    fn aggregate(&self, f: &Function, name: &str, scope: &Scope<'_>) -> Result<Cell, PgError> {
        let Some(group) = scope.group else {
            return Err(PgError::new(
                "42803",
                format!("aggregate function {name} is not allowed here"),
            ));
        };
        let (args, distinct, order) = match &f.args {
            FunctionArguments::List(list) => (
                list.args.as_slice(),
                matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct)),
                list.clauses.iter().find_map(|c| match c {
                    FunctionArgumentClause::OrderBy(order) => Some(order.as_slice()),
                    _ => None,
                }),
            ),
            _ => (&[][..], false, None),
        };
        let star = matches!(
            args.first(),
            Some(FunctionArg::Unnamed(FunctionArgExpr::Wildcard)) | None
        );
        let exprs = function_args(f);
        let mut values: Vec<(Vec<Cell>, Vec<Cell>)> = Vec::new();
        for row in group {
            let inner = Scope {
                columns: scope.columns,
                row,
                group: None,
                parent: scope.parent,
            };
            if let Some(filter) = &f.filter
                && self.eval(filter, &inner)?.to_bool() != Some(true)
            {
                continue;
            }
            let args = exprs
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
            values.push((args, keys));
        }
        if let Some(order) = order {
            values.sort_by(|(_, a), (_, b)| {
                for (i, o) in order.iter().enumerate() {
                    let ordering = compare(&a[i], &b[i]).unwrap_or(Ordering::Equal);
                    let ordering = if o.options.asc == Some(false) {
                        ordering.reverse()
                    } else {
                        ordering
                    };
                    if ordering != Ordering::Equal {
                        return ordering;
                    }
                }
                Ordering::Equal
            });
        }
        if distinct {
            let mut seen = Vec::new();
            values.retain(|(args, _)| {
                if seen.contains(args) {
                    false
                } else {
                    seen.push(args.clone());
                    true
                }
            });
        }
        let firsts: Vec<Cell> = values
            .iter()
            .map(|(args, _)| args.first().cloned().unwrap_or(Cell::Null))
            .collect();
        let present: Vec<&Cell> = firsts.iter().filter(|v| !v.is_null()).collect();
        Ok(match name {
            "count" => Cell::Int(if star && exprs.is_empty() {
                values.len()
            } else {
                present.len()
            } as i64),
            "sum" => {
                if present.is_empty() {
                    Cell::Null
                } else if present.iter().all(|v| matches!(v, Cell::Int(_))) {
                    Cell::Int(present.iter().filter_map(|v| v.to_int()).sum())
                } else {
                    Cell::Float(present.iter().filter_map(|v| v.to_float()).sum())
                }
            }
            "avg" => {
                if present.is_empty() {
                    Cell::Null
                } else {
                    Cell::Float(
                        present.iter().filter_map(|v| v.to_float()).sum::<f64>()
                            / present.len() as f64,
                    )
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
                let parts: Vec<(String, String)> = values
                    .iter()
                    .filter_map(|(args, _)| {
                        Some((
                            args.first()?.to_text()?,
                            args.get(1).and_then(Cell::to_text).unwrap_or_default(),
                        ))
                    })
                    .collect();
                if parts.is_empty() {
                    Cell::Null
                } else {
                    let mut out = String::new();
                    for (i, (part, separator)) in parts.iter().enumerate() {
                        if i > 0 {
                            out.push_str(separator);
                        }
                        out.push_str(part);
                    }
                    Cell::Text(out)
                }
            }
            "array_agg" => {
                if firsts.is_empty() {
                    Cell::Null
                } else {
                    Cell::List(firsts)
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

/// The type of a cast's result, by PostgreSQL's name.
fn cast_result_type(name: &str, expr: &Expr) -> Option<&'static str> {
    let text_source =
        matches!(expr, Expr::Value(v) if matches!(v.value, Value::SingleQuotedString(_)));
    Some(match name {
        "regclass" | "regtype" if text_source => "oid",
        "regclass" | "regtype" => "text",
        "oid" | "regproc" | "regnamespace" | "regrole" => "oid",
        "int" | "integer" | "int4" => "int4",
        "int2" | "smallint" => "int2",
        "int8" | "bigint" => "int8",
        "bool" | "boolean" => "bool",
        "name" => "name",
        "char" | "\"char\"" => "char",
        "real" | "float4" => "float4",
        "float8" | "double precision" | "float" | "numeric" | "decimal" => "float8",
        n if n.ends_with("[]") => "text[]",
        _ => "text",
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
        Expr::Function(f) => object_name(&f.name).last().cloned().unwrap_or_default(),
        Expr::Cast {
            expr, data_type, ..
        } => match expr.as_ref() {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Function(_) => {
                column_name(expr)
            }
            _ => cast_type_name(data_type),
        },
        Expr::Nested(e) | Expr::Collate { expr: e, .. } => column_name(e),
        Expr::Case { .. } => "case".to_string(),
        Expr::Exists { .. } => "exists".to_string(),
        Expr::Array(_) => "array".to_string(),
        _ => "?column?".to_string(),
    }
}

fn distinct(rows: Vec<Vec<Cell>>) -> Vec<Vec<Cell>> {
    let mut out: Vec<Vec<Cell>> = Vec::new();
    for row in rows {
        if !out.contains(&row) {
            out.push(row);
        }
    }
    out
}

/// The elements of an array in PostgreSQL's text form, `{a,b}`.
fn parse_array(text: &str) -> Vec<Cell> {
    let inner = text.trim().trim_start_matches('{').trim_end_matches('}');
    if inner.is_empty() {
        return vec![];
    }
    inner
        .split(',')
        .map(|item| {
            let item = item.trim().trim_matches('"');
            if item.eq_ignore_ascii_case("null") {
                Cell::Null
            } else {
                match item.parse::<i64>() {
                    Ok(i) => Cell::Int(i),
                    Err(_) => Cell::Text(item.to_string()),
                }
            }
        })
        .collect()
}

fn substring(text: &Cell, from: i64, length: Option<i64>) -> Cell {
    let Some(text) = text.to_text() else {
        return Cell::Null;
    };
    let chars: Vec<char> = text.chars().collect();
    let start = from - 1;
    let end = length.map_or(chars.len() as i64, |l| start + l.max(0));
    let start = start.clamp(0, chars.len() as i64) as usize;
    let end = end.clamp(0, chars.len() as i64) as usize;
    Cell::Text(chars[start..end.max(start)].iter().collect())
}

/// PostgreSQL's functions that do not depend on the catalog; `None` for others.
fn general_function(name: &str, args: &[Cell]) -> Result<Option<Cell>, PgError> {
    let text = |i: usize| args.get(i).and_then(Cell::to_text);
    let int = |i: usize| args.get(i).and_then(Cell::to_int);
    let map_text = |f: &dyn Fn(String) -> String| text(0).map_or(Cell::Null, |t| Cell::Text(f(t)));
    Ok(Some(match name {
        "coalesce" => args
            .iter()
            .find(|a| !a.is_null())
            .cloned()
            .unwrap_or(Cell::Null),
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
        "lower" => map_text(&|t| t.to_lowercase()),
        "upper" => map_text(&|t| t.to_uppercase()),
        "length" | "char_length" | "character_length" => {
            text(0).map_or(Cell::Null, |t| Cell::Int(t.chars().count() as i64))
        }
        "octet_length" => text(0).map_or(Cell::Null, |t| Cell::Int(t.len() as i64)),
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
        "substr" | "substring" => match args.first() {
            Some(t) => substring(t, int(1).unwrap_or(1), int(2)),
            None => Cell::Null,
        },
        "replace" => match (text(0), text(1), text(2)) {
            (Some(t), Some(from), Some(to)) => Cell::Text(t.replace(&from, &to)),
            _ => Cell::Null,
        },
        "btrim" | "trim" => map_text(&|t| t.trim().to_string()),
        "ltrim" => map_text(&|t| t.trim_start().to_string()),
        "rtrim" => map_text(&|t| t.trim_end().to_string()),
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
            (Some(t), Some(d), Some(n)) if n > 0 => Cell::Text(
                t.split(d.as_str())
                    .nth((n - 1) as usize)
                    .unwrap_or_default()
                    .to_string(),
            ),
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
                let r = r.replace("\\1", "${1}").replace("\\2", "${2}");
                Cell::Text(if flags.contains('g') {
                    re.replace_all(&t, r.as_str()).into_owned()
                } else {
                    re.replace(&t, r.as_str()).into_owned()
                })
            }
            _ => Cell::Null,
        },
        "array_to_string" => match args.first() {
            Some(Cell::List(items)) => Cell::Text(
                items
                    .iter()
                    .filter_map(|i| i.to_text().or_else(|| text(2)))
                    .collect::<Vec<_>>()
                    .join(&text(1).unwrap_or_default()),
            ),
            Some(Cell::Null) | None => Cell::Null,
            Some(other) => Cell::Text(other.to_text().unwrap_or_default()),
        },
        "array_length" | "cardinality" => match args.first() {
            Some(Cell::List(items)) if !items.is_empty() => Cell::Int(items.len() as i64),
            Some(Cell::List(_)) if name == "cardinality" => Cell::Int(0),
            _ => Cell::Null,
        },
        "array_upper" => match args.first() {
            Some(Cell::List(items)) if !items.is_empty() => Cell::Int(items.len() as i64),
            _ => Cell::Null,
        },
        "array_lower" => match args.first() {
            Some(Cell::List(items)) if !items.is_empty() => Cell::Int(1),
            _ => Cell::Null,
        },
        "array_position" => match args.first() {
            Some(Cell::List(items)) => items
                .iter()
                .position(|i| {
                    args.get(1)
                        .is_some_and(|v| compare(i, v) == Some(Ordering::Equal))
                })
                .map_or(Cell::Null, |p| Cell::Int(p as i64 + 1)),
            _ => Cell::Null,
        },
        "string_to_array" => match (text(0), text(1)) {
            (Some(t), Some(d)) => Cell::List(
                t.split(d.as_str())
                    .map(|s| Cell::Text(s.to_string()))
                    .collect(),
            ),
            _ => Cell::Null,
        },
        "abs" => match args.first() {
            Some(Cell::Int(i)) => Cell::Int(i.abs()),
            Some(other) => other
                .to_float()
                .map_or(Cell::Null, |f| Cell::Float(f.abs())),
            None => Cell::Null,
        },
        "round" => args
            .first()
            .and_then(Cell::to_float)
            .map_or(Cell::Null, |f| Cell::Float(f.round())),
        "now" | "statement_timestamp" | "transaction_timestamp" | "clock_timestamp" => Cell::Text(
            chrono::Utc::now()
                .format("%Y-%m-%d %H:%M:%S%.6f+00")
                .to_string(),
        ),
        _ => return Ok(None),
    }))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    struct Fixture;

    impl Source for Fixture {
        fn table(&self, _schema: Option<&str>, name: &str) -> Option<Table> {
            match name {
                "t" => Some(Table {
                    columns: vec![
                        ("id".into(), "int4"),
                        ("name".into(), "text"),
                        ("kind".into(), "char"),
                    ],
                    rows: vec![
                        vec![Cell::Int(1), Cell::Text("a".into()), Cell::Text("r".into())],
                        vec![Cell::Int(2), Cell::Text("b".into()), Cell::Text("v".into())],
                        vec![Cell::Int(3), Cell::Null, Cell::Text("r".into())],
                    ],
                }),
                "u" => Some(Table {
                    columns: vec![("t_id".into(), "int4"), ("note".into(), "text")],
                    rows: vec![
                        vec![Cell::Int(1), Cell::Text("x".into())],
                        vec![Cell::Int(1), Cell::Text("y".into())],
                    ],
                }),
                _ => None,
            }
        }

        fn call(&self, name: &str, _args: &[Cell]) -> Option<(Cell, Option<&'static str>)> {
            (name == "answer").then_some((Cell::Int(42), Some("int4")))
        }
    }

    fn rows(sql: &str, params: &[Cell]) -> Vec<Vec<Cell>> {
        run(&parse(sql).unwrap(), &Fixture, params).unwrap().0.rows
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
        let (table, types) = run(&query, &Fixture, &[Cell::Int(1)]).unwrap();
        assert_eq!(table.rows, vec![vec![text("a")]]);
        assert_eq!(types, vec![Some("int4")]);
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
        let error = run(&parse("SELECT * FROM nope").unwrap(), &Fixture, &[]).unwrap_err();
        assert_eq!(error.code, code::UNDEFINED_TABLE);
        let error = run(&parse("SELECT nope FROM t").unwrap(), &Fixture, &[]).unwrap_err();
        assert_eq!(error.code, code::UNDEFINED_COLUMN);
    }
}
