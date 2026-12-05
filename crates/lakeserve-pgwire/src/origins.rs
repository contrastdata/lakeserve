//! Where the columns of a query's result come from: the table and column number that a
//! `RowDescription` tells for each column that is a plain reference to a column of a table,
//! as PostgreSQL does, and 0 for the others.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use sqlparser::ast::{
    Expr, JoinConstraint, JoinOperator, Query, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, TableFactor,
};

use crate::query::{ident, object_name};

/// The metadata key of the OID of the table a result column reads.
pub(crate) const TABLE_KEY: &str = "pg.table";
/// The metadata key of the number of the column of that table.
pub(crate) const COLUMN_KEY: &str = "pg.column";

/// The most tables of a `FROM` clause whose columns are looked for.
const MAX_TABLES: usize = 8;

/// A table of a query's `FROM` clause, as it is named.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableName {
    pub parts: Vec<String>,
    pub alias: Option<String>,
}

/// A table a query reads: its OID, the name a column reference qualifies it by, and its
/// columns in order.
pub(crate) struct Table {
    pub oid: u32,
    pub name: String,
    pub schema: Option<String>,
    pub columns: Vec<String>,
}

/// The select list and `FROM` clause of `query`, if it is one `SELECT` of plain tables: the
/// tables its result may come from, in order, and `None` for a `FROM` clause of anything else.
/// A query with a `WITH` clause names tables that may be its own.
pub(crate) fn tables(query: &Query) -> Option<Vec<TableName>> {
    if query.with.is_some() {
        return None;
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    if !select.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
        ) || matches!(
            item,
            SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                | SelectItem::ExprWithAlias {
                    expr: Expr::Identifier(_) | Expr::CompoundIdentifier(_),
                    ..
                }
        )
    }) {
        return None;
    }
    let mut out = Vec::new();
    for from in &select.from {
        let factors = std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation));
        for join in &from.joins {
            // A column of a join's `USING` or of a natural join is of both its sides.
            let constraint = match &join.join_operator {
                JoinOperator::Join(c)
                | JoinOperator::Inner(c)
                | JoinOperator::Left(c)
                | JoinOperator::LeftOuter(c)
                | JoinOperator::Right(c)
                | JoinOperator::RightOuter(c)
                | JoinOperator::FullOuter(c)
                | JoinOperator::CrossJoin(c) => c,
                _ => return None,
            };
            if !matches!(constraint, JoinConstraint::On(_) | JoinConstraint::None) {
                return None;
            }
        }
        for factor in factors {
            let TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } = factor
            else {
                return None;
            };
            if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
                return None;
            }
            out.push(TableName {
                parts: object_name(name),
                alias: alias.as_ref().map(|a| ident(&a.name)),
            });
        }
    }
    (!out.is_empty() && out.len() <= MAX_TABLES).then_some(out)
}

/// The table and column number of each column of the result of `query`, which reads `tables`
/// in the order [`tables`] gave them: `None` where a column is not a plain column reference,
/// or for every column if the query's result is not as `fields` columns.
pub(crate) fn origins(
    query: &Query,
    tables: &[Table],
    fields: usize,
) -> Option<Vec<Option<(u32, i16)>>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let column = |table: &Table, name: &str| -> Option<(u32, i16)> {
        let mut found = table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.eq_ignore_ascii_case(name));
        let (i, _) = found.next()?;
        if found.next().is_some() {
            return None;
        }
        Some((table.oid, i16::try_from(i + 1).ok()?))
    };
    let qualified = |qualifier: &[String]| -> Option<&Table> {
        let mut found = tables.iter().filter(|t| match qualifier {
            [name] => t.name.eq_ignore_ascii_case(name),
            [schema, name] => {
                t.schema
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case(schema))
                    && t.name.eq_ignore_ascii_case(name)
            }
            _ => false,
        });
        let table = found.next()?;
        found.next().is_none().then_some(table)
    };
    let mut out = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(options) => {
                if options.opt_ilike.is_some()
                    || options.opt_exclude.is_some()
                    || options.opt_except.is_some()
                    || options.opt_replace.is_some()
                    || options.opt_rename.is_some()
                {
                    return None;
                }
                for table in tables {
                    out.extend(
                        (1..=table.columns.len())
                            .map(|i| i16::try_from(i).ok().map(|i| (table.oid, i))),
                    );
                }
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
                let table = qualified(&object_name(name))?;
                out.extend(
                    (1..=table.columns.len())
                        .map(|i| i16::try_from(i).ok().map(|i| (table.oid, i))),
                );
            }
            SelectItem::QualifiedWildcard(..) => return None,
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                out.push(match e {
                    Expr::Identifier(name) => {
                        let name = ident(name);
                        let mut found = tables.iter().filter_map(|t| column(t, &name));
                        let first = found.next();
                        if found.next().is_some() { None } else { first }
                    }
                    Expr::CompoundIdentifier(parts) => {
                        let parts: Vec<String> = parts.iter().map(ident).collect();
                        match parts.split_last() {
                            Some((name, qualifier)) if !qualifier.is_empty() => {
                                qualified(qualifier).and_then(|t| column(t, name))
                            }
                            _ => None,
                        }
                    }
                    _ => None,
                });
            }
            SelectItem::ExprWithAliases { .. } => return None,
        }
    }
    (out.len() == fields).then_some(out)
}

/// `schema`, with the origins of its columns as their metadata.
pub(crate) fn with_origins(schema: &SchemaRef, origins: &[Option<(u32, i16)>]) -> SchemaRef {
    if origins.iter().all(Option::is_none) {
        return Arc::clone(schema);
    }
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .zip(origins)
        .map(|(field, origin)| match origin {
            Some((table, column)) => {
                let mut metadata: HashMap<String, String> = field.metadata().clone();
                metadata.insert(TABLE_KEY.to_string(), table.to_string());
                metadata.insert(COLUMN_KEY.to_string(), column.to_string());
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            }
            None => Arc::clone(field),
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The table and column number that the metadata of `field` gives, or zeros.
pub(crate) fn origin_of(field: &datafusion::arrow::datatypes::Field) -> (u32, i16) {
    let metadata = field.metadata();
    let table = metadata.get(TABLE_KEY).and_then(|t| t.parse().ok());
    let column = metadata.get(COLUMN_KEY).and_then(|c| c.parse().ok());
    match (table, column) {
        (Some(table), Some(column)) => (table, column),
        _ => (0, 0),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::query::parse;

    fn table(oid: u32, name: &str, columns: &[&str]) -> Table {
        Table {
            oid,
            name: name.to_string(),
            schema: None,
            columns: columns.iter().map(|c| (*c).to_string()).collect(),
        }
    }

    #[test]
    fn plain_column_references_have_origins() {
        let query = parse("SELECT b, t.a, a + 1, * FROM t WHERE a = $1").unwrap();
        let names = tables(&query).unwrap();
        assert_eq!(
            names,
            vec![TableName {
                parts: vec!["t".to_string()],
                alias: None
            }]
        );
        let found = origins(&query, &[table(9, "t", &["a", "b"])], 5).unwrap();
        assert_eq!(
            found,
            vec![Some((9, 2)), Some((9, 1)), None, Some((9, 1)), Some((9, 2))]
        );
        // A result of other columns than the query's has none.
        assert!(origins(&query, &[table(9, "t", &["a", "b"])], 4).is_none());
        // A column of two tables is ambiguous; a qualified one is not.
        let query = parse("SELECT a, y.a FROM x JOIN y ON x.a = y.a").unwrap();
        let found = origins(&query, &[table(1, "x", &["a"]), table(2, "y", &["a"])], 2).unwrap();
        assert_eq!(found, vec![None, Some((2, 1))]);
    }

    #[test]
    fn queries_of_more_than_plain_tables_are_not_traced() {
        for sql in [
            "SELECT 1",
            "SELECT count(*) FROM t",
            "WITH t AS (SELECT 1 AS a) SELECT a FROM t",
            "SELECT a FROM (SELECT 1 AS a) s",
            "SELECT a FROM t UNION SELECT a FROM u",
            "SELECT a FROM x JOIN y USING (a)",
            "SELECT a FROM generate_series(1, 2) a",
        ] {
            assert!(tables(&parse(sql).unwrap()).is_none(), "{sql}");
        }
    }
}
