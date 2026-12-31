//! The catalog entries of the tables that a read-only query reads by name, looked up together
//! before the query resolves. Resolution reads its inputs one after another, and a table that
//! the server has not read yet costs a round trip to its catalog, which a query of several such
//! tables would otherwise wait for in turn. The reads still resolve in order, each taking its
//! entry, so field IDs, aliases and the first error are those of reading the tables one at a
//! time.

use std::collections::HashSet;

use futures::{FutureExt, StreamExt};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::DataSourceRegistry;

use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

/// The most tables of a query whose entries are looked up ahead.
const MAX_TABLES: usize = 32;
/// The most lookups at once.
const MAX_LOOKUPS: usize = 8;

impl PlanResolver<'_> {
    /// Looks up together the catalog entries of the tables that `plan` reads by name, for its
    /// reads to take in turn, if the statement is a query that allows its tables a staleness
    /// and reads at least two of them. A name that may be a CTE or a file path, or that the
    /// statement read already, is left to its read; so is a read of a table as of a version.
    pub(in crate::resolver) async fn look_up_tables_ahead(
        &self,
        plan: &spec::QueryPlan,
        state: &mut PlanResolverState,
    ) {
        let staleness = state.max_staleness();
        if !state.read_only_query || staleness.is_some_and(|age| age.is_zero()) {
            return;
        }
        let (Ok(manager), Ok(registry)) = (
            self.ctx.extension::<CatalogManager>(),
            self.ctx.extension::<DataSourceRegistry>(),
        ) else {
            return;
        };
        let mut reads = NamedReads::default();
        reads.plan(plan);
        let mut seen = HashSet::new();
        let names = (reads.names.iter())
            .filter(|name| !reads.may_be_cte(name))
            .filter(|name| {
                self.resolve_table_reference(name)
                    .is_ok_and(|reference| state.get_cte(&self.cte_name(&reference)).is_none())
            })
            .filter(|name| match name.parts() {
                [format, _] => registry
                    .get_data_source(&format.as_ref().to_ascii_lowercase())
                    .is_err(),
                _ => true,
            })
            .map(|name| Vec::<String>::from(name.clone()))
            .filter(|reference| {
                !state.catalog_entries.contains_key(reference)
                    && !state.has_table_source(reference)
                    && state.pinned_table_status(reference).is_none()
            })
            .filter(|reference| seen.insert(reference.clone()))
            .take(MAX_TABLES)
            .collect::<Vec<_>>();
        if names.len() < 2 {
            return;
        }
        // Boxed, so that the lookups' state, with the catalog's, is not compiled into the
        // future of each statement that resolves a query.
        let entries = futures::stream::iter(names)
            .map(|reference| async {
                let status = manager
                    .get_table_or_view_within(&reference, staleness)
                    .await;
                (reference, status)
            })
            .buffer_unordered(MAX_LOOKUPS)
            .collect::<Vec<_>>()
            .boxed()
            .await;
        state.catalog_entries.extend(entries);
    }
}

/// The names of the tables that a query plan reads, as far as its common relational nodes and
/// the subqueries of their expressions show them, and the names of the CTEs it defines. The
/// tables of other nodes are looked up as they are read.
#[derive(Default)]
struct NamedReads {
    names: Vec<spec::ObjectName>,
    ctes: HashSet<String>,
}

impl NamedReads {
    /// Whether `name` may name one of the CTEs.
    fn may_be_cte(&self, name: &spec::ObjectName) -> bool {
        match name.parts() {
            [name] => self.ctes.contains(&name.as_ref().to_ascii_lowercase()),
            _ => false,
        }
    }

    fn plan(&mut self, plan: &spec::QueryPlan) {
        use spec::QueryNode;
        match &plan.node {
            QueryNode::Read {
                read_type: spec::ReadType::NamedTable(table),
                is_streaming: false,
            } if table.temporal.is_none() => self.names.push(table.name.clone()),
            QueryNode::Project {
                input, expressions, ..
            } => {
                if let Some(input) = input {
                    self.plan(input);
                }
                self.exprs(expressions);
            }
            QueryNode::Filter { input, condition } => {
                self.plan(input);
                self.expr(condition);
            }
            QueryNode::Join(join) => {
                self.plan(&join.left);
                self.plan(&join.right);
                if let Some(spec::JoinCriteria::On(condition)) = &join.join_criteria {
                    self.expr(condition);
                }
            }
            QueryNode::LateralJoin {
                left,
                right,
                join_condition,
                ..
            } => {
                self.plan(left);
                self.plan(right);
                if let Some(condition) = join_condition {
                    self.expr(condition);
                }
            }
            QueryNode::SetOperation(operation) => {
                self.plan(&operation.left);
                self.plan(&operation.right);
            }
            QueryNode::UnionAll { inputs } => {
                for input in inputs {
                    self.plan(input);
                }
            }
            QueryNode::Aggregate(aggregate) => {
                self.plan(&aggregate.input);
                self.exprs(&aggregate.grouping);
                for set in aggregate.grouping_sets.iter().flatten() {
                    self.exprs(set);
                }
                self.exprs(&aggregate.aggregate);
                if let Some(having) = &aggregate.having {
                    self.expr(having);
                }
            }
            QueryNode::Sort { input, order, .. } => {
                self.plan(input);
                for order in order {
                    self.expr(&order.child);
                }
            }
            QueryNode::WithCtes { input, ctes, .. } => {
                for cte in ctes {
                    self.ctes.insert(cte.name.as_ref().to_ascii_lowercase());
                    self.plan(&cte.query);
                }
                self.plan(input);
            }
            QueryNode::WithRelations { root, references } => {
                self.plan(root);
                for reference in references {
                    self.plan(reference);
                }
            }
            QueryNode::Deduplicate(spec::Deduplicate { input, .. })
            | QueryNode::Sample(spec::Sample { input, .. })
            | QueryNode::Limit { input, .. }
            | QueryNode::PipeInput { input }
            | QueryNode::SubqueryAlias { input, .. }
            | QueryNode::TableAlias { input, .. }
            | QueryNode::TableSample { input, .. }
            | QueryNode::Hint { input, .. }
            | QueryNode::ToDf { input, .. }
            | QueryNode::WithColumns { input, .. }
            | QueryNode::WithColumnsRenamed { input, .. }
            | QueryNode::Drop { input, .. }
            | QueryNode::Tail { input, .. }
            | QueryNode::Repartition { input, .. }
            | QueryNode::RepartitionByExpression { input, .. }
            | QueryNode::NamedWindows { input, .. }
            | QueryNode::WithParameters { input, .. } => self.plan(input),
            _ => {}
        }
    }

    fn exprs(&mut self, exprs: &[spec::Expr]) {
        for expr in exprs {
            self.expr(expr);
        }
    }

    fn expr(&mut self, expr: &spec::Expr) {
        use spec::Expr;
        match expr {
            Expr::InSubquery { expr, subquery, .. } => {
                self.expr(expr);
                self.plan(subquery);
            }
            Expr::ScalarSubquery { subquery } | Expr::Exists { subquery, .. } => {
                self.plan(subquery);
            }
            Expr::UnresolvedFunction(function) => {
                self.exprs(&function.arguments);
                for (_, argument) in &function.named_arguments {
                    self.expr(argument);
                }
                if let Some(filter) = &function.filter {
                    self.expr(filter);
                }
            }
            Expr::CallFunction { arguments, .. } => self.exprs(arguments),
            Expr::InList { expr, list, .. } => {
                self.expr(expr);
                self.exprs(list);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            Expr::IsDistinctFrom { left, right } | Expr::IsNotDistinctFrom { left, right } => {
                self.expr(left);
                self.expr(right);
            }
            Expr::SortOrder(order) => self.expr(&order.child),
            Expr::Alias { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::IsFalse(expr)
            | Expr::IsNotFalse(expr)
            | Expr::IsTrue(expr)
            | Expr::IsNotTrue(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr)
            | Expr::IsUnknown(expr)
            | Expr::IsNotUnknown(expr) => self.expr(expr),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use lakeserve_sql_analyzer::parser::parse_one_statement;
    use lakeserve_sql_analyzer::statement::from_ast_statement;

    use super::*;
    use crate::error::{PlanError, PlanResult};
    use crate::testing::{execute_sql, execute_sql_error};

    fn reads(sql: &str) -> PlanResult<(Vec<String>, Vec<String>)> {
        let spec::Plan::Query(plan) = from_ast_statement(parse_one_statement(sql)?)? else {
            return Err(PlanError::internal("not a query"));
        };
        let mut reads = NamedReads::default();
        reads.plan(&plan);
        let names = (reads.names.iter())
            .filter(|name| !reads.may_be_cte(name))
            .map(|name| Vec::<String>::from(name.clone()).join("."))
            .collect();
        let mut ctes = reads.ctes.into_iter().collect::<Vec<_>>();
        ctes.sort();
        Ok((names, ctes))
    }

    #[test]
    fn the_tables_of_joins_and_subqueries_are_read() -> PlanResult<()> {
        let (names, _) = reads(
            "SELECT s.name FROM db.part p, db.supplier s, db.partsupp ps \
             WHERE p.key = ps.part AND ps.cost = \
               (SELECT min(cost) FROM db.partsupp, db.nation WHERE nation = s.nation) \
             AND EXISTS (SELECT 1 FROM db.region r WHERE r.key = s.region) \
             AND s.key IN (SELECT key FROM c.db.preferred) \
             ORDER BY s.name",
        )?;
        assert_eq!(
            names,
            [
                "db.part",
                "db.supplier",
                "db.partsupp",
                "db.partsupp",
                "db.nation",
                "db.region",
                "c.db.preferred"
            ]
        );
        Ok(())
    }

    #[test]
    fn ctes_and_set_operations() -> PlanResult<()> {
        let (names, ctes) = reads(
            "WITH recent AS (SELECT * FROM db.orders WHERE day > 10), orders AS (SELECT 1 AS o) \
             SELECT * FROM recent JOIN orders ON true UNION ALL SELECT * FROM db.archive, Recent",
        )?;
        assert_eq!(names, ["db.orders", "db.archive"]);
        assert_eq!(ctes, ["orders", "recent"]);
        Ok(())
    }

    #[test]
    fn reads_of_versions_and_files_are_not_named_tables() -> PlanResult<()> {
        let (names, _) =
            reads("SELECT * FROM db.a VERSION AS OF 3, parquet.`/tmp/x` p, db.b WHERE p.k = b.k")?;
        assert_eq!(names, ["parquet./tmp/x", "db.b"]);
        Ok(())
    }

    #[tokio::test]
    async fn the_first_missing_table_is_the_one_reported() -> PlanResult<()> {
        let error = execute_sql_error(
            "SELECT * FROM default.first_missing, default.second_missing",
            false,
        )
        .await?;
        assert!(error.contains("first_missing"), "{error}");
        assert!(!error.contains("second_missing"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn ctes_shadow_the_tables_of_their_names() -> PlanResult<()> {
        let rows = execute_sql(
            "WITH missing AS (SELECT * FROM VALUES (1), (2) AS t(n)) \
             SELECT a.n FROM missing a, missing b WHERE a.n = b.n AND a.n > 1",
            false,
        )
        .await?;
        assert_eq!(rows.len(), 1);
        let error = execute_sql_error(
            "WITH missing AS (SELECT 1 AS n) SELECT * FROM missing, default.other_missing",
            false,
        )
        .await?;
        assert!(error.contains("other_missing"), "{error}");
        Ok(())
    }
}
