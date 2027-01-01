//! The reads of a temporary view. A view keeps the resolved plan of its query, whose sources show
//! their tables as they were when the view was created. A query of the view therefore reads the
//! tables again, as Spark does, and puts the sources it gets into the plan. The plan stays that
//! of the view: columns that a table has got since are not part of it, and one that it needs and
//! that is gone or has another type is an error.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::{Optimizer, OptimizerContext};
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::{LogicalPlan, TableScan, TableScanBuilder, TableSource};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{TableStatus, ViewPlan, ViewRead};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;

use super::read::TableColumns;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::quote_identifier;
use crate::resolver::state::PlanResolverState;

/// A source of a stored plan and what its read gives now.
struct Reread {
    name: String,
    stored: Arc<dyn TableSource>,
    current: Arc<dyn TableSource>,
}

impl PlanResolver<'_> {
    /// Notes, if a view is being created, that `read` of the table `reference` in a catalog, if
    /// it is one, gave `columns`.
    pub(super) fn record_view_read(
        &self,
        read: impl FnOnce() -> spec::ReadType,
        reference: Option<&[String]>,
        columns: &TableColumns,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let Some(reads) = &mut state.view_reads else {
            return Ok(());
        };
        let source = columns.source();
        if reads.iter().any(|read| Arc::ptr_eq(&read.source, source)) {
            return Ok(());
        }
        let only_in_session = match reference {
            Some(reference) => {
                let manager = self.ctx.extension::<CatalogManager>()?;
                let catalog = manager.catalog_of(reference)?;
                (catalog.is_of_one_session()).then(|| self.ctx.session_id())
            }
            None => None,
        };
        reads.push(ViewRead {
            read: read(),
            source: Arc::clone(source),
            metadata_columns: columns.metadata_columns(),
            only_in_session,
        });
        Ok(())
    }

    /// The stored plan of the temporary view `view`, reading what its tables have now.
    pub(super) async fn resolve_stored_view(
        &self,
        view: &TableStatus,
        plan: &ViewPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let named = plan.reads().iter().filter_map(|read| match &read.read {
            spec::ReadType::NamedTable(table) if table.temporal.is_none() => {
                Some(table.name.clone().into())
            }
            _ => None,
        });
        self.look_up_names_ahead(named, state).await;
        let mut rereads = vec![];
        for read in plan.reads() {
            // Another session has no such table, or another one of the same name.
            if (read.only_in_session.as_ref()).is_some_and(|id| *id != self.ctx.session_id()) {
                if let Some(reads) = &mut state.view_reads {
                    reads.push(read.clone());
                }
                continue;
            }
            let columns: HashSet<_> = read.metadata_columns.iter().cloned().collect();
            let outer = state.replace_metadata_columns(columns);
            let current = self.resolve_query_read(read.read.clone(), state).await;
            state.replace_metadata_columns(outer);
            if let Some(current) = scanned_source(&current?)? {
                rereads.push(Reread {
                    name: read_name(&read.read),
                    stored: Arc::clone(&read.source),
                    current,
                });
            }
        }
        let plan = plan.plan().as_ref().clone();
        if rereads.is_empty() {
            return Ok(plan);
        }
        if self.first_change(&plan, &rereads)?.is_none() {
            return Ok(with_current_sources(plan, &rereads)?);
        }
        // The change may be of a column that the view does not use.
        let plan = Optimizer::with_rules(vec![Arc::new(OptimizeProjections::new())]).optimize(
            plan,
            &OptimizerContext::new(),
            |_, _| {},
        )?;
        match self.first_change(&plan, &rereads)? {
            Some((table, changes)) => Err(incompatible_columns(view, table, &changes)),
            None => Ok(with_current_sources(plan, &rereads)?),
        }
    }

    /// The first of the tables whose columns, those that `plan` scans, are not what they were,
    /// with what changed.
    fn first_change<'a>(
        &self,
        plan: &LogicalPlan,
        rereads: &'a [Reread],
    ) -> PlanResult<Option<(&'a str, Vec<String>)>> {
        let mut scans = vec![];
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Some(reread) = reread_of(scan, rereads)
            {
                let columns = match &scan.projection {
                    Some(projection) => projection.clone(),
                    None => (0..scan.source.schema().fields().len()).collect(),
                };
                scans.push((reread, columns));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        for (reread, columns) in scans {
            let (stored, current) = (reread.stored.schema(), reread.current.schema());
            let mut changes = vec![];
            for index in columns {
                let field = stored.field(index);
                let path = quote_identifier(field.name());
                match current.column_with_name(field.name()) {
                    Some((_, now)) => {
                        self.compare_types(&path, field.data_type(), now.data_type(), &mut changes)?
                    }
                    None => changes.push(format!(
                        "{path} {} has been removed",
                        self.unquoted_sql_type(field.data_type())?
                    )),
                }
            }
            if !changes.is_empty() {
                return Ok(Some((&reread.name, changes)));
            }
        }
        Ok(None)
    }

    /// Adds to `changes` how the type `now` of the column or field `path` differs from `before`.
    fn compare_types(
        &self,
        path: &str,
        before: &DataType,
        now: &DataType,
        changes: &mut Vec<String>,
    ) -> PlanResult<()> {
        if before == now {
            return Ok(());
        }
        match (before, now) {
            (DataType::Struct(before), DataType::Struct(now)) => {
                for field in before {
                    let path = format!("{path}.{}", quote_identifier(field.name()));
                    match now.iter().find(|other| other.name() == field.name()) {
                        Some(other) => self.compare_types(
                            &path,
                            field.data_type(),
                            other.data_type(),
                            changes,
                        )?,
                        None => changes.push(format!(
                            "{path} {} has been removed",
                            self.unquoted_sql_type(field.data_type())?
                        )),
                    }
                }
                for field in now {
                    if before.iter().all(|other| other.name() != field.name()) {
                        changes.push(format!(
                            "{path}.{} {} has been added",
                            quote_identifier(field.name()),
                            self.unquoted_sql_type(field.data_type())?
                        ));
                    }
                }
            }
            (DataType::List(before), DataType::List(now)) => {
                let path = format!("{path}.`element`");
                self.compare_types(&path, before.data_type(), now.data_type(), changes)?;
            }
            _ => {
                let before = self.unquoted_sql_type(before)?;
                let now = self.unquoted_sql_type(now)?;
                if before != now {
                    changes.push(format!("{path} type has changed from {before} to {now}"));
                }
            }
        }
        Ok(())
    }

    fn unquoted_sql_type(&self, data_type: &DataType) -> PlanResult<String> {
        Ok(self.sql_type(data_type)?.trim_matches('"').to_string())
    }
}

fn reread_of<'a>(scan: &TableScan, rereads: &'a [Reread]) -> Option<&'a Reread> {
    (rereads.iter()).find(|reread| Arc::ptr_eq(&reread.stored, &scan.source))
}

/// The source of the one table that `plan`, of a read, scans.
fn scanned_source(plan: &LogicalPlan) -> Result<Option<Arc<dyn TableSource>>> {
    let mut source = None;
    plan.apply(|node| {
        Ok(match node {
            LogicalPlan::TableScan(scan) => {
                source = Some(Arc::clone(&scan.source));
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(source)
}

/// `plan` with the current sources, which have all columns that it scans.
fn with_current_sources(plan: LogicalPlan, rereads: &[Reread]) -> Result<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::TableScan(scan) => {
            let Some(reread) = reread_of(&scan, rereads) else {
                return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
            };
            let projection = current_projection(
                scan.projection.as_deref(),
                &scan.source.schema(),
                &reread.current.schema(),
            )?;
            let before = scan.projected_schema;
            let scan = TableScanBuilder::new(scan.table_name, Arc::clone(&reread.current))
                .with_projection(projection)
                .with_filters(scan.filters)
                .with_fetch(scan.fetch)
                .build()?;
            changed |= scan.projected_schema != before;
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        }
        // A column may accept NULL now, or have other metadata.
        node if changed => Ok(Transformed::yes(node.recompute_schema()?)),
        node => Ok(Transformed::no(node)),
    })?;
    Ok(plan.data)
}

/// The columns of `current` that the columns `projection` of `stored` are.
fn current_projection(
    projection: Option<&[usize]>,
    stored: &Schema,
    current: &Schema,
) -> Result<Option<Vec<usize>>> {
    let names = |schema: &Schema| -> Vec<String> {
        (schema.fields().iter().map(|field| field.name().clone())).collect()
    };
    if names(stored) == names(current) {
        return Ok(projection.map(<[usize]>::to_vec));
    }
    let columns = match projection {
        Some(columns) => columns.to_vec(),
        None => (0..stored.fields().len()).collect(),
    };
    (columns.into_iter())
        .map(|column| Ok(current.index_of(stored.field(column).name())?))
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

/// What a read is of, as an error names it.
fn read_name(read: &spec::ReadType) -> String {
    let quoted = |parts: &mut dyn Iterator<Item = &str>| -> String {
        parts.map(quote_identifier).collect::<Vec<_>>().join(".")
    };
    match read {
        spec::ReadType::NamedTable(table) => {
            quoted(&mut table.name.parts().iter().map(|part| part.as_ref()))
        }
        spec::ReadType::DataSource(source) => {
            let parts = source.format.iter().chain(&source.paths);
            quoted(&mut parts.map(String::as_str))
        }
        _ => String::new(),
    }
}

fn incompatible_columns(view: &TableStatus, table: &str, changes: &[String]) -> PlanError {
    let view = (view.database.iter())
        .chain([&view.name])
        .map(|part| quote_identifier(part))
        .collect::<Vec<_>>()
        .join(".");
    PlanError::analysis(format!(
        "[INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION] View {view} plan references \
         table {table} whose data columns changed since the view plan was initially captured.\n\
         Column changes:\n- {}\n\
         This indicates the table has evolved and the view based on the plan must be recreated.",
        changes.join("\n- ")
    ))
}

impl TableColumns {
    /// The names of the metadata columns.
    fn metadata_columns(&self) -> BTreeSet<String> {
        let schema = self.source().schema();
        let fields = schema.fields().iter().skip(self.own());
        fields.map(|field| field.name().clone()).collect()
    }
}
