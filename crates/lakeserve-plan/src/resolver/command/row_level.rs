use std::borrow::Cow;
use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_expr::{Expr, LogicalPlan, SubqueryAlias};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{LakehouseOperation, TableKind};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::{DataSourceRegistry, OptionLayer, RowLevelTarget, SourceInfo};
use lakeserve_source::lakerelation::LakeRelationResolution;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) fn validate_row_level_condition(
        &self,
        command: &str,
        condition: &Expr,
    ) -> PlanResult<()> {
        if condition.is_volatile() {
            return Err(PlanError::AnalysisError(format!(
                "Non-deterministic expressions are not allowed in {command} conditions"
            )));
        }
        Ok(())
    }

    pub(super) async fn resolve_row_level_table_plan(
        &self,
        name: spec::ObjectName,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let read = spec::ReadNamedTable {
            name,
            temporal: None,
            sample: None,
            options: vec![],
        };
        let plan = spec::QueryPlan::new(spec::QueryNode::Read {
            read_type: spec::ReadType::NamedTable(Box::new(read)),
            is_streaming: false,
        });
        self.resolve_query_plan(plan, state).await
    }

    pub(super) fn apply_row_level_table_alias(
        &self,
        plan: LogicalPlan,
        alias: &str,
    ) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(plan),
            TableReference::Bare {
                table: Arc::from(alias.to_string()),
            },
        )?))
    }

    /// The table and write options that `name` stands for if it is no table itself but names a
    /// part of one to write to, such as the Iceberg branch in `table.branch_<name>`.
    pub(super) async fn selected_write_table(
        &self,
        name: &spec::ObjectName,
    ) -> PlanResult<Option<(spec::ObjectName, Vec<(String, String)>)>> {
        let Some((suffix, base)) = name.parts().split_last() else {
            return Ok(None);
        };
        if base.is_empty() {
            return Ok(None);
        }
        let manager = self.ctx.extension::<CatalogManager>()?;
        let Ok(status) = manager.get_table_or_view(base).await else {
            return Ok(None);
        };
        let TableKind::Table { format, .. } = &status.kind else {
            return Ok(None);
        };
        let Some(relations) = self
            .ctx
            .extension::<DataSourceRegistry>()?
            .get_lake_source_if_supported(format)?
            .and_then(|source| source.relation_provider())
        else {
            return Ok(None);
        };
        let LakeRelationResolution::Selected(selection) =
            relations.resolve_relation(suffix.as_ref())
        else {
            return Ok(None);
        };
        let Some(options) = selection.write_options else {
            return Err(PlanError::analysis(
                "Cannot write to table with time travel",
            ));
        };
        Ok(Some((spec::ObjectName::from(base.to_vec()), options)))
    }

    /// The table of `statement`, which changes some of its rows.
    pub(super) async fn resolve_row_level_target(
        &self,
        statement: &str,
        table: &spec::ObjectName,
    ) -> PlanResult<RowLevelTarget> {
        if let [format, path] = table.parts() {
            let format = format.as_ref().to_ascii_lowercase();
            let registry = self.ctx.extension::<DataSourceRegistry>()?;
            if let Ok(lake_source) = registry.get_lake_source(&format) {
                let location = path.as_ref().to_string();
                let metadata = lake_source
                    .infer_metadata(
                        &self.ctx.state(),
                        SourceInfo {
                            paths: vec![location.clone()],
                            lakehouse_table: None,
                            schema: None,
                            constraints: Default::default(),
                            partition_by: vec![],
                            bucket_by: None,
                            sort_order: vec![],
                            options: vec![],
                            settings: self.read_settings(),
                        },
                    )
                    .await?;
                let options = (self.session_options(&format).into_iter())
                    .chain([OptionLayer::TablePropertyList {
                        items: metadata.properties,
                    }])
                    .collect();
                return Ok(RowLevelTarget {
                    table_name: table.clone().into(),
                    format,
                    location,
                    partition_by: vec![],
                    options,
                    lakehouse_table: None,
                });
            }
        }

        let catalog_manager = self.ctx.extension::<CatalogManager>()?;
        let (table, selected, mut status) =
            match catalog_manager.get_table_or_view(table.parts()).await {
                Ok(status) => (Cow::Borrowed(table), vec![], status),
                Err(error) => match self.selected_write_table(table).await? {
                    Some((base, options)) => {
                        let status = catalog_manager.get_table_or_view(base.parts()).await?;
                        (Cow::Owned(base), options, status)
                    }
                    None => return Err(error.into()),
                },
            };
        if matches!(status.kind, TableKind::Table { .. }) {
            // A write builds on the catalog's current state of the table, not state held for reads.
            status = catalog_manager
                .get_table_for_commit(table.parts())
                .await
                .map_err(PlanError::from)?;
        }
        let name = status.quoted_name();
        match status.kind {
            TableKind::Table {
                location,
                format,
                partition_by,
                properties,
                ..
            } => {
                let normalized_format = format.to_ascii_lowercase();
                let registry = self.ctx.extension::<DataSourceRegistry>()?;
                let source = registry.get_lake_source_if_supported(&normalized_format)?;
                if source.is_none() {
                    return Err(unsupported_operation(&name, statement));
                }
                let location = location.ok_or_else(|| {
                    PlanError::invalid(format!("table does not have a location: {table:?}"))
                })?;
                let table_name: Vec<String> = table.into_owned().into();
                let lakehouse_table = self
                    .resolve_lakehouse_table_context(
                        &table_name,
                        LakehouseOperation::Write,
                        Some(&normalized_format),
                        vec![],
                    )
                    .await?;
                let options = (self.session_options(&normalized_format).into_iter())
                    .chain([
                        OptionLayer::TablePropertyList { items: properties },
                        OptionLayer::OptionList { items: selected },
                    ])
                    .collect();
                Ok(RowLevelTarget {
                    table_name,
                    format: normalized_format,
                    location,
                    partition_by: partition_by.into_iter().map(|field| field.column).collect(),
                    options,
                    lakehouse_table: Some(lakehouse_table),
                })
            }
            _ => Err(unsupported_operation(&name, statement)),
        }
    }
}

/// The error of `statement` for a `table`, quoted, whose rows it cannot change.
fn unsupported_operation(table: &str, statement: &str) -> PlanError {
    PlanError::condition(
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        &[("tableName", table), ("operation", statement)],
    )
}
