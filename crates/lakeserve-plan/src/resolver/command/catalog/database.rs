use datafusion_expr::LogicalPlan;
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::provider::{AlterDatabaseOptions, CreateDatabaseOptions};
use lakeserve_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;

impl PlanResolver<'_> {
    pub(in super::super) fn resolve_catalog_create_database(
        &self,
        database: spec::ObjectName,
        definition: spec::DatabaseDefinition,
    ) -> PlanResult<LogicalPlan> {
        let spec::DatabaseDefinition {
            if_not_exists,
            comment,
            location,
            properties,
        } = definition;
        let command = CatalogCommand::CreateDatabase {
            database: database.into(),
            options: CreateDatabaseOptions {
                if_not_exists,
                comment,
                location,
                properties,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) fn resolve_catalog_alter_database(
        &self,
        database: spec::ObjectName,
        operation: spec::AlterDatabaseOperation,
    ) -> PlanResult<LogicalPlan> {
        use spec::AlterDatabaseOperation as Operation;

        let options = match operation {
            Operation::SetLocation { location } => AlterDatabaseOptions::SetLocation { location },
            Operation::SetProperties { properties } => {
                AlterDatabaseOptions::SetProperties { properties }
            }
            Operation::UnsetProperties { keys } => AlterDatabaseOptions::UnsetProperties { keys },
        };
        self.resolve_catalog_command(CatalogCommand::AlterDatabase {
            database: database.into(),
            options,
        })
    }
}
