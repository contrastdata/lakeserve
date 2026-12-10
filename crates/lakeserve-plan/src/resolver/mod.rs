use std::sync::Arc;

use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::catalog::IcebergSchemaVersion;

use crate::config::PlanConfig;

mod command;
mod constraint;
mod data_type;
mod expression;
mod function;
mod lakehouse;
mod literal;
pub mod plan;
mod query;
mod schema;
mod state;
mod tree;

pub struct PlanResolver<'a> {
    ctx: &'a SessionContext,
    config: Arc<PlanConfig>,
    buffered_target: Option<IcebergSchemaVersion>,
}

impl<'a> PlanResolver<'a> {
    pub fn new(ctx: &'a SessionContext, config: Arc<PlanConfig>) -> Self {
        Self {
            ctx,
            config,
            buffered_target: None,
        }
    }

    pub fn with_buffered_target(mut self, version: IcebergSchemaVersion) -> Self {
        self.buffered_target = Some(version);
        self
    }
}
