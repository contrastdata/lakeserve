use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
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

/// The target of an upload, as resolved before reading its body.
pub struct AppendSchema {
    pub version: IcebergSchemaVersion,
    pub schema: SchemaRef,
    pub properties: Vec<(String, String)>,
}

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
