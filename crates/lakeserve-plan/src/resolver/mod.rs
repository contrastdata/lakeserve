use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, TableSchemaVersion};
use lakeserve_source::datasource::{OptionLayer, ReadSettings};

use crate::config::{DefaultTimestampType, PlanConfig};

mod command;
mod constraint;
mod data_type;
mod expression;
mod function;
pub(crate) mod inputs;
mod lakehouse;
mod literal;
pub mod plan;
pub(crate) mod query;
mod schema;
mod sql_function;
mod state;
mod tree;

pub(crate) use expression::{
    Unified, Widening, cast_implicitly, coerce_comparison_predicate, common_type, unify,
    with_units_of, with_units_of_value,
};

/// The target of an upload, as resolved before reading its body.
pub struct AppendSchema {
    pub version: TableSchemaVersion,
    pub schema: SchemaRef,
    pub properties: Vec<(String, String)>,
    format: String,
    location: Option<String>,
    lakehouse_table: LakehouseExecutionContext,
}

pub struct PlanResolver<'a> {
    ctx: &'a SessionContext,
    config: Arc<PlanConfig>,
    buffered_target: Option<TableSchemaVersion>,
}

impl<'a> PlanResolver<'a> {
    /// A resolver for what a catalog keeps, with the `settings` of the session that created it.
    fn with_settings_of_creation(&self, settings: &[(String, String)]) -> Self {
        Self {
            ctx: self.ctx,
            config: Arc::new(self.config.with_view_settings(settings)),
            buffered_target: self.buffered_target,
        }
    }

    pub fn new(ctx: &'a SessionContext, config: Arc<PlanConfig>) -> Self {
        Self {
            ctx,
            config,
            buffered_target: None,
        }
    }

    fn read_settings(&self) -> ReadSettings {
        ReadSettings {
            case_sensitive: self.config.case_sensitive,
            infer_partition_types: self.config.infer_partition_types,
            infer_timestamp_ntz: matches!(
                self.config.default_timestamp_type,
                DefaultTimestampType::TimestampNtz
            ),
        }
    }

    /// The options that the session gives every read and write of a table of `format`. They go before
    /// those of the statement, which replace them.
    fn session_options(&self, format: &str) -> Option<OptionLayer> {
        let items = &self.config.iceberg_options;
        (format.eq_ignore_ascii_case("iceberg") && !items.is_empty()).then(|| {
            OptionLayer::OptionList {
                items: items.clone(),
            }
        })
    }

    pub fn with_buffered_target(mut self, version: TableSchemaVersion) -> Self {
        self.buffered_target = Some(version);
        self
    }
}
