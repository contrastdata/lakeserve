//! Logs, traces and system events of a server: [`telemetry::init_telemetry`] sets up the
//! OpenTelemetry exporters and the system event log, and [`trace_execution_plan`] traces the
//! operators of a DataFusion plan.

pub mod error;
pub mod events;
mod execution;
mod loggers;
pub mod telemetry;

pub const SCOPE_NAME: &str = "lakeserve";

pub use execution::join_set::DefaultJoinSetTracer;
pub use execution::physical_plan::{TracingExecOptions, trace_execution_plan, traced_plan_as_run};
