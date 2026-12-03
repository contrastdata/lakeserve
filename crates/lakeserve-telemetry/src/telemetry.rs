use std::borrow::Cow;
use std::env;
use std::io::Write;
use std::sync::Mutex;
use std::time::Duration;

use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use fastrace::collector::{Config, Reporter, SpanRecord};
use fastrace_opentelemetry::OpenTelemetryReporter;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::config::{
    OtlpProtocol, SystemCatalogConfig, SystemCatalogStore, TelemetryConfig,
    TelemetryOtlpExporterConfig,
};
use lakeserve_system_store::{SystemStoreHandle, SystemStoreReader};
use log::{Log, debug};
use opentelemetry::InstrumentationScope;
use opentelemetry::logs::LoggerProvider;
use opentelemetry_appender_log::OpenTelemetryLogBridge;
use opentelemetry_otlp::{LogExporter, Protocol, SpanExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::{BatchConfigBuilder, BatchLogProcessor, SdkLoggerProvider};

use crate::SCOPE_NAME;
use crate::error::{TelemetryError, TelemetryResult};
use crate::events::{SystemEventLogProcessor, SystemEventReporter};
use crate::execution::join_set::DefaultJoinSetTracer;
use crate::loggers::composite::CompositeLogger;
use crate::loggers::span::SpanEventLogger;

const SERVICE_NAME: &str = "lakeserve";

/// Where an OTLP/HTTP collector takes trace spans, under its base URL.
const HTTP_TRACES_PATH: &str = "v1/traces";

/// Where an OTLP/HTTP collector takes log records, under its base URL.
const HTTP_LOGS_PATH: &str = "v1/logs";

enum TelemetryStatus {
    Uninitialized,
    Initialized(Box<TelemetryState>),
    Failed,
    Finalized,
}

#[derive(Default)]
struct TelemetryState {
    logger_provider: Option<SdkLoggerProvider>,
    runtime: Option<tokio::runtime::Handle>,
    actor_system: Option<ActorSystem>,
    system_store: Option<SystemStoreHandle>,
}

static TELEMETRY_STATUS: Mutex<TelemetryStatus> = Mutex::new(TelemetryStatus::Uninitialized);

pub fn init_telemetry(
    config: &TelemetryConfig,
    system_config: &SystemCatalogConfig,
) -> TelemetryResult<()> {
    init_telemetry_with_tracer(config, system_config, &DefaultJoinSetTracer)
}

/// Initializes telemetry as [`init_telemetry`] does, with `tracer` for what DataFusion spawns,
/// such as one that wraps [`DefaultJoinSetTracer`].
pub fn init_telemetry_with_tracer(
    config: &TelemetryConfig,
    system_config: &SystemCatalogConfig,
    tracer: &'static dyn JoinSetTracer,
) -> TelemetryResult<()> {
    let mut status = TELEMETRY_STATUS
        .lock()
        .map_err(|e| TelemetryError::internal(e.to_string()))?;

    match *status {
        TelemetryStatus::Uninitialized => {
            let mut state = TelemetryState::default();
            match init_traces(config, &mut state)
                .and_then(|()| init_system_store(system_config, &mut state))
                .and_then(|()| init_logs(config, &mut state))
                .and_then(|()| init_datafusion_telemetry(tracer))
            {
                Ok(()) => {
                    debug!("OpenTelemetry initialized");
                    *status = TelemetryStatus::Initialized(Box::new(state));
                    Ok(())
                }
                Err(e) => {
                    *status = TelemetryStatus::Failed;
                    Err(e)
                }
            }
        }
        TelemetryStatus::Initialized(_) => {
            Err(TelemetryError::internal("telemetry already initialized"))
        }
        TelemetryStatus::Failed => Err(TelemetryError::internal(
            "telemetry failed to initialize previously",
        )),
        TelemetryStatus::Finalized => Err(TelemetryError::internal(
            "telemetry has been finalized and cannot be re-initialized",
        )),
    }
}

fn init_system_store(
    config: &SystemCatalogConfig,
    state: &mut TelemetryState,
) -> TelemetryResult<()> {
    state.runtime = Some(tokio::runtime::Handle::try_current().map_err(|error| {
        TelemetryError::internal(format!("failed to get runtime handle: {error}"))
    })?);
    let mut actor_system = ActorSystem::new();
    let handle = match &config.store {
        SystemCatalogStore::Memory => Ok(SystemStoreHandle::memory(&mut actor_system)),
        SystemCatalogStore::Disk { path } => SystemStoreHandle::fjall(&mut actor_system, path),
    }
    .map_err(|error| {
        TelemetryError::internal(format!("failed to initialize system store: {error}"))
    })?;
    state.system_store = Some(handle);
    state.actor_system = Some(actor_system);
    Ok(())
}

fn init_traces(config: &TelemetryConfig, _: &mut TelemetryState) -> TelemetryResult<()> {
    if config.export_traces
        && let Some(endpoint) = &config.exporter.otlp.endpoint
    {
        let exporter = build_span_exporter(&config.exporter.otlp, endpoint)?;
        let reporter = OpenTelemetryReporter::new(
            exporter,
            Cow::Owned(get_resource()),
            get_instrumentation_scope(),
        );
        let reporter_config = Config::default()
            .report_interval(Duration::from_secs(config.traces_export_interval_secs));
        fastrace::set_reporter(reporter, reporter_config)
    } else {
        let reporter_config = Config::default().report_interval(Duration::MAX);
        // `NoOpReporter` rather than `ConsoleReporter`, which would print spans to the console a
        // second time.
        fastrace::set_reporter(NoOpReporter, reporter_config)
    }
    Ok(())
}

fn init_logs(config: &TelemetryConfig, state: &mut TelemetryState) -> TelemetryResult<()> {
    let primary =
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
            .format(move |buf, record| {
                let level = record.level();
                let target = record.target();
                let style = buf.default_level_style(level);
                let timestamp = buf.timestamp();
                let args = record.args();
                writeln!(buf, "[{timestamp} {style}{level}{style:#} {target}] {args}")
            })
            .build();
    let primary = Box::new(primary);
    let max_level = primary.filter();

    let mut secondary: Vec<Box<dyn Log>> = vec![];
    let system_store = state.system_store.clone();
    let mut provider = SdkLoggerProvider::builder().with_resource(get_resource());
    if let Some(store) = system_store {
        provider = provider.with_log_processor(SystemEventLogProcessor::new(store));
    }

    if config.export_logs
        && let Some(endpoint) = &config.exporter.otlp.endpoint
    {
        let exporter = build_log_exporter(&config.exporter.otlp, endpoint)?;
        let batch_config = BatchConfigBuilder::default()
            .with_scheduled_delay(Duration::from_secs(config.logs_export_interval_secs))
            .with_max_queue_size(
                usize::try_from(config.logs_export_max_queue_size)
                    .map_err(|_| TelemetryError::invalid("logs export max queue size"))?,
            )
            .with_max_export_batch_size(
                usize::try_from(config.logs_export_batch_size)
                    .map_err(|_| TelemetryError::invalid("logs export batch size"))?,
            )
            .build();
        let processor = BatchLogProcessor::builder(exporter)
            .with_batch_config(batch_config)
            .build();
        provider = provider.with_log_processor(processor);
    }
    let provider = provider.build();
    if config.export_logs && config.exporter.otlp.endpoint.is_some() {
        secondary.push(Box::new(OpenTelemetryLogBridge::new(&provider)));
    }
    state.logger_provider = Some(provider);
    if config.export_traces && config.exporter.otlp.endpoint.is_some() {
        secondary.push(Box::new(SpanEventLogger));
    }

    log::set_boxed_logger(Box::new(CompositeLogger::new(primary, secondary)))
        .map_err(|e| TelemetryError::internal(e.to_string()))?;
    log::set_max_level(max_level);
    Ok(())
}

fn init_datafusion_telemetry(tracer: &'static dyn JoinSetTracer) -> TelemetryResult<()> {
    set_join_set_tracer(tracer).map_err(|e| TelemetryError::internal(e.to_string()))?;
    Ok(())
}

pub fn shutdown_telemetry() {
    debug!("Shutting down OpenTelemetry...");
    fastrace::flush();
    let state = TELEMETRY_STATUS.lock().ok().and_then(|mut status| {
        let previous = std::mem::replace(&mut *status, TelemetryStatus::Finalized);
        match previous {
            TelemetryStatus::Initialized(state) => Some(state),
            previous => {
                *status = previous;
                None
            }
        }
    });
    if let Some(state) = state {
        if let Some(provider) = state.logger_provider {
            let _ = provider.shutdown();
        }
        if let (Some(runtime), Some(store)) = (state.runtime.clone(), state.system_store) {
            runtime.block_on(async {
                let _ = store.flush().await;
                let _ = store.shutdown().await;
            });
        }
        if let (Some(runtime), Some(mut actor_system)) = (state.runtime, state.actor_system) {
            runtime.block_on(actor_system.join());
        }
    }
}

pub fn global_system_store_reader() -> Option<SystemStoreReader> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => {
                state.system_store.as_ref().map(SystemStoreHandle::reader)
            }
            _ => None,
        })
}

pub fn global_system_event_reporter() -> Option<SystemEventReporter> {
    TELEMETRY_STATUS
        .lock()
        .ok()
        .and_then(|status| match &*status {
            TelemetryStatus::Initialized(state) => state.logger_provider.as_ref().map(|provider| {
                SystemEventReporter::new(provider.logger_with_scope(get_instrumentation_scope()))
            }),
            _ => None,
        })
}

/// A fastrace reporter that does nothing.
pub struct NoOpReporter;

impl Reporter for NoOpReporter {
    fn report(&mut self, _spans: Vec<SpanRecord>) {}
}

/// The exporter of trace spans to `endpoint`: over gRPC to the endpoint itself, or over HTTP to
/// its `/v1/traces`. Building it over gRPC needs a Tokio runtime.
fn build_span_exporter(
    config: &TelemetryOtlpExporterConfig,
    endpoint: &str,
) -> TelemetryResult<SpanExporter> {
    let timeout = Duration::from_secs(config.timeout_secs);
    let exporter = match http_protocol(&config.protocol) {
        None => SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .with_timeout(timeout)
            .build()?,
        Some(protocol) => SpanExporter::builder()
            .with_http()
            .with_endpoint(http_signal_url(endpoint, HTTP_TRACES_PATH))
            .with_protocol(protocol)
            .with_timeout(timeout)
            .build()?,
    };
    Ok(exporter)
}

/// The exporter of log records to `endpoint`: over gRPC to the endpoint itself, or over HTTP to
/// its `/v1/logs`. Building it over gRPC needs a Tokio runtime.
fn build_log_exporter(
    config: &TelemetryOtlpExporterConfig,
    endpoint: &str,
) -> TelemetryResult<LogExporter> {
    let timeout = Duration::from_secs(config.timeout_secs);
    let exporter = match http_protocol(&config.protocol) {
        None => LogExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint)
            .with_timeout(timeout)
            .build()?,
        Some(protocol) => LogExporter::builder()
            .with_http()
            .with_endpoint(http_signal_url(endpoint, HTTP_LOGS_PATH))
            .with_protocol(protocol)
            .with_timeout(timeout)
            .build()?,
    };
    Ok(exporter)
}

/// The OTLP/HTTP protocol of `protocol`, or `None` for gRPC.
fn http_protocol(protocol: &OtlpProtocol) -> Option<Protocol> {
    match protocol {
        OtlpProtocol::Grpc => None,
        OtlpProtocol::HttpBinary => Some(Protocol::HttpBinary),
        OtlpProtocol::HttpJson => Some(Protocol::HttpJson),
    }
}

/// The URL of `path` under the base URL `endpoint`. The OTLP exporter sends to an endpoint it is
/// given as is, so the signal's path is added here.
fn http_signal_url(endpoint: &str, path: &str) -> String {
    format!("{}/{path}", endpoint.trim_end_matches('/'))
}

fn get_resource() -> Resource {
    Resource::builder().with_service_name(SERVICE_NAME).build()
}

fn get_instrumentation_scope() -> InstrumentationScope {
    InstrumentationScope::builder(SCOPE_NAME)
        .with_version(env!("CARGO_PKG_VERSION"))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A local port that nothing listens on: building an exporter connects to nothing.
    const ENDPOINT: &str = "http://127.0.0.1:9";

    #[tokio::test]
    async fn every_protocol_builds_both_exporters() -> TelemetryResult<()> {
        for protocol in [
            OtlpProtocol::Grpc,
            OtlpProtocol::HttpBinary,
            OtlpProtocol::HttpJson,
        ] {
            let config = TelemetryOtlpExporterConfig {
                endpoint: Some(ENDPOINT.to_string()),
                protocol,
                timeout_secs: 1,
            };
            let _spans = build_span_exporter(&config, ENDPOINT)?;
            let _logs = build_log_exporter(&config, ENDPOINT)?;
        }
        Ok(())
    }

    #[test]
    fn http_signals_go_to_their_path_under_the_endpoint() {
        assert_eq!(
            http_signal_url("http://collector:4318", HTTP_TRACES_PATH),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            http_signal_url("http://collector:4318/otlp/", HTTP_LOGS_PATH),
            "http://collector:4318/otlp/v1/logs"
        );
    }
}
