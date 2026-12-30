//! Build a Lakeserve binary with additional sources, catalogs, planning rules and endpoints.
//!
//! `Server::new().run()` runs the stock CLI. The server owns the process's tracked global
//! allocator, logging, runtimes and signal handling. Call it once from `main`.
//!
//! ```no_run
//! fn main() -> std::process::ExitCode {
//!     lakeserve::Server::new().run()
//! }
//! ```

mod background;
mod banner;
mod budget;
mod cli;
mod client;
mod config;
mod coordinator;
mod governor;
mod huge_pages;
mod local;
mod metadata;
mod metrics;
mod node;
mod os;
mod page_tuner;
mod service;
mod shell;
mod spill;
mod start;
mod worker;

use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use datafusion::logical_expr::AggregateUDF;
use datafusion::optimizer::OptimizerRule;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_planner::ExtensionPlanner;
use datafusion::prelude::SessionContext;
use lakeserve_catalog::provider::CatalogProvider;
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;
pub use lakeserve_distributed::{
    DistributedScan, ExecutionCodec, ExecutionPlacement, RowCost, ScanUnit,
};
use lakeserve_session::runtime::SessionExtensions;
use lakeserve_source::datasource::DataSource;
pub use lakeserve_spark_connect::entrypoint::{Endpoint, EndpointShutdown};
use log::error;

use crate::cli::{Cli, Role};
use crate::config::Config;

/// Every allocation counts toward the server's memory, and toward the query whose work allocates
/// it, at the cost of a few thread-local updates: see `lakeserve_memory`.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<lakeserve_memory::mimalloc::MiMalloc> =
    lakeserve_memory::TrackingAllocator::new(
        lakeserve_memory::mimalloc::MiMalloc,
        &lakeserve_memory::SERVER,
    );

#[cfg(not(feature = "mimalloc"))]
#[global_allocator]
static GLOBAL: lakeserve_memory::TrackingAllocator<std::alloc::System> =
    lakeserve_memory::TrackingAllocator::new(std::alloc::System, &lakeserve_memory::SERVER);

/// Freed memory leaves the process after 500 ms rather than mimalloc's 1-4 s, which keeps
/// gigabytes of slack out of a busy worker, and the memory governor's thread returns it rather
/// than the threads that run queries. A shorter delay returns memory the next query allocates
/// again, which it then faults back in. While the process is well below its budget, the governor
/// returns it every ten seconds only.
///
/// mimalloc asks for no transparent huge pages until a server applies `memory.huge_pages` (see
/// `huge_pages`), so that what it maps before that keeps to the setting.
///
/// `MIMALLOC_PURGE_DELAY`, `MIMALLOC_GENERIC_COLLECT` and `MIMALLOC_ALLOW_THP` in the
/// environment override these.
#[cfg(feature = "mimalloc")]
fn configure_allocator() {
    if std::env::var_os("MIMALLOC_ALLOW_THP").is_none() {
        lakeserve_memory::mimalloc::set_transparent_huge_pages(false);
    }
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none() {
        lakeserve_memory::mimalloc::set_purge_delay(500);
    }
    if std::env::var_os("MIMALLOC_GENERIC_COLLECT").is_none() {
        lakeserve_memory::mimalloc::leave_purging_to_collect();
    }
}

/// What a coordinator or a worker has unless its configuration says otherwise: a block cache
/// beside its spill files ([`lakeserve_storage::AUTO_DISK_PATH`]). Uncached, a scan reads the
/// same objects again for each query, in requests of its own, so repeated queries fetch several
/// times the bytes a cache on the local disk would. `block_cache.disk.path = ""` turns it off.
fn server_defaults() -> [(&'static str, String); 1] {
    [(
        "block_cache.disk.path",
        lakeserve_storage::AUTO_DISK_PATH.to_string(),
    )]
}

/// Additions to the stock server, linked into the binary. Local sessions and coordinators
/// plan with the same extensions. A custom physical operator runs on the coordinator until
/// the distributed planner and worker codec understand it.
#[derive(Default)]
#[must_use]
pub struct Server {
    extensions: SessionExtensions,
    endpoints: Vec<Endpoint>,
    codecs: Vec<Arc<dyn ExecutionCodec>>,
}

impl Server {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a format by its source name, including any lake capabilities it exposes.
    pub fn with_source(mut self, source: Arc<dyn DataSource>) -> Self {
        self.extensions.sources.push(source);
        self
    }

    /// Share this named catalog across sessions, preserving the configured default catalog.
    pub fn with_catalog(mut self, catalog: Arc<dyn CatalogProvider>) -> Self {
        self.extensions.catalogs.push(catalog);
        self
    }

    /// Rewrite optimized logical plans after Lakeserve's own rewriters.
    pub fn with_rewriter(mut self, rewriter: Arc<dyn LogicalRewriter>) -> Self {
        self.extensions.rewriters.push(rewriter);
        self
    }

    /// Plan logical extensions the built-in planners did not handle.
    pub fn with_planner(mut self, planner: Arc<dyn ExtensionPlanner + Send + Sync>) -> Self {
        self.extensions.planners.push(planner);
        self
    }

    /// Finish setting up each local or coordinator session after its catalog, functions
    /// and planning rules are installed. Callbacks run in registration order. An error
    /// stops initialization and rejects that session. Workers do not run these callbacks.
    pub fn with_session_initializer(
        mut self,
        initialize: impl Fn(&SessionContext) -> datafusion::common::Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.extensions.initializers.push(Arc::new(initialize));
        self
    }

    /// Let SQL call an aggregate function by its name, which no other function may have. Workers
    /// run it too, so register it on every node.
    pub fn with_aggregate_function(mut self, function: Arc<AggregateUDF>) -> Self {
        self.extensions.aggregate_functions.push(function);
        self
    }

    /// Register a physical operator on both coordinator and worker. Its codec also
    /// describes which instances can be split, and at which scan boundaries.
    pub fn with_execution_codec(mut self, codec: Arc<dyn ExecutionCodec>) -> Self {
        self.codecs.push(codec);
        self
    }

    /// Append a rule to the logical optimizer.
    pub fn with_optimizer(mut self, rule: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        self.extensions.optimizer_rules.push(rule);
        self
    }

    /// Add a physical rule before the last filter pushdown.
    pub fn with_physical_optimizer(
        mut self,
        rule: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
    ) -> Self {
        self.extensions.physical_optimizer_rules.push(rule);
        self
    }

    /// Add a physical rule after join selection and before distribution enforcement.
    pub fn with_partitioning_rule(
        mut self,
        rule: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
    ) -> Self {
        self.extensions.partitioning_rules.push(rule);
        self
    }

    /// Serve another protocol on `start` and `coordinator`. The endpoint must enforce
    /// authentication and observe the server's shutdown signals.
    pub fn with_endpoint(mut self, endpoint: Endpoint) -> Self {
        self.endpoints.push(endpoint);
        self
    }

    /// Parse the process arguments and run the selected role.
    pub fn run(self) -> ExitCode {
        self.run_from(std::env::args_os())
    }

    /// Run with explicit CLI arguments, including the binary name.
    pub fn run_from(
        self,
        args: impl IntoIterator<Item = impl Into<std::ffi::OsString> + Clone>,
    ) -> ExitCode {
        let cli = Cli::parse_from(args);
        // A local command's failure goes to standard error once, not also as a server's log line.
        let local = matches!(cli.role, Role::Local(_));
        #[cfg(feature = "mimalloc")]
        configure_allocator();
        match dispatch(cli, self) {
            Ok(()) => ExitCode::SUCCESS,
            // `lakeserve local ... | head`: the reader has what it wanted.
            Err(e) if e.is::<shell::OutputClosed>() => ExitCode::SUCCESS,
            Err(e) => {
                if !local {
                    error!("{e}");
                }
                eprintln!("error: {e}");
                ExitCode::FAILURE
            }
        }
    }
}

fn dispatch(cli: Cli, server: Server) -> Result<(), Box<dyn Error>> {
    let file = cli.config.as_deref();
    let memory = os::memory_bytes();
    match cli.role {
        Role::Coordinator(args) => {
            let config = Config::load(file, &server_defaults())?;
            coordinator::run(config, memory, args, server)
        }
        Role::Worker(args) => {
            let config = Config::load(file, &server_defaults())?;
            worker::run(config, memory, args, server)
        }
        Role::Start(args) => start::run(file, memory, args, server),
        Role::Install(args) => service::install(file, args),
        Role::Uninstall => service::uninstall(),
        Role::Client(args) => client::run(args),
        Role::Local(args) => local::run(file, memory, args, server),
        Role::Password(args) => start::create_password_file(
            &args.file,
            "The password that clients of the coordinator must present.",
        ),
    }
}
