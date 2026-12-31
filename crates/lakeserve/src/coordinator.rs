//! The coordinator role: serves Spark Connect, and places queries on workers when it has a mesh
//! secret.

use std::error::Error;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use lakeserve_common::config::AppConfig;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_distributed::{
    BackgroundOptions, CLUSTERED_SESSION_DEFAULTS, Cluster, DistributedJobRunnerFactory,
    ExecutionCodec, ExecutionCodecs, Placements, serve_slices,
};
use lakeserve_execution::admission::{
    Admission, AdmissionConfig, AdmissionOptions, DEFAULT_MAX_QUEUED, MemoryAdmissionMode,
};
use lakeserve_mesh::{BlockReadSink, Coordinator, Secret};
use lakeserve_object_store::cleanup;
use lakeserve_pgwire::{PgEndpoint, endpoint as pg_endpoint};
use lakeserve_session::optimizer::local_physical_optimizer_rules;
use lakeserve_session::runtime::SessionExtensions;
use lakeserve_session::session_factory::RuntimeJobRunnerFactory;
use lakeserve_spark_connect::auth::{Password, read_password_files, scram_file};
use lakeserve_spark_connect::entrypoint::{AdmissionControl, ServerServices, serve_with};
use lakeserve_spark_connect::http::{AllowedHosts, HttpEndpoint};
use lakeserve_spark_connect::insert::{AsyncInserts, buffer_options};
use lakeserve_spark_connect::query_events::QueryCounters;
use log::{info, warn};
use tokio::net::TcpListener;

use crate::banner::print_contrast_link;
use crate::budget::{MemoryBudget, NodeRole};
use crate::cli::CoordinatorArgs;
use crate::config::Config;
use crate::metrics::Served;
use crate::node::{Node, Runtimes, TelemetryGuard, finish_cleanups, read_secret, shutdown_signal};
use crate::os::Preload;
use crate::spill::place_spill_files;

/// How long a server that is otherwise ready waits for the rest of its executable. The file has
/// been read since the server began to start, so little is left on all but slow disks, where the
/// queries of a server that answers late would not be faster for it.
const PRELOAD_WAIT: Duration = Duration::from_secs(2);

/// Runs the coordinator: its [`Engine`], and the Spark Connect and HTTP endpoints that clients
/// reach it on, until the process is told to stop.
pub(crate) fn run(
    mut config: Config,
    memory: u64,
    args: CoordinatorArgs,
    server: crate::Server,
) -> Result<(), Box<dyn Error>> {
    let access = clients(
        args.address,
        args.http_address.into_iter().chain(args.pg_address),
        args.password_file.is_some(),
        args.no_password,
    )?;
    let secret = args
        .mesh_secret_file
        .as_deref()
        .map(read_secret)
        .transpose()?;
    let password = args
        .password_file
        .as_deref()
        .map(read_password)
        .transpose()?;
    let without_scram = password
        .as_ref()
        .is_some_and(|password| password.scram_verifier().is_none());
    // A SCRAM file that could not be taken has been warned of as it was read.
    let scram_problem = password
        .as_ref()
        .is_some_and(|password| password.scram_problem().is_some());
    let banner = std::mem::take(&mut config.banner);
    let pg = std::mem::take(&mut config.pg);
    let pg_tls = match (&args.pg_tls.pg_tls_cert, &args.pg_tls.pg_tls_key) {
        (Some(cert), Some(key)) => Some(lakeserve_pgwire::tls::server_config(cert, key)?),
        _ => None,
    };
    let options = EngineOptions {
        extensions: server.extensions,
        codecs: server.codecs,
        metrics_address: args.metrics_address,
        mesh: secret.map(|secret| (secret, args.mesh_address)),
        cleanups: CleanupWait::Settle,
    };
    run_engine(config, memory, options, async move |mut engine: Engine| {
        if access == Clients::Unauthenticated {
            warn!(
                "--no-password: clients connect without a password on addresses beyond this \
                 host, which only an authenticating proxy or a trusted network protects"
            );
        }
        engine.services.password = password;
        let listener = TcpListener::bind(args.address).await?;
        info!(
            "Spark Connect endpoint listening on {}",
            listener.local_addr()?
        );
        let http = match args.http_address {
            Some(address) => Some(HttpEndpoint {
                listener: TcpListener::bind(address).await?,
                allowed_hosts: AllowedHosts::new(args.http_allowed_host.clone()),
                contrast_link: banner.contrast_link,
            }),
            None => None,
        };
        let mut endpoints = server.endpoints;
        if let Some(address) = args.pg_address {
            if pg.require_tls && pg_tls.is_none() {
                return Err(
                    "pg.require_tls needs --pg-tls-cert and --pg-tls-key for the PostgreSQL endpoint"
                        .into(),
                );
            }
            let listener = TcpListener::bind(address)
                .await
                .map_err(|e| format!("cannot listen for PostgreSQL clients on {address}: {e}"))?;
            info!(
                "PostgreSQL endpoint listening on {}{}",
                listener.local_addr()?,
                if pg_tls.is_some() { ", with TLS" } else { "" }
            );
            if pg.password_auth == lakeserve_pgwire::PasswordAuth::Scram
                && let Some(file) = &args.password_file
                && without_scram
                && !scram_problem
            {
                warn!(
                    "{} has no SCRAM-SHA-256 verifier beside it ({}), as it was written before \
                     Lakeserve wrote one: PostgreSQL clients cannot log in until the password is \
                     written again with `lakeserve password --file {}`",
                    file.display(),
                    scram_file(file).display(),
                    file.display()
                );
            }
            if pg_tls.is_none()
                && !is_loopback(address)
                && pg.password_auth == lakeserve_pgwire::PasswordAuth::Password
            {
                warn!(
                    "pg.password_auth = \"password\" sends the password in clear: give \
                     --pg-tls-cert and --pg-tls-key for clients beyond this host"
                );
            }
            endpoints.push(pg_endpoint(
                listener,
                PgEndpoint {
                    tls: pg_tls,
                    password_auth: pg.password_auth,
                    max_connections: pg.max_connections,
                    require_tls: pg.require_tls,
                },
            ));
        }
        // Clients can connect, and their requests wait: the first queries would otherwise compete
        // with the rest of the executable for the disk, and find their own code missing.
        if let Some(preload) = engine.preload.take() {
            preload.finished(PRELOAD_WAIT).await;
        }
        print_contrast_link(&banner);
        let admission = Arc::clone(&engine.admission);
        serve_with(
            listener,
            http,
            endpoints,
            async {
                shutdown_signal().await;
                admission.close();
            },
            engine.app,
            engine.services,
        )
        .await
    })
}

/// What a coordinator runs queries with, however its statements reach it: the configuration,
/// and the services that its sessions share. [`run_engine`] builds it for the coordinator that
/// clients connect to and for `lakeserve local` alike, so that both plan and run queries the
/// same way.
pub(crate) struct Engine {
    pub app: Arc<AppConfig>,
    /// The services for a session manager; without a password, which only endpoints check.
    pub services: ServerServices,
    /// Where requests wait for a place, which a stopping server closes.
    pub admission: Arc<Admission>,
    /// The executable, which may still be being read from the disk.
    pub preload: Option<Preload>,
}

/// What differs between the ways an [`Engine`] runs.
pub(crate) struct EngineOptions {
    pub extensions: SessionExtensions,
    pub codecs: Vec<Arc<dyn ExecutionCodec>>,
    /// Serve Prometheus metrics at `/metrics` on this address.
    pub metrics_address: Option<SocketAddr>,
    /// The secret and mesh address of a coordinator with workers, which places queries on them.
    pub mesh: Option<(Secret, SocketAddr)>,
    pub cleanups: CleanupWait,
}

/// How long an engine that stops waits for the cleanups of failed writes.
pub(crate) enum CleanupWait {
    /// Until they have been quiet for a moment, for writes that stopping the server dropped,
    /// whose cleanups start a little later: a server's.
    Settle,
    /// For those that still run only: a command's, whose statements have all ended.
    Running,
}

/// Starts an [`Engine`] from `config` on a machine of `memory` bytes, runs `body` with it, and
/// stops it once `body` returns.
#[expect(
    clippy::disallowed_methods,
    reason = "the coordinator describes its own cores"
)]
pub(crate) fn run_engine(
    mut config: Config,
    memory: u64,
    options: EngineOptions,
    body: impl AsyncFnOnce(Engine) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let EngineOptions {
        mut extensions,
        codecs,
        metrics_address,
        mesh,
        cleanups,
    } = options;
    let codecs = Arc::new(ExecutionCodecs::try_new(codecs)?);
    let clustered = mesh.is_some();
    if clustered {
        apply_clustered_defaults(&mut config.app);
    }
    let budget = MemoryBudget::new(&config, memory, NodeRole::Coordinator)?;
    let spill = place_spill_files(&mut config)?;
    let Config {
        app,
        block_cache,
        admission: admission_config,
        mesh: mesh_config,
        ..
    } = config;
    let app = Arc::new(app);
    let runtimes = Runtimes::try_new(&app, mesh_config.threads, false)?;
    // Telemetry starts on the runtime and shuts down outside it, as shutting down blocks on it.
    let _telemetry = runtimes.block_on(async { TelemetryGuard::try_new(&app) })?;
    runtimes.block_on(async {
        let queries = Arc::new(QueryCounters::default());
        // The buffer of inserts, made once the node has its memory, which its metrics report.
        let inserts = Arc::new(OnceLock::new());
        // Where the server puts its table maintenance once it starts it, for the metrics.
        let maintenance = Arc::<OnceLock<_>>::default();
        let local_cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        admission_config.install_cpu_slots(local_cores);
        let admission = admission_options(&admission_config, local_cores);
        info!("admission: {admission:?}");
        let admission = Arc::new(Admission::new(admission));
        // Where the queries of a coordinator with workers run.
        let placements = clustered.then(Arc::<Placements>::default);
        let mut node = Node::start(
            &app,
            &block_cache,
            if clustered {
                Deployment::Mesh
            } else {
                Deployment::SingleProcess
            },
            &budget,
            spill,
            &runtimes.handle(),
            metrics_address,
            Some(Served {
                queries: Arc::clone(&queries),
                admission: Arc::clone(&admission),
                placements: placements.clone(),
                inserts: Arc::clone(&inserts),
                maintenance: Arc::clone(&maintenance),
            }),
        )?;
        let cluster = start_cluster(
            mesh.map(|(secret, address)| {
                let block_reads = serve_slices(Arc::clone(&node.block_cache));
                (secret, address, mesh_config.compression, block_reads)
            }),
            &admission_config,
            &runtimes,
            &admission,
            local_cores,
            node.resources.cardinality_history.clone(),
            placements.unwrap_or_default(),
            codecs,
        )
        .await?;
        let mut resources = node.resources.clone();
        if let Some(cluster) = &cluster {
            extensions.partitioning_rules.insert(
                0,
                Arc::new(lakeserve_distributed::CostedJoinDistribution::new(
                    cluster.clone(),
                )),
            );
        } else {
            // These rules introduce operators that run only in a single process.
            extensions
                .physical_optimizer_rules
                .splice(0..0, local_physical_optimizer_rules());
        }
        resources.extensions = extensions;
        // A buffered commit finishes previously admitted requests. It needs a place
        // even when SIGTERM has closed admission to new requests.
        let commits = Arc::clone(&admission);
        // Even when every input is converting at once the two representations
        // together leave half the execution pool for writers and other queries.
        let mut options = buffer_options(&app.insert);
        options.max_size = options.max_size.min(budget.execution / 4);
        let buffer = AsyncInserts::new(
            options,
            &resources.memory_pool,
            Arc::new(move |_| {
                let commits = Arc::clone(&commits);
                Box::pin(async move {
                    Ok(Box::new(commits.admit_buffered_commit().await?) as Box<dyn Send + Sync>)
                })
            }),
        );
        let _ = inserts.set(Arc::clone(&buffer));
        let job_runners = DistributedJobRunnerFactory::new_with_background_limit(
            cluster,
            BackgroundOptions {
                runtime: runtimes.background().clone(),
                scan_bytes_threshold: admission_config.background_scan_bytes,
                max_waiting: admission_config.background_max_queued,
            },
            admission_config.background_max_running,
        )
        .with_memory_admission(admission_config.memory == MemoryAdmissionMode::On)
        .with_inflight(
            admission_config.inflight,
            resources.plan_artifacts.as_ref(),
            &admission,
        )
        .with_written_files_warmed(block_cache.disk.write_through)
        .with_resources(node.process_resources(local_cores));
        let engine = Engine {
            app: Arc::clone(&app),
            services: ServerServices {
                runtime: runtimes.handle(),
                resources,
                job_runners: Box::new(RuntimeJobRunnerFactory::new(
                    Box::new(job_runners),
                    runtimes.operators().clone(),
                )),
                admission: admission_control(Arc::clone(&admission)),
                queries,
                password: None,
                inserts: Some(buffer),
                maintenance,
            },
            admission,
            preload: node.preload.take(),
        };
        let result = body(engine).await;
        match cleanups {
            CleanupWait::Settle => finish_cleanups().await,
            // The statements ran to their end, so the cleanups of their failed writes have
            // started: a stopping server's quiet moment would only add to every command.
            CleanupWait::Running if cleanup::process().pending() > 0 => finish_cleanups().await,
            CleanupWait::Running => {}
        }
        drop(node);
        result
    })
}

/// Who may connect to a coordinator.
#[derive(Debug, PartialEq, Eq)]
enum Clients {
    /// Clients that present the password.
    WithPassword,
    /// Any client, on loopback addresses only.
    Local,
    /// Any client, on an address beyond this host, as `--no-password` allows.
    Unauthenticated,
}

/// Who may connect to a coordinator on `address` and its other endpoints' `http_address`: a coordinator without a
/// password listens on loopback addresses only, unless `no_password` says that something in
/// front of it authenticates clients, as Redis's protected mode does. The metrics endpoint, which
/// is read-only, and the mesh, which has its own secret, are not counted.
fn clients(
    address: SocketAddr,
    http_address: impl IntoIterator<Item = SocketAddr>,
    password_file: bool,
    no_password: bool,
) -> Result<Clients, String> {
    if password_file {
        return Ok(Clients::WithPassword);
    }
    let Some(open) = std::iter::once(address)
        .chain(http_address)
        .find(|address| !is_loopback(*address))
    else {
        return Ok(Clients::Local);
    };
    if no_password {
        return Ok(Clients::Unauthenticated);
    }
    Err(format!(
        "{open} is not a loopback address, so clients need a password: create a file with \
         `lakeserve password --file FILE` and pass `--password-file FILE`, or pass \
         `--no-password` if a proxy or a private network authenticates clients"
    ))
}

/// Whether only this host reaches `address`; an IPv4-mapped IPv6 address counts as its IPv4
/// address.
pub(crate) fn is_loopback(address: SocketAddr) -> bool {
    address.ip().to_canonical().is_loopback()
}

fn read_password(path: &Path) -> Result<Password, Box<dyn Error>> {
    Ok(read_password_files(path)?)
}

/// Admits each request when `admission` has a place for it, which the request's execution holds
/// until it ends.
fn admission_control(admission: Arc<Admission>) -> AdmissionControl {
    Arc::new(move |deadline| {
        let admission = Arc::clone(&admission);
        Box::pin(
            async move { Ok(Box::new(admission.admit(deadline).await?) as Box<dyn Send + Sync>) },
        )
    })
}

/// Sets the session defaults of a coordinator with workers where the configuration leaves them.
fn apply_clustered_defaults(config: &mut AppConfig) {
    for (key, value) in CLUSTERED_SESSION_DEFAULTS {
        config
            .session
            .entry(key.to_string())
            .or_insert_with(|| value.to_string());
    }
}

/// Listens for workers on the mesh if the coordinator has a mesh secret, with the bounds on queries
/// following the workers as they join and leave, and answers their reads of the footers it planned
/// with.
async fn start_cluster(
    mesh: Option<(
        Secret,
        SocketAddr,
        lakeserve_mesh::MeshCompression,
        Option<BlockReadSink>,
    )>,
    config: &AdmissionConfig,
    runtimes: &Runtimes,
    admission: &Arc<Admission>,
    local_cores: usize,
    history: Option<Arc<CardinalityHistory>>,
    placements: Arc<Placements>,
    codecs: Arc<ExecutionCodecs>,
) -> Result<Option<Cluster>, Box<dyn Error>> {
    let Some((secret, mesh_address, compression, block_reads)) = mesh else {
        return Ok(None);
    };
    let (mut coordinator, address) =
        Coordinator::bind_serving(mesh_address, secret, runtimes.mesh().clone(), block_reads)
            .await?;
    coordinator.compression = compression;
    info!("mesh listening on {address}");
    follow_workers(
        &coordinator,
        config,
        admission,
        local_cores,
        codecs.fingerprint(),
    );
    // Workers report what their stages observe to the coordinator's history.
    Ok(Some(Cluster::with_codecs(
        coordinator,
        history,
        placements,
        codecs,
    )))
}

/// The bounds on queries that run on `cores` cores, but those the configuration sets.
fn admission_options(config: &AdmissionConfig, cores: usize) -> AdmissionOptions {
    AdmissionOptions {
        max_running: config.max_running.unwrap_or(2 * cores),
        max_queued: config.max_queued.unwrap_or(DEFAULT_MAX_QUEUED),
        wait: config.wait(),
    }
}

/// Queries run on the workers' cores while there are workers: the bounds on queries follow them
/// as workers join and leave.
fn follow_workers(
    coordinator: &Coordinator,
    config: &AdmissionConfig,
    admission: &Arc<Admission>,
    local_cores: usize,
    fingerprint: u64,
) {
    let mut membership = coordinator.membership();
    let (config, admission) = (config.clone(), Arc::clone(admission));
    tokio::spawn(async move {
        loop {
            let cores: usize = membership
                .borrow_and_update()
                .workers
                .iter()
                .filter(|worker| worker.build_fingerprint == fingerprint)
                .map(|worker| worker.cores as usize)
                .sum();
            let options = admission_options(&config, if cores == 0 { local_cores } else { cores });
            admission.resize(options.max_running, options.max_queued);
            if membership.changed().await.is_err() {
                break;
            }
        }
    });
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::pin::pin;
    use std::time::Duration;

    use futures::StreamExt;
    use lakeserve_common::actor::ActorSystem;
    use lakeserve_common::runtime::RuntimeManager;
    use lakeserve_execution::admission::Wait;
    use lakeserve_execution::options::{LakeserveOptions, default_session_options};
    use lakeserve_session::runtime::ServerResources;
    use lakeserve_spark_connect::server::SparkConnectServer;
    use lakeserve_spark_connect::session_manager::create_spark_session_manager;
    use lakeserve_spark_connect::spark::connect::spark_connect_service_server::SparkConnectService;
    use lakeserve_spark_connect::spark::connect::{
        Command, ConfigRequest, ExecutePlanRequest, KeyValue, Plan, SqlCommand, UserContext,
        command, config_request, plan,
    };
    use tokio::runtime::Handle;
    use tonic::Request;

    use super::*;

    const THRESHOLD: &str = "lakeserve.distributed.single_worker_threshold";

    #[test]
    fn a_coordinator_without_a_password_listens_on_loopback_only() {
        let address = |text: &str| text.parse::<SocketAddr>().unwrap();
        for local in [
            "127.0.0.1:15002",
            "127.1.2.3:15002",
            "[::1]:15002",
            "[::ffff:127.0.0.1]:15002",
        ] {
            assert_eq!(
                clients(address(local), None, false, false),
                Ok(Clients::Local)
            );
            assert_eq!(
                clients(address(local), Some(address(local)), false, false),
                Ok(Clients::Local)
            );
            assert_eq!(
                clients(address(local), None, false, true),
                Ok(Clients::Local)
            );
            assert_eq!(
                clients(address(local), None, true, false),
                Ok(Clients::WithPassword)
            );
        }
        let loopback = address("127.0.0.1:15002");
        for open in [
            "0.0.0.0:15002",
            "[::]:15002",
            "10.0.0.5:15002",
            "[fe80::1]:15002",
        ] {
            let open = address(open);
            for (spark, http) in [(open, None), (open, Some(loopback)), (loopback, Some(open))] {
                let refused = clients(spark, http, false, false).unwrap_err();
                assert!(refused.contains(&open.to_string()), "{refused}");
                assert!(refused.contains("--password-file"), "{refused}");
                assert_eq!(clients(spark, http, true, false), Ok(Clients::WithPassword));
                assert_eq!(
                    clients(spark, http, false, true),
                    Ok(Clients::Unauthenticated)
                );
            }
        }
    }

    fn user() -> Option<UserContext> {
        Some(UserContext {
            user_id: "u".to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn sessions_take_lakeserve_options_from_the_configuration_and_spark_conf() {
        let mut config = crate::config::tests::load().app;
        config
            .session
            .insert(THRESHOLD.to_string(), "1024".to_string());
        let config = Arc::new(config);
        let runtime = RuntimeManager::try_new(&config.runtime).unwrap();
        let handle = runtime.handle();
        // Telemetry starts on the runtime and shuts down outside it.
        let telemetry = handle
            .primary()
            .block_on(async { TelemetryGuard::try_new(&config) })
            .unwrap();
        handle.primary().block_on(async {
            let mut system = ActorSystem::new();
            let resources = ServerResources {
                session_options: default_session_options(),
                ..Default::default()
            };
            let job_runners = DistributedJobRunnerFactory::new(
                None,
                BackgroundOptions {
                    runtime: Handle::current(),
                    scan_bytes_threshold: u64::MAX,
                    max_waiting: 1,
                },
            );
            let sessions = create_spark_session_manager(
                Arc::clone(&config),
                handle.clone(),
                resources,
                Box::new(job_runners),
                None,
                &mut system,
            )
            .unwrap();
            let admission = Arc::new(Admission::new(AdmissionOptions {
                max_running: 1,
                max_queued: 0,
                wait: Wait::Fixed(Duration::ZERO),
            }));
            let server = SparkConnectServer::new(
                sessions.clone(),
                admission_control(admission),
                Arc::default(),
            );
            let threshold = || async {
                let ctx = sessions
                    .get_or_create_session_context("s".to_string(), "u".to_string())
                    .await
                    .unwrap();
                let state = ctx.state();
                let options = LakeserveOptions::of(state.config_options()).unwrap();
                options.distributed.single_worker_threshold
            };
            assert_eq!(threshold().await, 1024);

            let set = config_request::Set {
                pairs: vec![KeyValue {
                    key: THRESHOLD.to_string(),
                    value: Some("2048".to_string()),
                }],
                silent: None,
            };
            let request = ConfigRequest {
                session_id: "s".to_string(),
                user_context: user(),
                operation: Some(config_request::Operation {
                    op_type: Some(config_request::operation::OpType::Set(set)),
                }),
                ..Default::default()
            };
            server.config(Request::new(request)).await.unwrap();
            assert_eq!(threshold().await, 2048);

            #[expect(deprecated)]
            let sql = SqlCommand {
                sql: format!("SET {THRESHOLD} = 4096"),
                ..Default::default()
            };
            let request = ExecutePlanRequest {
                session_id: "s".to_string(),
                user_context: user(),
                plan: Some(Plan {
                    op_type: Some(plan::OpType::Command(Command {
                        command_type: Some(command::CommandType::SqlCommand(sql)),
                    })),
                }),
                ..Default::default()
            };
            let responses = server.execute_plan(Request::new(request)).await.unwrap();
            let mut responses = pin!(responses.into_inner());
            while let Some(response) = responses.next().await {
                response.unwrap();
            }
            assert_eq!(threshold().await, 4096);

            sessions.shutdown().await.unwrap();
            system.join().await;
        });
        drop(telemetry);
    }
}
