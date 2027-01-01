# Architecture

A map of the code for contributors: where each part of the server lives and where to start
reading. For what the server does, see the [README](../README.md) and the [docs](README.md).

## Big picture

Lakeserve is one binary, `lakeserve`, that runs as a coordinator, a worker, or a local
single-node database (`lakeserve start`). Clients send Spark Connect requests or SQL over HTTP to
the coordinator. The coordinator turns each request into a DataFusion physical plan and runs it,
either in its own process or split into stages across workers. Tables are Apache Iceberg tables
in object storage or on local disk.

Most of the query engine is DataFusion. Lakeserve adds the Spark front end (SQL dialect, Spark
Connect, Spark functions and types), Iceberg reads and writes, its own optimizer rules and
operators, a local cache of remote data, memory accounting and distributed execution. It started
as a fork of [Sail](https://github.com/lakehq/sail); [NOTICE](../NOTICE) lists the crates derived
from it.

## Building a server with extensions

The stock binary calls `lakeserve::Server::new().run()`. Another binary can depend on the same
crate and add providers when it starts. Keep the workspace's [fork pins](#datafusion-and-arrow-rs-forks)
in the root manifest of that build. The server owns the global tracking allocator, logging,
runtimes and shutdown signals.

```rust
fn main() -> std::process::ExitCode {
    let catalog = my_catalog();
    let source = my_source(catalog.clone());
    lakeserve::Server::new()
        .with_catalog(catalog)
        .with_source(source)
        .with_planner(my_planner())
        .run()
}
```

- `local`, `start` and `coordinator` share the same planning path. Providers are shared between
  sessions. Each session has its own format registry. Duplicate names fail at startup, and adding
  a catalog preserves the default inferred from configuration.
- A `DataSource` can expose a `LakeSource` with a `LakeRelationProvider`. SQL resolves a full table
  name first, then tries a suffix such as `runs.steps`. A table and its relations share the
  statement's catalog entry unless a read selects a version explicitly. Providers should use a
  versioned location or properties from that entry for every scan. See the
  [integration test](../crates/lakeserve/tests/composition.rs).
- `with_optimizer`, `with_physical_optimizer` and `with_partitioning_rule` append rules at the
  corresponding optimizer passes. `with_rewriter` runs after logical optimization. `with_planner`
  handles logical nodes and scans that built-in planners leave unhandled.
- `with_endpoint` runs alongside the listeners of `start` and `coordinator`. Use the supplied
  server to execute statements, enforce the supplied authenticator when present, stop accepting
  requests on `stopping` and close connections on `closing`.
- `with_session_initializer` receives each local or coordinator session after its catalog and
  functions are ready. Callbacks run in order. An error rejects the session. Workers have a
  separate registry. The [composition test](../crates/lakeserve/tests/composition.rs) registers
  a session-local scalar function for SQL.
- `with_aggregate_function` adds an aggregate function to SQL. Its name must be free, and workers
  need the same registration. It cannot be called with `OVER`.
- `with_execution_codec` lets a custom scan or partition-local operator
  [run on workers](cluster.md#extension-operators). Use the same binary and registrations on
  every node. A planner that produces only built-in operators needs no additional codecs.

Unregistered custom operators stay on the coordinator. Give each custom operator a unique name.

### Sources that take appends

A table format that commits its own writes can use the server's [insert buffer](ingest.md).
It needs three things:

1. An `AppendTable` (`lakeserve-source`), whose `append` commits a stream of rows and returns
   the commit's ID.
2. A `create_writer` that returns `AppendNode::try_new(info, table)?.into_plan()`
   (`lakeserve-logical-plan`).
3. A `LakeSource` whose `infer_metadata` sets `schema_version`: the table's UUID and the ID of its
   schema. Return `true` from `owns_schema` if the catalog also lists the table's columns.

`INSERT ... VALUES` and `/v1/ingest` rows from many clients then share commits, and the
`lakeserve.ingest.*` table properties set the batching. `INSERT ... SELECT` streams the query's rows
into one commit. The coordinator runs `append`, while workers can run the query. Other write modes
fail.

Everyone whose rows are in a commit gets its result, so `append` must commit all of the rows or
none, check that the table was not replaced, and report an unknown outcome as
`CommitStateUnknownError`. Its documentation has the full contract. To support
[producer retries](ingest.md#producer-retries), also implement `producer_checkpoint` and advance
the producers in the same commit. Backlog pressure from small files applies only to Iceberg tables.
A source can refuse a commit with `UnavailableError`, which asks clients to retry. To give
[OpenTelemetry's spans](opentelemetry.md) columns of its own, a source implements `otlp_spans`. See the
[integration test](../crates/lakeserve/tests/source_appends.rs).

## A query, end to end

1. **Process.** `Server::run` in `crates/lakeserve/src/lib.rs` parses the command line
   (`cli.rs`) and dispatches the role. `coordinator.rs`, `start.rs` and `local.rs` use the same
   engine. `worker.rs` runs the stages a coordinator sends. `node.rs` sets up shared resources
   and the memory governor (`governor.rs`).
2. **Request.** In `lakeserve-spark-connect`, `entrypoint::serve_with` starts Spark Connect, HTTP
   and any extra endpoints, including PostgreSQL.
   `server::SparkConnectServer` implements the Spark Connect service. `POST /v1/query`
   (`http.rs`) calls the same server through `execute_sql`. Each execution is admitted
   (`lakeserve_execution::admission`) before it is planned.
3. **Session.** In `lakeserve-session`, `session_manager::SessionManager` keeps the sessions and
   `session_factory::ServerSessionFactory` builds each one's DataFusion `SessionState`: catalogs,
   data sources, optimizer rules, query planner and runtime.
4. **Spec plan.** `lakeserve-spark-connect/src/proto/plan.rs` converts a Spark Connect relation
   into a `lakeserve_common::spec::Plan`, either a `Query` or a `Command`. SQL text goes through
   `lakeserve-sql-analyzer`: `parser` parses it with `lakeserve-sql-parser`, and
   `statement::from_ast_statement` converts the syntax tree into spec types.
5. **Logical plan.** In `lakeserve-plan`, `resolver::PlanResolver` resolves names, functions and
   types against the session's catalogs and builds a DataFusion `LogicalPlan`. The entry point is
   `resolve_and_execute_plan_replannable` in `lib.rs`, called from
   `lakeserve-spark-connect/src/service/plan_executor.rs`.
6. **Logical optimizer.** `SessionState::optimize` runs the analyzer and optimizer rules of
   `lakeserve-logical-optimizer` (Spark type coercion, subquery and lateral join decorrelation),
   plus the few that `lakeserve-session/src/optimizer.rs` adds.
7. **Physical plan.** `ExtensionQueryPlanner` in `lakeserve-session/src/planner.rs` plans the
   extension nodes: Iceberg tables through `lakeserve_iceberg::IcebergPhysicalPlanner`, files
   through `lakeserve-data-source`, system tables through `lakeserve-catalog-system`, and Spark
   nodes into `lakeserve-physical-plan`. Then the rules of
   `lakeserve_physical_optimizer::get_physical_optimizers` run, including join reorder, semi-join
   pushdown and scan partitioning. The session also adds logical and physical rules from
   `lakeserve_execution::optimizer`, such as eager aggregation and late materialization.
8. **Execution.** The session's `JobRunner` (`lakeserve_common_datafusion::session::job`) runs
   the plan. The coordinator's runners come from `lakeserve_distributed::DistributedJobRunnerFactory`.
   - **Locally**, `lakeserve_execution::job_runner::LocalJobRunner` runs the plan in process.
     This happens without workers, or when the plan stays on the coordinator by design.
   - **With workers**, `lakeserve-distributed/src/planner` cuts the plan into stages below the
     nodes that gather partitions. `planner/split.rs` places file byte ranges on workers by
     rendezvous hashing, so the same worker reads and caches a range for every query while
     membership is unchanged. Plans
     are encoded by `codec.rs` and sent over `lakeserve-mesh`. Workers run tasks in `worker/`
     and exchange partitions directly (`shuffle/`). The coordinator reads each stage through
     `GatherExec` (`gather.rs`) and runs the rest of the plan.
9. **Storage.** `lakeserve-iceberg` plans scans from manifests and reads Parquet through
   `lakeserve-storage` (block cache on local disk, prefetching, footer and statistics caches),
   over object stores from `lakeserve-object-store`. Writes commit new snapshots through
   `lakeserve_iceberg::operations` and the table's catalog.
10. **Response.** Spark Connect streams Arrow batches back. HTTP returns JSON with each value as
    text.

## Crates

The big subsystems are [`lakeserve-iceberg`](../crates/lakeserve-iceberg/README.md),
[`lakeserve-function`](../crates/lakeserve-function/README.md),
[`lakeserve-distributed`](../crates/lakeserve-distributed/README.md) and
[`lakeserve-plan`](../crates/lakeserve-plan/README.md). Each has a README with its layout and
how to add to it. Next in size are
[`lakeserve-physical-optimizer`](../crates/lakeserve-physical-optimizer/README.md), which has a
README with the rules for adding to it, `lakeserve-common-datafusion` and `lakeserve-execution`.

### Entry points

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve` | Server library and CLI with roles, configuration, memory budget and governor, metrics endpoint and client | `lib.rs`, `coordinator.rs`, `node.rs` |
| `lakeserve-spark-connect` | Spark Connect gRPC service, HTTP endpoint and web UI, protobuf to spec conversion | `server.rs`, `service/plan_executor.rs`, `proto/plan.rs` |
| `lakeserve-session` | Building and keeping sessions, the query planner, the session's rule lists | `session_factory/server.rs`, `planner.rs` |
| `lakeserve-bench` | Open-loop load generator for Spark Connect and ClickHouse HTTP engines | `main.rs` |

### SQL front end

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-sql-parser` | Spark SQL lexer, chumsky parser and syntax tree | `ast`, `parser.rs` |
| `lakeserve-sql-macro` | Derive macros that generate parsers and SQL text for the syntax tree | `lib.rs` |
| `lakeserve-sql-analyzer` | Syntax tree to spec plans, expressions and types | `statement.rs`, `query.rs`, `expression.rs` |

### Planning

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-plan` | Resolving spec plans into DataFusion logical plans, then physical plans | `resolver/`, `lib.rs` |
| `lakeserve-logical-plan` | Logical nodes for Spark operations DataFusion lacks (`range`, `show`, row-level writes) | `lib.rs` |
| `lakeserve-logical-optimizer` | Analyzer and optimizer rules: Spark type coercion, decorrelation | `default_optimizer_rules` in `lib.rs` |
| `lakeserve-physical-plan` | Execution plans for the logical nodes, catalog commands, lake procedures | `lib.rs` |
| `lakeserve-physical-optimizer` | Physical rules: join reorder, semi-join pushdown, empty inputs, partitioning | `get_physical_optimizers`, `join_reorder/` |
| `lakeserve-function` | Spark functions as DataFusion UDFs, including sketches and Iceberg column statistics | `scalar/`, `aggregate/`, `window/` |

### Execution

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-execution` | Running queries on one node: memory pools, admission, extra operators and rewrites, reuse of results, session options | `job_runner.rs`, `memory_pool.rs`, `admission.rs`, `optimizer/` |
| `lakeserve-memory` | Memory accounting at the allocator, per server and per query | `TrackingAllocator`, `query.rs` |

### Cluster

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-distributed` | Cutting plans into stages, placing them on workers, shuffles, gathers, the worker role | `runner/mod.rs`, `planner/mod.rs`, `worker/` |
| `lakeserve-mesh` | TCP connections between coordinator and workers: framing, credit-based streams, membership | `connection.rs`, `stream/`, `membership.rs` |

### Data and catalogs

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-iceberg` | Iceberg format: spec, scan planning, writes, `DELETE`/`UPDATE`/`MERGE`, snapshot commits, metadata tables | `lake_source.rs`, `datasource/scan/`, `physical_plan/` |
| `lakeserve-catalog` | `CatalogProvider` trait, `CatalogManager` name resolution, catalog commands | `manager/`, `provider/` |
| `lakeserve-catalog-iceberg` | Iceberg REST catalog (optional SigV4) and local Hadoop-layout warehouses | `provider.rs`, `local.rs` |
| `lakeserve-catalog-glue` | Iceberg tables in the AWS Glue Data Catalog | `provider.rs` |
| `lakeserve-catalog-memory` | In-memory catalog of table and view entries | `provider.rs` |
| `lakeserve-catalog-system` | The read-only `system` catalog, read from the system store | `provider.rs`, `service.rs` |
| `lakeserve-source` | Traits a data source implements: `DataSource`, `LakeSource` | `datasource.rs`, `lakesource.rs` |
| `lakeserve-data-source` | Parquet, CSV, JSON, Avro, text, binary and Arrow files: listing, scans, writes, options | `listing/`, `formats/` |
| `lakeserve-storage` | Reads from object stores: block cache, Parquet prefetch, decompressed pages, metadata caches | `block_cache/`, `parquet.rs` |
| `lakeserve-object-store` | Per-URL S3, local and in-memory stores, wrapped in the server's layers | `registry.rs`, `layers/` |
| `lakeserve-system-store` | In-process storage behind the system tables (memory or fjall) | `engine/`, `backend/` |

### Support

| Crate | Owns | Start with |
|---|---|---|
| `lakeserve-common` | Shared types below DataFusion: server config, spec plans, actors, runtimes. No DataFusion dependency. | `spec/`, `config/` |
| `lakeserve-common-datafusion` | Shared types on top of DataFusion: `JobRunner`, `Topology`, session extensions, scan planning, cardinality history | `session/`, `scan/`, `history/` |
| `lakeserve-telemetry` | Logs, traces, system events, tracing of DataFusion plans | `telemetry.rs` |
| `lakeserve-build-scripts` | Build-time code generation: data source options from YAML, Iceberg REST client from OpenAPI | `data_source/`, `openapi/` |

## Cross-cutting notes

### DataFusion and arrow-rs forks

Lakeserve builds against its forks,
[contrastdata/contrast-datafusion](https://github.com/contrastdata/contrast-datafusion) and
[contrastdata/contrast-arrow-rs](https://github.com/contrastdata/contrast-arrow-rs), both on a `lakeserve` branch.
`[patch.crates-io]` in `Cargo.toml` pins every DataFusion and arrow-rs crate to one tag of each
fork, `contrast-<upstream version>-<n>`, so no second copy enters the build. The arrow-rs fork's Parquet reader takes a cache of decompressed
pages, which `lakeserve-storage/src/decompressed_pages` provides.

To build against fork checkouts next to this repository, add `--config ci/local-forks.toml` to
the Cargo command. Do not commit the `Cargo.lock` change it causes. A change that needs a fork
change is two pull requests; see [CONTRIBUTING.md](../CONTRIBUTING.md) and
[ci/README.md](../ci/README.md).

### One node and a cluster

The same plan may run in one process, on one worker, or split across workers. Before you change
planning or execution, read [One node and a cluster](cluster.md). It says where a change goes so
that it applies everywhere: `Topology` and `PlacementClass` in
`lakeserve_common_datafusion::session::topology`, the per-operator table in
`lakeserve-distributed/src/planner/portability.rs`, and the preparation steps in
`lakeserve-distributed/src/prepare.rs`. `clippy.toml` disallows reading this process's cores or
memory pool. Code that must read them says why with `#[expect(clippy::disallowed_methods, ...)]`.

### Tests

- Unit tests sit next to the code, in `#[cfg(test)]` modules or `tests.rs` files.
- Integration tests are in `crates/*/tests/`. `lakeserve-distributed/tests/topology_parity.rs`
  runs one suite in every topology and checks that each returns the same rows.
- Gold-data tests compare output with JSON files in
  `lakeserve-spark-connect/tests/gold_data` and `lakeserve-sql-parser/tests/gold_data`.
  Set `LAKESERVE_UPDATE_GOLD_DATA=1` to rewrite them (`lakeserve_common::gold_data`).
- `ci/check.sh` runs formatting, clippy and the workspace tests, as CI does.
