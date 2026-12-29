# Lakeserve documentation

Lakeserve is a SQL server for Apache Iceberg tables. Clients connect over Spark Connect or send
SQL over HTTP. To try it, follow the quickstart in the [README](../README.md), or start with
[querying files](querying-files.md), which needs no server.

## Running a server

| Page | Covers |
|---|---|
| [Local database](local-database.md) | `lakeserve start` on one machine: tables, cache, web UI, running in the background. |
| [Deploying](deploying.md) | A coordinator and workers: hosts, roles, running them, proxies. |
| [Catalogs and storage](catalogs.md) | Glue, Iceberg REST and local catalogs, credentials, table freshness. |
| [Block cache and spill files](block-cache.md) | Where table data is cached and queries spill, and how much disk they take. |
| [Capacity and overload](capacity.md) | Memory, admission, queueing and CPU sharing. |
| [Background table maintenance](maintenance.md) | Compaction, snapshot expiry and statistics that a coordinator runs on its own, and how tables tune them. |
| [Consistency and durability](consistency.md) | What a statement can rely on, and what to do when a write fails. |
| [Performance tuning](performance-tuning.md) | Parallelism, join distribution and reuse of computed results. |
| [Command line](cli.md) | The `lakeserve` command and its flags. |
| [Server configuration](configuration.md) | Every startup setting, from a file or the environment. |
| [Monitoring](monitoring.md) | Metrics, logs, tracing, `EXPLAIN ANALYZE` and system tables. |

## Querying

| Page | Covers |
|---|---|
| [Querying files](querying-files.md) | `lakeserve local`: SQL over files, standard input, URLs and Iceberg tables without a server, in a shell or a script. |
| [Spark Connect](spark-connect.md) | Which parts of the Spark Connect protocol work. |
| [HTTP API](http-api.md) | `POST /v1/query` and the web UI. |
| [Inserting rows](ingest.md) | How small inserts are buffered and committed together, and `POST /v1/ingest`. |
| [OpenTelemetry traces](opentelemetry.md) | Sending traces from OpenTelemetry's SDKs and Collector to a table. |
| [PostgreSQL endpoint](postgres.md) | `psql`, PostgreSQL drivers, ORMs and BI tools over PostgreSQL's wire protocol. |
| [SQL statements](sql-reference.md) | Supported Spark SQL statements and data types. |
| [SQL functions](sql-functions.md) | Built-in functions. |
| [Session settings](sql-settings.md) | Settings you change per session with `SET`. |
| [Iceberg](iceberg.md) | Supported Iceberg features, table properties, read and write options, procedures. |
| [File data sources](sql-data-sources.md) | Parquet, CSV, JSON and other file formats, with their options. |

## Working on Lakeserve

| Page | Covers |
|---|---|
| [Architecture](architecture.md) | A map of the crates and the path of a query through them. |
| [Internal settings](internal-settings.md) | Unsupported settings for testing, diagnostics and tuning. |
| [One node and a cluster](cluster.md) | Where a planning or execution change goes so it works wherever a plan runs. |
| [Continuous integration](../ci/README.md) | What CI checks and how to test a fork change. |
| [Releasing](releasing.md) | How a release is built and published. |

## Status

Every setting, option, statement and API in these docs has a status that says how much you can
rely on it across releases.

| Status | Meaning |
|---|---|
| Stable | Supported. On by default or needed for normal use, tested, and settled. A release that changes its name, default or behaviour notes it in the changelog. |
| Experimental | Works, but may change between releases without notice. Usually off by default, new, limited to one deployment mode, or lightly tested. Try it, but don't depend on it yet. |
| Internal | For testing, diagnostics or tuning by the developers. Not supported; may change or disappear in any release. |
| Work in progress | Being built. Requests that use it are rejected with an error saying so. |
| Not implemented | Accepted for compatibility with Spark or Iceberg and ignored, or recognised and rejected. Where an item is ignored, its page says so, since an ignored option can change a result. |

Until 1.0, configuration and on-disk state may change between releases, even for Stable
items. The release notes describe each change.

## Versions

One version number covers the binary, the container image and every crate. The
[changelog](../CHANGELOG.md) lists each release's changes, starting with anything you must do
before upgrading.

A version covers:

- SQL and Spark Connect behaviour, the `lakeserve` command and flags, Stable configuration keys
  and session settings, and the HTTP API under `/v1`. The changelog notes any change to these.
- Tables. They are Iceberg tables, readable and writable by other engines in any version.

It does not cover:

- Experimental and Internal items.
- The block cache and spill directories, which a server may empty at startup.
- The Rust crates. They are not published to crates.io and their APIs change without notice.
- The coordinator-worker protocol. Every node in a cluster must run the same version. A worker
  on another version is left out, with a warning naming it.

Until 1.0, a minor release (0.2.0) may change Stable behaviour, and a patch release (0.2.1) only
fixes bugs.
