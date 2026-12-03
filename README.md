<p align="center">
  <a href="https://contrastdb.com/lakeserve?utm_source=lakeserve&utm_medium=readme&utm_campaign=oss-launch">
    <img src="docs/assets/lakeserve-banner.svg" alt="Contrast Lakeserve" width="100%">
  </a>
</p>

<h1 align="center">Contrast Lakeserve</h1>

<p align="center">
  Realtime analytics on Apache Iceberg, compatible with Apache Spark Connect. Written in Rust.
</p>

<p align="center"><strong>Status: preview.</strong> See <a href="#status">status</a>.</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2C2721" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="https://contrastdb.com/bench"><strong>Benchmarks</strong></a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="docs/README.md">Documentation</a> ·
  <a href="docs/deploying.md">Deploying</a> ·
  <a href="ci/README.md">Continuous integration</a> ·
  <a href="https://github.com/contrastdata/lakeserve/issues">Issues</a>
</p>

## Benchmarks

Lakeserve against ClickHouse, Databricks and Snowflake on TPC-H, TPC-DS and ClickBench, from scale factor 1 to 1000,
cold and warm, on one machine and on a cluster of about the same size:
**[contrastdb.com/bench](https://contrastdb.com/bench)**. Warm, total time to run each suite once on one 64-vCPU
machine (Databricks SQL Serverless Medium and Snowflake Large as the nearest sizes):

| Benchmark | Lakeserve | ClickHouse on Iceberg | Databricks | Snowflake |
|---|--:|--:|--:|--:|
| TPC-H SF=100 | **6.3 s** | 24.8 s | 39.6 s | 26.6 s |
| TPC-DS SF=100 | **26.8 s** | 190 s | 145 s | 114 s |
| ClickBench | **3.8 s** | 5.6 s | 29.7 s | 19.3 s |

Every scale factor, the multi-node results, the [methodology](https://contrastdb.com/bench/methodology.html) and
[how to reproduce them](https://github.com/contrastdata/lakeserve-benchmarks/blob/main/REPRODUCE.md) are on the site
and in [contrastdata/lakeserve-benchmarks](https://github.com/contrastdata/lakeserve-benchmarks).

## Overview

Lakeserve is a SQL server for Iceberg tables. Query files from a shell with no server at all,
run it on a laptop as a local database with one command, or as a coordinator with workers in
front of a catalog and object storage. Clients connect over Apache Spark Connect, so PySpark and other Spark clients work
unchanged, or send SQL over HTTP.

## Quickstart

Install the latest build for macOS on Apple silicon or Linux on x86-64 or ARM64:

```sh
curl -fsSL https://lakeserve.contrastdb.com | sh
```

The installer checks the download's SHA-256 and puts `lakeserve` in `~/.local/bin`.

### Query files right away

`lakeserve local` runs SQL and exits, with no server or setup, like `clickhouse local`. Query
three million New York taxi trips in a public Parquet file, without downloading it:

```sh
lakeserve local -q "SELECT passenger_count, count(*) AS trips, round(avg(total_amount), 2) AS avg_total
  FROM 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet'
  GROUP BY passenger_count ORDER BY trips DESC LIMIT 3"
```

```
╭─────────────────┬─────────┬───────────╮
│ passenger_count ┆   trips ┆ avg_total │
╞═════════════════╪═════════╪═══════════╡
│               1 ┆ 2188739 ┆     26.21 │
│               2 ┆  405103 ┆     29.52 │
│            NULL ┆  140162 ┆     25.81 │
╰─────────────────┴─────────┴───────────╯
```

Your own files work the same way, by path or glob, in Parquet, CSV or JSON, on disk, in S3 or
piped in:

```sh
lakeserve local -q "SELECT city, avg(fare) FROM 'trips/*.parquet' GROUP BY city"
cat events.csv | lakeserve local -q "SELECT type, count(*) FROM stdin GROUP BY type"
lakeserve local -q "SELECT * FROM 'events.csv'" --format parquet > events.parquet
lakeserve local   # a prompt, with history
```

See [querying files](docs/querying-files.md) for formats, output, scripts and keeping tables.

### Run a local database

`lakeserve start` keeps Iceberg tables in `~/.lakeserve` and serves them to Spark clients, a web
UI and HTTP:

```sh
lakeserve start
```

Open the web UI at <http://127.0.0.1:15080>, or query from a shell:

```sh
lakeserve client --query "CREATE TABLE trips (id BIGINT, city STRING, fare DOUBLE)"
lakeserve client --query "INSERT INTO trips VALUES (1, 'Oslo', 12.5), (2, 'Lima', 7.0)"
lakeserve client --query "SELECT city, sum(fare) FROM trips GROUP BY city"
```

Or connect with PySpark:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()
spark.sql("SELECT * FROM trips").show()
```

Or over HTTP:

```sh
curl -s http://127.0.0.1:15080/v1/query -d '{"sql": "SELECT 1 AS one"}'
```

`lakeserve install` keeps it running in the background and at every login. See the
[command line](docs/cli.md) for that, passwords and listening beyond this host.

## Learn more

- [Querying files](docs/querying-files.md): `lakeserve local` over files, standard input, URLs
  and Iceberg tables, in a shell or a script.
- [Local database](docs/local-database.md): what `lakeserve start` sets up, and running it in
  the background.
- [Deploying](docs/deploying.md): a coordinator and workers, with an NVMe
  [block cache](docs/block-cache.md) on each worker.
- [Catalogs and storage](docs/catalogs.md): AWS Glue, Iceberg REST and local catalogs on S3 or
  local disk.
- [Iceberg](docs/iceberg.md): tables are standard Parquet-based Iceberg tables that Spark, Trino
  and DuckDB can read. Small inserts into a local warehouse commit in milliseconds; through a
  REST catalog on object storage they take as long as the catalog's commit. Compaction and
  snapshot expiry stay with Spark or the catalog.
- [Spark Connect](docs/spark-connect.md) and the [HTTP API](docs/http-api.md): what clients can
  send.
- [SQL statements](docs/sql-reference.md), [functions](docs/sql-functions.md) and
  [session settings](docs/sql-settings.md).
- [Performance tuning](docs/performance-tuning.md), [capacity](docs/capacity.md) and
  [monitoring](docs/monitoring.md).
- [All documentation](docs/README.md), and the [code map](docs/architecture.md) for
  contributors.

## Run it on Contrast

Already on Iceberg in S3? Contrast runs Lakeserve next to your data, with support and an SLA,
on tables in buckets you own and on Iceberg tables you already manage.
[Book a call](https://calendly.com/d/dz7j-tw5-v79/contrast-meeting?utm_source=lakeserve&utm_medium=readme&utm_campaign=oss-launch)
to set it up.

## Status

**Lakeserve is preview software.** Configuration and on-disk state may change between
releases. Structured Streaming and client-sent code (Python, pandas and JVM UDFs, Python data
sources) are not supported yet and are rejected with an error. Changes are tested nightly
against Spark with the suites in [bench/verify](bench/verify); see
[continuous integration](ci/README.md).

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers building
from source and the checks to run, [SECURITY.md](SECURITY.md) says how to report a
vulnerability, and everyone follows the [code of conduct](CODE_OF_CONDUCT.md). Questions go to
[support@contrastdb.com](mailto:support@contrastdb.com).

## License

Lakeserve is licensed under [Apache-2.0](LICENSE). It started as a fork of
[Sail](https://github.com/lakehq/sail) and has since diverged significantly; it builds on
Apache DataFusion. See [NOTICE](NOTICE) for attribution. Release archives and the container
image hold the licenses of the crates the binary links, in `THIRD-PARTY-LICENSES.txt`.

Apache Spark, Spark, Apache Iceberg, Iceberg, Apache DataFusion, DataFusion, Apache Arrow, Arrow
and the Apache feather logo are trademarks of The Apache Software Foundation. Lakeserve is not
affiliated with or endorsed by The Apache Software Foundation.
