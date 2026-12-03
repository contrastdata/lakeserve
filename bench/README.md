# Lakeserve's own benchmarks and checks

The scripts that measure Lakeserve, and the engines it is compared with, on the same tables. Each
directory's README or its scripts' headers say what it measures and how to run it;
`workloads.py` holds the queries several of them share. [verify](verify) holds the suites that
compare Lakeserve's answers with Spark's, which the nightly checks run
([ci/nightly.sh](../ci/nightly.sh)), and [scoreboard](scoreboard) the comparison of a build of
main with the last release on a dedicated host, which the `Scoreboard` workflow runs every night.
The published comparisons with other engines, with what it takes to reproduce them, are in
[contrastdata/lakeserve-benchmarks](https://github.com/contrastdata/lakeserve-benchmarks).

The scripts that read the TPC-DS queries of the DataFusion fork expect a checkout of the fork
beside this repository (`../datafusion`), or the path that `TPCDS_QUERIES` names.

The scripts that read tables from a catalog use an AWS Glue Data Catalog (`ci/glue-catalog.env`):
`WAREHOUSE` names its warehouse (`s3://BUCKET/PREFIX`) and `AWS_REGION` its region. Scripts that
need a directory on a local disk, for caches and spill, take it from `SCRATCH`, and those that run
Spark take its installation from `SPARK_HOME`.

## Workloads from other projects

- **TPC-H and TPC-DS.** The queries in [tpch/queries](tpch/queries) are Apache DataFusion's TPC-H
  benchmark queries, and the TPC-DS queries are read from the DataFusion fork checked out beside
  this repository. The tables are generated with tpchgen-cli and DuckDB's `dbgen` and `dsdgen`.
  These workloads are derived from the TPC-H and TPC-DS benchmarks. Their results are not audited
  and are not comparable to published TPC-H or TPC-DS results. TPC-H and TPC-DS are trademarks of
  the Transaction Processing Performance Council.
- **ClickBench.** [ClickBench](https://github.com/ClickHouse/ClickBench) is licensed under
  [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), so its queries are not in
  this repository. `workloads.clickbench()` reads them from the file `CLICKBENCH_QUERIES` names,
  or fetches them once from a fixed commit of ClickBench and keeps them in the user's cache
  directory. The `hits` table is ClickBench's dataset.
- **Join Order Benchmark.** [history](history) can run it; its queries are not in this repository.
