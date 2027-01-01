# Spark Connect compatibility

The coordinator speaks Spark Connect on `--address` (default `127.0.0.1:15002`). PySpark and other
Spark Connect clients run SQL and DataFrame code against it:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
```

Server settings on this page go in the `[spark]` table of the configuration file or in
`LAKESERVE_SPARK__*` environment variables ([command line](cli.md)). See [Status](README.md#status)
for the Status column.

The server reports Spark `4.2.0` and uses Spark 4.2's configuration defaults. No range of client
versions is stated or tested.

## Connecting and authentication

| Item | Status | Notes |
|---|---|---|
| Connection string | Stable | `sc://host:15002`. Add `/;user_id=NAME` to name the user. |
| Password as `password` parameter | Stable | `sc://host:15002/;password=SECRET`, sent as the gRPC metadata entry `password`. |
| Password as `authorization` header | Stable | `Basic` with any user name, or `Bearer SECRET`, as a gRPC metadata entry. |
| `token` parameter | Not implemented | PySpark sends `token` only over TLS, and the server has no TLS. Use `password`. |
| TLS | Not implemented | The endpoint is plaintext HTTP/2. Use a TLS-terminating proxy on untrusted networks. |
| Compression | Stable | gzip and zstd messages, both ways. |
| Message size | Stable | Requests up to 128 MiB (134217728 bytes) are accepted. |

The server asks for a password only when started with one:

- `lakeserve start` with a non-loopback address, or a data directory that already holds a
  `password` file.
- `lakeserve coordinator --password-file`.

A coordinator refuses a non-loopback address without `--password-file` unless given
`--no-password`, which accepts every client. See [Passwords](cli.md#passwords).

- A request without the right password fails with `UNAUTHENTICATED`.
- After too many failed attempts, requests fail with `UNAVAILABLE` for up to 10 seconds without a
  password check. PySpark retries with backoff. The limits are shared with the
  [HTTP endpoint](http-api.md#authentication).
- A password must be printable ASCII, since gRPC metadata carries ASCII only. Others are refused
  when the password file is created.

The same port serves gRPC health (`grpc.health.v1.Health`) without a password, for load balancer
probes. A server without a password also serves gRPC reflection. Neither is part of the supported
surface, and both may change without notice.

## Sessions

A client names its session with a session ID (PySpark generates a UUID). Each session has its own
settings, current catalog and database, temporary views and running operations. Sessions are keyed
by ID alone. The user ID is recorded at creation and not checked afterwards.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `spark.session_timeout_secs` | `900` | Seconds a session may sit idle (no requests, no running operation) before it is removed. | Stable |
| `spark.max_sessions` | `1024` | Most sessions at once. At the limit, a new session closes the longest-idle one if it has been idle for 60 seconds or more with nothing running. Otherwise the request fails with `UNAVAILABLE`, which clients retry. | Stable |
| `spark.reattach_timeout_secs` | `300` | Seconds a reattachable execution waits for a departed client before it is interrupted. Meanwhile a command keeps running, and a query stops once it has a response to send. | Stable |
| `spark.execution_heartbeat_interval_secs` | `15` | Seconds between keep-alive empty responses during a long operation. | Experimental |
| `spark.shutdown_grace_secs` | `5` | Seconds running executions continue after SIGINT or SIGTERM before they are interrupted. The server then waits up to 10 seconds more for failed writes to clean up. | Experimental |

A session closes when its client releases it, when it times out, or when it makes room at
`spark.max_sessions`. The client must then start a new session:

- A request naming one of the last 1,000 closed sessions fails with
  `INVALID_HANDLE.SESSION_CLOSED` (Spark's default `closedSessionsTombstonesSize`).
- A request from a client that saw a different server-side session ID fails with
  `INVALID_HANDLE.SESSION_CHANGED`, as after a server restart or when a forgotten session's ID is
  reused.

An `ExecutePlan` that reuses the operation ID of one of the session's last 10,000 operations fails
with `INVALID_HANDLE.OPERATION_ALREADY_EXISTS`.

At capacity, `ExecutePlan` fails with `UNAVAILABLE`, which clients retry. A request that cannot be
reattached waits for a place no longer than its gRPC deadline.

## RPCs

| Item | Status | Notes |
|---|---|---|
| `ExecutePlan` | Stable | Runs a relation or a command. Compressed-operation plans are rejected, and clients are told to send them uncompressed. |
| `AnalyzePlan` | Stable | See [AnalyzePlan requests](#analyzeplan-requests). |
| `Config` | Stable | Get, set, unset, get with default, get option, get all and is modifiable. An invalid set fails and changes nothing. With the `silent` flag (PySpark's session builder options), settings that cannot apply are skipped and returned as warnings. |
| `Interrupt` | Stable | Interrupts all operations of the session, those with a tag, or one operation ID. |
| `ReattachExecute` | Stable | Resumes the response stream of a reattachable execution. |
| `ReleaseExecute` | Stable | Releasing all responses of an unfinished execution stops it. |
| `ReleaseSession` | Stable | Removes the session. For an unknown session (after a restart or timeout) it succeeds and does nothing, as in Spark. `allow_reconnect` is rejected. |
| `AddArtifacts` | Not implemented | Always rejected. Clients use it to ship files, JARs and Python code. |
| `ArtifactStatus` | Not implemented | Always rejected. |
| `FetchErrorDetails` | Not implemented | Returns `UNIMPLEMENTED`. Errors carry their message and error class in the original response. |
| `CloneSession` | Not implemented | Returns `UNIMPLEMENTED`. |
| `GetStatus` | Not implemented | Returns `UNIMPLEMENTED`. |

## Commands

A plan is either a relation (a query) or one of these commands. Structured Streaming is not
supported.

| Item | Status | Notes |
|---|---|---|
| SQL command (`spark.sql`) | Stable | Any supported statement, with named and positional parameters. A query returns a relation for the client to run. Other statements run at once, and return an empty DataFrame if they only have an effect. |
| Write operation (`df.write`) | Stable | `save`, `saveAsTable` and `insertInto`, with the save modes append, overwrite, error if exists and ignore. Schema evolution is rejected. |
| Write operation v2 (`df.writeTo`) | Stable | Create, replace, create or replace, append, overwrite by condition and overwrite partitions. Schema evolution is rejected. |
| Merge into table (`df.mergeInto`) | Stable | |
| Create DataFrame view (`createOrReplaceTempView` and global views) | Stable | |
| Checkpoint (`df.checkpoint`, `df.localCheckpoint`) | Experimental | Eager only. A lazy checkpoint or one with a storage level is rejected. Lasts as long as its session. |
| Remove cached remote relation | Not implemented | Accepted and ignored. Checkpoint data stays until the session ends. |
| Register function (`spark.udf.register`, `@udf`) | Work in progress | User-defined functions in Python, Scala or Java are rejected. |
| Register table function (`spark.udtf.register`) | Work in progress | Rejected. |
| Register data source (`spark.dataSource.register`) | Work in progress | Python data sources are rejected. |
| Write stream operation start (`df.writeStream.start`) | Not implemented | Rejected with an `UnsupportedOperationException`. |
| Streaming query command | Not implemented | Rejected with an `UnsupportedOperationException`. |
| Streaming query manager command (`spark.streams`) | Not implemented | Rejected with an `UnsupportedOperationException`. |
| Streaming query listener bus command | Not implemented | Rejected with an `UnsupportedOperationException`. |
| Get resources command | Not implemented | Always rejected. |
| Create resource profile command | Not implemented | Always rejected. |
| ML command (`pyspark.ml`) | Not implemented | Always rejected. |
| Execute external command | Not implemented | Always rejected. |
| Pipeline command (declarative pipelines) | Not implemented | Always rejected. |
| Command extension | Not implemented | Always rejected. |

## Relations

Relation types in Spark's `relations.proto`, by the DataFrame API that produces them. Stable
relations share planning with the equivalent SQL, which tests cover. Experimental relations exist
only in the DataFrame API and have no tests.

| Item | Status | Notes |
|---|---|---|
| Read (`spark.table`, `spark.read`) | Stable | Named tables and data sources by format and path. JDBC-style `predicates` are rejected. `spark.readStream` is rejected with an `UnsupportedOperationException`. |
| Project (`select`) | Stable | |
| Filter (`filter`, `where`) | Stable | |
| Join (inner, outer, semi, anti, cross; `on` or `using`) | Stable | |
| Lateral join (`lateralJoin`) | Stable | |
| As-of join (`DataFrame._joinAsOf`, which `merge_asof` of pandas on Spark uses) | Stable | Inner and left outer, in each direction, with a tolerance and other conditions. |
| Nearest-by join (`df.nearestByJoin`) | Stable | `approx` is as exact as `exact`. Every pair of rows is compared, so that the time grows with the product of both sides. |
| Set operation (`union`, `unionByName`, `intersect`, `exceptAll` and their variants) | Stable | |
| Sort (`orderBy`, `sort`, `sortWithinPartitions`) | Stable | |
| Limit (`limit`) | Stable | |
| Offset (`offset`) | Stable | |
| Tail (`tail`) | Experimental | |
| Aggregate (`groupBy`, `rollup`, `cube`, `groupingSets`, `pivot`) | Stable | |
| Unpivot (`unpivot`, `melt`) | Stable | |
| Transpose (`transpose`) | Experimental | |
| SQL (`spark.sql` query) | Stable | |
| With relations (`spark.sql` with DataFrame arguments) | Experimental | |
| Local relation (`createDataFrame`) | Stable | Data travels inline in the plan, within the 128 MiB message limit. |
| Cached local relation | Not implemented | Needs artifacts. The server's default for `spark.sql.session.localRelationCacheThreshold` keeps clients from sending it. |
| Chunked cached local relation | Not implemented | Always rejected. |
| Range (`spark.range`) | Stable | |
| Sample (`sample`) | Experimental | |
| Deduplicate (`dropDuplicates`, `distinct`) | Stable | `dropDuplicatesWithinWatermark` is rejected. |
| Subquery alias (`alias`) | Stable | |
| Hint (`hint`) | Stable | |
| Repartition (`repartition(n)`, `coalesce`) | Stable | |
| Repartition by expression (`repartition(cols)`) | Stable | |
| To DataFrame (`toDF`) | Experimental | |
| With columns renamed (`withColumnRenamed`, `withColumnsRenamed`) | Experimental | |
| With columns (`withColumn`, `withColumns`) | Experimental | |
| Drop (`drop`) | Experimental | |
| To schema (`to`) | Experimental | |
| Show string (`show`) | Experimental | |
| HTML string (notebook display) | Experimental | |
| Unresolved table-valued function (`spark.tvf`) | Experimental | |
| Parse (`spark.read.csv` or `json` of a DataFrame of strings) | Experimental | With the options of the [file readers](sql-data-sources.md). `xml` is rejected. |
| Collect metrics (`observe`) | Stable | The metrics are computed while the rows of the query flow through, in the same run, and come with the end of its result. Under a `limit` they cover the rows read until it was reached. Streaming queries are not observed. |
| With watermark (`withWatermark`) | Not implemented | Accepted and ignored: queries are batch queries. |
| Cached remote relation (reading a checkpoint) | Experimental | |
| Relation changes | Not implemented | Always rejected. |
| NA functions (`na.fill`, `na.drop`, `na.replace`) | Experimental | |
| Statistics: `summary`, `describe`, `crosstab`, `cov`, `corr`, `sampleBy`, `approxQuantile`, `freqItems` | Experimental | |
| Map partitions (`mapInPandas`, `mapInArrow`) | Work in progress | Rejected: runs client code. |
| Group map (`applyInPandas`, `applyInArrow`) | Work in progress | Rejected: runs client code. |
| Co-group map (cogrouped `applyInPandas`) | Work in progress | Rejected: runs client code. |
| Apply in Pandas with state | Work in progress | Rejected: runs client code. |
| Inline user-defined table function | Work in progress | Rejected. |
| Inline user-defined data source | Work in progress | Rejected. |
| Catalog (`spark.catalog`) | Stable | Partly; see [Catalog API](#catalog-api). |
| ML relation | Not implemented | Always rejected. |
| Relation extension | Not implemented | Always rejected. |
| Unknown relation | Not implemented | Always rejected. |

### Catalog API

| Item | Status | Notes |
|---|---|---|
| `currentCatalog`, `setCurrentCatalog`, `listCatalogs` | Stable | |
| `currentDatabase`, `setCurrentDatabase`, `listDatabases`, `getDatabase`, `databaseExists` | Stable | |
| `listTables`, `getTable`, `tableExists`, `listColumns`, `listViews` | Stable | |
| `listFunctions`, `getFunction`, `functionExists` | Stable | |
| `createTable`, `createExternalTable` | Stable | |
| `dropTempView`, `dropGlobalTempView` | Stable | |
| `dropTable`, `dropView`, `createDatabase`, `dropDatabase`, `truncateTable`, `analyzeTable` | Stable | As the SQL statements. |
| `getTableProperties`, `getCreateTableString` | Stable | The latter without `asSerde`. |
| `refreshTable` | Stable | Drops what the server holds of the table's metadata. |
| `refreshByPath` | Stable | Queries of files at the path see new ones at once. |
| `listPartitions`, `recoverPartitions` | Stable | As `SHOW PARTITIONS` and `MSCK REPAIR TABLE`. |
| `cacheTable`, `uncacheTable`, `isCached`, `clearCache` | Stable | Without an effect on reads: the server decides what it holds in memory. `isCached` tells what the session asked for. |

### pandas on Spark

`pyspark.pandas` translates pandas calls into DataFrame relations and into functions that Spark does
not document, such as `pandas_skew`, `ewm` and `distributed_sequence_id`. Lakeserve has these
functions, so that most methods of a DataFrame, a Series, `groupby`, `rolling`, `expanding`,
`resample` and `ewm` work with an unchanged client. SQL can call the functions by the same names.

Not available are the methods for which the client sends Python code to the server, because
user-defined Python functions are not. These are `apply`, `transform` and `map` with a function,
most methods of `.str` (`contains`, `strip`, `split`, `slice` and others, but not `lower`, `upper`,
`len` and the like), `.dt.strftime`, `.dt.floor` and more of `.dt`, and `cut`.

The results are Spark's apart from the last digits of floating-point statistics and these points:

- `prod` multiplies the numbers. Spark adds their logarithms, so that its product of 2 and 3 is
  6.000000000000001 or similar.
- Spark returns values with the same count (`mode`) in any order. Lakeserve returns them ascending.

## AnalyzePlan requests

| Item | Status | Notes |
|---|---|---|
| Schema (`df.schema`, `df.columns`) | Stable | |
| Explain (`df.explain`): simple, extended, codegen, cost, formatted | Stable | Shows Lakeserve's plan, not Spark's. Codegen and cost show no Spark generated code or statistics. |
| Tree string (`df.printSchema`) | Experimental | |
| Is local (`df.isLocal`) | Experimental | |
| Is streaming (`df.isStreaming`) | Experimental | Always false. A plan with `spark.readStream` is rejected. |
| Input files (`df.inputFiles`) | Experimental | |
| Spark version (`spark.version`) | Stable | Always `4.2.0`. |
| DDL parse | Stable | Parses schema strings such as those `createDataFrame` takes. |
| JSON to DDL | Experimental | |
| Same semantics (`df.sameSemantics`) | Stable | Whether the plans of both return the same rows, after optimization. It may say so of plans that Spark tells apart. |
| Semantic hash (`df.semanticHash`) | Stable | Changes with the files of the tables that a query reads. |
| Persist (`df.cache`, `df.persist`) | Stable | Without an effect on reads, as [`CACHE TABLE`](sql-reference.md): the server decides what it holds in memory. `df.storageLevel` and `df.is_cached` tell what the session asked for. |
| Unpersist (`df.unpersist`) | Stable | Also `UNCACHE TABLE` and `CLEAR CACHE`. |
| Get storage level (`df.storageLevel`) | Stable | The level that the session asked for. |
