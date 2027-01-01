# SQL reference

Lakeserve runs Spark SQL statements, for example from `spark.sql()` over Spark Connect. The tables
below list every statement the parser recognises and its [Status](README.md#status). Built-in
functions are on [their own page](sql-functions.md).

A Not implemented statement is parsed and rejected, unless its notes say it is accepted. Some
statements depend on the catalog type (`memory`, `iceberg_rest`, `iceberg_local` or `glue`).

## Data definition statements

| Statement | Status | Notes |
|---|---|---|
| `CREATE DATABASE`, `CREATE SCHEMA`, `CREATE NAMESPACE` | Stable | `IF NOT EXISTS`, `COMMENT`, `LOCATION` and `WITH DBPROPERTIES` are accepted. An `iceberg_local` catalog rejects a comment, properties or a location other than its own directory. |
| `ALTER DATABASE ... SET DBPROPERTIES`, `UNSET DBPROPERTIES`, `SET LOCATION`, `COMMENT ON DATABASE` | Stable | Also with `SCHEMA` or `NAMESPACE`. An `iceberg_local` catalog, which has only directories, rejects them. |
| `DROP DATABASE` | Stable | `IF EXISTS`, `CASCADE` and `RESTRICT` work. `RESTRICT`, the default, refuses a non-empty database. `CASCADE` drops each table as `DROP TABLE` without `PURGE`. |
| `CREATE TABLE` | Stable | `USING`, `PARTITIONED BY` (columns or Iceberg transforms), `LOCATION`, `COMMENT`, `OPTIONS`, `TBLPROPERTIES`, `IF NOT EXISTS` and `OR REPLACE` work. `iceberg_rest`, `iceberg_local` and `glue` catalogs create only Iceberg tables. Only `UTF8_BINARY` collation. Iceberg tables reject `DEFAULT`, `GENERATED` and `IDENTITY` columns. |
| `CREATE TABLE ... AS SELECT` | Stable | As `CREATE TABLE`. A column list, `SORTED BY`, bucketing and constraints are rejected. |
| `REPLACE TABLE`, `CREATE OR REPLACE TABLE` | Stable | With or without `AS SELECT`. |
| `CREATE TEMPORARY TABLE ... USING` | Stable | Creates a temporary view, like Spark. Without `USING` or with `AS`, it is rejected with an error that suggests `CREATE TEMPORARY VIEW`. |
| `CREATE TABLE ... LIKE` | Stable | Copies the columns, partitioning and format of a table, or the columns of a view. Takes `USING`, `LOCATION` and `TBLPROPERTIES`. |
| `CREATE TABLE ... ROW FORMAT`, `CREATE TABLE ... CLUSTER BY` | Not implemented | |
| `ALTER TABLE ... ADD`, `DROP`, `RENAME`, `ALTER COLUMN`, `REPLACE COLUMNS` | Stable | Column type, comment, nullability, position and default (Iceberg tables reject a default). `CHANGE COLUMN` means `ALTER COLUMN`, and Hive's `CHANGE COLUMN name name type [COMMENT ...] [FIRST or AFTER ...]` changes all of a column but its name. Renaming needs a format with column IDs (Iceberg). CSV tables cannot add, drop, reorder or replace columns. |
| `ALTER TABLE ... SET TBLPROPERTIES`, `UNSET TBLPROPERTIES` | Stable | |
| `ALTER TABLE ... DEFAULT COLLATION` | Stable | `UTF8_BINARY` only. |
| `ALTER TABLE ... RENAME TO` | Stable | Works in `glue`, in `iceberg_rest` catalogs whose server implements it (not the Glue Iceberg REST endpoint), and within one database in `memory`. Not in `iceberg_local`. |
| `ALTER TABLE ... SET LOCATION` | Experimental | Not with a `PARTITION` clause. An `iceberg_local` catalog keeps a table at its own directory. |
| `ALTER TABLE ... ADD`, `DROP`, `REPLACE PARTITION FIELD` | Stable | Iceberg tables. |
| `ALTER TABLE ... WRITE ORDERED BY`, `WRITE DISTRIBUTED BY`, `WRITE UNORDERED` | Stable | Iceberg tables. |
| `ALTER TABLE ... SET IDENTIFIER FIELDS`, `DROP IDENTIFIER FIELDS` | Stable | Iceberg tables. |
| `ALTER TABLE ... CREATE`, `REPLACE`, `DROP BRANCH` or `TAG` | Stable | Iceberg tables with a location, with Iceberg's retention clauses. |
| `ALTER TABLE ... ADD PARTITION` | Stable | Tables of files. Makes the table look for files again, as a table has the partitions that have directories with files. A partition that exists is no error, and one without files is not listed. `LOCATION` must be the partition's own directory. |
| `ALTER TABLE ... DROP PARTITION`, `PARTITION ... RENAME TO PARTITION` | Stable | Managed tables of files. Values for some of the partition columns drop every partition that has them. A rename writes the rows again. An external table is refused, as its files would have to be deleted. |
| `ALTER TABLE ... SET FILEFORMAT`, `PARTITION ... SET LOCATION` | Not implemented | Hive partition management. |
| `ALTER TABLE ... ADD CONSTRAINT`, `DROP CONSTRAINT` | Not implemented | CHECK constraints. |
| `DROP TABLE` | Stable | `IF EXISTS` works. `PURGE` (Experimental) also deletes the files the metadata reaches, and fails with `gc.enabled=false`. In `iceberg_local` (the default of `lakeserve start`), `DROP TABLE` deletes the table's directory and data even without `PURGE`. See [file deletion](iceberg.md#maintenance-and-file-deletion). |
| `TRUNCATE TABLE` | Stable | Iceberg tables: removes every row in one commit. Other tables must be managed (not external) and on a local file system. `PARTITION (p = 1, ...)` empties the partitions of a managed table of files that have these values, on any storage. Not on views. |
| `CREATE TEMPORARY VIEW`, `CREATE GLOBAL TEMPORARY VIEW` | Stable | `AS` a query, or `USING` a format with a `path` option. `OR REPLACE` works. A view shows what its tables have now and keeps its columns: if one that it reads is gone or has another type, create the view again. |
| `CREATE VIEW` | Experimental | In `memory` catalogs and `iceberg_rest` catalogs whose server lists the view endpoints. Not in `iceberg_local` or `glue`. In `iceberg_rest`, `CREATE OR REPLACE VIEW` over an existing view is rejected. |
| `ALTER VIEW` | Stable | `AS` a query, `RENAME TO`, and for persistent views `SET` and `UNSET TBLPROPERTIES`. A rename creates the view under its new name and then drops the old one. |
| `DROP VIEW` | Stable | Temporary or persistent views, with `IF EXISTS`. |
| `CREATE TEMPORARY FUNCTION` | Stable | Functions whose bodies are SQL, scalar or `RETURNS TABLE`, with defaults and `OR REPLACE`. Not `AS` a class. See [user-defined functions](sql-functions.md#user-defined-functions). |
| `CREATE FUNCTION` | Stable | As the above, kept by the catalog, with `IF NOT EXISTS`. Called by `name`, `database.name` or `catalog.database.name`. Catalogs keep it among the properties of the database, so those without database properties (Iceberg in a directory) refuse it. |
| `DROP FUNCTION`, `REFRESH FUNCTION` | Stable | With `IF EXISTS`. |
| `DROP TEMPORARY FUNCTION` | Stable | With `IF EXISTS`. |
| `REFRESH FUNCTION` | Not implemented | |
| `REFRESH TABLE` | Stable | Drops what the server holds of the table, also which files it found. Fails if the table does not exist. |
| `SHOW PARTITIONS` | Stable | Tables of files, with an optional `PARTITION (p = 1, ...)`. A table has the partitions that have directories with files. |
| `MSCK REPAIR TABLE`, `ALTER TABLE ... RECOVER PARTITIONS` | Stable | Tables of files. Makes the table look for files again. New directories need no other registration, and `ADD`, `DROP` and `SYNC PARTITIONS` do the same. |
| `ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS`, `FOR ALL COLUMNS` | Experimental | Iceberg tables: runs the `compute_table_stats` procedure. A `PARTITION` clause is rejected. |
| `ANALYZE TABLE ... COMPUTE STATISTICS [NOSCAN]`, `ANALYZE TABLES` | Not implemented | Accepted and does nothing, since Iceberg metadata holds row counts and sizes. `ANALYZE TABLES` checks that the database exists. |
| `COMMENT ON TABLE`, `COMMENT ON COLUMN` | Experimental | |
| `COMMENT ON CATALOG` | Not implemented | |
| `CREATE INDEX [IF NOT EXISTS] name ON table USING text (column)`, `DROP INDEX [IF EXISTS] name ON table` | Experimental | [Text indexes](iceberg.md#text-indexes) on Iceberg tables. Enabled by default. Specify the type explicitly. New writes and rewrites build indexes on declared columns unless `iceberg.text_indexes = false`. |
| `SHOW INDEXES FROM table`, `SHOW INDEXES ON table` | Experimental | Lists declared indexes by name with `index_name`, `index_type` and `column_name`. This reads table metadata without opening the individual [index files](iceberg.md#text-indexes). |
| `SHOW INDEXES EXTENDED [VERIFY] FROM table` | Experimental | [Coverage by column](iceberg.md#checking-coverage) from the current data manifests. `VERIFY` also reads index directories and requires text indexes to be enabled. |
| `ALTER TABLE table MATERIALIZE INDEX name [WHERE expression] [LIMIT files]` | Experimental | [Build missing text indexes](iceberg.md#materializing-an-index) in a bounded batch. Requires text indexes to be enabled. |

## Data manipulation statements

| Statement | Status | Notes |
|---|---|---|
| `INSERT INTO` | Stable | `TABLE` keyword, `PARTITION (...)`, a column list or `BY NAME`, and a `WITH` clause before `INSERT` work. An insert of `VALUES` into an Iceberg table is buffered and committed with other inserts into the table (see [inserting rows](ingest.md)). |
| `INSERT ... t WITH ('key' = 'value', ...)` | Stable | The [options of this write](sql-data-sources.md), which go before the table's own, in every kind of `INSERT`. |
| `INSERT OVERWRITE` | Stable | As `INSERT INTO`. Static or dynamic partition overwrite (`spark.sql.sources.partitionOverwriteMode`). `IF NOT EXISTS`, for tables of files, writes nothing if the partition exists; it takes a value for every partition column. |
| `INSERT INTO ... [BY NAME] REPLACE WHERE` | Stable | Replaces the rows that match the condition, which for tables of files is on partition columns only. |
| `FROM ... INSERT ... INSERT ...` | Stable | Several inserts into tables, each with its own `SELECT` of the shared `FROM`. They run one after another; if one fails, those before it stay. |
| `INSERT OVERWRITE [LOCAL] DIRECTORY` | Experimental | `USING` a format with `OPTIONS`, or `STORED AS` a format. `ROW FORMAT` and `STORED AS INPUTFORMAT` are rejected. |
| `DELETE FROM` | Stable | Iceberg tables. |
| `UPDATE` | Stable | Iceberg tables. |
| `MERGE INTO` | Stable | Iceberg tables. `WHEN MATCHED`, `WHEN NOT MATCHED [BY TARGET]`, `WHEN NOT MATCHED BY SOURCE` and `WITH SCHEMA EVOLUTION` work. Tables with identity columns are rejected. |
| `LOAD DATA` | Not implemented | |

## Queries

`SELECT` follows Spark: joins of every kind, subqueries, `VALUES`, `FROM`-first queries (`FROM t
SELECT ...`), `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `SORT BY`, `DISTRIBUTE BY`, `CLUSTER
BY`, `LIMIT` and `OFFSET`. Notable features:

| Feature | Status | Notes |
|---|---|---|
| Common table expressions (`WITH`) | Stable | Column lists and shadowing work. Names are matched as `spark.sql.caseSensitive` says, but as in Spark 4.2 two names of one `WITH` clause always differ in more than case. |
| Recursive common table expressions (`WITH RECURSIVE`) | Experimental | `anchor UNION ALL recursive term`, with `MAX RECURSION LEVEL n`. The anchor decides the column types. As in Spark, `UNION` without `ALL` is rejected, and so is a self-reference below an aggregate, a window, a sort or the side of an outer join that is filled with NULLs. A query fails past 100 levels or at 1,000,000 rows; see the [settings](sql-settings.md) that change both. A `LIMIT` directly on the expression ends the recursion early. |
| Set operations | Stable | `UNION`, `INTERSECT`, `EXCEPT` and `MINUS`, with `ALL`, `DISTINCT` and `BY NAME`. |
| Pipe syntax (`\|>`) | Experimental | `FROM t`, `SELECT`, `VALUES` or `TABLE t`, then any number of `SELECT`, `EXTEND`, `SET`, `DROP`, `AS`, `WHERE`, `AGGREGATE ... GROUP BY`, join, set operation, `PIVOT`, `UNPIVOT`, `TABLESAMPLE`, `ORDER BY`, `LIMIT` and `OFFSET` operators. As in Spark, aggregate functions are only for `AGGREGATE`, which takes no `ROLLUP`, `CUBE` or `GROUPING SETS`. |
| Window functions | Stable | `OVER`, named windows (`WINDOW`), frames and `IGNORE NULLS`. See [window functions](sql-functions.md#window-functions). |
| `GROUPING SETS`, `ROLLUP`, `CUBE` | Stable | Also `WITH ROLLUP`, `WITH CUBE`, and Hive's `GROUP BY a, b GROUPING SETS (...)` when the sets name the listed expressions in order. `GROUPING SETS` can nest all three. Over no input rows they return no rows, not even a grand total, as in Spark; PostgreSQL and DuckDB return one. |
| `PIVOT`, `UNPIVOT` | Experimental | `UNPIVOT` with `INCLUDE NULLS` or `EXCLUDE NULLS` and single or multiple value columns. |
| `LATERAL VIEW [OUTER]` | Experimental | With the built-in generator functions. |
| Lateral joins (`LATERAL` subquery or table function) | Experimental | A subquery may refer to the outer row in any condition and in its select list, also beneath an aggregate, `DISTINCT`, a window function, a `LIMIT` or a set operation, but not beneath `GROUPING SETS`, `ROLLUP` or `CUBE`. The outer relation is read twice for such a subquery, and may not call a function such as `rand()`. `USING` in a lateral join, and an `ON` condition on a lateral table function, are rejected. |
| `FROM t WITH ('key' = 'value', ...)` | Stable | The options of this read of the table or of the files of ``csv.`path` ``, such as `header` or an Iceberg `branch`. The clause goes before `TABLESAMPLE` and the alias. Views and common table expressions ignore it. |
| `TABLESAMPLE (n PERCENT)`, `TABLESAMPLE (BUCKET x OUT OF y)`, `TABLESAMPLE BERNOULLI` | Stable | A row sample. `REPEATABLE (seed)` gives the same rows for the same seed. |
| `TABLESAMPLE SYSTEM (n PERCENT)` | Experimental | Keeps whole data files, each with the sample's probability. Only on a direct table reference. Not with `REPEATABLE`, `ROWS` or `BUCKET`. |
| `TABLESAMPLE (n ROWS)` | Stable | As in Spark, a limit: any `n` rows of the table. `REPEATABLE` has no effect on it. |
| `VERSION AS OF`, `FOR SYSTEM_VERSION AS OF` | Stable | Iceberg tables: a snapshot ID, or a branch or tag name. |
| `table.branch_<name>`, `table.tag_<name>`, `table.snapshot_id_<id>`, `table.at_timestamp_<ms>` | Experimental | Iceberg tables: the table as a [branch](iceberg.md#branches), tag, snapshot or time has it. A branch can also be written. |
| `TIMESTAMP AS OF`, `FOR SYSTEM_TIME AS OF` | Experimental | Iceberg tables. The value is a constant expression. |
| Table-valued functions | Stable | `range` and the generator functions (`explode`, `inline`, `stack`, ...) in `FROM`. Named arguments are rejected except for generator functions. |
| `REPARTITION` and `COALESCE` hints | Stable | `/*+ REPARTITION(n, col, ...) */` and `/*+ COALESCE(n) */`. Without a count, `REPARTITION` uses the query's partitions. |
| Other hints | Not implemented | `BROADCAST`, `MERGE`, `SHUFFLE_HASH`, `SHUFFLE_REPLICATE_NL`, `REBALANCE`, `REPARTITION_BY_RANGE` and all others are accepted and ignored. |
| `SELECT TRANSFORM (...) USING 'script'` | Not implemented | Lakeserve does not run scripts named in queries. |

## Auxiliary statements

| Statement | Status | Notes |
|---|---|---|
| `SHOW CATALOGS` | Experimental | With `LIKE`. |
| `SHOW DATABASES`, `SHOW SCHEMAS`, `SHOW NAMESPACES` | Stable | With `FROM`/`IN` and `LIKE`. |
| `SHOW TABLES` | Stable | With `FROM`/`IN` and `LIKE`. Lists views too. |
| `SHOW TABLE EXTENDED` | Experimental | With `LIKE`. Not for a `PARTITION`. |
| `SHOW VIEWS` | Experimental | With `FROM`/`IN` and `LIKE`. Persistent views depend on the catalog, as for `CREATE VIEW`. |
| `SHOW COLUMNS` | Experimental | A qualified table name together with a different `IN` database is rejected. |
| `SHOW TBLPROPERTIES` | Experimental | One property or all. |
| `SHOW FUNCTIONS` | Stable | `USER`, `SYSTEM` or `ALL`, with `FROM`/`IN` and `LIKE`. Lists functions that have Spark metadata ([functions](sql-functions.md)). |
| `SHOW CREATE TABLE` | Stable | The statement that creates a table or a persistent view, with its location. `AS SERDE` is rejected. |
| `DESCRIBE TABLE`, `DESCRIBE TABLE ... column` | Stable | With `EXTENDED`. Tells the partition columns, or the transforms of an Iceberg table. The statistics of a column are always `NULL`. |
| `DESCRIBE TABLE ... PARTITION (...)` | Not implemented | |
| `DESCRIBE DATABASE`, `DESCRIBE SCHEMA`, `DESCRIBE NAMESPACE` | Experimental | With `EXTENDED`. |
| `DESCRIBE FUNCTION` | Stable | With `EXTENDED`. |
| `DESCRIBE CATALOG` | Not implemented | |
| `DESCRIBE QUERY` | Stable | The names, types and comments of a query's columns. The query is planned, not run. |
| `EXPLAIN` | Stable | Modes below. |
| `SET key = value` | Stable | Sets a session setting. |
| `SET TIME ZONE` | Stable | `LOCAL`, a zone name or an interval. |
| `SET`, `SET key` | Stable | The settings that the session changed, or the value of one. Values that may be secret are redacted. |
| `SET -v` | Not implemented | Listing every setting with its meaning. |
| `RESET`, `RESET key` | Stable | |
| `DECLARE VARIABLE`, `SET VAR`, `DROP TEMPORARY VARIABLE` | Stable | Variables of the session, with a type and a default. Columns and aliases hide them; `session.name` always means the variable. A persistent view cannot read them. |
| `EXECUTE IMMEDIATE` | Stable | A statement as a constant string, with `USING` for its parameters and `INTO` for variables that take its row. Not nested. |
| `USE database`, `USE DATABASE` | Stable | |
| `USE CATALOG`, `SET CATALOG` | Experimental | |
| `CACHE TABLE`, `UNCACHE TABLE`, `CLEAR CACHE` | Stable | Accepted for tables and views that exist, without an effect on reads: the server decides what it holds in memory. `CACHE TABLE name AS query` creates a temporary view. `spark.catalog.isCached` tells what the session asked for. |
| `CALL [catalog.]system.procedure(...)` | Stable | Iceberg procedures `ancestors_of`, `rollback_to_snapshot`, `rollback_to_timestamp`, `set_current_snapshot`, `cherrypick_snapshot`, `publish_changes`, `fast_forward`, `compute_table_stats`, `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files` and the experimental `materialize_index`, with positional or named arguments. Other Iceberg procedures are rejected. See [Procedures](iceberg.md#procedures). |

### EXPLAIN modes

`EXPLAIN` returns one row with a `plan` column. It shows Lakeserve's plan with DataFusion
operators, so no mode reproduces Spark's text. A query that runs on workers gets a final
`Distributed Plan` section (not in `COST` mode). See [EXPLAIN output](monitoring.md#explain-output).

| Mode | Status | Output |
|---|---|---|
| (none) | Stable | The physical plan. |
| `EXTENDED` | Stable | The parsed, analyzed and optimized logical plans and the physical plan. |
| `ANALYZE` | Stable | Runs the query and shows the physical plan with the metrics of the run. |
| `VERBOSE` | Stable | The physical plan, again with statistics and with schemas, and the plan's fingerprints where it has them. Spark has no such mode. |
| `COST` | Experimental | The optimized logical plan and the physical plan with statistics, where Spark shows the logical plan with statistics. |
| `FORMATTED` | Experimental | The full physical plan, without Spark's outline and node details sections. |
| `CODEGEN` | Not implemented | A notice that whole-stage code generation does not exist, then the physical plan. |

## Statements that are not recognised

These Spark statements fail with a syntax error:

- `CREATE`, `ALTER` and `DROP CATALOG`. Catalogs come from the server configuration.
- `CREATE FUNCTION ... AS 'class'` (see above).
- `ADD`/`LIST FILE`, `JAR` and `ARCHIVE`.
- `INSERT WITH SCHEMA EVOLUTION`, `INSERT ... REPLACE ON` and `REPLACE USING`.
- Change queries (`CHANGES FROM VERSION ...`).

## Data types

Spark SQL types and how each is stored in an Iceberg table.

| Type | Status | Notes |
|---|---|---|
| `BOOLEAN` | Stable | Iceberg `boolean`. |
| `TINYINT`, `SMALLINT` | Stable | Stored as Iceberg `int`. |
| `INT`, `BIGINT` | Stable | Iceberg `int` and `long`. |
| `FLOAT`, `DOUBLE` | Stable | Iceberg `float` and `double`. |
| `DECIMAL(p, s)` | Stable | Iceberg `decimal(p, s)`, precision up to 38. |
| `STRING` | Stable | Iceberg `string`. |
| `CHAR(n)`, `VARCHAR(n)` | Not implemented | Accepted as `STRING`. The length is neither checked nor padded. |
| `BINARY` | Stable | Iceberg `binary`. |
| `DATE` | Stable | Iceberg `date`. |
| `TIMESTAMP`, `TIMESTAMP_LTZ` | Stable | Iceberg `timestamptz`. `TIMESTAMP` is `TIMESTAMP_NTZ` when `spark.sql.timestampType` is `TIMESTAMP_NTZ`. |
| `TIMESTAMP_NTZ` | Stable | Iceberg `timestamp`. |
| `TIME`, `TIME(6)` | Experimental | Iceberg `time`. `TIME(0)` and `TIME(3)` cannot be stored in Iceberg, and precisions 1, 2, 4 and 5 are rejected. |
| `INTERVAL YEAR TO MONTH`, `INTERVAL DAY TO SECOND` | Stable | Queries only. Iceberg has no interval type. |
| `ARRAY<T>`, `MAP<K, V>`, `STRUCT<...>` | Stable | Iceberg `list`, `map` and `struct`. |
| `VARIANT` | Experimental | Iceberg `variant`. Needs a table with `'format-version' = '3'`. |
| `GEOMETRY`, `GEOGRAPHY` | Not implemented | In queries, WKB with the SRID. A table column is stored as Iceberg `binary` and loses its type. Iceberg `geometry` and `geography` columns read as `BINARY`. |
| `VOID` | Experimental | Iceberg `unknown`. Needs a table with `'format-version' = '3'`. |
| User-defined types | Work in progress | A PySpark or Scala user-defined type is planned as its `sqlType`. A client sees the user-defined type only if its own session supplied that type. Otherwise, as for columns from files, tables or other sessions' views, it sees the `sqlType`. |
