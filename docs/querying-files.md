# Querying files with `lakeserve local`

`lakeserve local` runs SQL in its own process and exits, like `clickhouse local` or the DuckDB
shell: no server, ports or setup. It reads Parquet, CSV and JSON files on your disk, in S3 and at
HTTPS URLs, data piped to standard input, and Iceberg tables. It runs the same engine as
[`lakeserve start`](local-database.md), so a query that works here works on a server.

Its status is Experimental (see [Status](README.md#status)). The flags are in
[`lakeserve local`](cli.md#lakeserve-local).

## First query

With [Lakeserve installed](../README.md#quickstart), query a public Parquet file of three million
New York taxi trips, without downloading it first:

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
3 rows in 0.153 s
```

Parquet over HTTPS is read with range requests, so only the columns and row groups a query needs
are fetched.

## Reading files

Name a file in quotes where a table would go. The extension says the format:

```sql
SELECT * FROM 'events.csv' LIMIT 10;
SELECT city, sum(fare) FROM 'trips/*.parquet' GROUP BY city;
SELECT level, count(*) FROM 'logs/2026-*.jsonl.gz' GROUP BY level;
```

- **Formats.** `.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl` and `.ndjson`, `.xml`, `.arrow`, `.txt`;
  a compression suffix such as `.gz` is passed over. JSON is one object per line. The full list
  is in [reading files by path](sql-data-sources.md#reading-files-by-path).
- **Globs and directories.** `*`, `?`, `[abc]` and `{a,b}` match file names in a directory. A
  directory reads every file under it, and its `key=value` subdirectories become columns; it has
  no extension, so name its format: `read_files('trips/', format => 'parquet')`.
- **CSV** is read with a header and with its column types inferred. Turn either off, or set other
  [CSV options](sql-data-sources.md#csv), with the table functions:

  ```sql
  SELECT * FROM read_csv('export.csv', sep => ';', header => false);
  SELECT * FROM read_parquet('a.parquet', 'b.parquet');
  ```

  `read_files`, `read_parquet`, `read_csv`, `read_json`, `read_xml`, `read_avro` and `read_iceberg`
  take one or more paths,
  and their named arguments are the format's [read options](sql-data-sources.md).
- **Where files are.** A path without a scheme is relative to the directory you run the command
  in. `s3://bucket/dir/` reads S3 with the credentials of the AWS environment (`AWS_PROFILE`,
  `AWS_ACCESS_KEY_ID` and the rest of the standard chain). `https://` and `http://` URLs read one
  file each from a web server, following redirects; a glob or a directory needs a store that
  lists its files, such as S3. See [where files are read from](sql-data-sources.md#where-files-are-read-from).
- **The schema of a file.** Name it in a view, then describe the view:

  ```sql
  CREATE TEMPORARY VIEW taxi AS SELECT * FROM 'taxi.parquet';
  DESCRIBE taxi;
  ```

## Piping data in

With `-q` or `-f`, standard input is data, and statements read it as the table `stdin`:

```sh
cat events.csv | lakeserve local -q "SELECT type, count(*) FROM stdin GROUP BY type"
curl -s https://example.com/export.csv | lakeserve local -q "SELECT * FROM stdin WHERE amount > 100"
```

Lakeserve tells the format from the first bytes: Parquet, newline-delimited JSON, tab-separated
values (a first line with tabs and no commas) or comma-separated values with a header.
`--input-format csv|tsv|json|parquet` says it instead. Standard input is read only when a
statement names `stdin`, outside strings and comments.

## Getting results out

On a terminal, results are a table, followed on standard error by the number of rows and the
time. Piped or redirected, they are tab-separated rows without a header, ready for `cut`, `sort`
or `awk`. `--format` chooses:

| `--format` | Output |
|---|---|
| `table` | A table with a header. |
| `tsv` | Tab-separated values without a header; tabs, newlines and backslashes in values are escaped with a backslash, and nulls are `NULL`. |
| `csv` | Comma-separated values with a header, quoted where needed. |
| `json` | One JSON object per row and line. |
| `parquet` | A Parquet file, of one statement's result; redirect standard output to a file. |

Converting between formats is a query:

```sh
lakeserve local -q "SELECT * FROM 'events.csv'" --format parquet > events.parquet
lakeserve local -q "SELECT * FROM 'events.parquet' WHERE type = 'buy'" --format json > buys.jsonl
```

To write a directory of Parquet files instead, use SQL:

```sql
INSERT OVERWRITE DIRECTORY 'out/' USING parquet SELECT * FROM 'events/*.csv';
```

## In scripts

- `-q` takes several statements separated by `;`, and `-f FILE` runs the statements of a file;
  standard input stays free for data.
  Statements share one session, so `SET`, `USE` and temporary views carry over.
- The first failing statement stops the command with a non-zero exit status and its error on
  standard error.
- Standard output holds only results. Standard error holds only errors, and on a terminal the row
  counts; `RUST_LOG=warn` adds warnings.
- A reader that closes the pipe early, as `| head` does, ends the command quietly, with status 0.
- A command starts in tens of milliseconds, so run it once per step without worrying about
  startup.

```sh
#!/bin/sh
set -e
lakeserve local --format csv -q "
  CREATE TEMPORARY VIEW orders AS SELECT * FROM 's3://acme-exports/orders/*.parquet';
  SELECT date(ordered_at) AS day, count(*) AS orders, sum(total) AS revenue
  FROM orders GROUP BY day ORDER BY day
" > daily.csv
```

## At a prompt

`lakeserve local` without `-q` or `-f` opens a prompt. Statements end with `;` and may span
lines. Up and Down recall earlier statements, Ctrl-R searches them, Ctrl-C drops what you typed,
and Ctrl-D or `exit` ends the session. The history is kept in `~/.lakeserve_history`, shared with
`lakeserve client`. See [the prompt](cli.md#the-prompt).

## Keeping tables

Without `--data-dir`, `local` keeps tables in a temporary warehouse that it deletes when it ends,
so `CREATE TABLE` lasts for one command. With `--data-dir`, tables are Iceberg tables in that
directory's warehouse, as `lakeserve start --data-dir` keeps them:

```sh
lakeserve local --data-dir ~/.lakeserve -q "CREATE TABLE trips AS SELECT * FROM 'trips/*.parquet'"
lakeserve local --data-dir ~/.lakeserve -q "SELECT count(*) FROM trips"
lakeserve start   # serves the same tables to Spark Connect and the web UI
```

`local` and `start` do not coordinate with each other: don't write to the same data directory
from both at the same time.

Iceberg tables elsewhere are read by path with `read_iceberg('s3://bucket/warehouse/db/table')`,
or through a catalog, as the next section shows.

## Iceberg REST catalogs

`--rest-catalog NAME=URI` attaches an Iceberg REST catalog, such as Apache Polaris, Lakekeeper,
Nessie, Unity Catalog or AWS Glue's and S3 Tables' REST endpoints. Its tables are
`NAME.namespace.table`, beside files and the command's own tables:

```sh
lakeserve local --rest-catalog lake=https://catalog.example.com \
  --catalog-option lake.warehouse=analytics \
  --catalog-option lake.bearer_access_token_file=$HOME/.config/lake-token \
  -q "SELECT region, sum(amount) FROM lake.sales.orders GROUP BY region"
```

- `--catalog-option NAME.KEY=VALUE` sets any key of an `iceberg_rest` entry in
  [`catalog.list`](configuration.md#catalog-entries): `warehouse`, `prefix`,
  `bearer_access_token_file`, `sigv4_region`, `sigv4_service`, `warehouse_location`, `gzip`, `vended_credentials`, the
  cache settings and `request_timeout_secs`. An unknown key is an error.
- Prefer `bearer_access_token_file` to `bearer_access_token`: a token on the command line is
  visible to other users of the machine in the process list.
- `--default-catalog NAME` makes table names without a catalog resolve in `NAME`, so
  `lake.sales.orders` is `sales.orders`. Within a session, `USE CATALOG lake` does the same.
- Statements write to the catalog too: `CREATE NAMESPACE lake.scratch`, then
  `CREATE TABLE lake.scratch.events AS SELECT * FROM 'events/*.parquet'` loads files into it.
- AWS Glue's REST endpoint, for the account `123456789012` (credentials from the AWS
  environment):

  ```sh
  lakeserve local --rest-catalog glue=https://glue.us-east-1.amazonaws.com/iceberg \
    --catalog-option glue.warehouse=123456789012 \
    --catalog-option glue.sigv4_region=us-east-1 --catalog-option glue.sigv4_service=glue \
    -q "SHOW TABLES IN glue.analytics"
  ```

  For S3 Tables, the URI is `https://s3tables.REGION.amazonaws.com/iceberg`, the warehouse is the
  table bucket's ARN and `sigv4_service` is `s3tables`. See [catalogs](catalogs.md) for both.

A catalog that a `--config` file lists works too; `--rest-catalog` adds to that list.

## Configuration

`lakeserve local` takes `--config FILE` and the `LAKESERVE_` environment variables, as every role
does (see [configuration](configuration.md)), and session settings with `SET`. It differs from a
server in a few defaults:

- No block cache: each command reads its files afresh. Repeated queries of the same S3 data are
  faster against a running `lakeserve start`, whose cache keeps them.
- Spill files go to the operating system's temporary directory.
- Logs show errors only, unless `RUST_LOG` is set.
- `runtime.read_http_urls` is on, so that HTTPS URLs can be read.

## Compared with `clickhouse local` and DuckDB

| | `lakeserve local` | `clickhouse local` | DuckDB shell |
|---|---|---|---|
| File by path | `FROM 'x.parquet'` | `FROM 'x.parquet'` | `FROM 'x.parquet'` |
| Table functions | `read_parquet`, `read_csv`, `read_json`, `read_files` | `file`, `s3`, `url` | `read_parquet`, `read_csv`, `read_json` |
| Standard input | table `stdin` | table `table` | `/dev/stdin` |
| Output format | `--format` | `--format` or `FORMAT` | `.mode` |
| SQL dialect | Spark SQL | ClickHouse SQL | DuckDB SQL |

The SQL is Spark SQL, so [functions](sql-functions.md) follow Spark: `date_trunc('month', ts)`,
`concat_ws`, `explode`. There is no `FORMAT` clause or `INTO OUTFILE`; use `--format` and a
redirect, or `INSERT OVERWRITE DIRECTORY`.

## Troubleshooting

| Error | What to do |
|---|---|
| `[PATH_NOT_FOUND] Path does not exist: PATH.` | The path is relative to the directory you run the command in. Check it, or give an absolute path. |
| `[PATH_NOT_FOUND] Path does not exist: PATH` | There is nothing at the path, or no file matches the pattern. Check it, and that it is a path of the server. |
| `cannot tell the format of 'PATH' from its name` | Name the format: `read_files('PATH', format => 'parquet')`. |
| `URL names no single file` | A web server lists no files: name each file, or read the directory from S3. |
| `no file at URL` | The server answered 404. URLs that need a query string, such as presigned links, are not supported yet. |
| `a statement reads stdin, but nothing is piped to standard input` | Pipe the data in, or name a file instead of `stdin`. |
