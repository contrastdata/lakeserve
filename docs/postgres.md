# PostgreSQL endpoint

A coordinator can speak PostgreSQL's wire protocol (version 3), so `psql`, PostgreSQL drivers,
ORMs and BI tools connect to Lakeserve with a `postgres://` URL. `lakeserve start` serves it on
`127.0.0.1:15432` (flag `--pg-address`). `lakeserve coordinator` serves it only when given
`--pg-address`. PostgreSQL connections share sessions, admission, the memory governor and the
password with Spark Connect and HTTP. The Status column is defined in [README.md](README.md#status).

Status: **Experimental**. The endpoint is new and its PostgreSQL compatibility layer will grow.

## Connecting

```sh
psql postgres://127.0.0.1:15432/default
```

Any user name is accepted; it names the session's user. The database in the URL is the Lakeserve
database the session starts in. `postgres` and `template1`, which tools use as a default, stand
for the server's default database, and so does a database named like the user when it does not
exist (libpq names it when the client gives none). Any other database that does not exist is
refused with `3D000`.

Each connection is one Lakeserve session: what `USE`, `SET` and temporary views change lasts
until it closes.

| Client | Notes |
|---|---|
| `psql` | `\dt`, `\d table`, `\dn`, `\l`, `\dv`, `\x` and `\timing` work. Commands about indexes, functions, roles and other objects PostgreSQL has and Lakeserve does not list nothing. |
| JDBC, `tokio-postgres`, `pg` (Node), `psycopg`, `asyncpg`, `pgx` | Simple and extended queries, text and binary formats, server-side portals with a row limit. |
| SQLAlchemy, Drizzle, Prisma, Grafana, Metabase | They read `pg_catalog` and `information_schema` to find tables and columns. See [affected rows](#affected-rows) for ORMs. |

## Authentication and TLS

A server without a password accepts every client, which `lakeserve start` and `coordinator` allow
only on loopback addresses. When `--pg-address` is not a loopback address, the server needs a
password exactly as for the other endpoints: `lakeserve start` creates one, and `coordinator`
needs `--password-file` (or `--no-password` behind something that authenticates clients). See
[Passwords](cli.md#passwords).

With a password, clients authenticate with SCRAM-SHA-256, which every maintained PostgreSQL
client supports and which never sends the password. Failed attempts are throttled together with
the other endpoints' and refused with `28P01`.

| Setting | Default | Meaning | Status |
|---|---|---|---|
| `pg.password_auth` | `scram` | `scram` for SCRAM-SHA-256; `password` to take the password in clear, for old clients without SCRAM. Use `password` only with TLS. | Experimental |
| `pg.max_connections` | `256` | The most PostgreSQL connections open at once; more are refused with `53300`. | Experimental |

> **The password file is a credential for PostgreSQL clients.** SCRAM's server key is derived from
> the same PBKDF2-SHA256 hash that the password file holds, so anyone who can read that file can
> authenticate over PostgreSQL without knowing the password. Keep it readable by the server's
> user only, as `lakeserve password` and `lakeserve start` create it, or set
> `pg.password_auth = "password"` to check the password itself, over TLS.

SCRAM with channel binding (`SCRAM-SHA-256-PLUS`) is not offered; libpq's default,
`channel_binding=prefer`, connects without it.

For TLS, give a certificate chain and its private key in PEM files:

```sh
lakeserve start --pg-tls-cert server.crt --pg-tls-key server.key
psql "postgres://db.example.com:15432/default?sslmode=verify-full"
```

The endpoint accepts TLS after an `SSLRequest`, and directly (`sslnegotiation=direct`, libpq 17)
from clients that name the `postgresql` ALPN protocol. Without a certificate it answers
`SSLRequest` with `N`, so `sslmode=prefer` connects in clear and `sslmode=require` fails. GSSAPI
encryption is not offered.

## SQL

Statements run as Lakeserve's SQL ([SQL statements](sql-reference.md), [functions](sql-functions.md))
after the endpoint rewrites PostgreSQL's syntax into it:

| PostgreSQL | Runs as |
|---|---|
| `"Quoted"` identifiers | Backquoted identifiers. |
| `'it''s'`, `E'\n'`, `U&'\0041'`, `$$text$$` | String literals with the same value. |
| `x::type`, `CAST(x AS type)`, `TIMESTAMP '...'` | Casts to Lakeserve's types (table below); `timestamp` is `TIMESTAMP_NTZ`, `timestamptz` is `TIMESTAMP`. |
| `~`, `~*`, `!~`, `!~*` | `RLIKE`, case-insensitive with `(?i)`. |
| `x = ANY(array)`, `x <> ALL(array)` | `array_contains(array, x)` and its negation. Other operators with `ANY` or `ALL` and an array fail with `0A000`. |
| `public.t` | The session's current database. |
| `pg_catalog.lower(x)` | `lower(x)`. |
| `CREATE TABLE` with PostgreSQL types, `SERIAL`, `PRIMARY KEY`, `UNIQUE`, `REFERENCES`, `CHECK` | Lakeserve's types. `SERIAL` is a plain integer (`NOT NULL`, no default), `PRIMARY KEY` becomes `NOT NULL`, and other constraints are dropped, each with a notice. |
| `$1`, `$2`, ... | Literals of the bound values. |
| `INSERT ... VALUES ('2024-01-02 03:04:05+00', '10.5')` | Each quoted value cast to the type of the column it is inserted into, as PostgreSQL types it from the column. |

Spark SQL that has no PostgreSQL meaning, such as `SHOW TABLES` or `SET spark.sql.ansi.enabled =
true`, runs as it is.

Parameters are bound by the extended protocol in text or binary. A parameter's value becomes a
literal of its type, written from the decoded value, so no value can change the statement around
it. Where the client leaves a parameter's type to the server, the endpoint takes it from the
column it is compared with or inserted into, a cast, or `LIMIT`; otherwise it is `text`.

Statements fail with `0A000` (feature not supported) for what Lakeserve has no equivalent of:
`RETURNING`, `INSERT ... ON CONFLICT` (use `MERGE INTO`), `SELECT ... FOR UPDATE`, `CREATE INDEX`,
sequences, triggers, user-defined types, roles, `GRANT`, PL/pgSQL (`DO`, `CREATE FUNCTION ...
LANGUAGE`), temporary tables (use `CREATE TEMPORARY VIEW`), cursors (`DECLARE`), `LISTEN` and
`NOTIFY`, `COPY`, `PREPARE` and `EXECUTE` in SQL (drivers' prepared statements work), two-phase
commit and the function call protocol.

### Transactions

Lakeserve commits each write as it runs, with Iceberg's optimistic concurrency. `BEGIN`, `COMMIT`
and `ROLLBACK` are accepted so that drivers and ORMs work, and a transaction block may hold any
number of reads and **one** write; a second write fails with `0A000` instead of committing apart
from the first. `ROLLBACK` after a write warns that it was already committed. Several writes in
one simple query fail the same way. After an error, a block refuses statements with `25P02` until
`ROLLBACK`, as in PostgreSQL.

### Affected rows

Command tags carry exact counts for queries (`SELECT n`) and for `INSERT ... VALUES` (`INSERT 0
n`). `INSERT ... SELECT`, `UPDATE`, `DELETE` and `MERGE` report `0`, because Lakeserve's Iceberg
writes do not return how many rows they changed. ORMs that check the count of an `UPDATE` or
`DELETE` they issue, such as SQLAlchemy's ORM when it flushes changes to loaded objects, raise a
stale-data error; issue those writes as Core statements instead.

### Settings

`SET`, `RESET` and `SHOW` work for PostgreSQL's settings that clients set on connecting
(`client_encoding`, `DateStyle`, `extra_float_digits`, `application_name`, ...), most of which
change nothing. These change behaviour:

| Setting | Effect |
|---|---|
| `TimeZone` | The session's time zone (`spark.sql.session.timeZone`), and the zone `timestamptz` values are written in. |
| `statement_timeout` | Cancels a statement that runs longer, with `57014`. `0` turns it off. |
| `search_path` | Its first schema other than `public` and `pg_catalog` becomes the current database. |

### Cancellation

A cancel request (`Ctrl-C` in `psql`, `pg_cancel_backend`-style client calls) stops the statement
that the connection runs and fails it with `57014`. A cancelled write may still commit if it was
already committing, as with any write that stops partway; see
[Consistency and durability](consistency.md).

## Types

| Lakeserve type | PostgreSQL type |
|---|---|
| `BOOLEAN` | `bool` |
| `TINYINT`, `SMALLINT` | `int2` |
| `INT` | `int4` |
| `BIGINT` | `int8` |
| `FLOAT`, `DOUBLE` | `float4`, `float8` |
| `DECIMAL(p, s)` | `numeric(p, s)` |
| `STRING`, `VARCHAR`, `CHAR` | `text` |
| `BINARY` | `bytea` |
| `DATE` | `date` |
| `TIME` | `time` |
| `TIMESTAMP_NTZ` | `timestamp` |
| `TIMESTAMP` | `timestamptz` |
| `INTERVAL` | `interval` |
| `ARRAY<T>` of a type above | its array type, such as `int8[]` or `text[]` |
| `VARIANT` | `jsonb` |
| `STRUCT`, `MAP`, nested arrays | `json` |

PostgreSQL types map back in DDL and casts: `text`, `varchar(n)` and `char(n)` to `STRING`,
`integer` to `INT`, `bigint` to `BIGINT`, `numeric(p, s)` to `DECIMAL(p, s)`, `jsonb` and `json`
to `STRING`, `uuid` to `STRING`, `bytea` to `BINARY`, `timestamp` to `TIMESTAMP_NTZ`, and
`timestamptz` to `TIMESTAMP`.

## System catalogs

Queries of `pg_catalog` and `information_schema`, and calls of functions such as `version()`,
`current_database()`, `current_schema()`, `current_schemas(bool)`, `pg_backend_pid()`,
`format_type()`, `pg_get_userbyid()` and `has_table_privilege()`, are answered by the endpoint from
Lakeserve's catalog, with PostgreSQL's columns:

- The session's current database is the schema `public`; the catalog's other databases are
  schemas of their own names. `pg_database` lists the catalog's databases.
- `pg_class`, `pg_attribute`, `pg_namespace`, `pg_type`, `pg_proc`, `pg_description`,
  `pg_attrdef`, `pg_constraint`, `pg_index`, `pg_tables`, `pg_views`, `pg_indexes`, `pg_settings`,
  `pg_roles`, `information_schema.tables`, `.columns`, `.schemata`, `.views`,
  `.table_constraints` and `.key_column_usage` describe Lakeserve's tables, views and columns.
  `pg_type` and `pg_proc` hold PostgreSQL 16's built-in types and their functions, with
  PostgreSQL's OIDs, and the catalog tables themselves have PostgreSQL's OIDs, so
  `'pg_catalog.pg_class'::regclass` is 1259.
- A table's primary key (an Iceberg table's identifier fields) and unique constraints are listed
  in `pg_constraint`, with the unique index PostgreSQL would back them with in `pg_index` and
  `pg_class`. Lakeserve does not enforce them: they describe the table, as for tools that
  reflect keys. Column defaults are listed in `pg_attrdef` when the table's catalog keeps them,
  and comments in `pg_description`.
- Temporary views are in `public` with OIDs of their own; the search path finds a temporary view
  before a table of its name, and `public.name` names the table.
- Tables of objects Lakeserve does not have, such as `pg_trigger` and `pg_sequence`, are empty.
- Object OIDs are stable for the life of a connection, not across connections.

The endpoint evaluates these queries itself. A query is bound before it runs: every expression
has its type from the catalog's schemas, so the types that `Describe` reports are those that
`Execute` sends, and a parameter takes the type of what it is compared with. Running a query
reads only what it selects of the catalog: a table named by its OID, its name or a `regclass`
is read alone, a schema is listed only by a query that lists it, and a query of no catalog table
reads nothing; a query may read the columns of at most 10,000 tables. Catalog queries stop on
cancel requests and at `statement_timeout`.

The evaluator supports joins (as hash joins), subqueries, `WITH` and `WITH RECURSIVE`, grouping,
window functions with their default frames, set-returning functions such as `unnest` and
`generate_series`, arrays, and PostgreSQL's operators. What it does not implement fails with
`0A000` rather than answering otherwise, for example `SELECT ... INTO`, `DISTINCT ON`, locking
clauses, `FETCH ... WITH TIES` and explicit window frames. `set_config()` fails with `0A000`
unless it sets a parameter to the value it has; use `SET`. Parameters of OID alias types, as
`$1::regclass`, are sent as text: names, which the endpoint resolves.

`version()` reports `PostgreSQL 16.6 (Lakeserve <version>)`, and `server_version` is `16.6`, so
that clients send the catalog queries of PostgreSQL 16.
