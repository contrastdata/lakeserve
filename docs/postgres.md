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
refused with `3D000`. Selecting the database, and the session commands below (`SET`, `RESET`,
`SHOW`, `BEGIN`, ...), need no place among the queries, so a server at capacity still lets clients
in and answers them; catalog queries need none either. Other statements, `SELECT 1` included,
wait for a place as every query does (see [admission](configuration.md)): give connection pools a
health check such as `SHOW server_version`, or room in the admission settings.

The database is selected before the settings of the startup packet and of `options` (such as
`options='-c search_path=analytics'`) are applied, so a `search_path` there has the last word.
A setting that is not valid, or not known, fails the startup with its SQLSTATE, as in PostgreSQL.

Each connection is one Lakeserve session: what `USE`, `SET` and temporary views change lasts
until it closes. The connection holds its session open: neither `spark.session_timeout_secs` nor
`spark.max_sessions` closes the session of an open connection, so open PostgreSQL connections
count against `spark.max_sessions`, and a connection is refused with `53300` when no session can
be created for it. If the session is closed anyway, as when a Spark Connect client releases it,
the connection ends at once with `FATAL 57P01`, even while it waits for its client, which frees
its place; connection pools discard such a connection.

The endpoint speaks protocol 3.0. A client that asks for 3.2 (libpq 18 with
`max_protocol_version=3.2`) is told so and continues with 3.0.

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
client supports and which never sends the password. Failed proofs are throttled together with the
other endpoints' attempts and refused with `28P01`; the limit is checked as each proof is
verified, so concurrent attempts cannot exceed it. A successful login does not count against it,
and neither does an exchange abandoned before its proof. An authorization identity (`a=` in the
GS2 header) and mandatory SCRAM extensions (`m=`) are refused with `0A000`; a message that repeats
an attribute or breaks RFC 5802's grammar, with `08P01`.

SCRAM checks clients against a verifier of its own, which Lakeserve writes beside the password
file as `<password file>.scram` (`DIR/password.scram` for `lakeserve start`) whenever it creates
a password: PostgreSQL's `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>` in base64,
with a salt of its own and PostgreSQL's 4,096 iterations, followed by a line that binds it to the
password file: an HMAC of the verifier under the password file's hash, so that a SCRAM file left
from another password, or changed apart from its password file, is not taken. PostgreSQL drivers refuse more than 100,000 iterations (tokio-postgres,
node-postgres and pgJDBC by default), which is why the verifier does not reuse the password file's
600,000. Neither file can be used to log in without the password, but a copy of either allows
guessing it offline; the SCRAM file does so faster, as PostgreSQL's own verifiers do. Both are
mode `0600`, and each is written whole under a name of its own before it is put in place, the
SCRAM file first, so that a password file never stands without its verifier and a failed write
leaves no password file behind. The server refuses a password file owned by another user (root
excepted) or writable by anyone but its owner, and warns when others may read it. A password file
written by an earlier version has no SCRAM file: the server then logs a warning at startup and
refuses PostgreSQL SCRAM logins with `28000` until the password is written again with `lakeserve
password --file FILE` (delete both files first). A SCRAM file that cannot be taken (written for
another password, malformed, or writable by others) is reported at startup and refuses SCRAM
logins with `28000`; Spark Connect, HTTP and `pg.password_auth = "password"` work without it.

| Setting | Default | Meaning | Status |
|---|---|---|---|
| `pg.password_auth` | `scram` | `scram` for SCRAM-SHA-256; `password` to take the password in clear and check it against the password file, for old clients without SCRAM or a password file without a SCRAM file. The password in clear is taken only over TLS or from a loopback address; other clients are refused with `28000` before they send it. A password in clear is throttled as the other endpoints' passwords are: one accepted before is still taken while others are throttled. | Experimental |
| `pg.max_connections` | `256` | The most PostgreSQL connections open at once, which `SHOW max_connections` reports; more are refused with `53300`, after TLS for clients that ask for it. Beyond them, 64 more connections may be starting up (TLS, startup, authentication); a client that starts in clear when those places are taken is refused with `53300` too, and one that asks for TLS is disconnected. A connection must send its first packet within 10 seconds. Cancel requests need no place of either kind, so they work when every place is taken. | Experimental |
| `pg.require_tls` | `false` | Refuse clients that do not connect over TLS, with `28000`. Needs `--pg-tls-cert` and `--pg-tls-key`. Cancel requests must then come over TLS too (libpq 17 and later, and drivers that cancel over the connection's own encryption): one sent in clear is ignored, as it would expose the connection's cancel key. | Experimental |

SCRAM with channel binding (`SCRAM-SHA-256-PLUS`) is not offered; libpq's default,
`channel_binding=prefer`, connects without it.

For TLS, give a certificate chain and its private key in PEM files:

```sh
lakeserve start --pg-tls-cert server.crt --pg-tls-key server.key
psql "postgres://db.example.com:15432/default?sslmode=verify-full"
```

The server reads the certificate and key when it starts: restart it after renewing them. It warns
when users other than the key's owner may read or write the key.
`lakeserve install` keeps the paths it is given as they are, symbolic links included, so a
certificate renewed behind a link (as Certbot's `live/` links are) is the one loaded at the
restart.

The endpoint accepts TLS after an `SSLRequest`, and directly (`sslnegotiation=direct`, libpq 17)
from clients that name the `postgresql` ALPN protocol. Without a certificate it answers
`SSLRequest` with `N`, so `sslmode=prefer` connects in clear and `sslmode=require` fails. GSSAPI
encryption is not offered.

## SQL

Statements run as Lakeserve's SQL ([SQL statements](sql-reference.md), [functions](sql-functions.md))
after the endpoint rewrites PostgreSQL's syntax into it:

| PostgreSQL | Runs as |
|---|---|
| `"Quoted"` identifiers, `U&"\0041"` | Backquoted identifiers. |
| `x AS Alias` | `x AS alias`: an alias without quotes folds to lower case, so the result column is named as in PostgreSQL. Other unquoted identifiers keep their case and resolve case-insensitively, and a column without an alias is named by Lakeserve. |
| `'it''s'`, `N'x'`, `E'\n'`, `E'\xC3\xA9'`, `U&'\0041'`, `U&'!0041' UESCAPE '!'`, `$$text$$` | String literals with the same value. Byte escapes in `E'...'` must make UTF-8, and no string may hold the character U+0000 (`22021`). |
| `x::type`, `CAST(x AS type)`, `TIMESTAMP '...'` | Casts to Lakeserve's types (table below), the same for both forms; `timestamp` is `TIMESTAMP_NTZ`, `timestamptz` is `TIMESTAMP`. |
| `~`, `~*`, `!~`, `!~*` | `RLIKE`, case-insensitive with `(?i)`. |
| `x = ANY(array)`, `x <> ALL(array)` | `array_contains(array, x)` and its negation. The left operand must be a column, parameter, literal or function call, or be in parentheses: `(a + b) = ANY(array)`. Other operators with `ANY` or `ALL` and an array, and other operands, fail with `0A000`. |
| `array_agg(x)` | An aggregate that keeps NULLs and is NULL over no rows, as PostgreSQL's. `array_agg(x ORDER BY y)` fails with `0A000`. |
| `public.t` | The session's current database, where a table is named (after `FROM`, `JOIN`, `INTO`, `TABLE`, ...) and in `public.t.column`. Elsewhere `public` is an alias like any other. |
| `pg_catalog.lower(x)` | `lower(x)`. |
| `CREATE TABLE` with PostgreSQL types, `SERIAL`, `PRIMARY KEY`, `UNIQUE`, `REFERENCES`, `CHECK` | Lakeserve's types. `SERIAL` is a plain integer (`NOT NULL`, no default), `PRIMARY KEY`, of a column or of the table, makes its columns `NOT NULL`, `DEFAULT NULL` is no default, and other constraints are dropped, each with a notice. |
| `$1`, `$2`, ... | Literals of the bound values. |
| `INSERT ... VALUES ('2024-01-02 03:04:05+00', '10.5')` | Each quoted value cast to the type of the column it is inserted into, as PostgreSQL types it from the column. |

Spark SQL that has no PostgreSQL meaning, such as `SHOW TABLES` or `SET spark.sql.ansi.enabled =
true`, runs as it is.

Parameters are bound by the extended protocol in text or binary. A parameter's value becomes a
literal of its type, written from the decoded value, so no value can change the statement around
it. Where the client leaves a parameter's type to the server, the endpoint takes it from the
column it is compared with or inserted into (of the table or alias that qualifies it), `= ANY`
or `<> ALL` of such a column, a cast (`$1::type` or `CAST($1 AS type)`), or `LIMIT`; otherwise it
is `text`. A statement can name parameters `$1` to `$65535` (`42P02` otherwise), and nest
parentheses and brackets 256 deep; deeper statements fail with `54001`.

Statements fail with `0A000` (feature not supported) for what Lakeserve has no equivalent of:
the `RETURNING` clause, `INSERT ... ON CONFLICT` (use `MERGE INTO`), `SELECT ... FOR UPDATE`, `CREATE INDEX`,
sequences, triggers, user-defined types, roles, `GRANT`, PL/pgSQL (`DO`, `CREATE FUNCTION ...
LANGUAGE`), temporary tables (use `CREATE TEMPORARY VIEW`), cursors (`DECLARE`), `LISTEN` and
`NOTIFY`, `COPY`, `PREPARE` and `EXECUTE` in SQL (drivers' prepared statements work),
two-phase commit and the function call protocol.

A prepared statement keeps the result types that describing it told the client. If what it reads
changes so that an execution would return other types, as when a table is replaced, the execution
fails with `0A000` (`cached plan must not change result type`) before sending any row; prepare it
again. Describing a statement never runs it, `EXPLAIN ANALYZE` included; only a command that lists
something, such as `SHOW TABLES`, runs to tell its columns. Only the types count: a `numeric`
described as `numeric(38,10)`, as a null parameter is, may return a value of another precision.
A connection keeps at most 10,000 named prepared statements and 1,000 open portals (`54000` past
them).

### Transactions

Lakeserve commits each write as it runs, with Iceberg's optimistic concurrency. `BEGIN`, `COMMIT`
and `ROLLBACK` are accepted so that drivers and ORMs work, and a transaction block may hold any
number of reads and **one** write; a second write fails with `0A000` instead of committing apart
from the first. A write is told by what Lakeserve parses, so `WITH ... INSERT` and
`EXPLAIN ANALYZE` of a write count as one, for this limit and for read-only transactions alike.
`ROLLBACK` after a write warns that it was already committed. A write refused before it ran, as
one of a table that does not exist (a `42` SQLSTATE) or refused with `0A000` or `53000`, does not
count as the block's write; one that fails as it runs, or is cancelled, counts, as it may have
committed. Several writes in one simple query fail the same way. A simple query of several
statements outside a block runs as an implicit transaction: if one fails, the settings the others
changed are undone, as in PostgreSQL. After an error, a block refuses statements with `25P02` until `ROLLBACK` or
`ROLLBACK TO SAVEPOINT`, as in PostgreSQL. The end of a transaction closes its portals, as
PostgreSQL's does.

| Command | Behaviour |
|---|---|
| `BEGIN READ ONLY`, `SET TRANSACTION READ ONLY`, `default_transaction_read_only = on` | Writes fail with `25006`, as in PostgreSQL. As in PostgreSQL, a block cannot turn read-write, nor change its isolation level, once it has run a query, nor turn read-write inside a savepoint (`25001`). |
| `ISOLATION LEVEL READ COMMITTED` (or `READ UNCOMMITTED`) | Accepted: each statement reads what has committed when it starts. `REPEATABLE READ` and `SERIALIZABLE` fail with `0A000`, which `BEGIN ISOLATION LEVEL SERIALIZABLE` does too, leaving no block open. Drivers that open such a block for the application react to that error in their own ways: Npgsql closes the connection, and asyncpg keeps believing a transaction is open, so that its next `transaction()` fails with `25P01`. Use `READ COMMITTED` with these drivers. |
| `COMMIT AND CHAIN`, `ROLLBACK AND CHAIN` | End the block and start another with the same characteristics. |
| `SAVEPOINT`, `RELEASE SAVEPOINT` | Work as in PostgreSQL, so drivers' and ORMs' nested transactions work. |
| `ROLLBACK TO SAVEPOINT` | Clears an error, undoes the settings changed since the savepoint, and closes the portals bound since it. If the block's write ran after the savepoint, it has committed and cannot be undone, so the command fails with `0A000`; roll back the transaction instead. |
| `SET LOCAL` | Lasts until the transaction ends. `SET` in a block that rolls back is undone, as in PostgreSQL. |
| `SET ROLE`, `SET SESSION AUTHORIZATION` | Only to the session's own user; any other fails with `0A000`. |

### Affected rows

Command tags carry exact counts for queries (`SELECT n`) and for `INSERT ... VALUES` (`INSERT 0
n`). `INSERT ... SELECT`, `UPDATE`, `DELETE` and `MERGE` report `0`, because Lakeserve's Iceberg
writes do not return how many rows they changed. ORMs that check the count of an `UPDATE` or
`DELETE` they issue, such as SQLAlchemy's ORM when it flushes changes to loaded objects, raise a
stale-data error; issue those writes as Core statements instead.

### Settings

`SET`, `RESET` and `SHOW` work for PostgreSQL's settings that clients set on connecting
(`client_encoding`, `DateStyle`, `extra_float_digits`, `application_name`, ...), most of which
change nothing. Values that Lakeserve cannot honour fail with `0A000` rather than being reported,
such as `standard_conforming_strings = off` (the endpoint always reads `'...'` strings with
backslashes as ordinary characters) or a `DateStyle` other than ISO. `RESET` returns a setting to
the value the client connected with, as in PostgreSQL. `RESET ALL` resets every setting;
`DISCARD ALL` also replaces the session in Lakeserve, dropping its temporary views, Spark settings
and prepared statements, and returns to the database the connection started in. A change of the
current database or time zone takes effect in Lakeserve before the setting does: a `SET` that
fails or is cancelled leaves the setting as it was. `DISCARD TEMP`
fails with `0A000`. These change behaviour:

| Setting | Effect |
|---|---|
| `TimeZone` | The session's time zone (`spark.sql.session.timeZone`), and the zone `timestamptz` values are written in. A connection starts in `UTC`, or the zone its startup packet names, whatever the host's zone, and Lakeserve's session takes it before the client is in. |
| `statement_timeout` | Cancels a statement that runs longer, with `57014`, including the planning of a `Parse` or `Describe`. `0` turns it off. |
| `idle_in_transaction_session_timeout` | Closes a connection that waits longer than this inside a transaction block, with `25P03`. `0` (the default) turns it off. |
| `idle_session_timeout` | Closes a connection that waits longer than this outside a transaction block, with `57P05`. `0` (the default) turns it off. |
| `search_path` | Its first schema other than `public` and `pg_catalog` becomes the current database; a path without one, and `RESET search_path`, return to the database the connection started in. If the database does not exist, the setting keeps its value. |

### Cancellation

A cancel request (`Ctrl-C` in `psql`, `pg_cancel_backend`-style client calls) stops the statement
that the connection runs and fails it with `57014`. A cancelled write may still commit if it was
already committing, as with any write that stops partway; see
[Consistency and durability](consistency.md).

A client that goes away without terminating, as when its process is killed, has the statement it
runs stopped at once, and its session closed, rather than when the statement would next send rows,
even when what it pipelined is still unread. A client that only shuts down its sending side counts
as gone too, as with PostgreSQL's `client_connection_check_interval`. A connection reads at most
1 MiB of pipelined messages ahead of the one it handles, and keeps at most 256 MiB of prepared
statements and bound portals (all connections together at most 1 GiB with what they have read):
past that, `Parse` and `Bind` fail with `53200` until statements are closed or deallocated.

Errors in the extended protocol are sent at once, so a client that sends `Flush` and waits, as
asyncpg and postgres.js do, receives them before its `Sync`. A `Parse` that does not parse fails
with `42601` at once; a `Parse` of the unnamed statement first drops the previous one, so a failed
`Parse` leaves nothing to bind. A table that does not exist is reported when the statement is
described or run.

When the server stops (SIGINT or SIGTERM), the endpoint takes no more connections and lets the
statements that run finish for `spark.shutdown_grace_secs`, as Spark Connect and HTTP do, including
statements answered by the endpoint itself such as catalog queries. A connection that starts a new
statement meanwhile is closed with `FATAL 57P01`. The server then interrupts the rest and closes
every connection with `FATAL 57P01`. See [stopping](cli.md#stopping).

Failed statements are logged at `info` with their SQLSTATE and, for simple queries, their text
(its first 1,000 characters).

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

In `json` results, a `VARIANT` nested in an array, struct or map is written as its JSON value. A
map whose keys are strings is a JSON object; any other map is an array of
`{"key": ..., "value": ...}` objects, so that no two keys can collide. A `DECIMAL` with a negative
scale is described as PostgreSQL 15 describes it, such as `numeric(3,-2)`, and an array of
decimals carries its elements' type modifier. A text value that holds a NUL character fails with
`22021`, as PostgreSQL's text cannot hold one; send such values as `BINARY`. A date or timestamp
outside PostgreSQL's range fails with `22008` in both formats.

Parameters of every type above are decoded to a value of that type in both formats, so a text
`interval` parameter is an `interval`, never `text`. A `timestamptz` parameter written without an
offset is of the session's `TimeZone`; a local time that a change of clocks skips takes the offset
before the change, and one that occurs twice the offset after it, as PostgreSQL reads them. What
Lakeserve cannot hold fails rather than changing its value: `numeric` `NaN` and infinities, dates
and timestamps of `infinity`, and the time `24:00:00` fail with `0A000`; a `numeric` of more than
38 digits fails with `22003`. Parameters of other types, such as `timetz` or `xml`, and arrays of
more than one dimension or with a lower bound other than 1, fail with `0A000`.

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
cancel requests, at `statement_timeout`, and when their client goes away.

The evaluator supports joins (as hash joins), subqueries, `WITH` and `WITH RECURSIVE`, grouping,
window functions with their default frames, set-returning functions such as `unnest` and
`generate_series`, arrays, and PostgreSQL's operators. What it does not implement fails with
`0A000` rather than answering otherwise, for example `SELECT ... INTO`, `DISTINCT ON`, locking
clauses, `FETCH ... WITH TIES` and explicit window frames. `set_config(name, value, is_local)`
that would change a setting fails with `0A000`, with a hint to use `SET` or `SET LOCAL`; setting
a parameter to the value it already has succeeds and returns that value. Parameters of OID alias types, as
`$1::regclass`, are sent as text: names, which the endpoint resolves.

`version()` reports `PostgreSQL 16.6 (Lakeserve <version>)`, and `server_version` is `16.6`, so
that clients send the catalog queries of PostgreSQL 16.
