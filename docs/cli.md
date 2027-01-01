# Command line

One binary, `lakeserve`, runs every role. Flags set only addresses, identity and files. Other
settings are [configuration](configuration.md). The Status column is defined in
[README.md](README.md#status).

```sh
lakeserve start                  # run a local database with the web UI
lakeserve client -q "SELECT 1"   # in another terminal: run SQL against it
lakeserve local -q "SELECT count(*) FROM 'trips/*.parquet'"   # or run SQL without a server
```

The binary runs on Linux and macOS only.

## Subcommands

| Command | Purpose | Status |
|---|---|---|
| `lakeserve start` | Run a local database: a coordinator without workers, its data in one directory, with the web UI. | Stable |
| `lakeserve install` | Run `lakeserve start` as a service of the current user. | Experimental |
| `lakeserve uninstall` | Stop and remove that service, keeping its data. | Experimental |
| `lakeserve coordinator` | Run a coordinator, which serves clients and places queries on workers. | Stable |
| `lakeserve worker` | Run a worker, which runs the stage tasks of its coordinators. | Stable |
| `lakeserve client` | Run SQL against a server's HTTP endpoint. | Stable |
| `lakeserve local` | Run SQL in this process, without a server, over files, standard input and Iceberg tables. | Experimental |
| `lakeserve password` | Write a password file for `coordinator --password-file`. | Stable |

## Global flags

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--config FILE` | none | A TOML configuration file. Overrides built-in and role defaults; `LAKESERVE_` variables override it. Goes before or after the subcommand. Ignored by `client`, `password` and `uninstall`. | Stable |
| `--version`, `-V` | | Print the version and exit. | Stable |
| `--help`, `-h` | | Print the flags of the binary or of a subcommand. | Stable |

## Default ports

| Port | Used by | Flag |
|---|---|---|
| `15002` | Spark Connect (gRPC) | `--address` |
| `15080` | Web UI and `POST /v1/query` ([HTTP API](http-api.md)) | `--http-address`; `client --host` |
| `15432` | PostgreSQL clients ([PostgreSQL endpoint](postgres.md)) | `--pg-address`; on by default for `start` only |
| `15010` | Coordinator mesh, which workers connect to | `coordinator --mesh-address` |
| `15011` | Worker mesh, which other workers connect to | `worker --mesh-address` |
| none | Prometheus metrics ([monitoring](monitoring.md)) | `--metrics-address`, off unless given |

## `lakeserve start`

Runs a local database: a coordinator without workers, with its data in one directory, its tables
in a local Iceberg catalog, and the web UI on.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--data-dir DIR` | `~/.lakeserve` | The data directory: block cache, spill files, tables and password. Spaces are allowed, but tables under a path with a space can be read by Lakeserve only (see [`iceberg_local` catalogs](iceberg.md#iceberg_local-catalogs)). `start` and `install` refuse a path with any other character a URL escapes, such as a non-ASCII letter, `%` or `#`. | Stable |
| `--address ADDR` | `127.0.0.1:15002` | Where the Spark Connect endpoint listens. | Stable |
| `--http-address ADDR` | `127.0.0.1:15080` | Where the web UI and the HTTP query endpoint listen. | Stable |
| `--http-allowed-host NAME` | none | A host name HTTP requests may send in `Host`, besides IP addresses and `localhost`. Repeat for several; `*` allows any. A URL or other non-host value fails startup. See [HTTP API security](http-api.md#security). | Stable |
| `--pg-address ADDR` | `127.0.0.1:15432` | Where the [PostgreSQL endpoint](postgres.md) listens. Each open connection holds a session, counted against `spark.max_sessions` with those of Spark Connect and HTTP. | Experimental |
| `--pg-tls-cert FILE`, `--pg-tls-key FILE` | none | PEM files of the certificate chain and private key the PostgreSQL endpoint offers for TLS. Give both or neither. | Experimental |

`start` serves no metrics and runs no workers. It sets these defaults, which `--config` and the
environment override:

| Setting | Value set by `start` |
|---|---|
| `block_cache.disk.path` | `DIR/cache` |
| `block_cache.disk.size` | `10737418240` (10 GiB) |
| `memory.fraction` | `0.5`: half of the machine's memory, where a server takes `0.8` |
| `catalog.list` | one catalog `local` of type `iceberg_local` with its warehouse in `DIR/warehouse` |
| `catalog.default_catalog` | `local` |
| `maintenance.enabled` | `true`, with `table_defaults` of `local` marking its new tables as maintained (see [maintenance](maintenance.md)) |

### What `start` creates

| Path | What it is |
|---|---|
| `DIR/cache/` | The block cache's files. |
| `DIR/spill/` | Query spill files, unless `runtime.temporary_files.paths` names other directories. |
| `DIR/warehouse/` | The Iceberg tables of catalog `local`. Sessions start in the database `DIR/warehouse/default/`. |
| `DIR/password` | A salted PBKDF2-HMAC-SHA256 hash of the password, mode `0600`. Created only as [Passwords](#passwords) describes. |
| `DIR/password.scram` | The SCRAM-SHA-256 verifier of the same password, for PostgreSQL clients, mode `0600`. Created with `DIR/password`; see [PostgreSQL authentication](postgres.md#authentication-and-tls). |

## `lakeserve install`

Runs `lakeserve start` as a service of the current user, now and at every login. It takes
`--config` and the flags of `start`, with the same defaults.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--data-dir DIR` | `~/.lakeserve` | As for `start`. A relative path is made absolute, since the service does not start in the current directory. | Experimental |
| `--address ADDR` | `127.0.0.1:15002` | As for `start`. | Experimental |
| `--http-address ADDR` | `127.0.0.1:15080` | As for `start`. | Experimental |
| `--http-allowed-host NAME` | none | As for `start`. | Experimental |

`install` creates the data directory and, if needed, the password file, so it asks for the password
then. The service runs `start` with the same flags (`--config` as an absolute path) from the
binary's absolute path, so replacing that binary changes what runs. It sets no environment
variables: put settings in the `--config` file. Output goes to `DIR/lakeserve.log`.

| Platform | File written | How it runs |
|---|---|---|
| macOS | `~/Library/LaunchAgents/com.contrastdb.lakeserve.plist` | A launchd agent, loaded with `launchctl bootstrap gui/UID`, started at load and restarted whenever it exits. |
| Linux and other Unix | `$XDG_CONFIG_HOME/systemd/user/lakeserve.service` (`~/.config/systemd/user/lakeserve.service` if unset) | A systemd user unit, enabled and restarted with `systemctl --user`, `Restart=on-failure`, wanted by `default.target`. |

On Linux, run `loginctl enable-linger` to keep the service running without a login session.

## `lakeserve uninstall`

Stops the service and removes its launchd plist or systemd unit. It takes no flags and fails with
"Lakeserve is not installed as a service" if there is none. The data directory is kept.

## `lakeserve coordinator`

Runs a coordinator, which serves Spark Connect clients. With a mesh secret, it places queries on
the workers that connect to it. Without one, it runs every query itself.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--address ADDR` | `127.0.0.1:15002` | Where the Spark Connect endpoint listens. | Stable |
| `--http-address ADDR` | none | Serve the web UI and `POST /v1/query` on this address. Off unless given. | Stable |
| `--http-allowed-host NAME` | none | As for `start`. | Stable |
| `--pg-address ADDR` | none | Serve the [PostgreSQL endpoint](postgres.md) on this address. Off unless given. | Experimental |
| `--pg-tls-cert FILE`, `--pg-tls-key FILE` | none | As for `start`. | Experimental |
| `--password-file FILE` | none | A password hash file as `lakeserve password` and `start` write it (`$pbkdf2-sha256$i=<iterations>$<salt>$<hash>`, base64 without padding); other forms are refused. Clients of every endpoint must then send the password. Required when `--address`, `--http-address` or `--pg-address` is not loopback, unless `--no-password` is given. | Stable |
| `--no-password` | off | Accept clients without a password on non-loopback addresses. Use only behind an authenticating proxy or on a trusted network. Logs a warning at startup. Cannot be combined with `--password-file`. | Stable |
| `--metrics-address ADDR` | none | Serve Prometheus metrics at `/metrics` on this address. | Stable |
| `--mesh-secret-file FILE` | none | The secret shared with workers: random, at least 32 bytes after trimming whitespace, readable only by the service's user. With it, the coordinator listens for workers and uses the clustered session defaults. The mesh is authenticated but not encrypted, so it needs a private network ([deploying](deploying.md#hosts)). | Stable |
| `--mesh-address ADDR` | `0.0.0.0:15010` | Where workers connect. Used only with `--mesh-secret-file`. Admit this port only from the cluster's workers, never from clients. | Stable |

A coordinator keeps a [block cache](configuration.md#block-cache) by default. See
[deploying](deploying.md) to run coordinators with workers.

## `lakeserve worker`

Runs a worker, which runs the stage tasks its coordinators send.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--coordinator ADDR` | required | The mesh address of a coordinator. Repeat the flag or separate addresses with commas to serve several. | Stable |
| `--mesh-secret-file FILE` | required | The secret shared with the coordinators, at least 32 bytes. | Stable |
| `--id NAME` | the host name | The worker's name, unique in the cluster. | Stable |
| `--mesh-address ADDR` | `0.0.0.0:15011` | Where other workers connect to read this worker's exchange output. Admit this port only from the cluster's other workers, never from clients. | Stable |
| `--metrics-address ADDR` | none | Serve Prometheus metrics at `/metrics` on this address. | Stable |

Workers take no password. Run the same build on every node: a coordinator places no queries on a
worker of another build.

## `lakeserve password`

Writes a password file for `lakeserve coordinator --password-file`, in the same form and mode
(`0600`) as `start`'s `DIR/password`, and beside it `FILE.scram`, the SCRAM-SHA-256 verifier that
PostgreSQL clients authenticate against (see
[PostgreSQL authentication](postgres.md#authentication-and-tls)). Keep the two files together; the
server reads `FILE.scram` from beside `--password-file`.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--file FILE` | required | The file to write. It must not exist; delete it and `FILE.scram` first to change the password. An old `FILE.scram` without `FILE` is replaced. | Stable |

The password comes from `LAKESERVE_PASSWORD`, else from a terminal prompt. See
[Passwords](#passwords) for the rules.

```sh
lakeserve password --file /etc/lakeserve/password
lakeserve coordinator --address 0.0.0.0:15002 --password-file /etc/lakeserve/password
```

## `lakeserve client`

Runs SQL against a server's [HTTP endpoint](http-api.md). It runs the statements given with
`--query`, or reads statements ending in `;` from standard input. It reads statements as
`lakeserve local` does: a `;` in a string, a `$tag$` body or a comment does not end one. It prints tables to a terminal
and tab-separated rows (`NULL` for nulls) to a pipe.

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--host HOST:PORT` | `127.0.0.1:15080` | The address of the server's HTTP endpoint. | Stable |
| `--query SQL`, `-q SQL` | none | Run these statements, separated by `;`, and exit; the first failure exits. | Stable |

- The client keeps one server session, so `USE` and `SET` carry over.
- `exit` or `quit` on its own line ends it.
- On a terminal, a failed statement prints its error and the client continues. From a pipe, the
  first failure exits with a non-zero status.
- On `503`, or `429` from password rate limiting, it retries: after `retry_after_ms` (at most 60
  seconds), or else with backoff from 100 ms up to 10 seconds. It gives up after 300 seconds.
- It sends `LAKESERVE_PASSWORD` as a bearer token, or prompts on a terminal after a `401`.
- It sends `--host` as the `Host` header, so a DNS name must be allowed with
  `--http-allowed-host`.

## `lakeserve local`

Runs SQL in the command's own process and exits, like `clickhouse local` or the DuckDB shell: no
server, ports or data directory. It runs the same engine as `lakeserve start`, in one session.
[Querying files](querying-files.md) is the guide; this section is the reference.

```sh
lakeserve local -q "SELECT city, avg(fare) FROM 'trips/*.parquet' GROUP BY city"
lakeserve local -q "SELECT count(*) FROM 'https://example.com/data/trips.parquet'"
cat events.csv | lakeserve local -q "SELECT type, count(*) FROM stdin GROUP BY type"
lakeserve local -q "SELECT * FROM 'logs.jsonl' WHERE level = 'error'" --format csv > errors.csv
lakeserve local -q "INSERT OVERWRITE DIRECTORY 'out/' USING parquet SELECT * FROM 'events.csv'"
lakeserve local --data-dir ~/.lakeserve -q "SHOW TABLES"   # the tables of `lakeserve start`
lakeserve local                                             # a prompt for statements
```

| Flag | Default | Meaning | Status |
|---|---|---|---|
| `--query SQL`, `-q SQL` | none | Run these statements, separated by `;`, and exit. | Experimental |
| `--file FILE`, `-f FILE` | none | Run the statements of this file and exit. | Experimental |
| `--format FORMAT` | `table` on a terminal, `tsv` otherwise | How results are written: `table`, `tsv` (no header; tabs, newlines and backslashes escaped), `csv` (with a header), `json` (one object per line) or `parquet` (one statement's result; standard output must not be a terminal). | Experimental |
| `--input-format FORMAT` | told from the data | The format of standard input: `csv`, `tsv`, `json` (newline-delimited) or `parquet`. | Experimental |
| `--data-dir DIR` | none | Keep tables in the warehouse of `DIR`, as `lakeserve start --data-dir DIR` does. Without it, tables that statements create are dropped when the command ends. | Experimental |
| `--rest-catalog NAME=URI` | none | Attach the Iceberg REST catalog at `URI` as the catalog `NAME`, whose tables are `NAME.namespace.table`. Repeat for several. | Experimental |
| `--catalog-option NAME.KEY=VALUE` | none | Set an option of a catalog that `--rest-catalog` attaches: a key of an `iceberg_rest` entry in [`catalog.list`](configuration.md#catalog-entries), such as `lake.warehouse=analytics` or `lake.bearer_access_token_file=/path/to/token`. Repeat for several. | Experimental |
| `--default-catalog NAME` | `local` | The catalog of table names without one. | Experimental |

- Statements read files by path with `FROM 'path'` or the `read_*` table functions; see
  [reading files by path](sql-data-sources.md#reading-files-by-path).
- With `--query` or `--file`, standard input is data: a statement that names the table `stdin`
  reads it. Lakeserve copies it to a temporary file first, and tells Parquet, newline-delimited
  JSON, tab-separated and comma-separated values (with a header) apart by their first bytes unless
  `--input-format` says.
- Without `--query` or `--file`, statements come from standard input, ending in `;`. On a terminal,
  a failed statement prints its error and the session goes on; otherwise the first failure exits
  with a non-zero status. See [the prompt](#the-prompt).
- It reads files at `http://` and `https://` URLs (`runtime.read_http_urls` is on); see
  [HTTP and HTTPS URLs](sql-data-sources.md#http-and-https-urls).
- On a terminal, it tells how many rows each statement returned and how long it took, on standard
  error. It logs only errors unless `RUST_LOG` is set, such as `RUST_LOG=warn`.
- Ctrl-C stops the running statement: a script then exits, and a prompt goes on. At a prompt,
  `exit`, `quit` or Ctrl-D ends the session.
- It has no block cache unless the configuration sets `block_cache.disk.path`, and spills to the
  OS temporary directory. `--config` and `LAKESERVE_` variables apply as for `start`.
- Another process using the same `--data-dir` at the same time, such as a running
  `lakeserve start`, is not coordinated with: use one or the other for writes.

## The prompt

`lakeserve local` and `lakeserve client` read statements from a terminal with line editing and a
history:

- Up and Down recall earlier statements, a statement of several lines as one; Ctrl-R searches
  them. Emacs-style keys edit the line.
- The history is kept in `~/.lakeserve_history`, created readable by its owner only, and shared by
  every session of both commands, up to 10,000 statements. A statement typed after a leading space
  is not kept, nor is one that repeats the one before.
- Ctrl-C drops what has been typed; while a statement runs in `local`, it stops the statement.
  Ctrl-D, `exit` or `quit` ends the session.
- The prompt stays on the terminal when standard output is redirected, so
  `lakeserve local > results.tsv` takes statements at the prompt and writes their results to the
  file.

## Passwords

A server that listens beyond its host needs a password, or `--no-password` when something in
front of it authenticates clients. Loopback addresses are `127.0.0.0/8` and `::1` (including
`::ffff:127.0.0.1`); `0.0.0.0` and `::` are not.

- `start` and `install` use `DIR/password` if it exists. If not, and `--address`,
  `--http-address` and `--pg-address` are loopback, they run without a password. Otherwise they create the file from
  `LAKESERVE_PASSWORD` or a terminal prompt (asked twice), and fail without either.
- `coordinator --password-file` requires the password on every endpoint, whatever the addresses.
  It does not check the file's permissions.
- `coordinator` without `--password-file` refuses to start when `--address`, `--http-address`
  or `--pg-address` is not loopback, unless given `--no-password`. `--metrics-address` and `--mesh-address` do not
  count.
- The server refuses at startup a password file in another form than `lakeserve password` writes,
  such as a single SHA-256 (`sha256:<salt>:<digest>`), or with fewer than 600,000 or more than
  10,000,000 iterations. Write it again with `lakeserve password --file FILE`.
- Every password Lakeserve creates also gets `FILE.scram`, the SCRAM-SHA-256 verifier for
  PostgreSQL clients. A password file without one, written by an earlier version, still works for
  Spark Connect and HTTP, but PostgreSQL SCRAM logins are refused until the password is written
  again. A `FILE.scram` written for another password is refused at startup.
- A password must be non-empty printable ASCII, with no space at either end, because headers and
  gRPC metadata cannot carry more. Other passwords are refused when the file is created.
- `LAKESERVE_PASSWORD` is read only when a file is created. To change the password, delete the
  file and its `.scram` file.
- The password protects the Spark Connect and HTTP endpoints, not the metrics endpoint or the gRPC
  health service. A server with a password does not serve gRPC reflection. There is no TLS.
- Repeated wrong passwords are rate limited (HTTP `429`, gRPC `UNAVAILABLE`); see
  [HTTP API](http-api.md#authentication).

For how clients send the password, see [Spark Connect](spark-connect.md) and
[HTTP API](http-api.md#authentication).

## Environment variables

| Variable | Read by | Meaning | Status |
|---|---|---|---|
| `LAKESERVE_<SECTION>__<KEY>` | every server role | A configuration setting, with `__` for `.`: `LAKESERVE_BLOCK_CACHE__DISK__SIZE` sets `block_cache.disk.size`. Ignored if the first part names no section. Overrides `--config`. | Stable |
| `LAKESERVE_PASSWORD` | `start`, `install`, `password`, `client` | The password. Used when `start`, `install` or `password` creates a password file, and sent by `client`. | Stable |
| `RUST_LOG` | every role | Log levels in `env_logger` syntax; `info` if unset, `error` for `lakeserve local`. See [monitoring](monitoring.md#logs). | Stable |
| `HOME` | `start`, `install`, `uninstall` | Locates `~/.lakeserve` and the service files. `start` fails without it unless `--data-dir` is given. | Stable |
| `XDG_CONFIG_HOME` | `install`, `uninstall` on Linux | Locates the systemd user unit directory. | Experimental |
| `TMPDIR` | server roles | Spill files go to `lakeserve-spill-<uid>` here, a directory private to the user, when neither `runtime.temporary_files.paths` nor a block cache directory places them. On Linux, if unset and `/tmp` is in memory, they go to `/var/tmp`. | Stable |

These allocator variables are unsupported and may change without notice. They apply to builds
with the default `mimalloc` feature. mimalloc reads its other `MIMALLOC_` options too.

| Variable | Read by | Meaning | Status |
|---|---|---|---|
| `MIMALLOC_PURGE_DELAY` | every role | Milliseconds before freed memory returns to the OS. Unless set, that is `500`, or ten seconds while the process holds at most three quarters of its memory budget. | Internal |
| `MIMALLOC_GENERIC_COLLECT` | every role | Allocations that miss mimalloc's free lists between its collections; the binary uses `1000000` unless set. | Internal |
| `MIMALLOC_ALLOW_THP` | every role | Transparent huge pages for mimalloc: `0` none, any other value all. Used when `memory.huge_pages` is not set. Until a server applies that setting, the binary asks for none unless this is set. | Internal |

## Stopping

On SIGINT or SIGTERM, a server stops accepting connections on every endpoint and lets running
executions continue for `spark.shutdown_grace_secs` (5 seconds), whether Spark Connect, HTTP or
PostgreSQL started them. Idle HTTP connections close at once, and the others as soon as their
request is answered. It then interrupts the rest, closes PostgreSQL and HTTP connections, and waits
up to 10 more seconds for failed writes to clean up before exiting.
