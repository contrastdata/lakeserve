# Local database

`lakeserve start` runs a local database: a coordinator without workers, with its data in one
directory (`--data-dir`, default `~/.lakeserve`). It listens on 127.0.0.1 only and serves a web
UI:

```sh
lakeserve start
# web UI         http://127.0.0.1:15080
# Spark Connect  sc://127.0.0.1:15002
```

`--address` and `--http-address` move the endpoints. [`lakeserve start`](cli.md#lakeserve-start)
lists the flags and the files it creates.

To run SQL over files without a server, use [`lakeserve local`](querying-files.md) instead. With
`--data-dir ~/.lakeserve` it reads and writes the same tables as `lakeserve start`, though not
while a server writes to them.

## Tables and cache

- Tables are Iceberg tables in `warehouse` under the data directory, in the catalog `local`
  (type `iceberg_local`). Spark, DuckDB and pyiceberg can read them as an Iceberg Hadoop
  catalog.
- Sessions start in the database `default`.
- The block cache lives in `cache` and gets 10 GiB. It caches S3 tables only.
- The server uses at most half of the machine's memory (`memory.fraction = 0.5`).

The configuration file and `LAKESERVE_` variables override these, for example to add a Glue
catalog. `catalog.list` replaces the whole list, so name `local` in it too (see
[how settings combine](configuration.md#how-settings-combine)).

[Buffered ingest](ingest.md) is on: `POST /v1/ingest?table=NAME` appends rows to a table
through a journal in `ingest` under the data directory, and commits them about once a second.

A local database maintains its tables in the background: it merges the small files that
frequent writes and ingest leave and expires old snapshots, keeping 5 days of them and at most the newest
500 per table. The files that a merge replaced stay on disk until the snapshots that read them
expire. [Automatic table maintenance](maintenance.md) says what runs, what it costs and how to
turn it off for the server (`LAKESERVE_MAINTENANCE__ENABLED=false`) or for one table. It does
not remove orphan files: call
[`remove_orphan_files`](iceberg.md#orphan-file-removal) for those. A table that sets
`write.metadata.delete-after-commit.enabled` keeps at most
`write.metadata.previous-versions-max` (100) old metadata files.

## HTTP endpoint and web UI

Any coordinator given `--http-address` serves the same web UI and HTTP endpoint.
`POST /v1/query` runs one statement, with the same admission and limits as Spark Connect:

```sh
curl -s http://127.0.0.1:15080/v1/query -d '{"sql": "SELECT 1"}'
```

The response holds `session`, `columns`, `rows` (each value as text, at most 10,000) and
`truncated`, or `error`. Send `session` back to stay in the same session. A server reached by DNS
name, such as through a load balancer, needs `--http-allowed-host NAME`. See
[HTTP API](http-api.md) and its [security](http-api.md#security) section.

## Password

A server that listens beyond its host needs a password. With a non-loopback `--address` or
`--http-address`, `lakeserve start` asks for one the first time, or takes `LAKESERVE_PASSWORD`. It
keeps a salted PBKDF2-HMAC-SHA256 hash in `password` in the data directory, readable by its owner
only, and requires it on both endpoints. Delete the file to change the password. A password is
printable ASCII.

Clients present it as follows:

- Spark Connect: `sc://host:15002/;password=...`, or an `authorization` header.
- HTTP: `Basic` (any user name) or `Bearer`. A browser asks for it with its own dialog.
- PostgreSQL: the password of the connection, which clients send with SCRAM-SHA-256.

See [passwords](cli.md#passwords) for the full rules.

## PostgreSQL clients

`start` also speaks PostgreSQL's wire protocol on `127.0.0.1:15432`, so `psql`, PostgreSQL drivers
and BI tools connect with a `postgres://` URL:

```sh
psql postgres://127.0.0.1:15432/default
```

See [PostgreSQL endpoint](postgres.md) for what it supports.

## SQL client

`lakeserve client` runs SQL against the HTTP endpoint (`--host`, default 127.0.0.1:15080), from
standard input (statements end with `;`) or `--query`. It prints tables to a terminal and
tab-separated rows to a pipe, and stops a script at its first failure. It takes the password from
`LAKESERVE_PASSWORD` or asks for it. See [`lakeserve client`](cli.md#lakeserve-client).

## Run as a service

`lakeserve install`, with the arguments of `start`, runs `lakeserve start` as a service of the
current user, now and at every login, restarting it if it exits. It uses a launchd agent on
macOS (`~/Library/LaunchAgents/com.contrastdb.lakeserve.plist`) and a systemd user unit on Linux
(`~/.config/systemd/user/lakeserve.service`). It logs to `lakeserve.log` in the data directory.
`lakeserve uninstall` stops and removes the service and keeps the data. See
[`lakeserve install`](cli.md#lakeserve-install).
