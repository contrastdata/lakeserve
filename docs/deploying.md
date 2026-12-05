# Deploying Lakeserve

Lakeserve serves Spark Connect clients from Iceberg tables. One binary runs both roles:

- **coordinator**: accepts Spark Connect sessions, plans queries, places their work on workers
  and streams results back. Without workers it runs every query itself.
- **worker**: runs stage tasks and caches table data on local NVMe.

```mermaid
flowchart LR
    Clients[Spark Connect and HTTP clients] --> Coordinator
    Coordinator -->|stage tasks| Workers
    Coordinator --> Catalog[Iceberg catalog]
    Workers -->|Parquet data| Storage[Object storage or local disk]
```

Workers exchange data over a mesh. Install the binary with
`curl -fsSL https://lakeserve.contrastdb.com | sh`, or use the [container image](#container-image).
Linux builds need glibc 2.34 or later (Amazon Linux 2023, RHEL 9, Debian 12, Ubuntu 22.04). For a single-host database on your own machine, see
[local database](local-database.md). The [docs index](README.md#running-a-server) lists the pages
on catalogs, cache, capacity, consistency and tuning.

## Hosts

- **Local NVMe for every worker**, and for a coordinator without workers. The
  [block cache](block-cache.md) and query spills live there. Instance-store disks come back empty
  and unmounted after a stop: mount them at boot (format when empty) before Lakeserve starts.
  Not a network volume such as EBS: spill files and the cache's writes contend for its
  throughput, and queries that spill run slower with the cache than without it (see
  [network volumes](block-cache.md#not-on-network-volumes)).
- **One process per host.** Each process sizes its memory, threads and admission from the whole
  machine. By default it uses 80% of the memory. If processes must share a host, give each its
  memory in bytes (`memory.limit`). See [memory](capacity.md#memory).
- **Same availability zone** for the coordinator, its workers and their clients. Placement
  assumes mesh latency well under a millisecond.
- **A private network for the mesh.** Nodes prove they know the mesh secret when they connect,
  but later frames are neither encrypted nor authenticated. Anyone on the network path can read,
  alter and inject query plans, settings, file paths and rows. Any holder of the secret is fully
  trusted. A host without the secret can still delay nodes by holding open up to 1024 handshakes
  for 5 seconds each. Admit only the cluster's nodes to the mesh ports (15010 on the coordinator,
  15011 on workers), for example with a VPC subnet or a network policy. Never expose those ports
  to clients. Keep the secret file long, random, and readable only by the service's user.
- **The same build on every node.** A coordinator places queries only on workers that run its
  own build. It logs a warning naming any other workers that register.
- **Open files.** The server raises its soft open-file limit to the hard limit at startup. Set a
  hard limit that allows for every client session, mesh connection and open cache file
  (`LimitNOFILE=1048576` in a systemd unit). By default the cache keeps as many files open as its
  disk holds blocks, at most a quarter of the limit and at most 65,536. No memory budget counts
  their kernel memory. `block_cache.disk.open_files` sets the number and must stay below the
  limit.

## Configuration

The command line names the role, its addresses and its identity. Everything else is
configuration: built-in defaults, then an optional TOML file (`--config lakeserve.toml`), then
environment variables `LAKESERVE_<SECTION>__<KEY>`, which set `section.key`
([every key](configuration.md)). For example, a cluster on AWS Glue with a cache directory on
NVMe:

```sh
export LAKESERVE_CATALOG__LIST='[{name="glue",type="glue",region="us-west-2",warehouse="s3://<bucket>/<prefix>"}]'
export LAKESERVE_CATALOG__DEFAULT_CATALOG=glue
export AWS_REGION=us-west-2
export RUST_LOG=info
export LAKESERVE_BLOCK_CACHE__DISK__PATH=/data/cache
export LAKESERVE_BLOCK_CACHE__DISK__SIZE=429496729600
```

The `session` section sets the starting value of any [session setting](sql-settings.md) for
every session, by the keys that `SET` and `spark.conf.set` take. An unknown key fails startup:

```sh
export LAKESERVE_SESSION__LAKESERVE__DISTRIBUTED__SINGLE_WORKER_THRESHOLD=268435456
export LAKESERVE_SESSION__DATAFUSION__OPTIMIZER__HASH_JOIN_SINGLE_PARTITION_THRESHOLD=134217728
```

## Running

Start the coordinator with a mesh secret of at least 32 bytes, shared with its workers, and a
password for its clients:

```sh
(umask 077; head -c 32 /dev/urandom | base64 > mesh-secret)
lakeserve password --file password   # asks for it, or takes LAKESERVE_PASSWORD
lakeserve coordinator --address 0.0.0.0:15002 --password-file password \
  --metrics-address 0.0.0.0:9464 --mesh-address 0.0.0.0:15010 --mesh-secret-file mesh-secret
```

A coordinator refuses a non-loopback `--address` or `--http-address` without `--password-file`.
Behind a proxy that authenticates clients, or on a network only trusted clients reach, pass
`--no-password` instead. The coordinator then accepts every client and logs a warning. The metrics
address (read-only) and the mesh address (which uses the secret) take no password. See
[passwords](cli.md#passwords).

`0.0.0.0:15010` listens on every interface. Admit port 15010 only from the workers, and each
worker's 15011 only from the other workers (see [hosts](#hosts)). Or bind it to the host's
private address, such as `--mesh-address 10.0.1.5:15010`.

Start each worker:

```sh
lakeserve worker --coordinator <coordinator>:15010 --mesh-secret-file mesh-secret \
  --id <unique id> --metrics-address 0.0.0.0:9464
```

Workers may join or leave at any time. If a worker is lost before any of a query's rows reached
the client, the query runs again on the remaining workers. Otherwise it fails with an error not
marked retryable: the client has part of the result, and a write may have taken effect.

### Container image

Each release publishes `ghcr.io/contrastdata/lakeserve` for linux/amd64 and linux/arm64, with the
binary from that release's Linux archive. Tags:

- `0.2.0`: one version. It never moves. Pin this in deployments so every node runs the same build.
- `0.2`: the newest stable release of that line.
- `latest`: the newest stable release.

The entry point is `lakeserve`, so pass the command's arguments. The image runs as user 65534 and
keeps its data in `/data`: mount local NVMe there, writable by that user, and give that user the
files it reads (`sudo chown 65534:65534 mesh-secret`). Coordinators and workers spill to
`/data/spill` and keep the block cache in `/data/spill/block-cache`, as the image sets
`LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS='["/data/spill"]'`. That variable takes precedence over
a configuration file: to spill elsewhere, pass it with other directories, or with `'[]'` to spill
beside a configured block cache directory. A worker:

```sh
docker run --network host -v /path/to/nvme:/data -v $PWD/mesh-secret:/mesh-secret:ro \
  --env-file lakeserve.env ghcr.io/contrastdata/lakeserve:0.2.0 worker \
  --coordinator <coordinator>:15010 \
  --mesh-secret-file /mesh-secret --id w1 --metrics-address 0.0.0.0:9464
```

A local database with the web UI. A container has no terminal to ask for the password, so pass it
in the environment:

```sh
docker run -e LAKESERVE_PASSWORD=<password> -v lakeserve-data:/data \
  -p 15002:15002 -p 15080:15080 ghcr.io/contrastdata/lakeserve:0.2.0 \
  start --data-dir /data --address 0.0.0.0:15002 --http-address 0.0.0.0:15080
```

If clients reach the HTTP endpoint by a DNS name rather than `localhost` or an IP address, also
pass `--http-allowed-host <name>`. To build an image from source, run
`docker build -f packaging/Dockerfile -t lakeserve .`.

### Stopping

Stop a server with SIGTERM or SIGINT. A coordinator takes no new connections, lets running
executions continue for `spark.shutdown_grace_secs` (5), then interrupts the rest. A worker ends
its tasks at once. Uncommitted writes then delete their files and abort their uploads, which the
server waits up to 10 seconds for. Allow about 20 seconds before the service manager kills the
server. systemd's default of 90 is enough. Docker's 10 is not: use `docker stop -t 20`, or
`stop_grace_period` in Compose.

### Table maintenance and leftover files

A coordinator does not maintain tables unless `maintenance.enabled` is set. It then compacts
the tables of the catalogs in `maintenance.catalogs` and expires their snapshots in the
background, through its workers: see [automatic table maintenance](maintenance.md). In a
catalog that is not an `iceberg_local` one, only the tables that set the property
`lakeserve.maintenance.enabled` to `true` are maintained, so that a table is not maintained
both by Lakeserve and by its catalog's table optimizer, such as AWS Glue's or S3 Tables'.

Without it, Lakeserve compacts, expires snapshots and removes orphan files when the
`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots` and `remove_orphan_files`
procedures are called: call them yourself, or use the catalog's table optimizers. Nothing calls
`remove_orphan_files` on a schedule either way. See
[maintenance](iceberg.md#maintenance-and-file-deletion).

A write that fails, is interrupted or is stopped by SIGTERM deletes its files and aborts its
uploads. A server that is killed or runs out of memory leaves them. Orphan-file removal deletes
the files. For the uploads, add a bucket lifecycle rule that aborts incomplete multipart uploads
(`AbortIncompleteMultipartUpload`) after more days than any write takes, 7 for example. Azure
discards uncommitted blocks after 7 days on its own.

## Adapters and proxies

Both endpoints disable Nagle's algorithm (`TCP_NODELAY`) on the connections they accept. An
HTTP adapter or proxy in front of Spark Connect should do the same on the socket to its callers,
or write each response's headers and body together. Otherwise a small response written in two
pieces can wait 40 ms or more for the caller's acknowledgement. For an adapter that streams large
Arrow results, measure both options.

An adapter that passes its caller's W3C `traceparent` on as gRPC metadata keeps the Spark Connect
request, its planning and its execution in the caller's trace.

## Observability

Give each server `--metrics-address` to serve Prometheus metrics at `/metrics`. Failed and
cancelled queries are logged at `info`. To also log each finished query and where it was placed,
set
`RUST_LOG=info,lakeserve::query=debug,lakeserve_distributed=debug`. [Monitoring](monitoring.md)
lists every metric, log target, `EXPLAIN` section and system table.
