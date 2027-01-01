# Catalogs and storage

A catalog tells Lakeserve where its Iceberg tables are. List catalogs in `catalog.list`, and name
the one for unqualified table names in `catalog.default_catalog`.
[Catalog entries](configuration.md#catalog-entries) lists every option.

| Type | Use it for |
|---|---|
| `glue` | The AWS Glue Data Catalog. Lakeserve writes each table's metadata files and Glue holds the current one, as Iceberg's `GlueCatalog` does. |
| `iceberg_rest` | Any Iceberg REST catalog, including AWS Glue's and S3 Tables' REST endpoints with SigV4 signing. |
| `iceberg_local` | A local warehouse directory in the layout of Iceberg's Hadoop catalog, without a catalog service. Warehouses on object storage are read-only. `lakeserve start` uses a local directory. |
| `memory` | Databases, tables and views held in memory. Each session has its own, which ends with it. The default when no catalog is configured. |

## Examples

AWS Glue:

```toml
[catalog]
default_catalog = "glue"
list = [
  { name = "glue", type = "glue", region = "us-west-2", warehouse = "s3://<bucket>/<prefix>" },
]
```

An Iceberg REST catalog with a bearer token read from a file:

```toml
[catalog]
default_catalog = "lake"
list = [
  { name = "lake", type = "iceberg_rest", uri = "https://catalog.example.com", warehouse = "analytics", bearer_access_token_file = "/var/run/secrets/catalog-token" },
]
```

[Deploying](deploying.md#configuration) shows the same as environment variables. `lakeserve
local` attaches a REST catalog with flags instead:
`--rest-catalog lake=https://catalog.example.com --catalog-option lake.warehouse=analytics` (see
[Iceberg REST catalogs](querying-files.md#iceberg-rest-catalogs)).

For AWS Glue's or S3 Tables' REST endpoint, use `iceberg_rest` with `sigv4_region` and
`sigv4_service` (`glue` or `s3tables`). Glue's REST endpoint lowercases column names, so use a
`glue` catalog for tables with mixed-case names (see
[Glue REST schema safety](#glue-rest-schema-safety)).

S3 Tables manages its tables' files and drops a table only together with them, so with
`sigv4_service = "s3tables"`, `DROP TABLE` deletes the table's data with or without `PURGE`
(Lakeserve sends `purgeRequested=true`). Other REST catalogs are never asked to purge (see
[file deletion](iceberg.md#maintenance-and-file-deletion)).

## Credentials

- **AWS.** Glue catalogs, SigV4 signing and S3 use the default AWS credential chain, such as the
  host's instance profile or IRSA role. AWS credentials are never configuration.
- **REST tokens.** Prefer `bearer_access_token_file`, which is read again for every request, so
  rotated tokens are picked up. See [secrets](configuration.md#secrets).
- **Per-read credentials.** A read can carry storage credentials of its own as options. See
  [storage credentials](iceberg.md#storage-credentials).

## Storage

Use a local directory for a writable `iceberg_local` warehouse. Lakeserve can read a Hadoop
warehouse on object storage, such as S3, through `iceberg_local`, but to write on object storage
use a Glue or Iceberg REST catalog.
Reads from object storage go through each node's [block cache](block-cache.md), so a warm query
sends no requests to the store. A killed server can leave incomplete multipart uploads: add a
bucket lifecycle rule that aborts them (see
[leftover files](deploying.md#table-maintenance-and-leftover-files)).

## Table freshness

Each catalog entry bounds how old the table state a server holds may be:

- State younger than `table_revalidate_secs` (10 s) is used without asking the catalog.
- Older state is used at once while one background request per table revalidates it, so the
  first query after an idle gap does not wait. Queries after it see commits made during the gap.
- State older than `table_max_staleness_secs` (600 s) is never used: the query waits for the
  catalog.

While the catalog is unreachable, queries are served from held state until the 600 s limit, then
refused with a retryable error. Background failures are logged.

The server's own commits and DDL replace or drop the state at once, so a session reads its own
writes. `REFRESH TABLE` drops it too. `iceberg_rest`, `iceberg_local` and `glue` catalogs hold state
the same way; a `glue` catalog revalidates with Glue's table version and the metadata file it points
at, so an unchanged table costs one `GetTable` and no read of its metadata file. A session can read
older state on purpose with `lakeserve.max_staleness_secs` (see [reading older table
state](performance-tuning.md#reading-older-table-state)).

## Glue REST schema safety

Glue REST lowercases field names in the schema it serves and in the metadata it writes for any
commit, even an append or a property-only or statistics-only commit (`OrderID` becomes
`orderid`). A `glue` catalog writes the metadata itself and keeps the spelling.

On an `iceberg_rest` catalog with SigV4 signing service `glue`, Lakeserve refuses writes that
would lose the spelling, with `[UNSUPPORTED_GLUE_REST_SCHEMA]`:

- The check runs before table creation, registration, replacement and every commit.
- It covers the requested schemas and every schema in the table's metadata, including historical
  ones and fields nested in structs, lists and maps. A lowercase current schema is not enough.
- Writes also fail when the table's metadata cannot be read.
- A concurrent table or schema change makes the commit conflict rather than skip the check.

Reads still work. Other REST catalogs and signing services are unaffected.
