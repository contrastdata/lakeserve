# ClickHouse baseline

ClickHouse 26.10 on the same instance type as Lakeserve, reading the same Iceberg tables.

- `config.xml` → `/etc/clickhouse-server/config.d/`: metadata on a durable volume, a 200 GiB
  filesystem cache on local NVMe mounted at `/data` (edit the paths for another mount).
- `users.xml` → `/etc/clickhouse-server/users.d/`: filesystem cache on, query cache off, Iceberg
  metadata reused for up to 60 s (`iceberg_metadata_staleness_ms`).
- `python tables.py | clickhouse-client --multiquery`, with `WAREHOUSE` and `AWS_REGION` naming
  the Glue catalog, creates the tables the runners query.
