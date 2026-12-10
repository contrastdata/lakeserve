"""Writes the statistics of the Iceberg tables of a TPC-DS or TPC-H database in AWS Glue as the
fixture that `sf100.rs` creates tables from: a JSON line for each table, then one for each of its
data files. It reads only metadata: each table's metadata file, manifest list and manifests, the
footers of its data files and the frequent items sketches of its statistics file.

Usage: python extract.py tpcds|tpch DATABASE CATALOG_ID REGION > tpcds.jsonl
Requires boto3, fastavro and pyarrow, and AWS credentials that read the tables.
"""

import datetime
import io
import json
import struct
import sys
from concurrent.futures import ThreadPoolExecutor

import boto3
import fastavro
import pyarrow.parquet as pq
from pyarrow import fs

TABLES = {
    "tpcds": ["call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer",
              "customer_address", "customer_demographics", "date_dim", "household_demographics",
              "income_band", "inventory", "item", "promotion", "reason", "ship_mode", "store",
              "store_returns", "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
              "web_sales", "web_site"],
    "tpch": ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"],
}
FREQUENT_ITEMS_BLOB = "lakeserve-frequent-items-v1"
EPOCH = datetime.date(1970, 1, 1)


def value(kind, raw):
    """The Iceberg JSON serialization of the single-value serialization `raw` of type `kind`."""
    if kind == "int":
        return struct.unpack("<i", raw)[0]
    if kind == "long":
        return struct.unpack("<q", raw)[0]
    if kind == "date":
        return (EPOCH + datetime.timedelta(days=struct.unpack("<i", raw)[0])).isoformat()
    if kind == "string":
        return raw.decode("utf-8")
    if kind.startswith("decimal"):
        scale = int(kind[:-1].split(",")[1])
        unscaled = int.from_bytes(raw, "big", signed=True)
        digits = str(abs(unscaled)).rjust(scale + 1, "0")
        sign = "-" if unscaled < 0 else ""
        return f"{sign}{digits[:-scale]}.{digits[-scale:]}" if scale else f"{sign}{digits}"
    raise ValueError(f"no fixture values of type {kind}")


def frequent(kind, data):
    """[weight counted, error, [[value, count]]] of a DataSketches frequent items sketch, with
    only the values that ErrorType::NoFalsePositives reports, those counted more often than the
    error, which is all that planning reads; a sketch of none keeps its heaviest value."""
    if data[0] & 0x3F == 1:
        return [0, 0, []]
    active = struct.unpack("<I", data[8:12])[0]
    weight, error = struct.unpack("<QQ", data[16:32])
    counts = struct.unpack(f"<{active}Q", data[32:32 + 8 * active])
    position, items = 32 + 8 * active, []
    for count in counts:
        length = struct.unpack("<I", data[position:position + 4])[0]
        items.append([value(kind, data[position + 4:position + 4 + length]), count])
        position += 4 + length
    items.sort(key=lambda item: (-item[1], item[0]))
    return [weight, error, [item for item in items if item[1] > error] or items[:1]]


class Source:
    def __init__(self, database, catalog_id, region):
        self.database, self.catalog_id = database, catalog_id
        self.glue = boto3.client("glue", region_name=region)
        self.s3 = boto3.client("s3", region_name=region)
        self.files = fs.S3FileSystem(region=region)

    def get(self, uri, start=None, end=None):
        bucket, key = uri.removeprefix("s3://").split("/", 1)
        extra = {} if start is None else {"Range": f"bytes={start}-{end - 1}"}
        return self.s3.get_object(Bucket=bucket, Key=key, **extra)["Body"].read()

    def metadata(self, table):
        found = self.glue.get_table(
            CatalogId=self.catalog_id, DatabaseName=self.database, Name=table)
        return json.loads(self.get(found["Table"]["Parameters"]["metadata_location"]))

    def row_groups(self, path):
        footer = pq.read_metadata(path.removeprefix("s3://"), filesystem=self.files)
        groups = (footer.row_group(i) for i in range(footer.num_row_groups))
        return [[group.num_rows, sum(group.column(j).total_compressed_size
                                     for j in range(group.num_columns))] for group in groups]

    def frequent_items(self, statistics):
        """The frequent items sketches of a statistics file, by field ID, from its footer."""
        size, footer_size = statistics["file-size-in-bytes"], statistics["file-footer-size-in-bytes"]
        footer = self.get(statistics["statistics-path"], size - footer_size, size)
        payload = json.loads(footer[4:4 + struct.unpack("<i", footer[-12:-8])[0]])
        blobs = [blob for blob in payload["blobs"] if blob["type"] == FREQUENT_ITEMS_BLOB]
        for blob in blobs:
            assert blob.get("compression-codec") is None
            data = self.get(statistics["statistics-path"], blob["offset"],
                            blob["offset"] + blob["length"])
            yield blob["fields"][0], blob["properties"]["stride"], data


def lines(source, table):
    metadata = source.metadata(table)
    current = metadata["current-snapshot-id"]
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    kinds = {field["id"]: field["type"] for field in schema["fields"]}
    ids = list(kinds)
    snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == current)
    statistics = next(s for s in metadata["statistics"] if s["snapshot-id"] == current)
    ndv, strides, groups = {}, set(), None
    for blob in statistics["blob-metadata"]:
        assert len(blob["fields"]) == 1 and "lakeserve.unreflected-rows" not in blob["properties"]
        ndv[blob["fields"][0]] = int(blob["properties"]["ndv"])
        strides.add(blob["properties"].get("lakeserve.frequent-items-stride"))
        groups = groups or blob["properties"].get("lakeserve.column-groups")
    sketches = {}
    for field, stride, data in source.frequent_items(statistics):
        strides.add(stride)
        sketches[str(field)] = frequent(kinds[field], data)
    assert len(strides) == 1, strides
    order = next(o for o in metadata["sort-orders"]
                 if o["order-id"] == metadata["default-sort-order-id"])
    assert all(field["transform"] == "identity" for field in order["fields"])
    line = {
        "table": table,
        "properties": metadata["properties"],
        "summary": snapshot["summary"],
        "sort": [[f["source-id"], f["direction"], f["null-order"]] for f in order["fields"]],
        "columns": [[f["id"], f["name"], f["type"], f["required"], ndv.get(f["id"])]
                    for f in schema["fields"]],
        "stride": int(strides.pop()),
    }
    if groups:
        line["groups"] = groups
    line["frequent"] = sketches
    yield line

    entries = []
    manifests = fastavro.reader(io.BytesIO(source.get(snapshot["manifest-list"])))
    for index, manifest in enumerate(manifests):
        assert manifest["content"] == 0
        for entry in fastavro.reader(io.BytesIO(source.get(manifest["manifest_path"]))):
            if entry["status"] != 2:
                entries.append((index, entry["data_file"]))
    with ThreadPoolExecutor(16) as pool:
        row_groups = list(pool.map(source.row_groups, [file["file_path"] for _, file in entries]))
    for (index, file), groups in zip(entries, row_groups):
        assert file["content"] == 0 and not file["partition"] and not file["nan_value_counts"]
        assert sum(rows for rows, _ in groups) == file["record_count"]

        def by_id(key, decode=lambda _, raw: raw):
            values = {item["key"]: item["value"] for item in file[key] or []}
            return [decode(kinds[i], values[i]) if i in values else None for i in ids]

        yield {
            "rows": file["record_count"],
            "bytes": file["file_size_in_bytes"],
            "manifest": index,
            "sizes": by_id("column_sizes"),
            "nulls": by_id("null_value_counts"),
            "lower": by_id("lower_bounds", value),
            "upper": by_id("upper_bounds", value),
            "row_groups": groups,
        }


def main():
    suite, database, catalog_id, region = sys.argv[1:5]
    source = Source(database, catalog_id, region)
    for table in TABLES[suite]:
        for line in lines(source, table):
            print(json.dumps(line, separators=(",", ":"), ensure_ascii=False))


if __name__ == "__main__":
    main()
