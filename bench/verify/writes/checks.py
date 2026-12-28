"""What the suite compares between the copy Spark wrote and the copy Lakeserve wrote.

Each function takes what was observed of both copies and returns a list of differences, empty
when they agree. Layout (how many files, which file holds which row) may differ between engines;
the checks compare what does not depend on it.
"""

import collections
import datetime
import decimal
import io
import json
import math
import re

import pyarrow.parquet as pq

# Snapshot summary counters that count rows, which every correct writer reports alike.
ROW_COUNTERS = ["added-records", "deleted-records", "total-records", "added-position-deletes",
                "removed-position-deletes", "total-position-deletes", "added-equality-deletes",
                "removed-equality-deletes", "total-equality-deletes", "changed-partition-count"]
# Counters of files, which depend on layout: compared as zero or not.
FILE_COUNTERS = ["added-data-files", "deleted-data-files", "total-data-files", "added-delete-files",
                 "removed-delete-files", "total-delete-files", "added-position-delete-files",
                 "removed-position-delete-files", "added-dvs", "removed-dvs"]
# The standard keys a summary carries when Spark writes them; engine identity and sizes aside.
STANDARD_KEYS = set(ROW_COUNTERS + FILE_COUNTERS + [
    "added-files-size", "removed-files-size", "total-files-size", "wap.id", "published-wap-id"])
# Iceberg reserves field ids from here up for metadata columns (row lineage, deletes).
RESERVED_FIELD_IDS = 2147483000
METRICS = ["column_sizes", "value_counts", "null_value_counts", "lower_bounds", "upper_bounds"]


def normal(value):
    """A value as a hashable, orderable token, equal for equal values read by either engine."""
    if value is None:
        return None
    if isinstance(value, float):
        return ("float", "NaN") if math.isnan(value) else ("float", repr(value))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ("bytes", bytes(value))
    if isinstance(value, dict):
        return ("map", tuple(sorted(((normal(k), normal(v)) for k, v in value.items()), key=repr)))
    if isinstance(value, (list, tuple)):  # also Row
        return tuple(normal(v) for v in value)
    if hasattr(value, "toJson"):  # VariantVal
        return ("variant", value.toJson())
    if isinstance(value, (int, str, bool, decimal.Decimal, datetime.date, datetime.datetime,
                          datetime.timedelta)):
        return value
    return ("other", repr(value))


def rows_of(dataframe_rows):
    return sorted((normal(row) for row in dataframe_rows), key=repr)


def diff_rows(got, want, label):
    """How multiset `got` differs from `want`, in one line, or None."""
    if got == want:
        return None
    extra = collections.Counter(got) - collections.Counter(want)
    missing = collections.Counter(want) - collections.Counter(got)
    examples = "; ".join(f"e.g. {name} {next(iter(rows))!r}"[:400] for name, rows in
                         (("extra", extra), ("missing", missing)) if rows)
    return (f"{label}: {len(got)} rows, expected {len(want)}; {sum(extra.values())} extra, "
            f"{sum(missing.values())} missing; {examples}")


def error_class(error):
    """The Spark error class of an exception, from the server's error info or the message
    (`[CLASS] ...` or `CLASS: ...`)."""
    for name in ("getCondition", "getErrorClass"):
        method = getattr(error, name, None)
        if method:
            try:
                value = method()
            except Exception:  # noqa: BLE001 - an exception without error info
                value = None
            if value:
                return value
    match = re.match(r"\s*(?:\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]|([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*):)",
                     str(error))
    return (match.group(1) or match.group(2)) if match else None


def first_line(error):
    text = str(error).strip()
    return (text.splitlines()[0] if text else type(error).__name__)[:300]


# Table metadata (the metadata JSON of the table's current state).

def _field_type(field_type):
    if not isinstance(field_type, dict):
        return field_type
    kind = field_type["type"]
    if kind == "struct":
        return ("struct", tuple(_field(f) for f in field_type["fields"]))
    if kind == "list":
        return ("list", field_type["element-id"], field_type["element-required"],
                _field_type(field_type["element"]))
    if kind == "map":
        return ("map", field_type["key-id"], _field_type(field_type["key"]), field_type["value-id"],
                field_type["value-required"], _field_type(field_type["value"]))
    return field_type


def _field(field):
    return (field["id"], field["name"], field["required"], _field_type(field["type"]),
            field.get("doc"), repr(field.get("initial-default")), repr(field.get("write-default")))


def current_schema(metadata):
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    return schema


def describe_schema(metadata):
    schema = current_schema(metadata)
    return {"fields": [_field(f) for f in schema["fields"]],
            "identifier-field-ids": sorted(schema.get("identifier-field-ids", [])),
            "last-column-id": metadata.get("last-column-id")}


def describe_specs(metadata):
    return {"default-spec-id": metadata.get("default-spec-id"),
            "specs": {s["spec-id"]: [(f["name"], f["transform"], f["source-id"], f["field-id"])
                                     for f in s["fields"]] for s in metadata["partition-specs"]}}


def describe_sort_order(metadata):
    order = next(o for o in metadata["sort-orders"] if o["order-id"] == metadata["default-sort-order-id"])
    return {"order-id": order["order-id"],
            "fields": [(f["transform"], f["source-id"], f["direction"], f["null-order"])
                       for f in order["fields"]]}


def snapshots_by_sequence(metadata):
    return sorted(metadata.get("snapshots", []),
                  key=lambda s: (s.get("sequence-number", 0), s["timestamp-ms"]))


def describe_refs(metadata):
    """Each ref's type, retention and the ordinal of its snapshot (ids differ between copies)."""
    ordinal = {s["snapshot-id"]: i for i, s in enumerate(snapshots_by_sequence(metadata))}
    return {name: (ref["type"], ordinal.get(ref["snapshot-id"]), ref.get("max-ref-age-ms"),
                   ref.get("max-snapshot-age-ms"), ref.get("min-snapshots-to-keep"))
            for name, ref in sorted(metadata.get("refs", {}).items())}


def compare_dicts(name, spark, lakeserve):
    if spark == lakeserve:
        return []
    if isinstance(spark, dict) and isinstance(lakeserve, dict):
        keys = sorted(set(spark) | set(lakeserve), key=str)
        return [f"{name}.{k}: Spark {spark.get(k)!r}, Lakeserve {lakeserve.get(k)!r}"[:500]
                for k in keys if spark.get(k) != lakeserve.get(k)]
    return [f"{name}: Spark {spark!r}, Lakeserve {lakeserve!r}"[:500]]


# Properties that a catalog, not the writer, sets: Iceberg's REST catalog stamps the tables Spark
# creates through it with the time.
CATALOG_PROPERTIES = {"created-at"}


def metadata_checks(spark, lakeserve, default_properties):
    """Differences of format version, schema, specs, sort order, properties and refs, by check."""
    properties = [{k: v for k, v in {**default_properties, **m.get("properties", {})}.items()
                   if k not in CATALOG_PROPERTIES} for m in (spark, lakeserve)]
    return {
        "format-version": compare_dicts("format-version", spark["format-version"],
                                        lakeserve["format-version"]),
        "schema": compare_dicts("schema", describe_schema(spark), describe_schema(lakeserve)),
        "spec": compare_dicts("spec", describe_specs(spark), describe_specs(lakeserve)),
        "sort-order": compare_dicts("sort-order", describe_sort_order(spark),
                                    describe_sort_order(lakeserve)),
        "properties": compare_dicts("properties", *properties),
        "refs": compare_dicts("refs", describe_refs(spark), describe_refs(lakeserve)),
    }


PUFFIN_MAGIC = b"PFA1"
THETA_BLOB = "apache-datasketches-theta-v1"
# The blob types that the Puffin specification defines: a table's metadata lists only these, and
# a writer's own types (Lakeserve's frequent items and column-group sketches) only the footer.
SPEC_BLOBS = {THETA_BLOB, "deletion-vector-v1"}
# Spark's and Lakeserve's sketches hash the same values with the same seed, so they agree
# exactly until they estimate; their estimates differ by the order the sketches merged in.
NDV_TOLERANCE = 0.03


def theta_estimate(blob):
    """The estimate of a serialized compact theta sketch (serial version 3)."""
    pre_longs, version, family = blob[0] & 0x3F, blob[1], blob[2]
    if version != 3 or family != 3:
        raise ValueError(f"theta sketch of serial version {version}, family {family}")
    if pre_longs == 1:
        return 0.0 if blob[5] & 0x04 else 1.0
    count = int.from_bytes(blob[8:12], "little")
    if pre_longs == 2:
        return float(count)
    theta = int.from_bytes(blob[16:24], "little")
    return count * float((1 << 63) - 1) / theta


def puffin_blobs(fetch, size, footer_size):
    """The blobs a Puffin file's footer lists, each with its bytes, checking the framing."""
    if footer_size is not None and not 16 < footer_size <= size - 4:
        raise ValueError(f"footer of {footer_size} bytes in a file of {size}")
    if fetch((0, 3)) != PUFFIN_MAGIC:
        raise ValueError("no Puffin magic at the start")
    tail = fetch((size - 12, size - 1))
    payload = int.from_bytes(tail[:4], "little", signed=True)
    if tail[8:] != PUFFIN_MAGIC or tail[4] & 1:
        raise ValueError("no Puffin magic at the end, or a compressed footer")
    if footer_size is not None and footer_size != payload + 16:
        raise ValueError(f"footer-size {footer_size}, but the footer holds {payload + 16} bytes")
    start = size - payload - 16
    if fetch((start, start + 3)) != PUFFIN_MAGIC:
        raise ValueError("no Puffin magic before the footer")
    footer = json.loads(fetch((start + 4, start + 4 + payload - 1)))
    for blob in footer["blobs"]:
        offset, length = blob["offset"], blob["length"]
        if offset < 4 or offset + length > start:
            raise ValueError(f"blob at {offset}+{length} outside the blob area")
        blob["bytes"] = fetch((offset, offset + length - 1))
    return footer["blobs"]


def describe_statistics(metadata, fetch):
    """The statistics, {(snapshot ordinal, blob type, field ids): ndv}, and what is wrong with
    the files: framing, blobs that disagree with the metadata, ndvs that disagree with sketches."""
    ordinal = {s["snapshot-id"]: i for i, s in enumerate(snapshots_by_sequence(metadata))}
    out, errors = {}, []
    for stats in metadata.get("statistics", []):
        if stats["snapshot-id"] not in ordinal:
            errors.append(f"statistics of a snapshot the table lacks: {stats['snapshot-id']}")
            continue
        path = stats["statistics-path"]
        try:
            blobs = puffin_blobs(lambda r: fetch(path, r), stats["file-size-in-bytes"],
                                 stats.get("file-footer-size-in-bytes"))
        except Exception as error:  # noqa: BLE001 - an unreadable file is a difference
            errors.append(f"{path}: {first_line(error)}")
            continue
        listed = [{k: b.get(k) for k in ("type", "fields", "snapshot-id", "sequence-number",
                                          "properties")} for b in stats.get("blob-metadata", [])]
        found = [{k: b.get(k) for k in ("type", "fields", "snapshot-id", "sequence-number",
                                         "properties")} for b in blobs if b.get("type") in SPEC_BLOBS]
        if listed != found:
            errors.append(f"{path}: the metadata lists {listed}, the file {found}")
        for blob in blobs:
            if blob["type"] not in SPEC_BLOBS:  # a writer's own, which has no ndv to compare
                continue
            ndv = int((blob.get("properties") or {}).get("ndv", -1))
            # Iceberg Java compresses its sketches with zstd: their ndv is taken as written.
            if blob["type"] == THETA_BLOB and not blob.get("compression-codec"):
                try:
                    estimate = theta_estimate(blob["bytes"])
                except ValueError as error:
                    errors.append(f"{path}: fields {blob['fields']}: {error}")
                    estimate = ndv
                if abs(estimate - ndv) > max(1, estimate * 1e-9):
                    errors.append(f"{path}: ndv {ndv} for fields {blob['fields']}, "
                                  f"but the sketch estimates {estimate}")
            if blob.get("snapshot-id") != stats["snapshot-id"]:
                errors.append(f"{path}: a blob of snapshot {blob.get('snapshot-id')} in the "
                              f"statistics of {stats['snapshot-id']}")
            out[(ordinal[stats["snapshot-id"]], blob["type"], tuple(blob["fields"]))] = ndv
    return out, errors


def statistics_checks(spark, lakeserve):
    """Differences between the copies' statistics: blobs Lakeserve lacks, and ndvs apart. Those
    that only Lakeserve has are its writes' (`iceberg.statistics_on_write`), which Spark's do not
    keep: `written_statistics` tells what to compare them with."""
    details = []
    for key in sorted(spark):
        s, l = spark[key], lakeserve.get(key)
        if l is None:
            details.append(f"statistics {key}: Spark {s}, Lakeserve {l}")
        elif abs(s - l) > NDV_TOLERANCE * max(s, l):
            details.append(f"statistics {key}: Spark's ndv {s}, Lakeserve's {l}")
    return details


def written_statistics(metadata, spark, lakeserve):
    """The distinct counts that only Lakeserve's copy has, {snapshot id: {column: ndv}}, of the
    snapshots whose rows they claim to reflect in full: after a row-level write the statistics are
    the parent's, and tell in a property how many changed rows they miss."""
    snapshots = snapshots_by_sequence(metadata)
    stale = {stats["snapshot-id"] for stats in metadata.get("statistics", [])
             for blob in stats.get("blob-metadata", [])
             if int((blob.get("properties") or {}).get("lakeserve.unreflected-rows", 0)) > 0}
    names = {schema["schema-id"]: {f["id"]: f["name"] for f in schema["fields"]}
             for schema in metadata["schemas"]}
    out = {}
    for (ordinal, kind, fields), ndv in sorted(lakeserve.items()):
        snapshot = snapshots[ordinal]
        if (ordinal, kind, fields) in spark or kind != THETA_BLOB or snapshot["snapshot-id"] in stale:
            continue
        columns = names[snapshot.get("schema-id", metadata["current-schema-id"])]
        for field in fields:
            out.setdefault(snapshot["snapshot-id"], {})[columns[field]] = ndv
    return out


def distinct_count_checks(expected, counted):
    """Where {column: ndv} is apart from the counts of the same columns. One value apart is not:
    a sketch tells -0.0 from 0.0, which COUNT(DISTINCT) does not."""
    return [f"{column}: ndv {ndv}, but the snapshot has {counted[column]} distinct values"
            for column, ndv in expected.items()
            if abs(ndv - counted[column]) > max(1, NDV_TOLERANCE * counted[column])]


def sample_files(files, per_commit):
    """The paths and sizes of the files whose footers are read, of (path, size, snapshot id that
    added it): some of each commit's. The files' names are random, so a sample of the table's
    could miss a commit's on one copy and not on the other, and with it a schema."""
    commits = {}
    for path, size, snapshot in sorted(files, key=lambda f: f[0]):
        commits.setdefault(snapshot, []).append((path, size))
    return [file for commit in commits.values() for file in commit[:per_commit]]


def new_snapshots(metadata, before):
    return [s for s in snapshots_by_sequence(metadata) if s["snapshot-id"] not in before]


def summary_checks(spark, lakeserve):
    """Differences between the snapshots each engine's statements added, in commit order."""
    out = {"summary.count": [], "summary.operation": [], "summary.records": [],
           "summary.files": [], "summary.keys": []}
    if len(spark) != len(lakeserve):
        out["summary.count"].append(
            f"Spark added {len(spark)} snapshots ({[s['summary'].get('operation') for s in spark]}), "
            f"Lakeserve {len(lakeserve)} ({[s['summary'].get('operation') for s in lakeserve]})")
    for i, (s, l) in enumerate(zip(spark, lakeserve)):
        s, l = s["summary"], l["summary"]
        if s.get("operation") != l.get("operation"):
            out["summary.operation"].append(f"#{i}: Spark {s.get('operation')}, Lakeserve {l.get('operation')}")
        for key in ROW_COUNTERS:
            if key in s and key in l and s[key] != l[key]:
                out["summary.records"].append(f"#{i} {key}: Spark {s[key]}, Lakeserve {l[key]}")
        for key in FILE_COUNTERS:
            zero_s, zero_l = s.get(key, "0") == "0", l.get(key, "0") == "0"
            if zero_s != zero_l:
                out["summary.files"].append(f"#{i} {key}: Spark {s.get(key)}, Lakeserve {l.get(key)}")
        missing = sorted(k for k in STANDARD_KEYS if k in s and k not in l)
        extra = sorted(k for k in STANDARD_KEYS if k in l and k not in s)
        if missing or extra:
            out["summary.keys"].append(f"#{i} ({s.get('operation')}): Lakeserve lacks {missing}"
                                       + (f", adds {extra}" if extra else ""))
    return out


# Data and delete files (Spark's `files` metadata table and the Parquet footers).

class RangeFile(io.RawIOBase):
    """A read-only file over an object, fetched in ranges as Parquet's reader asks for them."""

    def __init__(self, fetch, size):
        self.fetch, self.size, self.position = fetch, size, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        self.position = {io.SEEK_SET: 0, io.SEEK_CUR: self.position, io.SEEK_END: self.size}[whence] + offset
        return self.position

    def readinto(self, buffer):
        end = min(self.size, self.position + len(buffer))
        if end <= self.position:
            return 0
        data = self.fetch((self.position, end - 1))
        buffer[:len(data)] = data
        self.position += len(data)
        return len(data)


_NODE = re.compile(r"^\s*(required|optional|repeated) (\S+?)(?:\((\d+)\))? field_id=(-?\d+) (\S+?)"
                   r"(?: \((.*)\))?\s*[{;]?$")


def parquet_columns(fetch, size):
    """{path: (repetition, physical type, logical type, field id, codec)} of a Parquet file's columns."""
    metadata = pq.ParquetFile(io.BufferedReader(RangeFile(fetch, size), 1 << 20)).metadata
    return _parquet_columns(metadata)


def _parquet_columns(metadata):
    schema = metadata.schema
    codecs = {}
    if metadata.num_row_groups:
        group = metadata.row_group(0)
        codecs = {group.column(i).path_in_schema: group.column(i).compression for i in range(group.num_columns)}
    columns, stack = {}, []
    for line in str(schema).splitlines()[1:]:
        text = line.strip()
        if text == "}":
            if stack:
                stack.pop()
            continue
        match = _NODE.match(text)
        if not match:
            continue
        repetition, physical, length, field_id, name, logical = match.groups()
        if not stack:  # the root, whose name is the writer's choice
            stack.append(None)
            continue
        path = ".".join([p for p in stack if p] + [name])
        if length:
            physical = f"{physical}({length})"
        logical = re.sub(r",? ?force_set_converted_type=\w+", "", logical or "")
        columns[path] = (repetition, physical, logical, int(field_id), codecs.get(path, ""))
        if physical == "group":
            stack.append(name)
    return columns


def variant_field_ids(metadata):
    ids = set()

    def visit(field_id, field_type):
        if field_type == "variant":
            ids.add(field_id)
        elif isinstance(field_type, dict):
            if field_type["type"] == "struct":
                for field in field_type["fields"]:
                    visit(field["id"], field["type"])
            elif field_type["type"] == "list":
                visit(field_type["element-id"], field_type["element"])
            elif field_type["type"] == "map":
                visit(field_type["key-id"], field_type["key"])
                visit(field_type["value-id"], field_type["value"])

    for field in current_schema(metadata)["fields"]:
        visit(field["id"], field["type"])
    return ids


def variant_metrics_checks(row, field_ids, footer):
    """Validate optional Variant metrics against every physical chunk, without shared footer bytes."""
    columns = _parquet_columns(footer)
    errors, evidence, valid = [], [], set()
    for field_id in sorted(field_ids & set(row.get("column_sizes") or {})):
        groups = [path for path, column in columns.items()
                  if column[1] == "group" and column[2].startswith("Variant") and column[3] == field_id]
        if len(groups) != 1:
            errors.append(f"Variant field {field_id}: expected one Parquet Variant group, found {groups}")
            continue
        path = groups[0]
        chunks = [footer.row_group(r).column(c) for r in range(footer.num_row_groups)
                  for c in range(footer.row_group(r).num_columns)
                  if footer.row_group(r).column(c).path_in_schema.startswith(path + ".")]
        metadata_chunks = [chunk for chunk in chunks if chunk.path_in_schema == path + ".metadata"]
        if not chunks or len(metadata_chunks) != footer.num_row_groups:
            errors.append(f"Variant field {field_id}: missing physical metadata chunks")
            continue
        expected = {"column_sizes": sum(chunk.total_compressed_size for chunk in chunks),
                    "value_counts": sum(chunk.num_values for chunk in metadata_chunks)}
        if all(chunk.is_stats_set and chunk.statistics.has_null_count for chunk in metadata_chunks):
            expected["null_value_counts"] = sum(chunk.statistics.null_count for chunk in metadata_chunks)
        observed = {metric: row[metric][field_id] for metric in expected
                    if field_id in (row.get(metric) or {})}
        mismatches = [f"Variant field {field_id} {metric}: manifest {value}, footer {expected[metric]}"
                      for metric, value in observed.items() if value != expected[metric]]
        errors.extend(mismatches)
        evidence.append({"file": row["file_path"], "field_id": field_id, "path": path,
                         "manifest": observed, "footer": expected,
                         "raw_metrics": {metric: row.get(metric) for metric in METRICS + ["nan_value_counts"]},
                         "chunks": [{"path": chunk.path_in_schema,
                                     "compressed_size": chunk.total_compressed_size,
                                     "num_values": chunk.num_values} for chunk in chunks]})
        if not mismatches:
            valid.add(field_id)
    return errors, evidence, valid


def _standard_names(columns):
    """The columns with Parquet's standard names for list and map levels (`list.element`,
    `key_value`), and the names the file uses where they differ."""
    names, out = set(), {}
    for path, descriptions in columns.items():
        original = path.split(".")
        parts = list(original)

        def logical(n):
            return {d[2] for d in columns.get(".".join(original[:n]), set())}

        for i in range(1, len(parts)):
            if "Map" in logical(i) and parts[i] != "key_value":
                names.add(f"map {parts[i]}")
                parts[i] = "key_value"
            elif i >= 2 and parts[i - 1] == "list" and parts[i] != "element" and "List" in logical(i - 1):
                names.add(f"list {parts[i]}")
                parts[i] = "element"
        out[".".join(parts)] = descriptions
    return out, names


def parquet_checks(spark, lakeserve, adaptive=False):
    """Differences of the copies' Parquet columns: {kind: {path: {(repetition, physical,
    logical, field id, codec)}}} each, over the sampled files of each kind of file. With
    `adaptive` compression, Lakeserve may write a data column uncompressed that its codec
    barely shrinks, but compresses no column with a codec Spark does not use."""
    out = {"parquet.types": [], "parquet.field-ids": [], "parquet.codec": [], "parquet.codec.deletes": [],
           "parquet.names": []}
    for kind in sorted(set(spark) & set(lakeserve)):  # a kind only one wrote shows in files.kinds
        s, l = _standard_names(spark[kind]), _standard_names(lakeserve[kind])
        if s[1] != l[1]:
            out["parquet.names"].append(f"{kind}: nonstandard level names, Spark {sorted(s[1])}, "
                                        f"Lakeserve {sorted(l[1])}")
        s, l = s[0], l[0]
        for path in sorted(set(s) | set(l)):
            a, b = s.get(path, set()), l.get(path, set())
            # A field the table declares optional may be written required when no value is null.
            types_a, types_b = ({(c[0] == "repeated",) + c[1:3] for c in x} for x in (a, b))
            if types_a != types_b:
                out["parquet.types"].append(f"{kind} {path}: Spark {sorted(types_a)}, Lakeserve {sorted(types_b)}")
            ids_a, ids_b = {c[3] for c in a}, {c[3] for c in b}
            if a and b and ids_a != ids_b:
                out["parquet.field-ids"].append(f"{kind} {path}: Spark id {sorted(ids_a)}, Lakeserve {sorted(ids_b)}")
            codecs_a, codecs_b = {c[4] for c in a}, {c[4] for c in b}
            differ = (codecs_b - {"UNCOMPRESSED"}) - codecs_a if adaptive and kind == "data" \
                else codecs_a != codecs_b
            if a and b and differ:
                out["parquet.codec" if kind == "data" else "parquet.codec.deletes"].append(f"{kind} {path}: Spark {sorted(codecs_a)}, Lakeserve {sorted(codecs_b)}")
    return out


def adaptive_compression(metadata):
    """Whether a table writes uncompressed the data columns its codec barely shrinks, as
    Lakeserve's `write.parquet.adaptive-compression.enabled` (default true) tells."""
    value = (metadata or {}).get("properties", {}).get("write.parquet.adaptive-compression.enabled", "true")
    return value.lower() != "false"


def repeated_field_ids(metadata):
    """Ids of the fields inside lists and maps of the current schema."""
    ids = set()

    def visit(field_type, inside):
        if not isinstance(field_type, dict):
            return
        if field_type["type"] == "struct":
            for f in field_type["fields"]:
                if inside:
                    ids.add(f["id"])
                visit(f["type"], inside)
        elif field_type["type"] == "list":
            ids.add(field_type["element-id"])
            visit(field_type["element"], True)
        elif field_type["type"] == "map":
            ids.update((field_type["key-id"], field_type["value-id"]))
            visit(field_type["key"], True)
            visit(field_type["value"], True)

    visit({"type": "struct", "fields": current_schema(metadata)["fields"]}, False)
    return ids


def files_checks(spark, lakeserve, repeated=frozenset()):
    """Differences in the files tables: kinds of files, metrics present, sort order ids, location.
    Metrics of fields inside lists and maps (`repeated`) and of row lineage are reported apart."""
    out = {"files.kinds": [], "files.sort-order": [], "files.location": [], "metrics": [],
           "metrics.repeated": [], "metrics.lineage": [], "metrics.nan": []}
    for name, key in (("files.kinds", "kinds"), ("files.sort-order", "sort_orders")):
        if spark[key] != lakeserve[key]:
            out[name].append(f"Spark {sorted(spark[key], key=repr)}, Lakeserve {sorted(lakeserve[key], key=repr)}")
    if lakeserve["outside"]:
        out["files.location"].append(f"files outside the table location, e.g. {lakeserve['outside'][0]}")
    for metric in METRICS + ["nan_value_counts"]:
        a, b = spark["metrics"].get(metric, set()), lakeserve["metrics"].get(metric, set())
        differing = a ^ b
        if metric == "column_sizes":
            differing -= (spark.get("validated_variant_sizes", set())
                          | lakeserve.get("validated_variant_sizes", set()))
        reserved = {i for i in differing if i >= RESERVED_FIELD_IDS}
        for target, ids in (("metrics", differing - repeated - reserved), ("metrics.repeated", differing & repeated),
                            ("metrics.lineage", reserved)):
            if ids:
                target = "metrics.nan" if metric == "nan_value_counts" and target == "metrics" else target
                out[target].append(f"{metric}: field ids only Spark {sorted(a - b & ids)}, "
                                   f"only Lakeserve {sorted(b - a & ids)}")
    return out
