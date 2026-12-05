"""A table's Iceberg metadata read straight from its directory, without an Iceberg library: the
metadata JSON, the manifest lists and the manifests (Avro, with fastavro), and what must hold of
them whatever wrote them.
"""

import dataclasses
import json
import os
import urllib.parse

import fastavro
import numpy as np

DATA, POSITION_DELETES, EQUALITY_DELETES = 0, 1, 2
EXISTING, ADDED, DELETED = 0, 1, 2


def local_path(location):
    """The path of a file: URL the metadata names, with its percent escapes resolved."""
    if location.startswith("file://"):
        return urllib.parse.unquote(location[len("file://"):])
    return location


class Violation(Exception):
    """The metadata breaks a rule of the Iceberg specification, or names a file that is gone."""


@dataclasses.dataclass(frozen=True)
class Entry:
    """A live entry of a manifest, with the sequence numbers it inherits."""

    content: int
    path: str
    spec_id: int
    partition: tuple
    records: int
    size: int
    sequence: int
    first_row_id: int
    referenced: str
    content_offset: int
    manifest: str


@dataclasses.dataclass
class Snapshot:
    id: int
    parent: int
    sequence: int
    timestamp: int
    operation: str
    summary: dict
    schema_id: int
    manifest_list: str
    first_row_id: int
    added_rows: int
    manifests: list = None
    entries: list = None

    @property
    def data(self):
        return [e for e in self.entries if e.content == DATA]

    @property
    def deletes(self):
        return [e for e in self.entries if e.content != DATA]


class Metadata:
    """The current metadata of the table in `directory`, an iceberg_local (Hadoop) table."""

    manifest_cache = {}

    def __init__(self, directory):
        self.directory = directory
        with open(os.path.join(directory, "metadata", "version-hint.text")) as hint:
            self.version = int(hint.read().strip())
        # The hint may be behind, as after a kill between a commit and the hint's write: the
        # table is at the last version there is, as for Iceberg's Hadoop tables.
        while os.path.exists(os.path.join(directory, "metadata", f"v{self.version + 1}.metadata.json")):
            self.version += 1
        self.path = os.path.join(directory, "metadata", f"v{self.version}.metadata.json")
        with open(self.path) as file:
            self.json = json.load(file)
        self.format = self.json["format-version"]
        self.current = self.json.get("current-snapshot-id")
        if self.current == -1:
            self.current = None
        self.refs = dict(self.json.get("refs", {}))
        if self.current is not None and "main" not in self.refs:
            self.refs["main"] = {"snapshot-id": self.current, "type": "branch"}
        self.properties = self.json.get("properties", {})
        self.snapshots = {}
        for s in self.json.get("snapshots", []):
            self.snapshots[s["snapshot-id"]] = Snapshot(
                id=s["snapshot-id"], parent=s.get("parent-snapshot-id"), sequence=s.get("sequence-number", 0),
                timestamp=s["timestamp-ms"], operation=s.get("summary", {}).get("operation"),
                summary=s.get("summary", {}), schema_id=s.get("schema-id"), manifest_list=s["manifest-list"],
                first_row_id=s.get("first-row-id"), added_rows=s.get("added-rows"))

    def ancestors(self, snapshot_id):
        """The snapshot and its ancestors that the metadata still has, newest first."""
        out = []
        while snapshot_id is not None and snapshot_id in self.snapshots:
            out.append(snapshot_id)
            snapshot_id = self.snapshots[snapshot_id].parent
        return out

    def load(self, snapshot):
        """Reads the snapshot's manifest list and manifests: its live entries."""
        if snapshot.entries is not None:
            return snapshot
        path = local_path(snapshot.manifest_list)
        if not os.path.exists(path):
            raise Violation(f"snapshot {snapshot.id}: its manifest list {path} is gone")
        with open(path, "rb") as file:
            snapshot.manifests = list(fastavro.reader(file))
        snapshot.entries = []
        for manifest in snapshot.manifests:
            snapshot.entries.extend(self.live_entries(snapshot, manifest))
        return snapshot

    def live_entries(self, snapshot, manifest):
        path = local_path(manifest["manifest_path"])
        if not os.path.exists(path):
            raise Violation(f"snapshot {snapshot.id}: its manifest {path} is gone")
        if os.path.getsize(path) != manifest["manifest_length"]:
            raise Violation(f"manifest {path} has {os.path.getsize(path)} bytes, its manifest list says "
                            f"{manifest['manifest_length']}")
        records = self.manifest_cache.get(path)
        if records is None:
            with open(path, "rb") as file:
                records = self.manifest_cache[path] = list(fastavro.reader(file))
        sequence = manifest.get("sequence_number", 0)
        if sequence > snapshot.sequence:
            raise Violation(f"manifest {path} has sequence number {sequence}, after its snapshot's {snapshot.sequence}")
        next_row_id = manifest.get("first_row_id")
        live, least = [], None
        for record in records:
            file = record["data_file"]
            entry_sequence = record.get("sequence_number")
            if entry_sequence is None:
                if record["status"] != ADDED and self.format > 1:
                    raise Violation(f"manifest {path}: an entry of status {record['status']} has no sequence number")
                entry_sequence = sequence
            content = file.get("content", DATA)
            first_row_id = file.get("first_row_id")
            if record["status"] == DELETED:
                continue
            if content == DATA and first_row_id is None and next_row_id is not None:
                first_row_id = next_row_id
                next_row_id += file["record_count"]
            if entry_sequence > snapshot.sequence:
                raise Violation(f"{file['file_path']} has data sequence number {entry_sequence}, after its "
                                f"snapshot's {snapshot.sequence}")
            least = entry_sequence if least is None else min(least, entry_sequence)
            partition = file.get("partition") or {}
            live.append(Entry(
                content=content, path=file["file_path"], spec_id=manifest.get("partition_spec_id", 0),
                partition=tuple(sorted((k, repr(v)) for k, v in partition.items())),
                records=file["record_count"], size=file["file_size_in_bytes"], sequence=entry_sequence,
                first_row_id=first_row_id, referenced=file.get("referenced_data_file"),
                content_offset=file.get("content_offset"), manifest=path))
        if live and self.format > 1 and manifest.get("min_sequence_number", 0) > least:
            raise Violation(f"manifest {path} says its least sequence number is {manifest['min_sequence_number']}, "
                            f"and has a live file of {least}")
        return live

    def reachable(self):
        """The paths of every file a snapshot of this metadata reaches, and of the metadata files it
        names: what expire_snapshots and remove_orphan_files must keep."""
        files = {self.path, os.path.join(self.directory, "metadata", "version-hint.text")}
        for entry in self.json.get("metadata-log", []):
            files.add(local_path(entry["metadata-file"]))
        for key in ("statistics", "partition-statistics"):
            for statistics in self.json.get(key, []):
                files.add(local_path(statistics["statistics-path"]))
        for snapshot in self.snapshots.values():
            self.load(snapshot)
            files.add(local_path(snapshot.manifest_list))
            files.update(local_path(m["manifest_path"]) for m in snapshot.manifests)
            files.update(local_path(e.path) for e in snapshot.entries)
        return files

    def listing(self):
        """Every file in the table's directory."""
        return {os.path.join(root, name) for root, _, names in os.walk(self.directory) for name in names}

    def check(self):
        """Raises a Violation if the metadata is not a valid table whose files all exist."""
        last = self.json.get("last-sequence-number", 0)
        sequences = {}
        for snapshot in self.snapshots.values():
            if self.format > 1:
                if snapshot.sequence > last:
                    raise Violation(f"snapshot {snapshot.id} has sequence number {snapshot.sequence}, after the "
                                    f"table's last {last}")
                if snapshot.sequence in sequences:
                    raise Violation(f"snapshots {sequences[snapshot.sequence]} and {snapshot.id} share sequence "
                                    f"number {snapshot.sequence}")
                sequences[snapshot.sequence] = snapshot.id
            parent = self.snapshots.get(snapshot.parent)
            if parent is not None and self.format > 1 and parent.sequence >= snapshot.sequence:
                raise Violation(f"snapshot {snapshot.id} (sequence {snapshot.sequence}) is not after its parent "
                                f"{parent.id} ({parent.sequence})")
            self.check_snapshot(self.load(snapshot))
        for name, ref in self.refs.items():
            if ref["snapshot-id"] not in self.snapshots:
                raise Violation(f"{ref['type']} {name} names snapshot {ref['snapshot-id']}, which the table lacks")
        for file in self.reachable():
            if not os.path.exists(file):
                raise Violation(f"{file} is named by the metadata and gone")
        if self.format >= 3:
            self.check_lineage()

    def check_snapshot(self, snapshot):
        seen = {}
        for entry in snapshot.data:
            if entry.path in seen:
                raise Violation(f"snapshot {snapshot.id}: data file {entry.path} is live in {seen[entry.path]} "
                                f"and in {entry.manifest}")
            seen[entry.path] = entry.manifest
        data = {entry.path: entry for entry in snapshot.data}
        vectors = {}
        for entry in snapshot.deletes:
            key = (entry.path, entry.content_offset, entry.referenced)
            if key in seen:
                raise Violation(f"snapshot {snapshot.id}: delete file {entry.path} is live in {seen[key]} and in "
                                f"{entry.manifest}")
            seen[key] = entry.manifest
            if entry.content == EQUALITY_DELETES:
                continue
            target = data.get(entry.referenced) if entry.referenced else None
            if entry.path.endswith(".puffin"):
                if entry.referenced is None:
                    raise Violation(f"snapshot {snapshot.id}: deletion vector {entry.path} names no data file")
                if target is None:
                    raise Violation(f"snapshot {snapshot.id}: deletion vector {entry.path} is for "
                                    f"{entry.referenced}, which is not live")
                if entry.referenced in vectors:
                    raise Violation(f"snapshot {snapshot.id}: two deletion vectors for {entry.referenced}")
                vectors[entry.referenced] = entry
                if entry.records > target.records:
                    raise Violation(f"snapshot {snapshot.id}: the deletion vector of {entry.referenced} deletes "
                                    f"{entry.records} of its {target.records} rows")
            if target is not None:
                if entry.sequence < target.sequence:
                    raise Violation(f"snapshot {snapshot.id}: delete file {entry.path} (sequence {entry.sequence}) "
                                    f"cannot apply to {target.path} (sequence {target.sequence}), which it names")
                if (entry.spec_id, entry.partition) != (target.spec_id, target.partition):
                    raise Violation(f"snapshot {snapshot.id}: delete file {entry.path} is in partition "
                                    f"{entry.spec_id}/{entry.partition}, its data file {target.path} in "
                                    f"{target.spec_id}/{target.partition}")
        for entry in snapshot.entries:
            path = local_path(entry.path)
            if not os.path.exists(path):
                raise Violation(f"snapshot {snapshot.id}: {path} is gone")
            if os.path.getsize(path) != entry.size and not entry.path.endswith(".puffin"):
                raise Violation(f"{path} has {os.path.getsize(path)} bytes, its manifest says {entry.size}")
        for key, actual in (("total-data-files", len(snapshot.data)), ("total-delete-files", len(snapshot.deletes)),
                            ("total-records", sum(e.records for e in snapshot.data))):
            if key in snapshot.summary and int(snapshot.summary[key]) != actual:
                raise Violation(f"snapshot {snapshot.id}: summary {key} is {snapshot.summary[key]}, the manifests "
                                f"have {actual}")

    def check_lineage(self):
        """Format version 3: row id ranges of a snapshot's files are apart and below next-row-id."""
        next_row_id = self.json.get("next-row-id")
        if next_row_id is None:
            raise Violation("a version 3 table without next-row-id")
        for snapshot in self.snapshots.values():
            if snapshot.first_row_id is not None and snapshot.added_rows is not None:
                if snapshot.first_row_id + snapshot.added_rows > next_row_id:
                    raise Violation(f"snapshot {snapshot.id} assigns row ids up to "
                                    f"{snapshot.first_row_id + snapshot.added_rows}, past next-row-id {next_row_id}")
            if snapshot.first_row_id is None:
                continue
            ranges = []
            for entry in snapshot.data:
                if entry.first_row_id is None:
                    raise Violation(f"snapshot {snapshot.id}: data file {entry.path} has no first_row_id")
                ranges.append((entry.first_row_id, entry.first_row_id + entry.records, entry.path))
            ranges.sort()
            for (_, end, path), (start, _, other) in zip(ranges, ranges[1:]):
                if start < end:
                    raise Violation(f"snapshot {snapshot.id}: the row ids of {path} and {other} overlap")
            if ranges and ranges[-1][1] > next_row_id:
                raise Violation(f"snapshot {snapshot.id}: {ranges[-1][2]} has row ids past next-row-id {next_row_id}")

    def deleted_positions(self, snapshot):
        """How many rows of the snapshot's live data files its position deletes and deletion vectors
        remove, reading the position delete files; None if it has equality deletes."""
        import pyarrow.parquet as pq

        import pyarrow as pa
        import pyarrow.compute as pc

        snapshot = self.load(snapshot)
        data = {entry.path: entry for entry in snapshot.data}
        if any(entry.content == EQUALITY_DELETES for entry in snapshot.deletes):
            return None
        # A deletion vector holds every position deleted from its data file, those of the file's
        # earlier position delete files included, which readers then ignore.
        vectors = {entry.referenced for entry in snapshot.deletes if entry.path.endswith(".puffin")}
        removed = 0
        applied = {}
        for entry in snapshot.deletes:
            if entry.path.endswith(".puffin"):
                removed += entry.records
                continue
            table = pq.read_table(local_path(entry.path), columns=["file_path", "pos"])
            table = table.cast(pa.schema([("file_path", pa.string()), ("pos", pa.int64())]))
            for path in pc.unique(table.column("file_path")).to_pylist():
                target = data.get(path)
                if target is None or entry.sequence < target.sequence or path in vectors:
                    continue
                positions = table.filter(pc.equal(table.column("file_path"), path))
                if pc.max(positions.column("pos")).as_py() >= target.records:
                    raise Violation(f"snapshot {snapshot.id}: {entry.path} deletes a position of {path} past its "
                                    f"{target.records} rows")
                if (entry.spec_id, entry.partition) != (target.spec_id, target.partition):
                    raise Violation(f"snapshot {snapshot.id}: {entry.path} deletes from {path} of another partition")
                applied.setdefault(path, []).append(positions.column("pos").to_numpy())
        return removed + sum(np.unique(np.concatenate(chunks)).size for chunks in applied.values())


def retained(metadata, now_ms, older_than_ms=None, retain_last=None, snapshot_ids=()):
    """What Iceberg's expire rules keep: (snapshot ids, ref names), by RemoveSnapshots of the
    reference implementation. Raises ValueError if an id to expire is a ref's snapshot."""
    properties = metadata.properties
    default_age = int(properties.get("history.expire.max-snapshot-age-ms", 5 * 24 * 3600 * 1000))
    default_older_than = older_than_ms if older_than_ms is not None else now_ms - default_age
    default_keep = retain_last if retain_last is not None else int(
        properties.get("history.expire.min-snapshots-to-keep", 1))
    default_ref_age = properties.get("history.expire.max-ref-age-ms")
    refs = {}
    for name, ref in metadata.refs.items():
        if name == "main":
            refs[name] = ref
            continue
        snapshot = metadata.snapshots.get(ref["snapshot-id"])
        age_limit = ref.get("max-ref-age-ms", int(default_ref_age) if default_ref_age is not None else None)
        if snapshot is not None and (age_limit is None or now_ms - snapshot.timestamp <= age_limit):
            refs[name] = ref
    keep = {ref["snapshot-id"] for ref in refs.values()}
    for snapshot_id in snapshot_ids:
        if snapshot_id in keep:
            raise ValueError(snapshot_id)
    referenced = set()
    for ref in refs.values():
        if ref["type"] != "branch":
            referenced.add(ref["snapshot-id"])
            continue
        ancestors = metadata.ancestors(ref["snapshot-id"])
        referenced.update(ancestors)
        older_than = now_ms - ref["max-snapshot-age-ms"] if "max-snapshot-age-ms" in ref else default_older_than
        count = ref.get("min-snapshots-to-keep", default_keep)
        kept = 0
        for ancestor in ancestors:
            if kept < count or metadata.snapshots[ancestor].timestamp >= older_than:
                keep.add(ancestor)
                kept += 1
            else:
                break
    for snapshot in metadata.snapshots.values():
        if snapshot.id not in referenced and snapshot.timestamp >= default_older_than:
            keep.add(snapshot.id)
    return keep - set(snapshot_ids), set(refs)
