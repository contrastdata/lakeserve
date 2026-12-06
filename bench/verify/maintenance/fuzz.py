"""Model-based fuzz of the Iceberg maintenance procedures on a real `lakeserve start`.

One run takes a seed and a size. It starts a server on a scratch data directory, creates tables of
random shapes, and applies random steps over HTTP (`/v1/query`): inserts, deletes, updates,
merges, schema and partition changes, branches, tags, rollbacks, `rewrite_data_files`,
`rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`, restarts, kills and races.
It keeps the rows of every snapshot it expects to stay readable in memory (model.py), and checks
them against Lakeserve's own reads, against pyiceberg and DuckDB reading the warehouse directory
(readers.py), and the metadata files against the Iceberg rules (metadata.py).

Step N draws from a generator seeded by (seed, N) alone, so a run with some steps skipped takes the
same decisions in the others: `--skip` replays a reduced run, and `--shrink` looks for one.

Usage: python fuzz.py BINARY --size small|medium|large --seed N [--steps N] [--skip 3,7-9]
                             [--shrink] [--data DIR] [--keep]
"""

import argparse
import datetime
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import metadata as md  # noqa: E402
import model  # noqa: E402
import readers  # noqa: E402

GIB = 1 << 30
SIZES = {
    "small": {"steps": 160, "tables": 2, "insert": (1, 3000), "preload": 0, "exact_rows": 1 << 62,
              "memory": 6 * GIB, "snapshots_checked": 30, "snapshots_at_end": 1 << 30, "independent_every": 12,
              "independent_snapshots": 6,
              "lineage_rows": 200_000},
    "medium": {"steps": 36, "tables": 1, "insert": (150_000, 900_000), "preload": 2, "exact_rows": 4_000_000,
               "memory": 10 * GIB, "snapshots_checked": 3, "snapshots_at_end": 1 << 30, "independent_every": 9,
               "independent_snapshots": 2,
               "lineage_rows": 0},
    "large": {"steps": 12, "tables": 1, "insert": (500_000, 2_000_000), "preload": 25, "exact_rows": 0,
              "memory": 20 * GIB, "snapshots_checked": 1, "snapshots_at_end": 6, "independent_every": 6,
              "independent_snapshots": 1,
              "lineage_rows": 0},
}
PRELOAD_ROWS = 2_000_000
CONFLICT = ("conflict", "concurrent", "no longer", "retries", "cannot commit", "missing required files",
            "missing data files", "some, but not all, rows match")
WEIGHTS = {
    "small": {"insert": 16, "delete": 8, "update": 7, "merge": 6, "alter": 6, "partition": 2, "properties": 3,
              "ref": 6, "rollback": 3, "rewrite_data_files": 14, "rewrite_manifests": 5, "expire_snapshots": 8,
              "remove_orphan_files": 6, "compute_table_stats": 4, "restart": 3, "kill": 4, "race": 5},
    "medium": {"insert": 8, "delete": 5, "update": 4, "merge": 4, "alter": 2, "partition": 1, "properties": 1,
               "ref": 3, "rollback": 1, "rewrite_data_files": 9, "rewrite_manifests": 2, "expire_snapshots": 4,
               "remove_orphan_files": 3, "compute_table_stats": 1, "restart": 1, "kill": 3, "race": 3},
    "large": {"insert": 2, "delete": 3, "update": 2, "merge": 2, "ref": 1, "rewrite_data_files": 7,
              "rewrite_manifests": 1, "expire_snapshots": 2, "remove_orphan_files": 1, "restart": 1, "kill": 2,
              "race": 2},
}


class Failure(Exception):
    """A check that failed: `kind` names it for the record and for shrinking."""

    def __init__(self, kind, detail):
        super().__init__(f"{kind}: {detail}")
        self.kind, self.detail = kind, detail


class SqlError(Exception):
    def __init__(self, sql, message, unknown=False):
        super().__init__(message)
        self.sql, self.message, self.commit_state_unknown = sql, message, unknown


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


_PG_FLAGS = {}


def pg_address(binary):
    """`--pg-address` on a free loopback port for a `lakeserve start` that serves PostgreSQL, which
    otherwise listens on 15432 whatever else does; nothing for one that predates the endpoint."""
    if binary not in _PG_FLAGS:
        usage = subprocess.run([binary, "start", "--help"], capture_output=True, text=True).stdout
        _PG_FLAGS[binary] = "--pg-address" in usage
    return ["--pg-address", f"127.0.0.1:{free_port()}"] if _PG_FLAGS[binary] else []


class Server:
    """A `lakeserve start` on a data directory, on loopback ports that were free when it started."""

    def __init__(self, binary, data, memory):
        self.binary, self.data = binary, data
        self.process = None
        self.env = dict(os.environ)
        self.env.pop("LAKESERVE_PASSWORD", None)
        self.env["LAKESERVE_MEMORY__LIMIT"] = str(memory)
        self.env["LAKESERVE_BLOCK_CACHE__DISK__SIZE"] = str(GIB)
        self.env["TZ"] = "UTC"
        self.starts = 0

    def start(self):
        """Starts the server; again on other ports if it exits, as when another process took one."""
        for attempt in range(3):
            try:
                return self.start_once()
            except Failure:
                if attempt == 2:
                    raise

    def tail(self, lines=15):
        with open(os.path.join(self.data, "server.log"), errors="replace") as log:
            return "".join(log.readlines()[-lines:])

    def start_once(self):
        self.http, spark = free_port(), free_port()
        log = open(os.path.join(self.data, "server.log"), "a")
        command = [self.binary, "start", "--data-dir", self.data, "--http-address", f"127.0.0.1:{self.http}",
                   "--address", f"127.0.0.1:{spark}", *pg_address(self.binary)]
        self.process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                        env=self.env, preexec_fn=lambda: os.nice(10))
        self.starts += 1
        deadline = time.time() + 180
        while time.time() < deadline:
            if self.process.poll() is not None:
                raise Failure("server", f"the server exited with {self.process.returncode} at start; see {log.name}")
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{self.http}/", timeout=2).read()
                return
            except urllib.error.HTTPError:
                return
            except OSError:
                time.sleep(0.1)
        raise Failure("server", "the server did not start within three minutes")

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def kill(self):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL)
            self.process.wait()

    def query(self, sql, session=None, timeout=7200):
        """Runs a statement: (session, rows), or raises SqlError. A busy server is asked again."""
        body = json.dumps({"sql": sql, "session": session}).encode()
        for _ in range(600):
            request = urllib.request.Request(f"http://127.0.0.1:{self.http}/v1/query", data=body, method="POST",
                                             headers={"content-type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=timeout) as response:
                    result = json.loads(response.read())
                    return result["session"], result["rows"]
            except urllib.error.HTTPError as error:
                result = json.loads(error.read())
                if error.code == 503:
                    time.sleep(0.2)
                    continue
                raise SqlError(sql, result.get("error", ""), result.get("commit_state_unknown", False)) from None
        raise SqlError(sql, "the server stayed busy")


class Table:
    """The model of one table: its columns, the stamp of every id on main, and the state of every
    snapshot that should still be readable."""

    def __init__(self, name, directory, version):
        self.name, self.directory, self.version = name, directory, version
        self.columns = []
        self.stamps = np.zeros(0, dtype=np.int16)
        self.next_stamp = 1
        self.states = {}
        self.schemas = {}
        self.refs = {}
        self.current = None
        self.properties = {}
        self.partition = []
        self.pinned = set()
        self.sort = []
        self.names = 0
        self.lineage = None
        self.junk = 0

    @property
    def present(self):
        return self.stamps != model.ABSENT

    @property
    def rows(self):
        return int(self.present.sum())

    def column(self, kind, since=0):
        self.names += 1
        return model.Column(f"c{self.names}_{kind}", kind, since)

    def grown(self, size):
        if size <= len(self.stamps):
            return self.stamps.copy()
        return np.concatenate([self.stamps, np.full(size - len(self.stamps), model.ABSENT, dtype=np.int16)])

    def values(self, k):
        return ", ".join(c.sql(k) for c in self.columns)

    def assignments(self, stamp, k):
        """The SET list of an update to `stamp`: every column that an update can write."""
        return ", ".join([f"v = {stamp}", *[f"{c.name} = {c.sql(k)}" for c in self.columns]])

    def column_names(self):
        return ", ".join(["id", "v", *[c.name for c in self.columns]])

    def mode(self, command):
        return self.properties.get(f"write.{command}.mode", "copy-on-write")


class Fuzz:
    def __init__(self, args):
        self.args = args
        self.size = SIZES[args.size]
        self.seed = args.seed
        self.root = args.data
        self.data = os.path.join(self.root, "server")
        self.exports = os.path.join(self.root, "exports")
        os.makedirs(self.data, exist_ok=True)
        os.makedirs(self.exports, exist_ok=True)
        self.server = Server(args.binary, self.data, self.size["memory"])
        # The model knows the snapshots of the steps alone: `lakeserve start` maintains tables
        # by itself, and its compactions would be snapshots the model does not have.
        self.server.env["LAKESERVE_MAINTENANCE__ENABLED"] = "false"
        self.session = None
        self.tables = []
        self.step = -1
        self.log = open(os.path.join(self.root, "steps.log"), "a")
        self.export_count = 0
        self.final = False
        self.durations = {}
        self.counts = {"steps": {}, "lakeserve_reads": 0, "pyiceberg_reads": 0, "duckdb_reads": 0,
                       "metadata_checks": 0, "lineage_checks": 0, "rows_compared": 0}
        self.notes = {}

    def note(self, key):
        self.notes[key] = self.notes.get(key, 0) + 1

    def say(self, text):
        line = f"[{self.step}] {text}"
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def sql(self, statement, session="main"):
        self.log.write(f"    {statement}\n")
        self.log.flush()
        try:
            given = self.session if session == "main" else session
            used, rows = self.server.query(statement, given)
            if session == "main":
                self.session = used
            return rows
        except SqlError as error:
            self.log.write(f"    -> ERROR {error.message}\n")
            self.log.flush()
            raise
        except OSError as error:
            if self.server.process.poll() is None:
                raise
            raise Failure("crash", f"the server exited with {self.server.process.returncode} during "
                                   f"{statement[:300]}: {error}\n{self.server.tail()}") from None

    def rng(self, step):
        return random.Random(f"{self.seed}:{step}")

    # Setup

    def create(self, rng, index):
        version = rng.choice([2, 3])
        table = Table(f"fz.t{index}", os.path.join(self.data, "warehouse", "fz", f"t{index}"), version)
        size = self.args.size
        if size == "large":
            kinds = ["part8", "int", "big", "dbl", "str", "pad", "ts", "dec", "bool", "struct", "list"]
        else:
            pool = ["int", "big", "dbl", "flt", "dec", "str", "ts", "ntz", "date", "bin", "bool", "struct", "list",
                    "map", "long", "pad"]
            kinds = [rng.choice(["part4", "part8"])] + rng.sample(pool, rng.randint(3, len(pool)))
            if version == 3 and size == "small" and rng.random() < 0.5:
                kinds.append("variant")
            rng.shuffle(kinds)
        table.columns = [table.column(kind) for kind in kinds]
        candidates = [f.format(c=c.name) for c in table.columns for f in model.PARTITIONABLE.get(c.kind, [])]
        candidates += [f"bucket({rng.choice([2, 4, 8])}, id)"]
        if size == "large":
            table.partition = [table.columns[0].name]
        else:
            table.partition = rng.sample(candidates, rng.choice([0, 0, 1, 1, 1, 2]))
            sources = [p.split("(")[-1].split(",")[-1].strip(" )") for p in table.partition]
            if len(set(sources)) != len(sources):
                table.partition = table.partition[:1]
        for part in table.partition:
            table.pinned.add(part.split("(")[-1].split(",")[-1].strip(" )"))
        properties = {"format-version": str(version)}
        mode = rng.choice(["copy-on-write", "merge-on-read", "merge-on-read", "mixed"])
        for command in ("delete", "update", "merge"):
            chosen = rng.choice(["copy-on-write", "merge-on-read"]) if mode == "mixed" else mode
            if chosen != "copy-on-write" or rng.random() < 0.5:
                properties[f"write.{command}.mode"] = chosen
        if size == "small":
            properties["write.target-file-size-bytes"] = str(rng.choice([4096, 16384, 65536, 1 << 20, 512 << 20]))
            if rng.random() < 0.5:
                properties["commit.manifest.min-count-to-merge"] = str(rng.choice([2, 3, 5, 100]))
            if rng.random() < 0.3:
                properties["commit.manifest.target-size-bytes"] = str(rng.choice([4096, 16384, 65536]))
            if rng.random() < 0.3:
                properties["commit.manifest-merge.enabled"] = "false"
        elif size == "medium":
            properties["write.target-file-size-bytes"] = str(rng.choice([1 << 20, 8 << 20, 64 << 20, 512 << 20]))
        else:
            properties["write.target-file-size-bytes"] = str(rng.choice([32 << 20, 128 << 20]))
        if version == 2 and rng.random() < 0.4:
            properties["write.delete.granularity"] = rng.choice(["partition", "file"])
        if rng.random() < 0.4:
            properties["write.distribution-mode"] = rng.choice(["none", "hash", "range"])
        if rng.random() < 0.4:
            properties["write.metadata.previous-versions-max"] = str(rng.choice([1, 3, 10]))
            if rng.random() < 0.5:
                properties["write.metadata.delete-after-commit.enabled"] = "true"
        if rng.random() < 0.3:
            properties["history.expire.min-snapshots-to-keep"] = str(rng.choice([1, 2, 4]))
        if rng.random() < 0.3:
            properties["history.expire.max-snapshot-age-ms"] = str(rng.choice([1, 2000, 60000, 86400000]))
        if rng.random() < 0.2:
            properties["history.expire.max-ref-age-ms"] = str(rng.choice([1, 5000, 86400000]))
        table.properties = properties
        columns = ", ".join(f"{c.name} {c.sql_type}" for c in table.columns)
        partition = f" PARTITIONED BY ({', '.join(table.partition)})" if table.partition else ""
        listed = ", ".join(f"'{k}' = '{v}'" for k, v in properties.items())
        self.sql(f"CREATE TABLE {table.name} (id BIGINT NOT NULL, v INT NOT NULL, {columns}) USING iceberg"
                 f"{partition} TBLPROPERTIES ({listed})")
        if rng.random() < 0.35:
            self.order(rng, table)
        self.say(f"created {table.name}: v{version}, partition {table.partition}, sort {table.sort}, "
                 f"{[c.name for c in table.columns]}, {properties}")
        self.tables.append(table)
        self.sync(table)
        return table

    def order(self, rng, table):
        sortable = [c.name for c in table.columns if c.kind in model.SORTABLE] + ["id"]
        chosen = rng.sample(sortable, rng.randint(1, min(2, len(sortable))))
        table.sort = [f"{c}{rng.choice(['', ' DESC', ' ASC NULLS LAST', ' DESC NULLS FIRST'])}" for c in chosen]
        table.pinned.update(chosen)
        self.sql(f"ALTER TABLE {table.name} WRITE ORDERED BY {', '.join(table.sort)}")

    # Bookkeeping

    def sync(self, table, changed=None, gone=None):
        """Reads the table's metadata after a step and gives every new snapshot its rows: a replace
        snapshot has its parent's, and the one other new snapshot has `changed`, the stamps a
        statement of the step wrote. `gone` lists the acceptable sets of snapshots after an expiry.
        Returns the metadata and whether the statement's snapshot is there."""
        meta = md.Metadata(table.directory)
        table.schemas.setdefault(meta.json["current-schema-id"], tuple(table.columns))
        committed = False
        for snapshot in sorted(meta.snapshots.values(), key=lambda s: s.sequence):
            if snapshot.id in table.states:
                continue
            columns = table.schemas.get(snapshot.schema_id, tuple(table.columns))
            if snapshot.operation == "replace":
                parent = table.states.get(snapshot.parent)
                if parent is None:
                    raise Failure("snapshots", f"{table.name}: replace snapshot {snapshot.id} has parent "
                                               f"{snapshot.parent}, which the model does not know")
                table.states[snapshot.id] = model.State(parent.stamps, columns)
            elif changed is None or committed:
                raise Failure("snapshots", f"{table.name}: unexpected {snapshot.operation} snapshot {snapshot.id}")
            else:
                committed = True
                table.states[snapshot.id] = model.State(changed, columns)
        lost = set(table.states) - set(meta.snapshots)
        if gone is None and lost:
            raise Failure("snapshots", f"{table.name}: snapshots {sorted(lost)} left the metadata")
        if gone is not None:
            kept, refs = set(meta.snapshots), {n for n in meta.refs if n != "main"}
            if not any(kept == k and refs == r - {"main"} for k, r in gone):
                raise Failure("expire", f"{table.name}: kept snapshots {sorted(kept)} and refs {sorted(refs)}; "
                                        f"Iceberg's rules keep one of {[(sorted(k), sorted(r)) for k, r in gone]}")
            for snapshot_id in lost:
                del table.states[snapshot_id]
            table.refs = {name: ref for name, ref in table.refs.items() if name in refs}
        actual = {name: ref["snapshot-id"] for name, ref in meta.refs.items() if name != "main"}
        if actual != table.refs:
            raise Failure("refs", f"{table.name}: branches and tags {actual}, the model has {table.refs}")
        table.current = meta.current
        if meta.current is not None:
            table.stamps = table.states[meta.current].stamps
        return meta, committed

    # Checks

    def export(self, table, clause, columns="*"):
        self.export_count += 1
        directory = os.path.join(self.exports, f"e{self.export_count}")
        self.sql(f"INSERT OVERWRITE DIRECTORY '{directory}' USING parquet SELECT {columns} FROM {table.name}{clause}")
        return readers.exported_batches(directory)

    def compare(self, reader, what, batches, stamps, columns):
        comparison = model.Comparison(stamps, columns, f"{reader} reading {what}")
        started = time.time()
        try:
            for batch in batches:
                comparison.feed(batch)
            rows = comparison.finish()
        except model.Mismatch as error:
            raise Failure(f"content:{reader}", str(error)) from None
        self.counts[f"{reader}_reads"] += 1
        self.counts["rows_compared"] += rows
        self.durations[f"read:{reader}"] = time.time() - started

    def targets(self, table, meta, rng, everything):
        """What to read by time travel: (clause, snapshot id, stamps, columns, description)."""
        out = []
        for name, ref in sorted(meta.refs.items()):
            if name == "main":
                continue
            state = table.states[ref["snapshot-id"]]
            columns = tuple(table.columns) if ref["type"] == "branch" else state.columns
            out.append((f" VERSION AS OF '{name}'", ref["snapshot-id"], state.stamps, columns, f"{ref['type']} {name}"))
        snapshots = sorted(meta.snapshots)
        limit = self.size["snapshots_checked"] * (2 if everything else 1)
        if self.final:
            limit = max(limit, self.size["snapshots_at_end"])
        if len(snapshots) > limit:
            snapshots = rng.sample(snapshots, limit)
        for snapshot_id in snapshots:
            state = table.states[snapshot_id]
            out.append((f" VERSION AS OF {snapshot_id}", snapshot_id, state.stamps, state.columns,
                        f"snapshot {snapshot_id}"))
        return out

    def check_lakeserve(self, table, clause, stamps, columns, what, exact=True):
        rows = int((stamps != model.ABSENT).sum())
        if exact and rows <= self.size["exact_rows"] or exact == "force":
            self.compare("lakeserve", f"{table.name} {what}", self.export(table, clause), stamps, columns)
            return
        self.compare("lakeserve", f"{table.name} {what}", self.export(table, clause, "id, v"), stamps, ())
        tests = []
        for column in columns:
            if column.kind in ("map", "variant"):
                self.note("light check skips map and variant columns")
                continue
            expected = column.sql(f"(id * {model.ID_FACTOR} + v * {model.STAMP_FACTOR})", "v")
            if column.since:
                expected = f"CASE WHEN v < {column.since} THEN NULL ELSE {expected} END"
            tests.append(f"({column.name} <=> ({expected}))")
        if tests:
            wrong = self.sql(f"SELECT count(*), min(id) FROM {table.name}{clause} WHERE NOT ({' AND '.join(tests)})")
            if wrong[0][0] != "0":
                raise Failure("content:lakeserve", f"{table.name} {what}: {wrong[0][0]} rows whose columns are not "
                                                   f"what their id and v give, such as id {wrong[0][1]}")

    def probe(self, table, rng):
        """Filtered aggregates, which read through file bounds and partition values."""
        ids = np.flatnonzero(table.present)
        size = len(table.stamps)
        for _ in range(2):
            low = rng.randrange(0, size + 1) if size else 0
            high = min(size, low + rng.choice([1, 10, 1000, 100_000, size]))
            where, chosen = f"id >= {low} AND id < {high}", ids[(ids >= low) & (ids < high)]
            parts = [c for c in table.columns if c.kind.startswith("part") and c.since == 0]
            if parts and rng.random() < 0.5:
                value = rng.randrange(int(parts[0].kind[4:]))
                keys = model.keys(chosen, table.stamps[chosen])
                chosen = chosen[keys % int(parts[0].kind[4:]) == value]
                where += f" AND {parts[0].name} = {value}"
            got = self.sql(f"SELECT count(*), sum(id) FROM {table.name} WHERE {where}")[0]
            expected = [str(len(chosen)), str(int(chosen.sum())) if len(chosen) else None]
            if got != expected:
                raise Failure("content:lakeserve", f"{table.name} WHERE {where}: count and sum of ids {got}, "
                                                   f"the model has {expected}")

    def check(self, table, rng, deep=False, independent=False):
        """Compares the table with the model: main always; with `deep`, the retained snapshots,
        branches and tags by time travel and the metadata rules; with `independent`, the other
        readers too."""
        meta = md.Metadata(table.directory)
        if set(meta.snapshots) != set(table.states):
            raise Failure("snapshots", f"{table.name}: the metadata has snapshots {sorted(meta.snapshots)}, the "
                                       f"model {sorted(table.states)}")
        self.check_lakeserve(table, "", table.stamps, tuple(table.columns), "main",
                             exact="force" if independent else True)
        self.probe(table, rng)
        if table.version >= 3:
            self.check_lineage(table, meta)
        if not deep and not independent:
            return
        try:
            meta.check()
            self.check_deletes(table, meta)
        except md.Violation as error:
            raise Failure("metadata", f"{table.name}: {error}") from None
        self.counts["metadata_checks"] += 1
        targets = self.targets(table, meta, rng, independent)
        for clause, _, stamps, columns, what in targets:
            self.check_lakeserve(table, clause, stamps, columns, what)
        if not independent:
            return
        others = rng.sample(targets, min(len(targets), self.size["independent_snapshots"]))
        # pyiceberg 0.12 refuses a table's metadata once a schema has a variant column.
        pyiceberg = not any(field["type"] == "variant" for schema in meta.json["schemas"]
                            for field in schema["fields"])
        if not pyiceberg:
            self.note("pyiceberg skips a table with a variant column")
        for reader, batches in (("pyiceberg", readers.pyiceberg_batches), ("duckdb", readers.duckdb_batches)):
            if reader == "pyiceberg" and not pyiceberg:
                continue
            self.independent(reader, table, "main", lambda: batches(meta.path) if meta.current else iter(()),
                             table.stamps, tuple(table.columns))
            for _, snapshot_id, stamps, _, what in others:
                self.independent(reader, table, what, lambda s=snapshot_id: batches(meta.path, s), stamps,
                                 table.states[snapshot_id].columns)
        listed = readers.pyiceberg_refs(meta.path) if pyiceberg else None
        expected = {name: ref["snapshot-id"] for name, ref in meta.refs.items()}
        if pyiceberg and listed != expected:
            raise Failure("refs:pyiceberg", f"{table.name}: pyiceberg lists refs {listed}, the metadata {expected}")
        if readers.duckdb_snapshots(meta.path) != set(meta.snapshots):
            raise Failure("snapshots:duckdb", f"{table.name}: DuckDB lists other snapshots than the metadata")

    def independent(self, reader, table, what, batches, stamps, columns):
        try:
            self.compare(reader, f"{table.name} {what}", batches(), stamps, columns)
        except Failure:
            raise
        except Exception as error:  # noqa: BLE001 - a reader that cannot read the table is a finding
            raise Failure(f"reader:{reader}", f"{table.name} {what}: {type(error).__name__}: {error}") from None

    def check_deletes(self, table, meta):
        """The rows the metadata promises: the data files' records less the positions deleted."""
        if meta.current is None:
            return
        snapshot = meta.load(meta.snapshots[meta.current])
        if len(snapshot.entries) > 3000:
            self.note("delete positions not counted on a snapshot of more than 3000 files")
            return
        removed = meta.deleted_positions(snapshot)
        if removed is None:
            raise md.Violation("an equality delete file, which Lakeserve never writes")
        records = sum(e.records for e in snapshot.data)
        if records - removed != table.rows:
            raise md.Violation(f"the current snapshot's data files hold {records} rows and its deletes remove "
                               f"{removed}; the model has {table.rows}")

    def check_lineage(self, table, meta):
        """Format version 3: the row id and last-updated sequence number of every row, read from the
        data files, are unique and survive whatever did not write the row again."""
        import pyarrow.parquet as pq

        before, table.lineage = table.lineage, None
        if meta.current is None or table.rows > self.size["lineage_rows"]:
            return
        snapshot = meta.load(meta.snapshots[meta.current])
        if snapshot.first_row_id is None:
            return
        if len(snapshot.data) > 3000:
            self.note("row lineage not read on a snapshot of more than 3000 data files")
            return
        size = len(table.stamps)
        row_ids = np.full(size, -1, dtype=np.int64)
        sequences = np.full(size, -1, dtype=np.int64)
        for entry in snapshot.data:
            file = pq.ParquetFile(md.local_path(entry.path))
            names = [n for n in ("id", "v", "_row_id", "_last_updated_sequence_number") if n in file.schema_arrow.names]
            rows = file.read(columns=names)
            ids = rows.column("id").to_numpy().astype(np.int64)
            stamps = rows.column("v").to_numpy()
            if entry.first_row_id is None:
                raise Failure("lineage", f"{table.name}: {entry.path} has no first_row_id")
            assigned = entry.first_row_id + np.arange(len(ids), dtype=np.int64)
            updated = np.full(len(ids), entry.sequence, dtype=np.int64)
            if "_row_id" in names:
                column = rows.column("_row_id").combine_chunks()
                assigned = np.where(column.is_null().to_numpy(zero_copy_only=False), assigned,
                                    column.fill_null(0).to_numpy(zero_copy_only=False))
            if "_last_updated_sequence_number" in names:
                column = rows.column("_last_updated_sequence_number").combine_chunks()
                updated = np.where(column.is_null().to_numpy(zero_copy_only=False), updated,
                                   column.fill_null(0).to_numpy(zero_copy_only=False))
            live = (ids < size) & (table.stamps[np.minimum(ids, size - 1)] == stamps)
            row_ids[ids[live]], sequences[ids[live]] = assigned[live], updated[live]
        present = np.flatnonzero(table.present)
        if (row_ids[present] < 0).any():
            return
        unique, counts = np.unique(row_ids[present], return_counts=True)
        if (counts > 1).any():
            shared = unique[counts > 1][0]
            raise Failure("lineage", f"{table.name}: rows with ids {present[row_ids[present] == shared][:4].tolist()} "
                                     f"share row id {int(shared)}")
        if row_ids[present].max(initial=-1) >= meta.json.get("next-row-id", 0):
            raise Failure("lineage", f"{table.name}: a row id at or past next-row-id {meta.json.get('next-row-id')}")
        if sequences[present].max(initial=0) > snapshot.sequence:
            raise Failure("lineage", f"{table.name}: a row last updated after the snapshot's sequence number")
        self.counts["lineage_checks"] += 1
        table.lineage = (meta.current, table.stamps, row_ids, sequences)
        if before is None or before[0] not in meta.ancestors(meta.current):
            return
        _, old_stamps, old_ids, old_sequences = before
        both = present[present < len(old_stamps)]
        both = both[old_stamps[both] != model.ABSENT]
        same = both[old_stamps[both] == table.stamps[both]]
        moved = (old_ids[same] != row_ids[same]) | (old_sequences[same] != sequences[same])
        if moved.any():
            i = int(same[moved][0])
            raise Failure("lineage", f"{table.name}: the row of id {i}, not written since snapshot {before[0]}, had "
                                     f"row id {int(old_ids[i])} and sequence {int(old_sequences[i])}, and now has "
                                     f"{int(row_ids[i])} and {int(sequences[i])}")
        # The model's rows were last read one statement ago: a row with another stamp was updated.
        updated = both[old_stamps[both] != table.stamps[both]]
        moved = (old_ids[updated] != row_ids[updated]) | (old_sequences[updated] >= sequences[updated])
        if moved.any():
            i = int(updated[moved][0])
            raise Failure("lineage", f"{table.name}: the row of id {i}, updated since snapshot {before[0]}, had row "
                                     f"id {int(old_ids[i])} and sequence {int(old_sequences[i])}, and now has "
                                     f"{int(row_ids[i])} and {int(sequences[i])}")

    def check_all(self, rng, deep=True, independent=False):
        for table in self.tables:
            self.check(table, rng, deep=deep, independent=independent)

    # Statements

    def predicate(self, rng, table):
        """A WHERE clause over id and v, and the ids of main's rows it selects."""
        size = len(table.stamps)
        ids = np.arange(size, dtype=np.int64)
        choice = rng.random()
        if choice < 0.3 or size == 0:
            modulus = rng.randint(2, 13)
            rest = rng.randrange(modulus)
            sql, mask = f"id % {modulus} = {rest}", ids % modulus == rest
        elif choice < 0.6:
            low = rng.randrange(size)
            high = min(size, low + max(1, int(size * rng.choice([0.001, 0.01, 0.1, 0.5]))))
            sql, mask = f"id >= {low} AND id < {high}", (ids >= low) & (ids < high)
        elif choice < 0.7:
            chosen = sorted(rng.sample(range(size), min(size, rng.randint(1, 20))))
            sql, mask = f"id IN ({', '.join(map(str, chosen))})", np.isin(ids, chosen)
        elif choice < 0.8:
            stamp = rng.randrange(1, table.next_stamp) if table.next_stamp > 1 else 1
            sql, mask = f"v = {stamp}", table.stamps == stamp
        elif choice < 0.95:
            modulus = rng.randint(2, 7)
            low = rng.randrange(size)
            sql, mask = f"id % {modulus} = 0 AND id >= {low}", (ids % modulus == 0) & (ids >= low)
        else:
            sql, mask = "id >= 0", np.ones(size, dtype=bool)
        return sql, mask & table.present

    def stamp(self, table):
        table.next_stamp += 1
        return table.next_stamp - 1

    def insert_statement(self, rng, table, rows=None):
        low, high = self.size["insert"]
        rows = rows or int(low * (high / low) ** rng.random())
        stamp = self.stamp(table)
        start = len(table.stamps)
        changed = table.grown(start + rows)
        changed[start:] = stamp
        sql = (f"INSERT INTO {table.name} ({table.column_names()}) SELECT id, {stamp}, {table.values('k')} FROM "
               f"(SELECT id, {model.key_sql(stamp)} AS k FROM range({start}, {start + rows}))")
        return sql, changed, f"insert {rows} rows"

    def delete_statement(self, rng, table):
        where, mask = self.predicate(rng, table)
        changed = table.stamps.copy()
        changed[mask] = model.ABSENT
        return f"DELETE FROM {table.name} WHERE {where}", changed, f"delete {int(mask.sum())} rows ({where})"

    def update_statement(self, rng, table):
        where, mask = self.predicate(rng, table)
        stamp = self.stamp(table)
        changed = table.stamps.copy()
        changed[mask] = stamp
        sets = table.assignments(stamp, model.key_sql(stamp))
        return f"UPDATE {table.name} SET {sets} WHERE {where}", changed, f"update {int(mask.sum())} rows ({where})"

    def merge_statement(self, rng, table):
        size = len(table.stamps)
        stamp = self.stamp(table)
        span = max(1, int(max(size, 10) * rng.choice([0.01, 0.1, 0.5])))
        low = rng.randrange(max(1, size)) if rng.random() < 0.8 else size
        high = low + span
        modulus = rng.randint(1, 4)
        source = np.arange(low, high, dtype=np.int64)
        source = source[source % modulus == 0]
        changed = table.grown(high)
        matched = changed[source] != model.ABSENT
        clauses = []
        deleted = np.zeros(len(source), dtype=bool)
        if rng.random() < 0.4:
            divisor = rng.randint(2, 5)
            clauses.append(f"WHEN MATCHED AND s.id % {divisor} = 0 THEN DELETE")
            deleted = matched & (source % divisor == 0)
        updates = rng.random() < 0.8
        if updates:
            clauses.append(f"WHEN MATCHED THEN UPDATE SET {table.assignments(stamp, 's.k')}")
        inserts = rng.random() < 0.8 or not clauses
        if inserts:
            clauses.append(f"WHEN NOT MATCHED THEN INSERT ({table.column_names()}) VALUES (s.id, {stamp}, "
                           f"{table.values('s.k')})")
        if updates:
            changed[source[matched & ~deleted]] = stamp
        changed[source[deleted]] = model.ABSENT
        if inserts:
            changed[source[~matched]] = stamp
        sql = (f"MERGE INTO {table.name} t USING (SELECT id, {model.key_sql(stamp)} AS k FROM range({low}, {high}) "
               f"WHERE id % {modulus} = 0) s ON t.id = s.id {' '.join(clauses)}")
        return sql, changed, (f"merge {len(source)} source rows: {int(matched.sum())} matched, "
                              f"{int(deleted.sum())} deleted")

    def write_statement(self, rng, table, kinds=("insert", "delete", "update", "merge")):
        kind = rng.choice(kinds)
        if not table.rows:
            kind = "insert"
        return (kind, *getattr(self, f"{kind}_statement")(rng, table))

    def write(self, rng, table, kind):
        _, sql, changed, what = self.write_statement(rng, table, (kind,))
        self.say(f"{table.name}: {what}")
        self.sql(sql)
        _, committed = self.sync(table, changed)
        if not committed and not np.array_equal(changed, table.stamps):
            raise Failure("write", f"{table.name}: {what} succeeded and committed no snapshot")
        return False

    def step_insert(self, rng, table):
        return self.write(rng, table, "insert")

    def step_delete(self, rng, table):
        return self.write(rng, table, "delete")

    def step_update(self, rng, table):
        return self.write(rng, table, "update")

    def step_merge(self, rng, table):
        return self.write(rng, table, "merge")

    def step_alter(self, rng, table):
        free = [c for c in table.columns if c.name not in table.pinned]
        choice = rng.choice(["add", "add", "drop", "rename", "promote", "move", "nested"])
        if choice == "add" or not free:
            pool = [k for k, kind in model.KINDS.items() if table.version in kind.versions
                    and (kind.max_rows is None or self.args.size == "small") and not k.startswith("part")
                    and k not in ("long", "flt_dbl", "dec20")]
            column = table.column(rng.choice(pool), since=table.next_stamp)
            position = ""
            if rng.random() < 0.4:
                index = rng.randrange(len(table.columns) + 1)
                position = f" AFTER {table.columns[index - 1].name if index else 'v'}"
                table.columns.insert(index, column)
            else:
                table.columns.append(column)
            sql = f"ALTER TABLE {table.name} ADD COLUMN {column.name} {column.sql_type}{position}"
        elif choice == "drop" and len(table.columns) > 1:
            column = rng.choice(free)
            table.columns.remove(column)
            sql = f"ALTER TABLE {table.name} DROP COLUMN {column.name}"
        elif choice == "rename":
            column = rng.choice(free)
            table.names += 1
            renamed = model.Column(f"c{table.names}_{column.kind}", column.kind, column.since, column.z_since)
            table.columns[table.columns.index(column)] = renamed
            sql = f"ALTER TABLE {table.name} RENAME COLUMN {column.name} TO {renamed.name}"
        elif choice == "promote" and any(model.KINDS[c.kind].promoted for c in free):
            column = rng.choice([c for c in free if model.KINDS[c.kind].promoted])
            promoted = model.Column(column.name, model.KINDS[column.kind].promoted, column.since)
            table.columns[table.columns.index(column)] = promoted
            sql = f"ALTER TABLE {table.name} ALTER COLUMN {column.name} TYPE {promoted.sql_type}"
        elif choice == "nested" and any(c.kind == "struct" and c.z_since is None for c in table.columns):
            column = next(c for c in table.columns if c.kind == "struct" and c.z_since is None)
            table.columns[table.columns.index(column)] = model.Column(column.name, "struct", column.since,
                                                                      table.next_stamp)
            sql = f"ALTER TABLE {table.name} ADD COLUMN {column.name}.z BIGINT"
        else:
            column = rng.choice(table.columns)
            table.columns.remove(column)
            index = rng.randrange(len(table.columns) + 1)
            table.columns.insert(index, column)
            sql = f"ALTER TABLE {table.name} ALTER COLUMN {column.name} AFTER {table.columns[index - 1].name if index else 'v'}"
        self.say(f"{table.name}: {sql.split(table.name, 1)[1].strip()}")
        self.sql(sql)
        meta = md.Metadata(table.directory)
        table.schemas[meta.json["current-schema-id"]] = tuple(table.columns)
        table.lineage = None
        self.sync(table)
        return True

    def step_partition(self, rng, table):
        candidates = [f.format(c=c.name) for c in table.columns for f in model.PARTITIONABLE.get(c.kind, [])
                      if c.since == 0]
        candidates += [f"bucket({rng.choice([2, 4])}, id)"]
        sources = [p.split("(")[-1].split(",")[-1].strip(" )") for p in table.partition]
        candidates = [c for c in candidates if c.split("(")[-1].split(",")[-1].strip(" )") not in sources]
        if table.partition and (rng.random() < 0.5 or not candidates):
            field = rng.choice(table.partition)
            table.partition.remove(field)
            sql = f"ALTER TABLE {table.name} DROP PARTITION FIELD {field}"
        elif candidates:
            field = rng.choice(candidates)
            table.partition.append(field)
            table.pinned.add(field.split("(")[-1].split(",")[-1].strip(" )"))
            sql = f"ALTER TABLE {table.name} ADD PARTITION FIELD {field}"
        else:
            return None
        self.say(f"{table.name}: {sql.split(table.name, 1)[1].strip()}")
        self.sql(sql)
        self.sync(table)
        return True

    def step_properties(self, rng, table):
        choice = rng.choice(["modes", "sort", "unordered", "target", "expiry", "upgrade", "manifests"])
        if choice == "modes":
            command = rng.choice(["delete", "update", "merge"])
            value = rng.choice(["copy-on-write", "merge-on-read"])
            changes = {f"write.{command}.mode": value}
        elif choice == "sort":
            self.order(rng, table)
            self.say(f"{table.name}: WRITE ORDERED BY {table.sort}")
            self.sync(table)
            return True
        elif choice == "unordered":
            table.sort = []
            self.sql(f"ALTER TABLE {table.name} WRITE UNORDERED")
            self.say(f"{table.name}: WRITE UNORDERED")
            self.sync(table)
            return True
        elif choice == "target":
            sizes = [4096, 65536, 1 << 20] if self.args.size == "small" else [1 << 20, 16 << 20, 256 << 20]
            changes = {"write.target-file-size-bytes": str(rng.choice(sizes))}
        elif choice == "expiry":
            changes = {rng.choice(["history.expire.min-snapshots-to-keep"]): str(rng.choice([1, 2, 3]))}
            if rng.random() < 0.5:
                changes["history.expire.max-snapshot-age-ms"] = str(rng.choice([1, 3000, 432000000]))
            if rng.random() < 0.3:
                changes["history.expire.max-ref-age-ms"] = str(rng.choice([1, 4000, 432000000]))
        elif choice == "upgrade" and table.version == 2:
            changes = {"format-version": "3"}
            table.version = 3
        else:
            changes = {"commit.manifest.min-count-to-merge": str(rng.choice([2, 4, 100])),
                       "commit.manifest.target-size-bytes": str(rng.choice([8192, 65536, 8 << 20]))}
        table.properties.update(changes)
        listed = ", ".join(f"'{k}' = '{v}'" for k, v in changes.items())
        self.say(f"{table.name}: SET TBLPROPERTIES ({listed})")
        self.sql(f"ALTER TABLE {table.name} SET TBLPROPERTIES ({listed})")
        self.sync(table)
        return True

    def step_ref(self, rng, table):
        if not table.states:
            return None
        meta = md.Metadata(table.directory)
        snapshot_id = rng.choice(sorted(table.states)) if rng.random() < 0.6 else table.current
        of = f" AS OF VERSION {snapshot_id}"
        choice = rng.choice(["tag", "tag", "branch", "branch", "replace", "drop", "fast_forward"])
        existing = sorted(table.refs)
        if choice == "tag":
            table.junk += 1
            name = f"tag{table.junk}"
            retain = rng.choice(["", "", " RETAIN 30 DAYS", " RETAIN 1 DAYS"])
            sql = f"ALTER TABLE {table.name} CREATE TAG {name}{of}{retain}"
            table.refs[name] = snapshot_id
        elif choice == "branch":
            table.junk += 1
            name = f"branch{table.junk}"
            retain = rng.choice(["", "", " RETAIN 30 DAYS", " WITH SNAPSHOT RETENTION 2 SNAPSHOTS",
                                 " RETAIN 9 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS 2 DAYS",
                                 " WITH SNAPSHOT RETENTION 1 SNAPSHOTS"])
            sql = f"ALTER TABLE {table.name} CREATE BRANCH {name}{of}{retain}"
            table.refs[name] = snapshot_id
        elif choice == "replace" and existing:
            name = rng.choice(existing)
            kind = "BRANCH" if meta.refs[name]["type"] == "branch" else "TAG"
            sql = f"ALTER TABLE {table.name} REPLACE {kind} {name}{of}"
            table.refs[name] = snapshot_id
        elif choice == "drop" and existing:
            name = rng.choice(existing)
            kind = "BRANCH" if meta.refs[name]["type"] == "branch" else "TAG"
            sql = f"ALTER TABLE {table.name} DROP {kind} {name}"
            del table.refs[name]
        else:
            branches = [n for n in existing if meta.refs[n]["type"] == "branch"
                        and meta.refs[n]["snapshot-id"] in meta.ancestors(table.current)]
            if not branches:
                return None
            name = rng.choice(branches)
            sql = f"CALL system.fast_forward(table => '{table.name}', branch => '{name}', to => 'main')"
            table.refs[name] = table.current
        self.say(f"{table.name}: {sql.split(table.name, 1)[1].strip(chr(39) + ' ,')}")
        self.sql(sql)
        self.sync(table)
        return True

    def step_rollback(self, rng, table):
        meta = md.Metadata(table.directory)
        ancestors = meta.ancestors(table.current)[1:]
        choice = rng.choice(["rollback", "rollback", "set", "ref"])
        if choice == "rollback" and ancestors:
            target = rng.choice(ancestors[:6])
            sql = f"CALL system.rollback_to_snapshot(table => '{table.name}', snapshot_id => {target})"
        elif choice == "ref" and table.refs:
            name = rng.choice(sorted(table.refs))
            target = table.refs[name]
            sql = f"CALL system.set_current_snapshot(table => '{table.name}', ref => '{name}')"
        elif len(table.states) > 1:
            target = rng.choice(sorted(set(table.states) - {table.current}))
            sql = f"CALL system.set_current_snapshot(table => '{table.name}', snapshot_id => {target})"
        else:
            return None
        self.say(f"{table.name}: {sql.split('system.', 1)[1].split('(')[0]} to {target}")
        self.sql(sql)
        table.lineage = None
        self.sync(table)
        if table.current != target:
            raise Failure("rollback", f"{table.name}: the current snapshot is {table.current}, not {target}")
        return True

    # Procedures

    def rewrite_call(self, rng, table, meta, simple=False):
        """A rewrite_data_files call with random valid arguments: (sql, options, where)."""
        options = {}
        sizes = {"small": [2048, 16384, 131072, 1 << 20, 64 << 20], "medium": [1 << 20, 16 << 20, 128 << 20, 512 << 20],
                 "large": [64 << 20, 256 << 20, 512 << 20]}[self.args.size]
        if rng.random() < 0.55:
            options["rewrite-all"] = "true"
        if rng.random() < 0.7:
            target = rng.choice(sizes)
            options["target-file-size-bytes"] = str(target)
            if rng.random() < 0.4:
                options["min-file-size-bytes"] = str(int(target * rng.choice([0, 0.1, 0.5, 0.9])))
            if rng.random() < 0.4:
                options["max-file-size-bytes"] = str(int(target * rng.choice([1.1, 2, 10])))
        if rng.random() < 0.6:
            options["min-input-files"] = str(rng.randint(1, 6))
        if rng.random() < 0.25:
            options["max-file-group-size-bytes"] = str(rng.choice(sizes) * rng.choice([1, 4]))
        if rng.random() < 0.4:
            options["max-concurrent-file-group-rewrites"] = str(rng.randint(1, 8))
        if rng.random() < 0.3:
            options["delete-file-threshold"] = str(rng.randint(1, 3))
        if rng.random() < 0.3:
            options["delete-ratio-threshold"] = str(rng.choice([0.01, 0.1, 0.5, 1.0]))
        if rng.random() < 0.3:
            options["remove-dangling-deletes"] = rng.choice(["true", "false"])
        if rng.random() < 0.25 and not simple:
            low = rng.choice([0, 1024, 8192, 1 << 20])
            options["lakeserve.input-min-file-size-bytes"] = str(low)
            if rng.random() < 0.7:
                options["lakeserve.input-max-file-size-bytes"] = str(low + rng.choice([4096, 1 << 20, 1 << 30]))
        elif rng.random() < 0.1 and not simple:
            options["lakeserve.input-max-file-size-bytes"] = str(rng.choice([4096, 1 << 20, 1 << 30]))
        arguments = [f"table => '{table.name}'"]
        if rng.random() < 0.35:
            arguments.append("strategy => 'sort'")
            sortable = [c.name for c in table.columns if c.kind in model.SORTABLE] + ["id"]
            if not table.sort or rng.random() < 0.5:
                chosen = rng.sample(sortable, rng.randint(1, min(2, len(sortable))))
                order = ", ".join(f"{c}{rng.choice(['', ' DESC', ' ASC NULLS LAST', ' DESC NULLS FIRST'])}"
                                  for c in chosen)
                arguments.append(f"sort_order => '{order}'")
        elif rng.random() < 0.2:
            arguments.append("strategy => 'binpack'")
        if options:
            arguments.append(f"options => map({', '.join(repr(x) for kv in options.items() for x in kv)})")
        where = None
        if rng.random() < 0.3 and not simple:
            size = max(1, len(table.stamps))
            parts = [c for c in table.columns if c.kind.startswith("part") and c.since == 0]
            strings = [c for c in table.columns if c.kind == "str" and c.since == 0]
            choice = rng.random()
            if parts and choice < 0.4:
                where = f"{parts[0].name} = {rng.randrange(int(parts[0].kind[4:]))}"
            elif parts and choice < 0.5:
                where = f"{parts[0].name} IN (0, {rng.randrange(1, int(parts[0].kind[4:]))})"
            elif strings and choice < 0.6:
                where = f"{strings[0].name} >= \"s{rng.randrange(10)}\""
            elif choice < 0.8:
                low = rng.randrange(size)
                where = f"id >= {low} AND id < {low + rng.choice([1, 100, size])}"
            else:
                where = f"id < {rng.randrange(size)}"
            if "where" in self.args.avoid:
                where = None
            else:
                arguments.append(f"where => '{where}'")
        return f"CALL system.rewrite_data_files({', '.join(arguments)})", options, where

    def step_rewrite_data_files(self, rng, table):
        before = md.Metadata(table.directory)
        sql, options, where = self.rewrite_call(rng, table, before)
        self.say(f"{table.name}: {sql.split('system.', 1)[1]}")
        started = time.time()
        result = self.sql(sql)[0]
        self.durations["rewrite_data_files"] = time.time() - started
        after, _ = self.sync(table)
        rewritten, added, _, failed, removed = (int(x) for x in result)
        if failed:
            raise Failure("rewrite_data_files", f"{table.name}: failed_data_files_count is {failed}")
        if before.current is None:
            return True
        old = before.load(before.snapshots[before.current])
        new = after.load(after.snapshots[after.current])
        old_data, new_data = {e.path: e for e in old.data}, {e.path: e for e in new.data}
        gone, come = set(old_data) - set(new_data), set(new_data) - set(old_data)
        self.say(f"    rewrote {rewritten} files into {added}, removed {removed} delete files; "
                 f"{len(old_data)} -> {len(new_data)} data files, {len(old.deletes)} -> {len(new.deletes)} deletes")
        if (rewritten, added) != (len(gone), len(come)):
            raise Failure("rewrite_data_files", f"{table.name}: the call reports {rewritten} files rewritten into "
                                                f"{added}; {len(gone)} left the snapshot and {len(come)} came")
        if (rewritten or removed) and after.current == before.current:
            raise Failure("rewrite_data_files", f"{table.name}: the call reports work and committed no snapshot")
        low = int(options.get("lakeserve.input-min-file-size-bytes", 0))
        high = int(options.get("lakeserve.input-max-file-size-bytes", 1 << 62))
        outside = [p for p in gone if not low <= old_data[p].size < high]
        if outside:
            raise Failure("rewrite_data_files", f"{table.name}: rewrote {outside[0]} of {old_data[outside[0]].size} "
                                                f"bytes, outside the input size range [{low}, {high})")
        everything = options.get("rewrite-all") == "true" and where is None and low == 0 and high == 1 << 62
        if everything and old_data and set(old_data) & set(new_data):
            raise Failure("rewrite_data_files", f"{table.name}: rewrite-all left {len(set(old_data) & set(new_data))} "
                                                f"of {len(old_data)} data files in place")
        naming = [e for e in new.deletes if e.referenced in gone]
        if naming:
            raise Failure("rewrite_data_files", f"{table.name}: left {len(naming)} position delete files or "
                                                f"deletion vectors that name files it replaced, such as "
                                                f"{naming[0].path}")
        if everything and [e for e in new.deletes if e.referenced is None]:
            self.note("rewrite-all left position delete files of partition granularity, which name no file")
        return True

    def step_rewrite_manifests(self, rng, table):
        meta = md.Metadata(table.directory)
        arguments = [f"table => '{table.name}'"]
        if rng.random() < 0.3:
            arguments.append(f"use_caching => {rng.choice(['true', 'false'])}")
        if rng.random() < 0.4:
            arguments.append(f"spec_id => {rng.choice([s['spec-id'] for s in meta.json['partition-specs']])}")
        sql = f"CALL system.rewrite_manifests({', '.join(arguments)})"
        result = self.sql(sql)[0]
        after, _ = self.sync(table)
        self.say(f"{table.name}: {sql.split('system.', 1)[1]} rewrote {result[0]} manifests into {result[1]}")
        if after.current is not None and meta.current is not None:
            old = {m["manifest_path"] for m in meta.load(meta.snapshots[meta.current]).manifests}
            new = {m["manifest_path"] for m in after.load(after.snapshots[after.current]).manifests}
            if (int(result[0]), int(result[1])) != (len(old - new), len(new - old)):
                raise Failure("rewrite_manifests", f"{table.name}: the call reports {result[0]} manifests rewritten "
                                                   f"into {result[1]}; {len(old - new)} left and {len(new - old)} came")
        return True

    def expire_call(self, rng, table, meta):
        """An expire_snapshots call with random arguments, and the sets Iceberg's rules may keep
        for any time of the call from now to `until` (a function of the later time)."""
        arguments = [f"table => '{table.name}'"]
        older_than = retain_last = None
        snapshots = sorted(meta.snapshots.values(), key=lambda s: s.timestamp)
        now = int(time.time() * 1000)
        choice = rng.random()
        if choice < 0.3:
            older_than = now + 60_000
        elif choice < 0.6 and snapshots:
            older_than = rng.choice(snapshots).timestamp + rng.choice([-1, 0, 1])
        elif choice < 0.7:
            older_than = now - 86_400_000
        if older_than is not None:
            text = datetime.datetime.fromtimestamp(older_than / 1000, datetime.timezone.utc)
            arguments.append(f"older_than => TIMESTAMP '{text.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}'")
        if rng.random() < 0.6:
            retain_last = rng.randint(1, 5)
            arguments.append(f"retain_last => {retain_last}")
        listed = []
        if rng.random() < 0.25 and snapshots:
            heads = {ref["snapshot-id"] for ref in meta.refs.values()}
            pool = [s.id for s in snapshots if s.id not in heads or rng.random() < 0.05]
            listed = rng.sample(pool, min(len(pool), rng.randint(1, 3)))
            if listed:
                arguments.append(f"snapshot_ids => array({', '.join(str(i) + 'L' for i in listed)})")
        if rng.random() < 0.3:
            arguments.append(f"clean_expired_metadata => {rng.choice(['true', 'false'])}")
        if rng.random() < 0.3:
            arguments.append(f"max_concurrent_deletes => {rng.choice([1, 4, 64])}")
        if rng.random() < 0.15:
            arguments.append("stream_results => true")

        def outcomes(meta, until):
            """The acceptable (snapshots, refs) for a call at any time from `now` to `until`."""
            ages = {int(meta.properties.get("history.expire.max-snapshot-age-ms", 432000000))}
            if "history.expire.max-ref-age-ms" in meta.properties:
                ages.add(int(meta.properties["history.expire.max-ref-age-ms"]))
            for ref in meta.refs.values():
                ages.update(ref[key] for key in ("max-ref-age-ms", "max-snapshot-age-ms") if key in ref)
            times = {now, until}
            for snapshot in meta.snapshots.values():
                for age in ages:
                    times.update(t for t in (snapshot.timestamp + age - 1, snapshot.timestamp + age,
                                             snapshot.timestamp + age + 1) if now <= t <= until)
            out = []
            for at in sorted(times):
                try:
                    out.append(md.retained(meta, at, older_than, retain_last, listed))
                except ValueError:
                    out.append(None)
            return out

        return f"CALL system.expire_snapshots({', '.join(arguments)})", outcomes

    def step_expire_snapshots(self, rng, table):
        before = md.Metadata(table.directory)
        sql, outcomes = self.expire_call(rng, table, before)
        reachable, listing = before.reachable(), before.listing()
        self.say(f"{table.name}: {sql.split('system.', 1)[1]}")
        try:
            result = self.sql(sql)[0]
        except SqlError as error:
            expected = outcomes(before, int(time.time() * 1000) + 1000)
            if None not in expected:
                raise Failure("expire", f"{table.name}: {error.message}; Iceberg's rules allow the call") from None
            self.say(f"    refused, as a listed snapshot is a branch's or tag's: {error.message[:120]}")
            self.sync(table)
            return True
        expected = [o for o in outcomes(before, int(time.time() * 1000) + 1000) if o is not None]
        if not expected:
            raise Failure("expire", f"{table.name}: the call expired a snapshot that a branch or tag names")
        after, _ = self.sync(table, gone=expected)
        table.lineage = table.lineage if table.lineage and table.lineage[0] in after.snapshots else None
        still, now_listing = after.reachable(), after.listing()
        deleted = {f for f in listing - now_listing if not f.endswith(".metadata.json")}
        self.say(f"    {len(before.snapshots)} -> {len(after.snapshots)} snapshots, deleted {len(deleted)} files: "
                 f"{result}")
        wrongly = deleted - (reachable - still)
        if wrongly:
            raise Failure("expire", f"{table.name}: deleted {sorted(wrongly)[0]}, which no expired snapshot alone "
                                    f"reached ({len(wrongly)} such files)")
        left = {f for f in (reachable - still) & now_listing if not f.endswith(".metadata.json")}
        if left:
            raise Failure("expire", f"{table.name}: left {sorted(left)[0]}, which only expired snapshots reached "
                                    f"({len(left)} such files)")
        if sum(int(x) for x in result) != len(deleted):
            raise Failure("expire", f"{table.name}: the call counts {result} deleted files; {len(deleted)} are gone")
        return True

    def step_remove_orphan_files(self, rng, table, junk=True):
        meta = md.Metadata(table.directory)
        planted = []
        if junk and rng.random() < 0.6:
            for directory in rng.sample(["data", "metadata", "data/extra", "_hidden", "data/.tmp"], rng.randint(1, 3)):
                table.junk += 1
                path = os.path.join(table.directory, directory, f"junk-{table.junk}.parquet")
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "wb") as file:
                    file.write(b"junk")
                planted.append(path)
        arguments = [f"table => '{table.name}'"]
        mode = rng.choice(["dry", "default", "permissive", "permissive"])
        now = time.time()
        cutoff = now - 3 * 86400
        if mode == "permissive":
            for path in meta.listing():
                os.utime(path, (now - 4 * 86400, now - 4 * 86400))
            if rng.random() < 0.6:
                cutoff = now - 86400 - 120
                text = datetime.datetime.fromtimestamp(cutoff, datetime.timezone.utc)
                arguments.append(f"older_than => TIMESTAMP '{text.strftime('%Y-%m-%d %H:%M:%S')}'")
        dry = mode == "dry" or rng.random() < 0.2
        if dry:
            arguments.append("dry_run => true")
        scope = table.directory
        if rng.random() < 0.25:
            scope = os.path.join(table.directory, rng.choice(["data", "metadata"]))
            arguments.append(f"location => 'file://{scope}'")
        if rng.random() < 0.3:
            arguments.append(f"max_concurrent_deletes => {rng.choice([1, 8, 100])}")
        listing, reachable = meta.listing(), meta.reachable()

        def hidden(path):
            return any(part.startswith((".", "_")) and "=" not in part
                       for part in os.path.relpath(path, table.directory).split(os.sep))

        expected = {f for f in listing - reachable if f.startswith(scope + os.sep) and not hidden(f)
                    and os.path.getmtime(f) < cutoff}
        if "staged" in self.args.avoid:
            expected = {f for f in expected if not f.rpartition("#")[2].isdigit()}
        sql = f"CALL system.remove_orphan_files({', '.join(arguments)})"
        self.say(f"{table.name}: {sql.split('system.', 1)[1]}")
        returned = {md.local_path(row[0]) for row in self.sql(sql)}
        after = md.Metadata(table.directory)
        deleted = listing - after.listing()
        self.say(f"    returned {len(returned)} files, {len(deleted)} are gone, {len(expected)} expected")
        if returned != expected:
            odd = sorted(returned ^ expected)[0]
            raise Failure("remove_orphan_files", f"{table.name}: returned {len(returned)} files, expected "
                                                 f"{len(expected)}; {odd} is in one and not the other")
        if deleted != (set() if dry else expected):
            raise Failure("remove_orphan_files", f"{table.name}: {len(deleted)} files are gone, expected "
                                                 f"{0 if dry else len(expected)}, such as {sorted(deleted)[:1]}")
        self.sync(table)
        return True

    def step_compute_table_stats(self, rng, table):
        if table.current is None:
            return None
        self.say(f"{table.name}: compute_table_stats")
        self.sql(f"CALL system.compute_table_stats(table => '{table.name}')")
        self.sync(table)
        return True

    # Restarts, kills and races

    def restart(self, hard):
        if hard:
            self.server.kill()
        else:
            self.server.stop()
        self.session = None
        self.server.start()

    def step_restart(self, rng, table):
        hard = rng.random() < 0.5
        self.say("kill -9 and start" if hard else "stop and start")
        self.restart(hard)
        return "all"

    def procedure(self, rng, table, kinds=("rewrite_data_files", "rewrite_manifests", "expire_snapshots")):
        """A procedure call that keeps the data: (kind, sql, acceptable expiries or None)."""
        meta = md.Metadata(table.directory)
        kind = rng.choice(kinds)
        if kind == "rewrite_data_files":
            sql, _, _ = self.rewrite_call(rng, table, meta, simple=rng.random() < 0.7)
            return kind, sql, None
        if kind == "rewrite_manifests":
            return kind, f"CALL system.rewrite_manifests(table => '{table.name}')", None
        sql, outcomes = self.expire_call(rng, table, meta)
        return kind, sql, outcomes

    def background(self, sql, session=None):
        """Runs a statement in a thread: the thread and a dict that gets its rows or its error."""
        result = {}

        def target():
            started = time.time()
            try:
                _, result["rows"] = self.server.query(sql, session)
            except SqlError as error:
                result["error"] = error
            except Exception as error:  # noqa: BLE001 - the server was killed under the request
                result["lost"] = error
            result["seconds"] = time.time() - started

        self.log.write(f"    (background) {sql}\n")
        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        return thread, result

    def step_kill(self, rng, table):
        """kill -9 while a procedure or a write runs: the statement took effect whole or not at all."""
        before = md.Metadata(table.directory)
        if rng.random() < 0.7:
            kind, sql, outcomes = self.procedure(rng, table, ("rewrite_data_files", "rewrite_data_files",
                                                             "rewrite_manifests", "expire_snapshots"))
            changed = None
        else:
            kind, sql, changed, _ = self.write_statement(rng, table)
            outcomes = None
        usual = self.durations.get(kind, 0.3)
        delay = rng.uniform(0, min(usual * 1.2, 120))
        self.say(f"{table.name}: kill -9 {delay:.2f} s into {kind}: {sql[:150]}")
        thread, result = self.background(sql)
        thread.join(delay)
        self.server.kill()
        thread.join(60)
        self.session = None
        self.server.start()
        if "seconds" in result and "lost" not in result:
            self.durations[kind] = result["seconds"]
        gone = None
        if outcomes is not None:
            gone = [o for o in outcomes(before, int(time.time() * 1000)) if o is not None]
            gone.append((set(before.snapshots), set(before.refs)))
        if "error" in result and not result["error"].commit_state_unknown:
            changed = None
        _, committed = self.sync(table, changed, gone)
        self.say(f"    the statement {'returned' if 'rows' in result else 'failed' if 'error' in result else 'was cut'}"
                 f"{', and its snapshot is there' if committed else ''}")
        if changed is not None and not committed and "rows" in result and not np.array_equal(changed, table.stamps):
            raise Failure("kill", f"{table.name}: {kind} returned before the kill and its snapshot is gone")
        table.lineage = None
        return "all"

    def step_race(self, rng, table):
        """A write in one session while a procedure runs in another."""
        before = md.Metadata(table.directory)
        kind, sql, outcomes = self.procedure(rng, table)
        writer, write_sql, changed, what = self.write_statement(rng, table)
        delay = rng.uniform(0, min(self.durations.get(kind, 0.05), 30))
        self.say(f"{table.name}: {what} {delay:.2f} s into {sql.split('system.', 1)[1][:150]}")
        thread, result = self.background(sql)
        time.sleep(delay)
        other, write = self.background(write_sql)
        thread.join()
        other.join()
        for name, outcome in ((kind, result), (writer, write)):
            if "lost" in outcome:
                raise Failure("race", f"{table.name}: {name} lost its connection: {outcome['lost']}")
            if "error" in outcome:
                message = outcome["error"].message
                self.say(f"    {name} failed: {message[:200]}")
                conflict = any(word in message.lower() for word in CONFLICT)
                if not conflict or writer == "insert" and kind != "expire_snapshots" and name == kind:
                    if not (name == "expire_snapshots" and None in outcomes(before, int(time.time() * 1000))):
                        raise Failure("race", f"{table.name}: {name} racing {writer if name == kind else kind} "
                                              f"failed: {message}")
        if "error" in write and not write["error"].commit_state_unknown:
            changed = None
        gone = None
        if outcomes is not None:
            until = int(time.time() * 1000)
            meta = md.Metadata(table.directory)
            gone = [o for o in outcomes(before, until) if o is not None]
            new = set(meta.snapshots) - set(before.snapshots)
            if new:
                later = md.Metadata(table.directory)
                later.snapshots = {**before.snapshots, **{i: meta.snapshots[i] for i in new}}
                later.refs = {**before.refs, "main": meta.refs["main"]}
                later.properties = before.properties
                gone = [(k | new, r) for k, r in gone] + [o for o in outcomes(later, until) if o is not None]
            if "error" in result:
                gone = [(set(meta.snapshots), set(meta.refs))]
        _, committed = self.sync(table, changed, gone)
        if "rows" in write and not committed and not np.array_equal(changed, table.stamps):
            raise Failure("race", f"{table.name}: {what} succeeded and committed no snapshot")
        table.lineage = None
        return True

    # The run

    def setup(self):
        self.server.start()
        self.step = -1
        rng = self.rng("setup")
        self.sql("CREATE NAMESPACE IF NOT EXISTS fz")
        for index in range(self.size["tables"]):
            table = self.create(rng, index)
            for _ in range(self.size["preload"]):
                sql, changed, what = self.insert_statement(rng, table, PRELOAD_ROWS if self.args.size == "large" else None)
                self.sql(sql)
                self.sync(table, changed)
            if self.size["preload"]:
                meta = md.Metadata(table.directory)
                files = len(meta.load(meta.snapshots[meta.current]).data)
                self.say(f"loaded {table.rows} rows into {table.name}: {files} data files")
        self.check_all(rng, deep=True, independent=self.args.size != "small")

    def run(self):
        self.setup()
        weights = WEIGHTS[self.args.size]
        steps = self.args.steps or self.size["steps"]
        for step in range(steps):
            if step in self.args.skip:
                continue
            self.step = step
            rng = self.rng(step)
            table = rng.choice(self.tables)
            kind = rng.choices(list(weights), list(weights.values()))[0]
            if kind in self.args.avoid:
                continue
            started = time.time()
            outcome = getattr(self, f"step_{kind}")(rng, table)
            if outcome is None:
                continue
            self.counts["steps"][kind] = self.counts["steps"].get(kind, 0) + 1
            independent = step % self.size["independent_every"] == self.size["independent_every"] - 1
            if outcome == "all":
                self.check_all(rng, deep=True, independent=independent)
            else:
                self.check(table, rng, deep=bool(outcome) or independent, independent=independent)
            self.say(f"    {kind} and its checks took {time.time() - started:.1f} s")
        self.step = steps
        self.say("final checks")
        self.final = True
        rng = self.rng("final")
        self.check_all(rng, deep=True, independent=True)
        for table in self.tables:
            self.step_expire_snapshots(rng, table)
            self.step_remove_orphan_files(rng, table, junk=False)
            self.sweep(table)
        self.check_all(rng, deep=True, independent=True)

    def sweep(self, table):
        """After an expiry, an orphan removal with every file old enough leaves nothing that the
        metadata does not name, other than hidden files."""
        meta = md.Metadata(table.directory)
        now = time.time()
        for path in meta.listing():
            os.utime(path, (now - 4 * 86400, now - 4 * 86400))
        self.sql(f"CALL system.remove_orphan_files(table => '{table.name}')")
        meta = md.Metadata(table.directory)
        left = {f for f in meta.listing() - meta.reachable()
                if not any(part.startswith((".", "_")) and "=" not in part
                           for part in os.path.relpath(f, table.directory).split(os.sep))
                and not ("staged" in self.args.avoid and f.rpartition("#")[2].isdigit())}
        if left:
            raise Failure("remove_orphan_files", f"{table.name}: after expiry and orphan removal {len(left)} files "
                                                 f"that the metadata does not name remain, such as {sorted(left)[0]}")
        self.sync(table)

    def close(self):
        self.server.stop()
        self.log.close()


def ranges(steps):
    """Steps as --skip takes them: 3,7-9."""
    out, steps = [], sorted(steps)
    for step in steps:
        if out and out[-1][1] == step - 1:
            out[-1][1] = step
        else:
            out.append([step, step])
    return ",".join(str(low) if low == high else f"{low}-{high}" for low, high in out)


def replay(args, skip=None, steps=None):
    command = [f"uv run --with-requirements {os.path.join(os.path.dirname(__file__), 'requirements.txt')}",
               os.path.relpath(__file__), args.binary, "--size", args.size, "--seed", str(args.seed)]
    if steps or args.steps:
        command += ["--steps", str(steps or args.steps)]
    skip = args.skip if skip is None else skip
    if skip:
        command += ["--skip", ranges(skip)]
    if args.avoid:
        command += ["--avoid", ",".join(sorted(args.avoid))]
    return " ".join(command)


def one(args):
    """One run: a JSON record of its outcome, with the failure and how to replay it if it failed."""
    fuzz = Fuzz(args)
    record = {"seed": args.seed, "size": args.size, "outcome": "PASS", "started": time.time()}
    try:
        fuzz.run()
    except Failure as failure:
        record.update(outcome="FAIL", kind=failure.kind, detail=failure.detail)
    except SqlError as error:
        record.update(outcome="FAIL", kind="error", detail=f"{error.message} from {error.sql[:300]}")
    except Exception as error:  # noqa: BLE001 - a bug of the harness is recorded as such
        record.update(outcome="ERROR", kind="harness", detail=f"{type(error).__name__}: {error}",
                      trace=traceback.format_exc())
    finally:
        fuzz.close()
    record.update(step=fuzz.step, seconds=round(time.time() - record.pop("started"), 1), counts=fuzz.counts,
                  notes=fuzz.notes, tables=[{"name": t.name, "version": t.version, "rows": t.rows,
                                             "partition": t.partition, "snapshots": len(t.states)} for t in fuzz.tables])
    if record["outcome"] != "PASS":
        record["replay"] = replay(args, steps=fuzz.step + 1 if 0 <= fuzz.step < (args.steps or fuzz.size["steps"]) else None)
    return record


def parse_skip(text):
    skip = set()
    for part in filter(None, (text or "").split(",")):
        low, _, high = part.partition("-")
        skip.update(range(int(low), int(high or low) + 1))
    return skip


def run_child(args, skip, steps):
    """Runs the seed in a fresh process and data directory with `skip`: its record."""
    data = f"{args.data}-shrink"
    shutil.rmtree(data, ignore_errors=True)
    command = [sys.executable, os.path.abspath(__file__), args.binary, "--size", args.size, "--seed", str(args.seed),
               "--steps", str(steps), "--data", data, "--json"]
    if args.avoid:
        command += ["--avoid", ",".join(sorted(args.avoid))]
    if skip:
        command += ["--skip", ranges(skip)]
    output = subprocess.run(command, capture_output=True, text=True).stdout
    shutil.rmtree(data, ignore_errors=True)
    for line in output.splitlines():
        if line.startswith('{"seed"'):
            return json.loads(line)
    return {"outcome": "ERROR", "kind": "harness", "detail": output[-500:]}


def shrink(args, record, budget):
    """Drops steps while the run still fails the same check: the smallest run found in `budget` s."""
    deadline = time.time() + budget
    steps = record["step"] + 1
    skip = set(args.skip)
    kept = [s for s in range(steps) if s not in skip]
    chunk = max(1, len(kept) // 2)
    while chunk >= 1 and time.time() < deadline:
        index = 0
        while index < len(kept) and time.time() < deadline:
            dropped = kept[index:index + chunk]
            if dropped == [steps - 1]:
                index += chunk
                continue
            trial = run_child(args, skip | set(dropped) - {steps - 1}, steps)
            if trial.get("outcome") == "FAIL" and trial.get("kind") == record["kind"] and trial.get("step") == steps - 1:
                skip |= set(dropped) - {steps - 1}
                kept = [s for s in kept if s not in skip]
                print(f"shrink: {len(kept)} steps still fail", flush=True)
            else:
                index += chunk
        chunk //= 2
    return skip, steps


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary")
    parser.add_argument("--size", choices=list(SIZES), default="small")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--steps", type=int)
    parser.add_argument("--skip", type=parse_skip, default=set())
    parser.add_argument("--avoid", type=lambda text: set(text.split(",")), default=set(),
                        help="kinds of step, or 'where', to leave out: a known failure that hides others")
    parser.add_argument("--shrink", action="store_true", help="after a failure, look for a shorter run that fails")
    parser.add_argument("--shrink-budget", type=int, default=900, help="seconds the search may take")
    parser.add_argument("--data", help="scratch directory of the run; a temporary one unless given")
    parser.add_argument("--keep", action="store_true", help="keep the data directory")
    parser.add_argument("--json", action="store_true", help="print the record as one line of JSON at the end")
    args = parser.parse_args()
    args.binary = os.path.abspath(args.binary)
    made = args.data is None
    if made:
        import tempfile

        args.data = tempfile.mkdtemp(prefix=f"lakeserve-maintenance-{args.size}-{args.seed}-")
    os.makedirs(args.data, exist_ok=True)
    record = one(args)
    if args.json:
        print(json.dumps(record))
    if record["outcome"] == "PASS":
        print(f"PASS  {args.size} seed {args.seed}: {record['counts']}")
    else:
        print(f"{record['outcome']}  {args.size} seed {args.seed} at step {record['step']}: {record['kind']}: "
              f"{record['detail']}\n{record.get('trace', '')}replay: {record['replay']}\nsteps and statements: "
              f"{os.path.join(args.data, 'steps.log')}")
        if args.shrink and record["outcome"] == "FAIL":
            skip, steps = shrink(args, record, args.shrink_budget)
            print(f"shrunk to: {replay(args, skip, steps)}")
    if not args.keep and (made or record["outcome"] == "PASS"):
        shutil.rmtree(args.data, ignore_errors=True)
    sys.exit(0 if record["outcome"] == "PASS" else 1)


if __name__ == "__main__":
    main()
