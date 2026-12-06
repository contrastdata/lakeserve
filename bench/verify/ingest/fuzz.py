"""Crash and fault fuzz of buffered ingest (`POST /v1/ingest`) on a real `lakeserve start`.

One run takes a seed, a number of clients and a duration. It starts a server on a scratch data
directory and creates tables of several shapes (unpartitioned, by day, by bucket, by identity,
sorted; format version 2 or 3). Client threads post NDJSON and Arrow IPC bodies of 1 to 30,000
rows to them, with `wait=durable` and `wait=published`, while a controller interleaves kill -9
(at random, during a publication, right after a metadata commit, during a statement), clean
restarts, SQL `INSERT`, `UPDATE`, `DELETE` and `MERGE`, `ALTER TABLE ADD COLUMN`, bodies that do not
fit the table, bodies over the limit, `DROP TABLE` and `CREATE TABLE` again, writes that fail as on
a full disk (`RLIMIT_FSIZE`), and `rewrite_data_files`, `rewrite_manifests` and `expire_snapshots`.

Every row has an id from a block allocated for its request, and the model knows what each block
became: acknowledged (in the table exactly once, unless a later statement changed or deleted it),
refused (never), or unanswered (all of its rows once or none). After every restart, at intervals
and at the end, clients pause, the journals drain, and every table is compared row by row and
column by column with the model through Lakeserve and through pyiceberg or DuckDB reading the
warehouse directory; `lakeserve.ingest.sequence` and `GET /v1/ingest` are compared with the
sequences acknowledged. The time from a `200` to the rows' visibility in a query is measured.

The controller and each client draw from generators seeded by the seed, but kills, races and the
interleaving of clients depend on timing: a replay takes the same kinds of decision and may not
fail again.

Usage: python fuzz.py BINARY --seed N [--clients N] [--minutes M] [--data DIR] [--keep]
"""

import argparse
import http.client
import importlib.util
import json
import os
import random
import resource
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import urllib.parse

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
MAINTENANCE = os.path.join(HERE, "..", "maintenance")
sys.path.insert(0, MAINTENANCE)
sys.path.insert(0, HERE)

import body  # noqa: E402
import metadata as md  # noqa: E402
import model  # noqa: E402
import readers  # noqa: E402

_spec = importlib.util.spec_from_file_location("maintenance_fuzz", os.path.join(MAINTENANCE, "fuzz.py"))
mfuzz = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mfuzz)
Failure, SqlError = mfuzz.Failure, mfuzz.SqlError

MIB, GIB = 1 << 20, 1 << 30
DATABASE = "ig"
SEQUENCE_PROPERTY = "lakeserve.ingest.sequence"
ABSENT = model.ABSENT
TYPED = ["int", "long", "big", "dbl", "flt", "dec", "str", "ntz", "date", "bin", "bool", "struct", "list", "map",
         "pad"]
ADDABLE = ["int", "long", "big", "dbl", "flt", "dec", "str", "ts", "ntz", "date", "bin", "bool", "struct", "list",
           "map"]
SHAPES = ["plain", "day", "bucket", "sorted", "identity"]
NDJSON_TYPES = ["application/x-ndjson", "application/jsonl", "application/x-jsonlines", "application/json",
                "text/plain", "application/x-www-form-urlencoded", None]
ARROW = "application/vnd.apache.arrow.stream"
ACROSS_DROP = "acknowledged during a DROP TABLE"
EVENTS = {"insert": 6, "update": 6, "delete": 5, "merge": 5, "alter": 3, "bad_body": 5, "oversized": 2,
          "drop_create": 2, "rewrite_data_files": 5, "rewrite_manifests": 2, "expire_snapshots": 4,
          "kill": 5, "kill_publication": 4, "kill_commit": 4, "kill_statement": 4, "restart": 3, "disk_full": 3}
KILLS = ("kill", "kill_publication", "kill_commit", "kill_statement")
PAYLOAD_WEIGHTS = {"tiny": 40, "small": 28, "nullable": 15, "large": 13, "huge": 4}
CONFLICT = mfuzz.CONFLICT + ("retry", "changed")


def lost_race(message):
    """Whether an error says a statement lost to a concurrent commit, as the maintenance fuzz
    reads it: in any case, as "Missing required files to delete" begins with a capital."""
    return any(word in message.lower() for word in CONFLICT)


class Server(mfuzz.Server):
    """The maintenance fuzz's server, with ingest settings, its output through a pipe (so that a
    file size limit on the server does not stop its log), and SIGXFSZ ignored, so that a write
    past that limit fails with EFBIG as on a full disk instead of killing the process."""

    def __init__(self, binary, data, memory, settings):
        super().__init__(binary, data, memory)
        self.env.update(settings)

    def start_once(self):
        self.http, spark = mfuzz.free_port(), mfuzz.free_port()
        log = open(os.path.join(self.data, "server.log"), "ab")
        log.write(f"--- start {self.starts + 1} at {time.strftime('%H:%M:%S')}\n".encode())
        log.flush()
        command = [self.binary, "start", "--data-dir", self.data, "--http-address", f"127.0.0.1:{self.http}",
                   "--address", f"127.0.0.1:{spark}", *mfuzz.pg_address(self.binary)]

        def prepare():
            os.nice(10)
            signal.signal(signal.SIGXFSZ, signal.SIG_IGN)

        self.process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, env=self.env, preexec_fn=prepare)
        threading.Thread(target=_pump, args=(self.process.stdout, log), daemon=True).start()
        self.starts += 1
        deadline = time.time() + 180
        while time.time() < deadline:
            if self.process.poll() is not None:
                raise Failure("server", f"the server exited with {self.process.returncode} at start; see {log.name}")
            try:
                status, _ = get(self.http, "/v1/ingest", timeout=2)
                if status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise Failure("server", "the server did not start within three minutes")

    def limit_writes(self, limit):
        """Makes writes past `limit` bytes of any file fail (EFBIG); None lifts the limit."""
        _, hard = resource.prlimit(self.process.pid, resource.RLIMIT_FSIZE)
        resource.prlimit(self.process.pid, resource.RLIMIT_FSIZE, (hard if limit is None else limit, hard))


def _pump(stream, log):
    for chunk in iter(lambda: stream.read1(65536), b""):
        log.write(chunk)
        log.flush()
    log.close()


def get(port, path, timeout=30):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        return response.status, json.loads(response.read() or b"{}")
    finally:
        connection.close()


def post(port, table, data, content_type, wait, max_wait_ms=None, timeout=300, headers=None):
    """Posts a body to /v1/ingest: ("answer", status, json), ("refused", None, why) when the
    connection was refused (nothing was sent), or ("lost", None, why) when it broke after."""
    query = {"table": table}
    if wait is not None:
        query["wait"] = wait
    if max_wait_ms is not None:
        query["max_wait_ms"] = str(max_wait_ms)
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        try:
            connection.connect()
        except OSError as error:
            return "refused", None, str(error)
        try:
            sent = dict(headers or {})
            if content_type is not None:
                sent["Content-Type"] = content_type
            connection.request("POST", "/v1/ingest?" + urllib.parse.urlencode(query), body=data, headers=sent)
            response = connection.getresponse()
            text = response.read()
            try:
                answer = json.loads(text) if text else {}
            except ValueError:
                answer = {"raw": text[:500].decode(errors="replace")}
            return "answer", response.status, answer
        except (OSError, http.client.HTTPException) as error:
            return "lost", None, f"{type(error).__name__}: {error}"
    finally:
        connection.close()


def percentile(values, q):
    return None if not values else round(float(np.percentile(np.array(values), q)) * 1000, 1)


class Slot:
    """A table name: its id blocks, which outlive the table, and the table it names now."""

    def __init__(self, index, data):
        self.index = index
        self.name = f"{DATABASE}.t{index}"
        self.directory = os.path.join(data, "warehouse", DATABASE, f"t{index}")
        self.blocks = body.Blocks()
        self.names = 0
        self.table = None
        self.shape = SHAPES[index % len(SHAPES)]

    def column(self, kind, since=0):
        self.names += 1
        return model.Column(f"c{self.names}_{kind}", kind, since)


def by_id(column):
    """Whether `column`'s value follows from the row's id (body.ByIdColumn): UPDATE leaves it, and
    INSERT and MERGE write it from the id of the row."""
    return getattr(column, "by_id", False)


class Table:
    """One table under a name, from its CREATE to its DROP: the stamp of every id (ABSENT if the
    id has no row), what is known of the ids, and the sequences ingest acknowledged."""

    def __init__(self, slot, columns, next_stamp, version, partition, sort, properties):
        self.slot, self.name = slot, slot.name
        self.columns = list(columns)
        self.stamps = np.full(slot.blocks.next_id, ABSENT, dtype=np.int16)
        self.next_stamp = next_stamp
        self.version, self.partition, self.sort, self.properties = version, partition, sort, properties
        self.settled_below = slot.blocks.next_id
        self.settled = []
        self.uncertain = []
        self.statements = []
        self.sequences = {}
        self.acked = 0
        self.added = {}
        self.recreated = slot.table is not None

    def grow(self, size):
        if size > len(self.stamps):
            self.stamps = np.concatenate([self.stamps, np.full(size - len(self.stamps), ABSENT, dtype=np.int16)])

    def settled_ranges(self):
        ranges = [(0, self.settled_below)] if self.settled_below else []
        return ranges + list(self.settled)

    @property
    def rows(self):
        return int((self.stamps != ABSENT).sum())

    def column_names(self):
        return ", ".join(["id", "v", *[c.name for c in self.columns]])

    def values(self, k, row="id"):
        return ", ".join(c.sql(k, row=row) if by_id(c) else c.sql(k) for c in self.columns)

    def assignments(self, stamp, k):
        return ", ".join([f"v = {stamp}", *[f"{c.name} = {c.sql(k)}" for c in self.columns if not by_id(c)]])


class Request:
    def __init__(self, **fields):
        self.__dict__.update(fields)


class Fuzz:
    def __init__(self, args):
        self.args = args
        self.seed = args.seed
        self.rng = random.Random(f"{args.seed}:controller")
        self.root = args.data
        self.data = os.path.join(self.root, "server")
        self.exports = os.path.join(self.root, "exports")
        os.makedirs(self.data, exist_ok=True)
        os.makedirs(self.exports, exist_ok=True)
        self.settings = self.choose_settings()
        self.server = Server(args.binary, self.data, args.memory * GIB, self.settings)
        self.log = open(os.path.join(self.root, "events.log"), "a")
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.paused = True
        self.stopping = False
        self.inflight = 0
        self.epoch = 0
        self.drops = []
        self.failure = None
        self.session = None
        self.sessions = threading.local()
        self.slots = []
        self.export_count = 0
        self.probe = None
        self.lags, self.durable_acks, self.published_acks = [], [], []
        self.counts = {"requests": {}, "rows_acked": 0, "rows_uncertain_present": 0, "rows_uncertain_absent": 0, "rows_acknowledged_during_drop": 0,
                       "events": {}, "checkpoints": 0, "rows_compared": 0, "pyiceberg_reads": 0, "duckdb_reads": 0,
                       "lakeserve_reads": 0, "published_checked": 0, "server_starts": 0}
        self.notes = {}
        self.max_request_bytes = int(self.settings.get("LAKESERVE_INGEST__MAX_REQUEST_BYTES", 16 * MIB))
        self.publish_ms = int(self.settings.get("LAKESERVE_INGEST__PUBLISH_INTERVAL_MS", 1000))

    # Bookkeeping

    def choose_settings(self):
        rng = random.Random(f"{self.seed}:settings")
        settings = {"LAKESERVE_INGEST__SYNC": rng.choice(["group", "group", "group", "interval", "off"])}
        if rng.random() < 0.3:
            settings["LAKESERVE_INGEST__PUBLISH_ROWS"] = str(rng.choice([2000, 20000]))
        if rng.random() < 0.3:
            settings["LAKESERVE_INGEST__MAX_JOURNAL_BYTES"] = str(rng.choice([48 * MIB, 128 * MIB]))
        if rng.random() < 0.3:
            settings["LAKESERVE_INGEST__MAX_BUFFERED_BYTES"] = str(rng.choice([32 * MIB, 64 * MIB]))
        if rng.random() < 0.2:
            settings["LAKESERVE_INGEST__PUBLISH_BYTES"] = str(rng.choice([4 * MIB, 16 * MIB]))
        return settings

    def count(self, group, key):
        with self.lock:
            bucket = self.counts[group]
            bucket[key] = bucket.get(key, 0) + 1

    def note(self, key):
        with self.lock:
            self.notes[key] = self.notes.get(key, 0) + 1

    def say(self, text):
        line = f"[{time.strftime('%H:%M:%S')}] {text}"
        with self.lock:
            print(line, flush=True)
            self.log.write(line + "\n")
            self.log.flush()

    def fail(self, kind, detail):
        with self.lock:
            if self.failure is None:
                self.failure = Failure(kind, detail)
                self.say(f"FAILURE {kind}: {detail}")

    def raise_failure(self):
        if self.failure is not None:
            raise self.failure

    def sql(self, statement, session="main", log=True):
        if log:
            self.log.write(f"    {statement[:2000]}\n")
            self.log.flush()
        given = self.session if session == "main" else session
        try:
            used, rows = self.server.query(statement, given, timeout=1800)
        except SqlError as error:
            if log:
                self.log.write(f"    -> ERROR {error.message[:1000]}\n")
                self.log.flush()
            raise
        if session == "main":
            self.session = used
        return rows

    def alive(self):
        return self.server.process is not None and self.server.process.poll() is None

    def check_alive(self, doing):
        if not self.alive():
            raise Failure("crash", f"the server exited with {self.server.process.returncode} during {doing}\n"
                                   f"{self.server.tail(30)}")

    # Clients

    def pause(self):
        with self.cond:
            self.paused = True
            self.epoch += 1
            deadline = time.time() + 900
            while self.inflight and time.time() < deadline:
                self.cond.wait(1)
            if self.inflight:
                raise Failure("harness", f"{self.inflight} requests still in flight after 15 minutes")

    def resume(self):
        with self.cond:
            self.paused = False
            self.cond.notify_all()

    def client(self, index):
        rng = random.Random(f"{self.seed}:client:{index}")
        rows_sent = 0
        while True:
            with self.cond:
                while self.paused and not self.stopping:
                    self.cond.wait()
                if self.stopping:
                    return
                self.inflight += 1
            try:
                rows_sent += self.request(rng, index, rows_sent)
            except Failure as failure:
                self.fail(failure.kind, failure.detail)
            except Exception as error:  # noqa: BLE001 - a bug of the harness stops the run
                self.fail("harness", f"client {index}: {type(error).__name__}: {error}\n{traceback.format_exc()}")
            finally:
                with self.cond:
                    self.inflight -= 1
                    self.cond.notify_all()
            time.sleep(rng.expovariate(1000.0 / self.args.think_ms) if self.args.think_ms else 0)

    def request(self, rng, index, rows_sent):
        slot = rng.choice(self.slots)
        payload = rng.choices(list(PAYLOAD_WEIGHTS), weights=list(PAYLOAD_WEIGHTS.values()))[0]
        arrow = rng.random() < 0.35
        wait = rng.choice([None, "durable", "durable", "published"])
        with self.lock:
            table = slot.table
            columns = list(table.columns)
            stamp = table.next_stamp
        budget = min(self.max_request_bytes * 3 // 4, rng.choice([8 << 10, 256 << 10, 2 * MIB, 12 * MIB]))
        cap = max(1, min(30_000, budget // body.row_bytes(columns, payload)))
        rows = max(1, int(cap ** rng.random()))
        with self.lock:
            lo = slot.blocks.allocate(rows, index, rows_sent, payload)
            table.grow(lo + rows)
        ids = np.arange(lo, lo + rows, dtype=np.int64)
        if arrow:
            data, content_type = body.arrow_stream(columns, ids, stamp, rng), ARROW
        else:
            data = body.ndjson(columns, ids, stamp, rng, omit_nulls=rng.random() < 0.5,
                               blank_lines=rng.random() < 0.1)
            content_type = rng.choice(NDJSON_TYPES)
        request = Request(slot=slot, table=table, lo=lo, hi=lo + rows, stamp=stamp, columns=columns, wait=wait,
                          format="arrow" if arrow else "ndjson", bytes=len(data), client=index)
        first = time.time()
        while True:
            request.sent = time.time()
            outcome, status, answer = post(self.server.http, slot.name, data, content_type, wait)
            request.answered = time.time()
            self.count("requests", str(status) if outcome == "answer" else outcome)
            if outcome == "answer" and status == 429:
                time.sleep(min(5.0, answer.get("retry_after_ms", 500) / 1000.0) * rng.uniform(0.5, 1.5))
                if not self.stopping and not self.paused:
                    continue
            if (outcome == "answer" and status == 400 and time.time() - first < 10
                    and any(time.time() - added < 10 for added in table.added.values())):
                self.note("400 for a column the table gained moments ago, sent again")
                time.sleep(0.3)
                continue
            break
        self.settle(request, outcome, status, answer)
        return rows

    def during_drop(self, request):
        """Whether the request ran during a DROP TABLE: it may have been acknowledged into the
        dropped table's journal, which the drop discards. Also when it ran on into the CREATE
        that follows and was answered before the model has the new table."""
        return any(request.answered > start and (request.sent < (dropped or float("inf")) or created is None)
                   for slot, start, dropped, created in self.drops if slot is request.slot)

    def overlaps_drop(self, request):
        """Whether the request ran before the table it names was there again: a `404` is right."""
        return any(request.answered > start and request.sent < (created or float("inf"))
                   for slot, start, _, created in self.drops if slot is request.slot)

    def sent_after_drop(self, request):
        """Whether the request was sent after the last DROP TABLE of its table returned."""
        dropped = [d for slot, _, d, _ in self.drops if slot is request.slot and d is not None]
        return bool(dropped) and request.sent > max(dropped)

    def settle(self, request, outcome, status, answer):
        """Records what a request became in the model of its table."""
        slot, table = request.slot, request.table
        rows = request.hi - request.lo
        with self.lock:
            current = slot.table
            dropped = self.overlaps_drop(request)
            during = self.during_drop(request)
            if outcome == "refused" or (outcome == "answer" and status in (400, 404, 413, 415, 429, 503)):
                if outcome == "answer" and status in (400, 415):
                    raise Failure("refused", f"{slot.name}: {request.format} body of {rows} rows (ids "
                                             f"{request.lo}..{request.hi}) refused with {status}: {answer}")
                if outcome == "answer" and status == 404 and not dropped:
                    raise Failure("refused", f"{slot.name}: 404 outside a DROP: {answer}")
                return
            if outcome == "lost":
                current.grow(request.hi)
                current.uncertain.append((request.lo, request.hi, request.stamp, answer))
                return
            if status not in (200, 202):
                raise Failure("status", f"{slot.name}: unexpected {status} for {rows} rows: {answer}")
            if answer.get("rows") != rows or not str(answer.get("table", "")).endswith(slot.name):
                raise Failure("answer", f"{slot.name}: sent {rows} rows, the answer says {answer}")
            if status == 202 and request.wait != "published":
                raise Failure("answer", f"{slot.name}: 202 without wait=published: {answer}")
            if request.wait == "published" and answer.get("published") is not (status == 200):
                raise Failure("answer", f"{slot.name}: wait=published answered {status} with {answer}")
            if during:
                current.grow(request.hi)
                current.uncertain.append((request.lo, request.hi, request.stamp, ACROSS_DROP))
                self.note("acknowledged during a DROP TABLE")
                return
            if current is not table and self.sent_after_drop(request):
                self.note("acknowledged after a DROP TABLE, into the table created again")
                table = current
                table.grow(request.hi)
            sequence = answer.get("sequence")
            if sequence in table.sequences:
                raise Failure("sequence", f"{slot.name}: sequence {sequence} acknowledged twice, for ids "
                                          f"{table.sequences[sequence]} and {request.lo}..{request.hi}")
            table.sequences[sequence] = (request.lo, request.hi)
            table.acked = max(table.acked, sequence)
            table.stamps[request.lo:request.hi] = request.stamp
            self.counts["rows_acked"] += rows
            elapsed = request.answered - request.sent
            if request.wait == "published":
                self.published_acks.append(elapsed)
            else:
                self.durable_acks.append(elapsed)
            if request.wait != "published" and self.probe is None and not self.paused:
                self.probe = (table, request.lo, request.hi, request.answered, self.epoch)
            if request.wait != "published" or status != 200:
                return
            epoch = self.epoch
        if request.lo % 4 == 0:
            self.check_published(request, epoch)
        with self.lock:
            table.settled.append((request.lo, request.hi))

    def check_published(self, request, epoch):
        """A `200` to wait=published means that a query that starts after it sees the rows."""
        rows = request.hi - request.lo
        try:
            self.sessions.id, got = self.server.query(
                f"SELECT count(*) FROM {request.slot.name} WHERE id >= {request.lo} AND id < {request.hi}",
                getattr(self.sessions, "id", None), timeout=120)
        except (OSError, SqlError) as error:
            self.note(f"a check of wait=published cut by a restart or a DROP: {type(error).__name__}")
            return
        self.counts["published_checked"] += 1
        if int(got[0][0]) != rows and self.epoch == epoch:
            raise Failure("published", f"{request.slot.name}: wait=published answered 200 for ids "
                                       f"{request.lo}..{request.hi}, and a query then counts {got[0][0]} of {rows}")

    def prober(self):
        """Measures the time from a `200` to the rows' visibility in a query."""
        session = None
        while not self.stopping:
            probe = self.probe
            if probe is None:
                time.sleep(0.05)
                continue
            table, lo, hi, acked, epoch = probe
            try:
                while not self.stopping and self.epoch == epoch:
                    started = time.time()
                    session, rows = self.server.query(
                        f"SELECT count(*) FROM {table.name} WHERE id >= {lo} AND id < {hi}", session, timeout=60)
                    if int(rows[0][0]) == hi - lo:
                        if self.epoch == epoch:
                            with self.lock:
                                self.lags.append(started - acked)
                        break
                    time.sleep(0.02)
            except Exception:  # noqa: BLE001 - a probe cut by a kill is dropped
                session = None
            with self.lock:
                self.probe = None

    # Tables

    def create(self, slot, columns=None, next_stamp=1):
        rng = self.rng
        version = rng.choice([2, 3])
        if columns is None:
            kinds = ["ts", "part4"] + rng.sample(TYPED, rng.randint(2, len(TYPED)))
            rng.shuffle(kinds)
            columns = [body.ByIdColumn(n, slot.blocks) for n in ("client", "seq", "payload")]
            columns += [slot.column(kind) for kind in kinds]
        shape = slot.shape if slot.table is None else rng.choice(SHAPES)
        partition, sort = [], []
        ts = next(c.name for c in columns if c.kind == "ts" and c.since == 0)
        part = next(c.name for c in columns if c.kind == "part4" and c.since == 0)
        if shape == "day":
            partition = [f"days({ts})"]
        elif shape == "bucket":
            partition = [f"bucket({rng.choice([4, 8, 16])}, id)"]
        elif shape == "identity":
            partition = [part] + ([f"days({ts})"] if rng.random() < 0.3 else [])
        properties = {"format-version": str(version)}
        for command in ("delete", "update", "merge"):
            if rng.random() < 0.5:
                properties[f"write.{command}.mode"] = rng.choice(["copy-on-write", "merge-on-read"])
        if rng.random() < 0.4:
            properties["write.target-file-size-bytes"] = str(rng.choice([256 << 10, 4 * MIB, 64 * MIB]))
        if rng.random() < 0.3:
            properties["commit.manifest.min-count-to-merge"] = str(rng.choice([2, 5, 100]))
        if rng.random() < 0.2:
            properties["write.distribution-mode"] = rng.choice(["none", "hash", "range"])
        if rng.random() < 0.3 and "metadata_cleanup" not in self.args.avoid:
            properties["write.metadata.previous-versions-max"] = str(rng.choice([2, 10]))
            properties["write.metadata.delete-after-commit.enabled"] = "true"
        listed = ", ".join(f"'{k}' = '{v}'" for k, v in properties.items())
        definition = ", ".join(f"{c.name} {c.sql_type}" for c in columns)
        partitioned = f" PARTITIONED BY ({', '.join(partition)})" if partition else ""
        self.sql(f"CREATE TABLE {slot.name} (id BIGINT NOT NULL, v INT NOT NULL, {definition}) USING iceberg"
                 f"{partitioned} TBLPROPERTIES ({listed})")
        if shape == "sorted" or rng.random() < 0.2:
            sortable = [c.name for c in columns if getattr(c, "kind", "") in model.SORTABLE] + ["id"]
            sort = [f"{c}{rng.choice(['', ' DESC', ' ASC NULLS LAST'])}"
                    for c in rng.sample(sortable, rng.randint(1, 2))]
            self.sql(f"ALTER TABLE {slot.name} WRITE ORDERED BY {', '.join(sort)}")
        table = Table(slot, columns, next_stamp, version, partition, sort, properties)
        self.say(f"created {slot.name} ({shape}): v{version}, partition {partition}, sort {sort}, "
                 f"{[c.name for c in columns]}, {properties}")
        return table

    # Statements

    def stamp(self, table):
        with self.lock:
            table.next_stamp += 1
            return table.next_stamp - 1

    def chosen_ids(self, table, wide=False):
        """Settled ids for a statement: (SQL predicate, ids)."""
        ranges = table.settled_ranges()
        if not ranges:
            return None, None
        clauses, chosen = [], []
        for _ in range(self.rng.randint(1, 3)):
            lo, hi = self.rng.choice(ranges)
            span = hi - lo if wide else max(1, int((hi - lo) * self.rng.choice([0.001, 0.01, 0.1, 0.5, 1.0])))
            start = self.rng.randrange(lo, hi - span + 1)
            clauses.append(f"(id >= {start} AND id < {start + span})")
            chosen.append(np.arange(start, start + span, dtype=np.int64))
        ids = np.unique(np.concatenate(chosen))
        where = "(" + " OR ".join(clauses) + ")"
        if self.rng.random() < 0.5:
            modulus = self.rng.randint(2, 7)
            residue = self.rng.randrange(modulus)
            where += f" AND id % {modulus} = {residue}"
            ids = ids[ids % modulus == residue]
        return where, ids

    def statement(self, kind, table):
        """A DML statement: (sql, ids it may change, their values after it, description)."""
        rng = self.rng
        if kind == "insert" or not table.settled_ranges():
            rows = max(1, int(20_000 ** rng.random()))
            stamp = self.stamp(table)
            with self.lock:
                lo = table.slot.blocks.allocate(rows, body.SQL_CLIENT, 0, "sql")
                table.grow(lo + rows)
            ids = np.arange(lo, lo + rows, dtype=np.int64)
            sql = (f"INSERT INTO {table.name} ({table.column_names()}) SELECT id, {stamp}, {table.values('k')} FROM "
                   f"(SELECT id, {model.key_sql(stamp)} AS k FROM range({lo}, {lo + rows}))")
            return sql, ids, np.full(rows, stamp, dtype=np.int16), f"insert {rows} rows", (lo, lo + rows)
        if kind == "delete" and table.rows > self.args.max_rows:
            where, ids = self.chosen_ids(table, wide=True)
        else:
            where, ids = self.chosen_ids(table)
        present = table.stamps[ids] != ABSENT
        if kind == "delete":
            return (f"DELETE FROM {table.name} WHERE {where}", ids, np.full(len(ids), ABSENT, dtype=np.int16),
                    f"delete {int(present.sum())} rows", None)
        if kind == "update":
            stamp = self.stamp(table)
            after = np.where(present, stamp, ABSENT).astype(np.int16)
            return (f"UPDATE {table.name} SET {table.assignments(stamp, model.key_sql(stamp))} WHERE {where}",
                    ids, after, f"update {int(present.sum())} rows", None)
        stamp = self.stamp(table)
        fresh = max(1, int(2000 ** rng.random()))
        with self.lock:
            lo = table.slot.blocks.allocate(fresh, body.SQL_CLIENT, 0, "sql")
            table.grow(lo + fresh)
        new = np.arange(lo, lo + fresh, dtype=np.int64)
        source = np.concatenate([ids, new])
        matched = table.stamps[source] != ABSENT
        clauses, deleted = [], np.zeros(len(source), dtype=bool)
        if rng.random() < 0.4:
            divisor = rng.randint(2, 5)
            clauses.append(f"WHEN MATCHED AND s.id % {divisor} = 0 THEN DELETE")
            deleted = matched & (source % divisor == 0)
        updates = rng.random() < 0.8
        if updates:
            clauses.append(f"WHEN MATCHED THEN UPDATE SET {table.assignments(stamp, 's.k')}")
        inserts = rng.random() < 0.8 or not clauses
        if inserts:
            clauses.append(f"WHEN NOT MATCHED AND s.id >= {lo} THEN INSERT ({table.column_names()}) VALUES (s.id, {stamp}, "
                           f"{table.values('s.k', 's.id')})")
        after = table.stamps[source].copy()
        if updates:
            after[matched & ~deleted] = stamp
        after[deleted] = ABSENT
        if inserts:
            after[~matched & (source >= lo)] = stamp
        sql = (f"MERGE INTO {table.name} t USING (SELECT id, {model.key_sql(stamp)} AS k FROM ("
               f"SELECT id FROM range(0, {int(table.stamps.size)}) WHERE {where} UNION ALL "
               f"SELECT id FROM range({lo}, {lo + fresh}))) s ON t.id = s.id {' '.join(clauses)}")
        return (sql, source, after, f"merge {len(source)} source rows, {int(matched.sum())} matched, "
                                    f"{int(deleted.sum())} deleted", (lo, lo + fresh) if inserts else None)

    def run_statement(self, kind, table, kill_after=None):
        sql, ids, after, what, block = self.statement(kind, table)
        self.say(f"{table.name}: {what}" + (f", kill -9 after {kill_after:.2f} s" if kill_after is not None else ""))
        before = table.stamps[ids].copy()
        error, lost = None, False
        if kill_after is None:
            try:
                self.sql(sql)
            except SqlError as e:
                error = e
            except OSError as e:
                self.check_alive(kind)
                raise Failure("statement", f"{kind} failed with {e}") from None
        else:
            thread, result = self.background(sql)
            thread.join(kill_after)
            self.kill()
            thread.join(120)
            error = result.get("error")
            lost = "rows" not in result and error is None
        with self.lock:
            if error is None and not lost:
                table.stamps[ids] = after
                if block:
                    table.settled.append(block)
                return
            if error is not None and not error.commit_state_unknown:
                self.say(f"    failed: {error.message[:300]}")
                if not lost_race(error.message) and kill_after is None:
                    raise Failure("statement", f"{kind} failed: {error.message[:2000]}")
                self.note(f"{kind} failed with a conflict" if kill_after is None else f"{kind} failed at a kill")
                return
            table.statements.append((what, ids, before, after))
        self.say("    its outcome is unknown")

    def background(self, sql):
        result = {}

        def target():
            try:
                _, result["rows"] = self.server.query(sql, None, timeout=1800)
            except SqlError as error:
                result["error"] = error
            except Exception as error:  # noqa: BLE001 - the server was killed under the request
                result["lost"] = repr(error)

        self.log.write(f"    (background) {sql[:2000]}\n")
        self.log.flush()
        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        return thread, result

    def procedure_sql(self, kind, table):
        rng = self.rng
        if kind == "expire_snapshots":
            arguments = [f"table => '{table.name}'"]
            if rng.random() < 0.8:
                at = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() - rng.choice([0, 0, 5, 60])))
                arguments.append(f"older_than => TIMESTAMP '{at}'")
            if rng.random() < 0.7:
                arguments.append(f"retain_last => {rng.choice([1, 1, 2, 5])}")
            return f"CALL system.expire_snapshots({', '.join(arguments)})"
        if kind == "rewrite_manifests":
            return f"CALL system.rewrite_manifests(table => '{table.name}')"
        arguments = [f"table => '{table.name}'"]
        if table.sort and rng.random() < 0.5:
            arguments.append("strategy => 'sort'")
        options = {}
        if rng.random() < 0.5:
            options["min-input-files"] = str(rng.choice([1, 2, 5]))
        if rng.random() < 0.3:
            options["rewrite-all"] = "true"
        if rng.random() < 0.3:
            options["target-file-size-bytes"] = str(rng.choice([1 * MIB, 32 * MIB, 512 * MIB]))
        if rng.random() < 0.2 and table.version >= 2:
            options["delete-file-threshold"] = "1"
        if options:
            arguments.append("options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in options.items()) + ")")
        if rng.random() < 0.2 and table.stamps.size:
            arguments.append(f"where => 'id < {rng.randrange(table.stamps.size + 1)}'")
        return f"CALL system.rewrite_data_files({', '.join(arguments)})"

    def run_procedure(self, kind, table):
        sql = self.procedure_sql(kind, table)
        self.say(f"{table.name}: {sql}")
        try:
            rows = self.sql(sql)
            self.say(f"    -> {rows[:3]}")
        except SqlError as error:
            if "ran out of memory" in error.message:
                self.note(f"{kind} ran out of memory")
                self.say(f"    ran out of memory: {error.message[:300]}")
                return
            if not lost_race(error.message):
                raise Failure(kind, f"{sql}: {error.message[:2000]}") from None
            self.note(f"{kind} failed with a conflict")
            self.say(f"    failed: {error.message[:300]}")

    # Events

    def kill(self):
        with self.lock:
            self.epoch += 1
        self.server.kill()
        self.count("events", "kills")

    def restart(self, hard, delay=0.0):
        """Kills or stops the server while clients run, then starts it with clients paused."""
        if delay:
            time.sleep(delay)
        if hard:
            self.kill()
        else:
            self.check_alive("a clean stop")
            with self.lock:
                self.epoch += 1
            started = time.time()
            self.server.stop()
            self.say(f"    stopped in {time.time() - started:.1f} s with code {self.server.process.returncode}")
            if self.server.process.returncode not in (0, -15):
                raise Failure("stop", f"the server exited with {self.server.process.returncode} at a clean stop\n"
                                      f"{self.server.tail(30)}")
            self.check_after_stop()
        self.pause()
        self.session = None
        self.server.start()
        self.counts["server_starts"] += 1
        self.checkpoint("restart")

    def check_after_stop(self):
        """A clean stop commits what the journals hold: every table's sequence is at least the
        last one acknowledged before it."""
        for slot in self.slots:
            table = slot.table
            if not table.acked:
                continue
            meta = md.Metadata(slot.directory)
            committed = int(meta.properties.get(SEQUENCE_PROPERTY, 0))
            if committed < table.acked:
                self.note("a clean stop left acknowledged rows to the next start")
                self.say(f"    {slot.name}: committed through {committed} at the stop, acknowledged {table.acked}")

    def kill_commit(self, table):
        """kill -9 at a random moment within 20 ms after a new metadata file of the table appears."""
        directory = os.path.join(table.slot.directory, "metadata")

        def versions():
            try:
                return {n for n in os.listdir(directory) if n.endswith(".metadata.json")}
            except OSError:
                return set()

        seen, deadline = versions(), time.time() + 15
        while time.time() < deadline:
            now = versions()
            if now - seen:
                time.sleep(self.rng.uniform(0, 0.02))
                self.say(f"    a commit of {table.name} landed: kill -9")
                return
            time.sleep(0.001)
        self.say("    no commit within 15 s: kill -9")

    def disk_full(self):
        limit = self.rng.choice([0, 64 << 10, 1 * MIB, 8 * MIB])
        seconds = self.rng.uniform(0.5, 8)
        self.say(f"writes past {limit} bytes of a file fail for {seconds:.1f} s")
        with self.lock:
            self.epoch += 1
        self.server.limit_writes(limit)
        time.sleep(seconds)
        if not self.alive():
            raise Failure("disk_full", f"the server exited with {self.server.process.returncode} while writes "
                                       f"failed\n{self.server.tail(30)}")
        self.server.limit_writes(None)
        with self.lock:
            self.epoch += 1
        deadline = time.time() + 60
        while time.time() < deadline:
            status, answer = get(self.server.http, "/v1/ingest")
            bad = [t for t in answer["tables"] if t["state"] != "active" or t["stalled"]]
            if not bad:
                return
            time.sleep(0.5)
        self.note("ingest did not recover from failed writes without a restart")
        self.say(f"    not recovered after 60 s: {bad}")
        raise Failure("disk_full", f"ingest did not recover within 60 s after writes worked again: {bad}")

    def bad_body(self, table):
        """A body that does not fit the table, or is not what it says: refused whole."""
        rng = self.rng
        rows = rng.randint(2, 500)
        with self.lock:
            columns, stamp = list(table.columns), table.next_stamp
            lo = table.slot.blocks.allocate(rows, 9999, 0, "tiny")
            table.grow(lo + rows)
        ids = np.arange(lo, lo + rows, dtype=np.int64)
        mode = rng.choice(["type", "unknown", "missing", "null", "syntax", "not_object", "arrow_type", "arrow_cut",
                           "arrow_unknown", "content_type", "encoding"])
        headers, content_type, expected = {}, rng.choice(NDJSON_TYPES), (400,)
        if mode.startswith("arrow"):
            content_type = ARROW
            if mode == "arrow_cut":
                data = body.arrow_stream(columns, ids, stamp, rng)
                data = data[:rng.randrange(8, len(data) - 8)]
            else:
                values = body.arrays(columns, ids, stamp)
                names = ["id", "v", *[c.name for c in columns]]
                if mode == "arrow_type":
                    values[1] = values[1].cast(pa.string())
                else:
                    values.append(pa.array(np.zeros(rows, dtype=np.int64)))
                    names.append("no_such_column")
                batch = pa.RecordBatch.from_arrays(values, names=names)
                sink = pa.BufferOutputStream()
                with pa.ipc.new_stream(sink, batch.schema) as writer:
                    writer.write_batch(batch)
                data = sink.getvalue().to_pybytes()
        else:
            lines = body.ndjson(columns, ids, stamp, rng).decode().strip("\n").split("\n")
            at = rng.randrange(len(lines))
            row = json.loads(lines[at])
            if mode == "type":
                row[rng.choice(["id", "v", "seq"])] = "not a number"
            elif mode == "unknown":
                row["no_such_column"] = 1
            elif mode == "missing":
                del row[rng.choice(["id", "v", "client", "seq"])]
            elif mode == "null":
                row[rng.choice(["id", "v", "client"])] = None
            elif mode == "not_object":
                row = [1, 2, 3]
            lines[at] = json.dumps(row) if mode != "syntax" else lines[at][:max(1, len(lines[at]) // 2)]
            data = ("\n".join(lines) + "\n").encode()
            if mode == "content_type":
                content_type, expected = rng.choice(["image/png", "application/x-protobuf"]), (415,)
            elif mode == "encoding":
                headers, expected = {"Content-Encoding": "gzip"}, (415,)
        outcome, status, answer = post(self.server.http, table.name, data, content_type, rng.choice([None, "published"]),
                                       headers=headers)
        self.say(f"{table.name}: a body with {mode} ({rows} rows, ids {lo}..{lo + rows}): {status} {answer}")
        self.count("requests", f"bad:{status}")
        if outcome == "answer" and status not in expected:
            raise Failure("refusal", f"{table.name}: a body with {mode} got {status}, expected {expected}: {answer}")

    def oversized(self, table):
        rng = self.rng
        limit = self.max_request_bytes
        with self.lock:
            columns, stamp = list(table.columns), table.next_stamp
        rows = limit // body.row_bytes(columns, "huge") + rng.randint(5, 50)
        with self.lock:
            lo = table.slot.blocks.allocate(rows, 9998, 0, "huge")
            table.grow(lo + rows)
        ids = np.arange(lo, lo + rows, dtype=np.int64)
        arrow = rng.random() < 0.3
        data = body.arrow_stream(columns, ids, stamp, rng) if arrow else body.ndjson(columns, ids, stamp, rng)
        if len(data) <= limit:
            data += b"\n" * (limit + 1 - len(data))
        outcome, status, answer = post(self.server.http, table.name, data, ARROW if arrow else None, None)
        self.say(f"{table.name}: a body of {len(data)} bytes over the limit of {limit}: {outcome} {status} {answer}")
        self.count("requests", f"oversized:{status or outcome}")
        if outcome == "answer" and status != 413:
            raise Failure("oversized", f"{table.name}: {len(data)} bytes got {status}: {answer}")

    def alter(self, table):
        kind = self.rng.choice(ADDABLE)
        column = table.slot.column(kind)
        self.say(f"{table.name}: add column {column.name} {column.sql_type}")
        try:
            self.sql(f"ALTER TABLE {table.name} ADD COLUMN {column.name} {column.sql_type}")
        except SqlError as error:
            fields = md.Metadata(table.slot.directory).json
            schema = next(s for s in fields["schemas"] if s["schema-id"] == fields["current-schema-id"])
            if any(f["name"] == column.name for f in schema["fields"]):
                raise Failure("alter", f"ALTER TABLE failed ({error.message[:300]}) and the column is there") from None
            if not lost_race(error.message):
                raise Failure("alter", error.message[:2000]) from None
            self.note("ALTER TABLE failed with a conflict")
            return
        with self.lock:
            table.next_stamp += 1
            table.columns.append(model.Column(column.name, kind, since=table.next_stamp))
            table.added[column.name] = time.time()

    def drop_create(self, slot):
        old = slot.table
        self.say(f"{slot.name}: DROP TABLE and CREATE TABLE again")
        window = [slot, time.time(), None, None]
        with self.lock:
            self.drops.append(window)
            self.epoch += 1
        try:
            self.sql(f"DROP TABLE {slot.name}")
        except SqlError as error:
            try:
                self.sql(f"DESCRIBE TABLE {slot.name}")
            except SqlError:
                self.note("DROP TABLE failed and the table is gone")
                self.say(f"    DROP TABLE failed, and the table is gone: {error.message[:300]}")
            else:
                raise Failure("drop", f"DROP TABLE {slot.name} failed and the table is there: "
                                      f"{error.message[:1000]}") from None
        with self.lock:
            window[2] = time.time()
        table = self.create(slot, columns=old.columns, next_stamp=old.next_stamp + 1)
        with self.lock:
            table.grow(slot.blocks.next_id)
            # A request acknowledged during the drop may have waited for it to end and found the
            # table created again before the model has it: its rows may be in either table.
            table.uncertain.extend(entry for entry in old.uncertain if entry[3] == ACROSS_DROP)
            slot.table = table
            window[3] = time.time()

    def event(self, kind):
        rng = self.rng
        slot = rng.choice(self.slots)
        large = [s for s in self.slots if s.table.rows > self.args.max_rows]
        if kind in ("insert", "update", "merge") and large:
            kind, slot = "delete", large[0]
        table = slot.table
        self.count("events", kind)
        if kind in ("insert", "update", "delete", "merge"):
            self.run_statement(kind, table)
            if table.statements:
                self.checkpoint("a statement of unknown outcome")
        elif kind in ("rewrite_data_files", "rewrite_manifests", "expire_snapshots"):
            self.run_procedure(kind, table)
        elif kind == "alter":
            self.alter(table)
        elif kind == "bad_body":
            self.bad_body(table)
        elif kind == "oversized":
            self.oversized(table)
        elif kind == "drop_create":
            self.drop_create(slot)
        elif kind == "disk_full":
            self.disk_full()
        elif kind == "restart":
            self.say("stop and start")
            self.restart(hard=False)
        elif kind == "kill":
            delay = rng.uniform(0, 3)
            self.say(f"kill -9 in {delay:.2f} s")
            self.restart(hard=True, delay=delay)
        elif kind == "kill_publication":
            self.kill_publication()
        elif kind == "kill_commit":
            self.say(f"kill -9 at a commit of {table.name}")
            self.kill_commit(table)
            self.restart(hard=True)
        elif kind == "kill_statement":
            if rng.random() < 0.5:
                procedure = rng.choice(["rewrite_data_files", "rewrite_data_files", "expire_snapshots",
                                        "rewrite_manifests"])
                sql = self.procedure_sql(procedure, table)
                delay = rng.uniform(0, 2.0)
                self.say(f"{table.name}: kill -9 {delay:.2f} s into {sql}")
                thread, _ = self.background(sql)
                thread.join(delay)
                self.kill()
                thread.join(120)
            else:
                self.run_statement(rng.choice(["insert", "update", "delete", "merge"]), table,
                                   kill_after=rng.uniform(0, 1.5))
            self.pause()
            self.session = None
            self.server.start()
            self.counts["server_starts"] += 1
            self.checkpoint("restart")

    def kill_publication(self):
        """kill -9 while a table has rows waiting, at a random point of the publication interval."""
        deadline = time.time() + 10
        while time.time() < deadline:
            _, answer = get(self.server.http, "/v1/ingest")
            if any(t["buffered_rows"] for t in answer["tables"]):
                break
            time.sleep(0.01)
        delay = self.rng.uniform(0, self.publish_ms * 1.2 / 1000)
        self.say(f"kill -9 {delay:.2f} s after rows wait for publication")
        self.restart(hard=True, delay=delay)

    # Checks

    def drain(self):
        """Waits for every journal to be committed: the status of each table."""
        deadline, answer = time.time() + 300, None
        while time.time() < deadline:
            self.check_alive("the wait for publication")
            status, answer = get(self.server.http, "/v1/ingest")
            tables = answer.get("tables", [])
            stuck = [t for t in tables if t["state"] == "failed" or t["stalled"]]
            if stuck:
                raise Failure("stalled", f"publication stopped: {stuck}")
            if all(t["state"] == "active" and t["published_sequence"] == t["accepted_sequence"]
                   and not t["buffered_rows"] for t in tables):
                return tables
            time.sleep(0.2)
        raise Failure("drain", f"the journals were not committed within 5 minutes: {answer}")

    def export(self, table):
        self.export_count += 1
        directory = os.path.join(self.exports, f"e{self.export_count}")
        columns = table.column_names()
        self.sql(f"INSERT OVERWRITE DIRECTORY '{directory}' USING parquet SELECT {columns} FROM {table.name}")
        os.makedirs(directory, exist_ok=True)
        return directory

    def observed(self, directory, size):
        """The stamp of each id in an export (ABSENT if none) and how many rows each id has."""
        counts = np.zeros(size, dtype=np.int64)
        stamps = np.full(size, ABSENT, dtype=np.int16)
        for path in sorted(p for p in os.listdir(directory) if p.endswith(".parquet")):
            part = pq.read_table(os.path.join(directory, path), columns=["id", "v"])
            ids = part.column("id").to_numpy().astype(np.int64)
            ids = ids[(ids >= 0) & (ids < size)]
            values = part.column("v").to_numpy().astype(np.int64)[: len(ids)]
            np.add.at(counts, ids, 1)
            stamps[ids] = values
        return stamps, counts

    def resolve(self, table, stamps, counts):
        """Decides the unanswered requests and the statements of unknown outcome from what the
        table holds: whole or nothing."""
        for lo, hi, stamp, why in table.uncertain:
            present = int((counts[lo:hi] > 0).sum())
            if present == 0:
                self.counts["rows_uncertain_absent"] += hi - lo
                if why == ACROSS_DROP:
                    self.note("requests acknowledged during a DROP TABLE whose rows are gone")
                    self.counts["rows_acknowledged_during_drop"] += hi - lo
            elif present == hi - lo:
                table.stamps[lo:hi] = stamp
                self.counts["rows_uncertain_present"] += hi - lo
            else:
                raise Failure("partial", f"{table.name}: {present} of the {hi - lo} rows of an unanswered request "
                                         f"(ids {lo}..{hi}, {why}) are in the table")
        for what, ids, before, after in table.statements:
            seen = stamps[ids]
            if np.array_equal(seen, after):
                table.stamps[ids] = after
                self.note("a statement of unknown outcome committed")
            elif np.array_equal(seen, before):
                self.note("a statement of unknown outcome did not commit")
            else:
                raise Failure("partial", f"{table.name}: a {what} statement cut by a kill took effect in part: "
                                         f"{int((seen == after).sum())} of {len(ids)} rows as after it")
        table.uncertain, table.statements = [], []

    def compare(self, reader, table, batches):
        comparison = model.Comparison(table.stamps, tuple(table.columns), f"{reader} reading {table.name}")
        try:
            for batch in batches:
                comparison.feed(batch)
            rows = comparison.finish()
        except model.Mismatch as error:
            raise Failure(f"content:{reader}", str(error)) from None
        self.counts[f"{reader}_reads"] += 1
        self.counts["rows_compared"] += rows

    def wait_for_reaper(self, table, committed, mine):
        """GET /v1/ingest lists the journal of a dropped table under its name, as the table created
        again, until the server notices the drop (within a minute when no rows wait): wait for it."""
        self.note("GET /v1/ingest listed the journal of a dropped table under the name of its successor")
        self.say(f"    {table.name}: GET /v1/ingest lists {[e['published_sequence'] for e in mine]}, the table is at "
                 f"{committed}: waiting for the dropped table's journal to go")
        deadline = time.time() + 150
        while time.time() < deadline:
            time.sleep(1)
            _, answer = get(self.server.http, "/v1/ingest")
            mine = [e for e in answer["tables"] if e["table"].endswith(table.name)]
            if len(mine) <= 1 and (not mine or mine[0]["published_sequence"] == committed):
                return mine
        return mine

    def check_table(self, table, entries, readers_used):
        meta = md.Metadata(table.slot.directory)
        committed = int(meta.properties.get(SEQUENCE_PROPERTY, 0))
        mine = [e for e in entries if e["table"].endswith(table.name)]
        if table.recreated and (len(mine) > 1 or (mine and mine[0]["published_sequence"] != committed)):
            mine = self.wait_for_reaper(table, committed, mine)
        if len(mine) > 1:
            raise Failure("status", f"{table.name}: GET /v1/ingest lists it {len(mine)} times: {mine}")
        published = mine[0]["published_sequence"] if mine else 0
        if mine and published != committed:
            raise Failure("sequence", f"{table.name}: GET /v1/ingest says published {published}, the table's "
                                      f"{SEQUENCE_PROPERTY} is {committed}")
        if table.acked > committed:
            raise Failure("sequence", f"{table.name}: sequence {table.acked} was acknowledged, the table is "
                                      f"committed through {committed}")
        if committed:
            shown = self.sql(f"SHOW TBLPROPERTIES {table.name} ('{SEQUENCE_PROPERTY}')", log=False)
            value = shown[0][-1] if shown else None
            if str(value) != str(committed):
                raise Failure("sequence", f"{table.name}: SHOW TBLPROPERTIES says {shown}, the metadata {committed}")
        directory = self.export(table)
        try:
            stamps, counts = self.observed(directory, len(table.stamps))
            self.resolve(table, stamps, counts)
            self.compare("lakeserve", table, readers.exported_batches(directory))
        finally:
            shutil.rmtree(directory, ignore_errors=True)
        for reader in readers_used:
            batches = getattr(readers, f"{reader}_batches")
            try:
                self.compare(reader, table, batches(meta.path) if meta.current else iter(()))
            except Failure:
                raise
            except Exception as error:  # noqa: BLE001 - a reader that cannot read the table is a finding
                raise Failure(f"read:{reader}", f"{table.name}: {type(error).__name__}: {error}") from None
        return committed, len(mine) and mine[0]

    def checkpoint(self, why, final=False):
        self.raise_failure()
        self.pause()
        self.raise_failure()
        self.check_alive(f"the checkpoint after {why}")
        started = time.time()
        entries = self.drain()
        self.counts["checkpoints"] += 1
        readers_used = ["pyiceberg", "duckdb"] if final else [("pyiceberg", "duckdb")[self.counts["checkpoints"] % 2]]
        summary = []
        for slot in self.slots:
            committed, _ = self.check_table(slot.table, entries, readers_used)
            table = slot.table
            with self.lock:
                table.settled_below, table.settled = slot.blocks.next_id, []
                table.grow(slot.blocks.next_id)
            summary.append(f"{slot.name} {table.rows} rows @{committed}")
        self.say(f"checkpoint after {why} in {time.time() - started:.1f} s ({', '.join(readers_used)}): "
                 f"{'; '.join(summary)}")
        self.raise_failure()
        if not final:
            self.resume()

    # The run

    def run(self):
        self.say(f"seed {self.seed}, {self.args.clients} clients, {self.args.minutes} min, settings {self.settings}")
        self.server.start()
        self.counts["server_starts"] += 1
        self.sql(f"CREATE NAMESPACE IF NOT EXISTS {DATABASE}")
        for index in range(self.args.tables):
            slot = Slot(index, self.data)
            self.slots.append(slot)
            slot.table = self.create(slot)
        threads = [threading.Thread(target=self.client, args=(i,), daemon=True) for i in range(self.args.clients)]
        threads.append(threading.Thread(target=self.prober, daemon=True))
        for thread in threads:
            thread.start()
        self.resume()
        events = {k: v for k, v in EVENTS.items() if k not in self.args.avoid}
        deadline = time.time() + self.args.minutes * 60
        last_check = time.time()
        while time.time() < deadline:
            time.sleep(self.rng.uniform(0.5, self.args.event_gap))
            self.raise_failure()
            self.check_alive("the run")
            kind = self.rng.choices(list(events), weights=list(events.values()))[0]
            self.event(kind)
            self.raise_failure()
            if kind in KILLS or kind == "restart":
                last_check = time.time()
            elif time.time() - last_check > self.args.check_every or kind in ("disk_full", "drop_create"):
                if kind == "drop_create":
                    time.sleep(self.rng.uniform(0, 4))
                self.checkpoint(f"an interval" if kind not in ("disk_full", "drop_create") else kind)
                last_check = time.time()
        self.checkpoint("the end of the run", final=True)
        self.say("stop and start at the end")
        self.server.stop()
        self.check_after_stop()
        self.server.start()
        self.counts["server_starts"] += 1
        self.checkpoint("the final restart", final=True)
        with self.cond:
            self.stopping = True
            self.cond.notify_all()

    def close(self):
        with self.cond:
            self.stopping = True
            self.cond.notify_all()
        try:
            self.server.limit_writes(None)
        except (OSError, AttributeError, ProcessLookupError):
            pass
        self.server.stop()
        self.log.close()

    def stats(self):
        return {"publication_lag_ms": {"p50": percentile(self.lags, 50), "p99": percentile(self.lags, 99),
                                       "max": percentile(self.lags, 100), "samples": len(self.lags)},
                "durable_ack_ms": {"p50": percentile(self.durable_acks, 50),
                                   "p99": percentile(self.durable_acks, 99), "samples": len(self.durable_acks)},
                "published_ack_ms": {"p50": percentile(self.published_acks, 50),
                                     "p99": percentile(self.published_acks, 99),
                                     "samples": len(self.published_acks)}}


def replay(args):
    command = [f"uv run --python 3.12 --with-requirements {os.path.relpath(os.path.join(HERE, 'requirements.txt'))}",
               os.path.relpath(os.path.join(HERE, "fuzz.py")), args.binary, "--seed", str(args.seed),
               "--clients", str(args.clients), "--minutes", str(args.minutes), "--tables", str(args.tables)]
    if args.avoid:
        command += ["--avoid", ",".join(sorted(args.avoid))]
    return " ".join(command)


def one(args):
    fuzz = Fuzz(args)
    record = {"seed": args.seed, "clients": args.clients, "minutes": args.minutes, "outcome": "PASS",
              "settings": fuzz.settings}
    started = time.time()
    try:
        fuzz.run()
    except Failure as failure:
        record.update(outcome="FAIL", kind=failure.kind, detail=failure.detail)
    except SqlError as error:
        record.update(outcome="FAIL", kind="error", detail=f"{error.message[:2000]} from {error.sql[:300]}")
    except Exception as error:  # noqa: BLE001 - a bug of the harness is recorded as such
        record.update(outcome="ERROR", kind="harness", detail=f"{type(error).__name__}: {error}",
                      trace=traceback.format_exc())
    finally:
        fuzz.close()
    record.update(seconds=round(time.time() - started, 1), counts=fuzz.counts, notes=fuzz.notes, **fuzz.stats(),
                  tables=[{"name": s.name, "shape": s.shape, "version": s.table.version, "rows": s.table.rows,
                           "partition": s.table.partition, "sort": s.table.sort}
                          for s in fuzz.slots if s.table is not None])
    if record["outcome"] != "PASS":
        record["replay"] = replay(args)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--tables", type=int, default=5)
    parser.add_argument("--think-ms", type=float, default=100, help="mean pause of a client between requests")
    parser.add_argument("--event-gap", type=float, default=8, help="most seconds between two events")
    parser.add_argument("--check-every", type=float, default=90, help="seconds between checkpoints without a restart")
    parser.add_argument("--max-rows", type=int, default=1_500_000, help="a table above this gets wide deletes")
    parser.add_argument("--memory", type=int, default=6, help="the server's memory.limit in GiB")
    parser.add_argument("--avoid", type=lambda text: set(text.split(",")), default=set(),
                        help="kinds of event to leave out, such as disk_full or drop_create, or "
                             "metadata_cleanup: no table deletes its old metadata files")
    parser.add_argument("--data", help="scratch directory of the run; a temporary one unless given")
    parser.add_argument("--keep", action="store_true", help="keep the data directory of a passing run")
    parser.add_argument("--json", action="store_true", help="print the record as one line of JSON at the end")
    args = parser.parse_args()
    args.binary = os.path.abspath(args.binary)
    made = args.data is None
    if made:
        import tempfile

        args.data = tempfile.mkdtemp(prefix=f"lakeserve-ingest-{args.seed}-")
    os.makedirs(args.data, exist_ok=True)
    record = one(args)
    with open(os.path.join(args.data, "record.json"), "w") as out:
        json.dump(record, out, indent=1, default=str)
    if args.json:
        print(json.dumps(record, default=str))
    if record["outcome"] == "PASS":
        print(f"PASS  seed {args.seed}, {args.clients} clients: lag {record['publication_lag_ms']}, {record['counts']}")
    else:
        print(f"{record['outcome']}  seed {args.seed}, {args.clients} clients: {record['kind']}: {record['detail']}\n"
              f"{record.get('trace', '')}replay (kills and races depend on timing): {record['replay']}\n"
              f"events and statements: {os.path.join(args.data, 'events.log')}")
    if not args.keep and record["outcome"] == "PASS":
        shutil.rmtree(os.path.join(args.data, "server"), ignore_errors=True)
        shutil.rmtree(os.path.join(args.data, "exports"), ignore_errors=True)
    sys.exit(0 if record["outcome"] == "PASS" else 1)


if __name__ == "__main__":
    main()
