"""Request bodies of the ingest fuzz: the rows of an id block as NDJSON or as an Arrow IPC stream,
and the columns that the block of an id determines.

Every typed column is a column of the maintenance fuzz's model (`model.Column`): its value is a
function of the row's id and stamp `v`, so a check compares every column of every row. Three more
columns tell rows apart by who sent them and are functions of the id through the block it was
allocated in: `client` (the client thread, -1 for SQL), `seq` (the client's count of rows sent)
and `payload`, a string of 0 to 50,000 characters with quotes, backslashes, control characters,
newlines and characters outside the BMP.
"""

import bisect
import json
import threading

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

import model

SQL_CLIENT = -1
PAYLOADS = {
    "sql": None,
    "tiny": (0, 24, 0),
    "small": (24, 1_000, 7),
    "large": (1_000, 50_000, 0),
    "huge": (40_000, 50_000, 0),
    "nullable": (0, 200, 3),
}
CLASSES = list(PAYLOADS)
UNIT = 'ab"c\\d\ne\tf\u00e9\u20ac\U0001d11e/z\x01 '
LONG = UNIT * (50_000 // len(UNIT) + 2)
MIXER = 2654435761
SCALARS = ("int", "long", "big", "part4", "part8", "dbl", "flt", "flt_dbl", "bool", "id", "v", "client", "seq")


class Blocks:
    """The id blocks of one table name, in order: the first id of each, its client, the client's
    row count at its first row, and its payload class. Every id belongs to the block it was
    allocated in, whether or not its rows ever reached the table."""

    def __init__(self):
        self.lock = threading.Lock()
        self.next_id = 0
        self.lo, self.client, self.seq0, self.payload = [], [], [], []
        self._arrays = None

    def allocate(self, rows, client, seq0, payload):
        with self.lock:
            lo = self.next_id
            self.next_id += rows
            self.lo.append(lo)
            self.client.append(client)
            self.seq0.append(lo if client == SQL_CLIENT else seq0)
            self.payload.append(CLASSES.index(payload))
            self._arrays = None
            return lo

    def arrays(self):
        with self.lock:
            if self._arrays is None:
                self._arrays = (np.array(self.lo, dtype=np.int64), np.array(self.client, dtype=np.int32),
                                np.array(self.seq0, dtype=np.int64), np.array(self.payload, dtype=np.int8))
            return self._arrays

    def of(self, ids):
        lo, client, seq0, payload = self.arrays()
        index = np.searchsorted(lo, ids, side="right") - 1
        return lo[index], client[index], seq0[index], payload[index]

    def block_of(self, id_):
        with self.lock:
            return bisect.bisect_right(self.lo, id_) - 1


def payload_values(ids, classes):
    """The payloads of the rows: a list of str or None."""
    mixed = (ids.astype(np.uint64) * np.uint64(MIXER)) % np.uint64(1 << 32)
    out = []
    for id_, c, h in zip(ids.tolist(), classes.tolist(), mixed.tolist()):
        name = CLASSES[c]
        if name == "sql":
            out.append(f"sql{id_}")
            continue
        low, high, null_modulus = PAYLOADS[name]
        if null_modulus and h % null_modulus == 0:
            out.append(None)
            continue
        length = low + h % (high - low + 1)
        out.append((f"{id_}:" + LONG[:length])[:length])
    return out


class ByIdColumn:
    """A column whose value follows from the row's id and its block. Like a by_id kind of the
    model, an UPDATE does not write it."""

    by_id = True
    since = 0

    def __init__(self, name, blocks):
        self.name, self.kind, self.blocks = name, name, blocks
        self.sql_type = {"client": "INT NOT NULL", "seq": "BIGINT NOT NULL", "payload": "STRING"}[name]

    def sql(self, k, stamp=None, row="id"):
        if self.name == "client":
            return f"CAST({SQL_CLIENT} AS INT)"
        if self.name == "seq":
            return row
        return f"concat('sql', CAST({row} AS STRING))"

    def arrow_type(self):
        return {"client": pa.int32(), "seq": pa.int64(), "payload": pa.string()}[self.name]

    def expected(self, ids, stamps):
        ids = np.asarray(ids, dtype=np.int64)
        lo, client, seq0, payload = self.blocks.of(ids)
        if self.name == "client":
            return pa.array(client, pa.int32())
        if self.name == "seq":
            return pa.array(seq0 + (ids - lo), pa.int64())
        return pa.array(payload_values(ids, payload), pa.string())


def arrays(columns, ids, stamp):
    """The Arrow arrays of the rows (ids, stamp): id, v, then the columns."""
    ids = np.asarray(ids, dtype=np.int64)
    stamps = np.full(len(ids), stamp, dtype=np.int64)
    return [pa.array(ids, pa.int64()), pa.array(stamps.astype(np.int32))] + [c.expected(ids, stamps) for c in columns]


def _quoted(strings):
    return pc.binary_join_element_wise('"', strings, '"', "")


def _python_json(array, convert=lambda x: x, **options):
    return pa.array([None if x is None else json.dumps(convert(x), separators=(",", ":"), **options)
                     for x in array.to_pylist()], pa.string())


def json_values(kind, array, rng):
    """The JSON text of each value of an array of a model kind, null where the value is null:
    numbers and booleans as written, decimals, dates and timestamps as strings, binary as hex."""
    if kind in SCALARS:
        return pc.cast(array, pa.string())
    if kind in ("dec", "dec20", "date", "str", "pad"):
        return _quoted(pc.cast(array, pa.string()))
    if kind in ("ts", "ntz"):
        text = pc.strftime(array, format="%Y-%m-%dT%H:%M:%S")
        if kind == "ts":
            text = pc.binary_join_element_wise(text, rng.choice(["Z", "+00:00"]), "")
        return _quoted(text)
    if kind == "bin":
        return pa.array([None if b is None else f'"{b.hex()}"' for b in array.to_pylist()], pa.string())
    if kind == "payload":
        return _python_json(array, ensure_ascii=rng.random() < 0.5)
    if kind in ("struct", "list"):
        return _python_json(array)
    if kind == "map":
        return _python_json(array, dict)
    raise ValueError(f"no JSON for kind {kind}")


def ndjson(columns, ids, stamp, rng, omit_nulls=False, blank_lines=False):
    """The rows as newline-delimited JSON with the fields in a random order; a null is written as
    null or left out."""
    values = arrays(columns, ids, stamp)
    kinds = ["id", "v", *[c.kind for c in columns]]
    names = ["id", "v", *[c.name for c in columns]]
    order = list(range(len(names)))
    rng.shuffle(order)
    order.remove(0)
    order.insert(rng.randrange(len(order) + 1), 0)
    parts = []
    for position, i in enumerate(order):
        text = json_values(kinds[i], values[i], rng)
        prefix = f'{"" if position == 0 else ","}"{names[i]}":'
        if omit_nulls and position > 0:
            parts.append(pc.if_else(pc.is_null(text), "", pc.binary_join_element_wise(prefix, text, "")))
        else:
            parts.append(pc.binary_join_element_wise(prefix, pc.fill_null(text, "null"), ""))
    rows = pc.binary_join_element_wise("{", *parts, "}", "").to_pylist()
    if blank_lines and len(rows) > 1:
        rows.insert(rng.randrange(1, len(rows)), "")
    return ("\n".join(rows) + ("\n" if rng.random() < 0.7 else "")).encode()


def arrow_schema(columns, required=False):
    fields = [pa.field("id", pa.int64(), nullable=not required), pa.field("v", pa.int32(), nullable=not required)]
    fields += [pa.field(c.name, c.arrow_type()) for c in columns]
    return pa.schema(fields)


def arrow_stream(columns, ids, stamp, rng):
    """The rows as one Arrow IPC stream of one or more batches, the columns in a random order."""
    batch = pa.RecordBatch.from_arrays(arrays(columns, ids, stamp),
                                       schema=arrow_schema(columns, required=rng.random() < 0.3))
    order = list(range(batch.num_columns))
    rng.shuffle(order)
    batch = batch.select(order)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        step = max(1, -(-len(ids) // rng.choice([1, 1, 2, 5])))
        for start in range(0, len(ids), step):
            writer.write_batch(batch.slice(start, step))
    return sink.getvalue().to_pybytes()


def row_bytes(columns, payload):
    """About how many NDJSON bytes a row takes, to keep a request under the limit."""
    base = 40 + 45 * len(columns)
    if payload == "sql":
        return base
    low, high, _ = PAYLOADS[payload]
    return base + int(1.4 * (low + high) / 2) + 16
