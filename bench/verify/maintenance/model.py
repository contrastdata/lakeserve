"""The oracle of the maintenance fuzz: what every row of a table holds, in SQL and in Arrow.

A row is its `id` and the stamp `v` of the statement that last wrote it. Every other column is a
function of `k = id * 31 + v * 1009`, given once as a Spark SQL expression, which Lakeserve
evaluates when it writes the row, and once with numpy and pyarrow, which the checks compare with
what a reader returns. A column added by `ALTER TABLE` is null in the rows written before it. So
the model of a table is one small integer per id, at any size, and the expected rows of a snapshot
follow from it and the snapshot's columns.
"""

import dataclasses

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

ID_FACTOR, STAMP_FACTOR = 31, 1009
ABSENT = -1
EPOCH_2020 = 18262
TS_BASE, NTZ_BASE = 1_600_000_000_000_000, 1_500_000_000_000_000
VARIANT_METADATA = bytes.fromhex("1101000161")


def keys(ids, stamps):
    return ids.astype(np.int64) * ID_FACTOR + stamps.astype(np.int64) * STAMP_FACTOR


def key_sql(stamp, id_sql="id"):
    return f"({id_sql} * {ID_FACTOR} + {stamp * STAMP_FACTOR})"


def _strings(prefix, numbers):
    return pc.binary_join_element_wise(pa.scalar(prefix), pa.array(numbers).cast(pa.string()), "")


def _decimal(unscaled, precision, scale):
    words = np.zeros((len(unscaled), 2), dtype="<i8")
    words[:, 0] = unscaled
    return pa.Array.from_buffers(pa.decimal128(precision, scale), len(unscaled), [None, pa.py_buffer(words.tobytes())])


def _variant(k):
    """The variant encoding of the object {"a": k}, as parse_json writes it."""
    values = []
    for n in k.tolist():
        width, kind = next((w, t) for w, t in ((1, 0x0C), (2, 0x10), (4, 0x14), (8, 0x18))
                           if -(1 << (8 * w - 1)) <= n < (1 << (8 * w - 1)))
        values.append(bytes([0x02, 0x01, 0x00, 0x00, 1 + width, kind]) + n.to_bytes(width, "little", signed=True))
    return pa.StructArray.from_arrays(
        [pa.array(values, pa.binary()), pa.array([VARIANT_METADATA] * len(values), pa.binary())],
        fields=[pa.field("value", pa.binary(), False), pa.field("metadata", pa.binary(), False)])


@dataclasses.dataclass(frozen=True)
class Kind:
    """A column type with its generator: the SQL type, the SQL expression over k, the Arrow type and
    the Arrow values of an array of k."""

    name: str
    sql_type: str
    sql: str
    arrow_type: pa.DataType
    values: object
    null_modulus: int = 0
    promoted: str = None
    versions: tuple = (2, 3)
    max_rows: int = None


def _part(modulus):
    return Kind(f"part{modulus}", "INT", f"CAST(k % {modulus} AS INT)", pa.int32(),
                lambda k, m=modulus: pa.array((k % m).astype(np.int32)))


def _list(k):
    lengths = k % 4
    offsets = np.zeros(len(k) + 1, dtype=np.int32)
    np.cumsum(lengths, out=offsets[1:])
    within = np.arange(offsets[-1], dtype=np.int64) - np.repeat(offsets[:-1], lengths)
    return pa.ListArray.from_arrays(pa.array(offsets), pa.array(np.repeat(k, lengths) + within))


def _map(k):
    items = np.empty(2 * len(k), dtype=np.int32)
    items[0::2], items[1::2] = k % 10, k % 100
    return pa.MapArray.from_arrays(pa.array(np.arange(len(k) + 1, dtype=np.int32) * 2),
                                   pa.array(["a", "b"] * len(k), pa.string()), pa.array(items))


def _without_sorted_flag(array):
    """Variants with the sorted-strings flag of each metadata dictionary cleared: a reader may
    encode a dictionary of one key either way (DuckDB clears it)."""
    metadata = [bytes([m[0] & ~0x10]) + m[1:] if m else m
                for m in array.field("metadata").to_pylist()]
    fields = [array.type.field(i) for i in range(array.type.num_fields)]
    children = [pa.array(metadata, pa.binary()) if f.name == "metadata" else array.field(f.name) for f in fields]
    return pa.StructArray.from_arrays(children, fields=fields, mask=array.is_null())


def _struct(k, with_z=None):
    arrays = [pa.array((k % 100).astype(np.int32)), _strings("y", k % 7)]
    fields = [pa.field("x", pa.int32()), pa.field("y", pa.string())]
    if with_z is not None:
        arrays.append(pa.array(k, mask=~with_z))
        fields.append(pa.field("z", pa.int64()))
    return pa.StructArray.from_arrays(arrays, fields=fields)


KINDS = {kind.name: kind for kind in [
    Kind("int", "INT", "CAST(k % 1000 AS INT)", pa.int32(), lambda k: pa.array((k % 1000).astype(np.int32)),
         null_modulus=11, promoted="long"),
    Kind("long", "BIGINT", "CAST(k % 1000 AS BIGINT)", pa.int64(), lambda k: pa.array(k % 1000), null_modulus=11),
    Kind("big", "BIGINT", "k * 7 + 3", pa.int64(), lambda k: pa.array(k * 7 + 3)),
    Kind("dbl", "DOUBLE", "k / 8.0D", pa.float64(), lambda k: pa.array(k / 8.0)),
    Kind("flt", "FLOAT", "CAST((k % 1024) / 4.0D AS FLOAT)", pa.float32(),
         lambda k: pa.array(((k % 1024) / 4.0).astype(np.float32)), promoted="flt_dbl"),
    Kind("flt_dbl", "DOUBLE", "CAST((k % 1024) / 4.0D AS DOUBLE)", pa.float64(),
         lambda k: pa.array((k % 1024) / 4.0)),
    Kind("dec", "DECIMAL(18,4)", "CAST(CAST(k % 100000000 AS DECIMAL(18,0)) / 10000 AS DECIMAL(18,4))",
         pa.decimal128(18, 4), lambda k: _decimal(k % 100000000, 18, 4), null_modulus=17, promoted="dec20"),
    Kind("dec20", "DECIMAL(20,4)", "CAST(CAST(k % 100000000 AS DECIMAL(18,0)) / 10000 AS DECIMAL(20,4))",
         pa.decimal128(20, 4), lambda k: _decimal(k % 100000000, 20, 4), null_modulus=17),
    Kind("str", "STRING", "concat('s', CAST(k % 100000 AS STRING))", pa.string(),
         lambda k: _strings("s", k % 100000), null_modulus=13),
    Kind("pad", "STRING", "lpad(CAST(k AS STRING), 48, '0')", pa.string(),
         lambda k: pc.utf8_lpad(pa.array(k).cast(pa.string()), 48, "0")),
    Kind("ts", "TIMESTAMP", f"timestamp_micros({TS_BASE} + (k % 500000) * 1000000)", pa.timestamp("us", "UTC"),
         lambda k: pa.array(TS_BASE + (k % 500000) * 1000000).cast(pa.timestamp("us", "UTC"))),
    Kind("ntz", "TIMESTAMP_NTZ", f"CAST(timestamp_micros({NTZ_BASE} + k * 1000) AS TIMESTAMP_NTZ)",
         pa.timestamp("us"), lambda k: pa.array(NTZ_BASE + k * 1000).cast(pa.timestamp("us")), null_modulus=19),
    Kind("date", "DATE", "date_add(DATE'2020-01-01', CAST(k % 3650 AS INT))", pa.date32(),
         lambda k: pa.array((EPOCH_2020 + k % 3650).astype(np.int32)).cast(pa.date32())),
    Kind("bin", "BINARY", "CAST(concat('b', CAST(k % 1000 AS STRING)) AS BINARY)", pa.binary(),
         lambda k: _strings("b", k % 1000).cast(pa.binary()), null_modulus=23),
    Kind("bool", "BOOLEAN", "k % 3 = 0", pa.bool_(), lambda k: pa.array(k % 3 == 0)),
    _part(4), _part(8),
    Kind("struct", "STRUCT<x: INT, y: STRING>",
         "named_struct('x', CAST(k % 100 AS INT), 'y', concat('y', CAST(k % 7 AS STRING)))",
         pa.struct([pa.field("x", pa.int32()), pa.field("y", pa.string())]), _struct, null_modulus=29),
    Kind("list", "ARRAY<BIGINT>", "slice(array(k, k + 1, k + 2), 1, CAST(k % 4 AS INT))", pa.list_(pa.int64()), _list),
    Kind("map", "MAP<STRING, INT>", "map('a', CAST(k % 10 AS INT), 'b', CAST(k % 100 AS INT))",
         pa.map_(pa.string(), pa.int32()), _map),
    Kind("variant", "VARIANT", """parse_json(concat('{"a":', CAST(k AS STRING), '}'))""",
         pa.struct([pa.field("value", pa.binary(), False), pa.field("metadata", pa.binary(), False)]), _variant,
         versions=(3,), max_rows=200_000),
]}

PARTITIONABLE = {"part4": ["{c}"], "part8": ["{c}"], "ts": ["days({c})"], "str": ["truncate(2, {c})"],
                 "int": ["truncate(250, {c})"], "date": ["years({c})"]}
SORTABLE = ("int", "long", "big", "dbl", "str", "ts", "date", "part4", "part8", "dec")


@dataclasses.dataclass(frozen=True)
class Column:
    """A column of a table: its name, its kind, and the stamp of the first statement after it was
    added. `z_since` is that stamp for the field z added to a struct, if it was."""

    name: str
    kind: str
    since: int = 0
    z_since: int = None

    @property
    def sql_type(self):
        return KINDS[self.kind].sql_type

    def sql(self, k, stamp=None):
        """The column's value as SQL over the key `k` of a row; with `stamp`, the SQL of the row's
        stamp, of a row written at any time (else of one written now)."""
        kind = KINDS[self.kind]
        text = kind.sql
        if self.z_since is not None:
            z = "k" if stamp is None else f"CASE WHEN {stamp} >= {self.z_since} THEN k END"
            text = text[:-1] + f", 'z', {z})"
        text = _substitute(text, k)
        if kind.null_modulus:
            return f"CASE WHEN {k} % {kind.null_modulus} = 0 THEN NULL ELSE {text} END"
        return text

    def arrow_type(self):
        kind = KINDS[self.kind]
        if self.z_since is not None:
            return pa.struct([*kind.arrow_type, pa.field("z", pa.int64())])
        return kind.arrow_type

    def expected(self, ids, stamps):
        """The column's values in the rows (ids, stamps), as an Arrow array of its type."""
        kind = KINDS[self.kind]
        k = keys(ids, stamps)
        if self.z_since is not None:
            values = _struct(k, with_z=stamps >= self.z_since)
        else:
            values = kind.values(k)
        null = stamps < self.since
        if kind.null_modulus:
            null = null | (k % kind.null_modulus == 0)
        if null.any():
            values = pc.if_else(pa.array(null), pa.nulls(len(k), values.type), values)
        return values


def _substitute(text, k):
    """`text` with the free variable k replaced: k stands alone, never inside a word or a string."""
    out, i, quoted = [], 0, False
    while i < len(text):
        c = text[i]
        if c == "'":
            quoted = not quoted
        if (c == "k" and not quoted and not (i and (text[i - 1].isalnum() or text[i - 1] == "_"))
                and not (i + 1 < len(text) and (text[i + 1].isalnum() or text[i + 1] == "_"))):
            out.append(k)
        else:
            out.append(c)
        i += 1
    return "".join(out)


@dataclasses.dataclass
class State:
    """The rows of one snapshot: the stamp of each id (ABSENT if it has no row) and the columns the
    snapshot was written with."""

    stamps: np.ndarray
    columns: tuple

    @property
    def rows(self):
        return int((self.stamps != ABSENT).sum())


class Mismatch(Exception):
    """A reader's rows differ from the model's."""


class Comparison:
    """Checks a stream of record batches against a state: every row the model has exactly once, no
    other row, and every column of every row equal to the model's value."""

    def __init__(self, stamps, columns, what):
        self.stamps, self.columns, self.what = stamps, columns, what
        self.seen = np.zeros(len(stamps), dtype=bool)
        self.rows = 0

    def fail(self, detail):
        raise Mismatch(f"{self.what}: {detail}")

    def feed(self, batch):
        names = ["id", "v", *[c.name for c in self.columns]]
        if batch.schema.names != names:
            self.fail(f"columns {batch.schema.names}, expected {names}")
        if batch.num_rows == 0:
            return
        for name in ("id", "v"):
            if batch.column(name).null_count:
                self.fail(f"null {name}")
        ids = batch.column("id").to_numpy(zero_copy_only=False).astype(np.int64)
        stamps = batch.column("v").to_numpy(zero_copy_only=False).astype(np.int64)
        outside = (ids < 0) | (ids >= len(self.stamps))
        if outside.any():
            self.fail(f"{int(outside.sum())} rows with ids the model never wrote, such as {ids[outside][:5].tolist()}")
        wrong = self.stamps[ids] != stamps
        if wrong.any():
            sample = [(int(i), int(s), int(self.stamps[i])) for i, s in zip(ids[wrong][:5], stamps[wrong][:5])]
            self.fail(f"{int(wrong.sum())} rows the model does not have, as (id, v, model's v or {ABSENT}): {sample}")
        again = self.seen[ids]
        if again.any():
            self.fail(f"{int(again.sum())} duplicate rows, such as ids {ids[again][:5].tolist()}")
        self.seen[ids] = True
        if int(self.seen.sum()) != self.rows + len(ids):
            unique, counts = np.unique(ids, return_counts=True)
            self.fail(f"duplicate rows in one batch, such as ids {unique[counts > 1][:5].tolist()}")
        self.rows += len(ids)
        for column in self.columns:
            self.compare(column, batch.column(column.name), ids, stamps)

    def compare(self, column, actual, ids, stamps):
        expected = column.expected(ids, stamps)
        try:
            if actual.type != expected.type:
                actual = actual.cast(expected.type)
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as error:
            self.fail(f"column {column.name} is {actual.type}, expected {expected.type}: {error}")
        if column.kind == "variant":
            actual, expected = _without_sorted_flag(actual), _without_sorted_flag(expected)
        if actual.equals(expected):
            return
        for row, (got, want) in enumerate(zip(actual.to_pylist(), expected.to_pylist())):
            if got != want and not (isinstance(got, float) and isinstance(want, float) and got != got and want != want):
                self.fail(f"column {column.name} of id {int(ids[row])} (v {int(stamps[row])}) is {got!r}, "
                          f"expected {want!r}")
        self.fail(f"column {column.name} differs from the model in validity or type details")

    def finish(self):
        missing = (self.stamps != ABSENT) & ~self.seen
        if missing.any():
            self.fail(f"{int(missing.sum())} rows of the model are missing, such as ids "
                      f"{np.flatnonzero(missing)[:5].tolist()}")
        return self.rows
