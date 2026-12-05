"""Tests of the fuzz's bodies: NDJSON and Arrow IPC hold what the model says the rows hold. Run
with pytest."""

import json
import os
import random
import sys

import numpy as np
import pyarrow as pa

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "maintenance"))

import body  # noqa: E402
import model  # noqa: E402

KINDS = ["int", "long", "big", "dbl", "flt", "dec", "str", "ts", "ntz", "date", "bin", "bool", "struct", "list",
         "map", "pad", "part4"]


def columns(blocks):
    out = [body.ByIdColumn(n, blocks) for n in ("client", "seq", "payload")]
    return out + [model.Column(f"c_{kind}", kind, since=3 if kind == "int" else 0) for kind in KINDS]


def test_payloads_reach_fifty_kilobytes_and_need_escapes():
    blocks = body.Blocks()
    lo = blocks.allocate(200, 1, 0, "huge")
    values = body.payload_values(np.arange(lo, lo + 200), np.full(200, body.CLASSES.index("huge")))
    assert max(len(v) for v in values) <= 50_000
    assert min(len(v) for v in values) >= 40_000
    assert all(c in values[0] for c in '"\\\n\t\x01\U0001d11e')


def test_ndjson_holds_the_model_values():
    blocks = body.Blocks()
    blocks.allocate(10, 0, 0, "tiny")
    lo = blocks.allocate(300, 4, 1000, "nullable")
    cols = columns(blocks)
    ids = np.arange(lo, lo + 300)
    for omit in (False, True):
        text = body.ndjson(cols, ids, 2, random.Random(omit), omit_nulls=omit, blank_lines=True).decode()
        rows = [json.loads(line) for line in text.split("\n") if line]
        assert len(rows) == 300
        expected = body.arrays(cols, ids, 2)
        names = ["id", "v", *[c.name for c in cols]]
        for name, array in zip(names, expected):
            values = array.to_pylist()
            for row, want in zip(rows, values):
                got = row.get(name)
                if want is None:
                    assert got is None
                elif name == "c_bin":
                    assert bytes.fromhex(got) == want
                elif name in ("c_ts", "c_ntz", "c_date", "c_dec", "c_map"):
                    assert got is not None
                else:
                    assert got == want, (name, got, want)
        assert all(row.get("c_int") is None for row in rows)


def test_arrow_stream_holds_the_model_values():
    blocks = body.Blocks()
    lo = blocks.allocate(1000, 2, 5, "small")
    cols = columns(blocks)
    ids = np.arange(lo, lo + 1000)
    data = body.arrow_stream(cols, ids, 7, random.Random(1))
    table = pa.ipc.open_stream(data).read_all()
    comparison = model.Comparison(np.full(lo + 1000, 7, dtype=np.int16), tuple(cols), "arrow")
    names = ["id", "v", *[c.name for c in cols]]
    comparison.feed(table.select(names).combine_chunks().to_batches()[0])
    assert comparison.finish() == 1000
