"""Tests of the fuzz's oracle: the comparison finds what it must, and the retention rules are
Iceberg's. Run with pytest."""

import types

import numpy as np
import pyarrow as pa
import pytest

import metadata as md
import model


def batch(ids, stamps, columns):
    ids, stamps = np.array(ids, dtype=np.int64), np.array(stamps, dtype=np.int64)
    arrays = [pa.array(ids), pa.array(stamps.astype(np.int32))] + [c.expected(ids, stamps) for c in columns]
    return pa.RecordBatch.from_arrays(arrays, names=["id", "v", *[c.name for c in columns]])


COLUMNS = tuple(model.Column(f"c_{kind}", kind) for kind in model.KINDS)


def test_every_kind_compares_equal_to_itself():
    stamps = np.array([3, 3, model.ABSENT, 7, 3], dtype=np.int16)
    comparison = model.Comparison(stamps, COLUMNS, "test")
    comparison.feed(batch([0, 1], [3, 3], COLUMNS))
    comparison.feed(batch([4, 3], [3, 7], COLUMNS))
    assert comparison.finish() == 4


@pytest.mark.parametrize("ids, stamps, message", [
    ([0, 1, 3], [3, 3, 7], "missing"),
    ([0, 1, 3, 4, 4], [3, 3, 7, 3, 3], "duplicate"),
    ([0, 1, 3, 4, 2], [3, 3, 7, 3, 3], "does not have"),
    ([0, 1, 3, 4], [3, 3, 3, 3], "does not have"),
    ([0, 1, 3, 9], [3, 3, 7, 3], "never wrote"),
])
def test_rows_that_differ_from_the_model_are_found(ids, stamps, message):
    comparison = model.Comparison(np.array([3, 3, model.ABSENT, 7, 3], dtype=np.int16), COLUMNS, "test")
    with pytest.raises(model.Mismatch, match=message):
        comparison.feed(batch(ids, stamps, COLUMNS))
        comparison.finish()


@pytest.mark.parametrize("column", COLUMNS, ids=lambda c: c.kind)
def test_a_wrong_value_in_any_column_is_found(column):
    stamps = np.full(40, 3, dtype=np.int16)
    good = batch(range(40), [3] * 40, COLUMNS)
    other = column.expected(np.arange(3, 43, dtype=np.int64), np.full(40, 4, dtype=np.int64))
    bad = good.set_column(good.schema.get_field_index(column.name), column.name, other)
    with pytest.raises(model.Mismatch, match=column.name):
        model.Comparison(stamps, COLUMNS, "test").feed(bad)


def test_a_variant_matches_whichever_way_its_dictionary_is_flagged():
    column = model.Column("c", "variant")
    good = batch(range(5), [3] * 5, (column,))
    variants = good.column(2)
    metadata = [bytes([m[0] & ~0x10]) + m[1:] for m in variants.field("metadata").to_pylist()]
    unflagged = pa.StructArray.from_arrays([variants.field("value"), pa.array(metadata, pa.binary())],
                                           fields=list(variants.type))
    comparison = model.Comparison(np.full(5, 3, dtype=np.int16), (column,), "test")
    comparison.feed(good.set_column(2, "c", unflagged))
    assert comparison.finish() == 5


def test_a_null_variant_may_hold_empty_children():
    column = model.Column("c", "variant", since=5)
    rows = batch(range(3), [3] * 3, (column,))
    empty = pa.array([b""] * 3, pa.binary())
    nulls = pa.StructArray.from_arrays([empty, empty], fields=list(rows.column(2).type), mask=pa.array([True] * 3))
    comparison = model.Comparison(np.full(3, 3, dtype=np.int16), (column,), "test")
    comparison.feed(rows.set_column(2, "c", nulls))
    assert comparison.finish() == 3


def test_a_deletion_vector_replaces_the_position_deletes_of_its_file(tmp_path):
    import pyarrow.parquet as pq

    def entry(content, path, records, sequence, referenced=None):
        return md.Entry(content, path, 0, (), records, 0, sequence, None, referenced, None, "m.avro")

    a, b = str(tmp_path / "a.parquet"), str(tmp_path / "b.parquet")
    deletes = str(tmp_path / "delete.parquet")
    pq.write_table(pa.table({"file_path": [a, a, b], "pos": [0, 1, 0]}), deletes)
    snapshot = types.SimpleNamespace(
        data=[entry(md.DATA, a, 10, 1), entry(md.DATA, b, 10, 1)],
        deletes=[entry(md.POSITION_DELETES, deletes, 3, 2),
                 entry(md.POSITION_DELETES, str(tmp_path / "dv.puffin"), 3, 3, referenced=a)])
    metadata = md.Metadata.__new__(md.Metadata)
    metadata.load = lambda _: snapshot
    # The vector of `a` holds its two earlier positions and one more; `b` keeps its one.
    assert metadata.deleted_positions(None) == 4


def test_a_column_is_null_in_rows_written_before_it():
    column = model.Column("c", "big", since=5)
    values = column.expected(np.array([1, 2]), np.array([4, 5]))
    assert values.to_pylist() == [None, (2 * 31 + 5 * 1009) * 7 + 3]
    struct = model.Column("s", "struct", 0, 5).expected(np.array([1, 2]), np.array([4, 5])).to_pylist()
    assert struct[0]["z"] is None and struct[1]["z"] == 2 * 31 + 5 * 1009


def test_sql_replaces_the_key_and_nothing_else():
    assert model.Column("c", "variant").sql("s.k") == """parse_json(concat('{"a":', CAST(s.k AS STRING), '}'))"""
    assert model.Column("c", "big").sql("s.k") == "s.k * 7 + 3"
    assert model.Column("c", "ts").sql("s.k").startswith("timestamp_micros(1600000000000000 + (s.k % 500000)")
    assert model.Column("c", "struct", 0, 2).sql("k").endswith("'z', k) END")


def table(snapshots, refs, properties=None):
    """Metadata of snapshots (id, parent, timestamp) and refs, as retained() reads it."""
    meta = types.SimpleNamespace(properties=properties or {}, refs=refs)
    meta.snapshots = {i: types.SimpleNamespace(id=i, parent=p, timestamp=t) for i, p, t in snapshots}
    meta.ancestors = lambda i: md.Metadata.ancestors(meta, i)
    return meta


CHAIN = [(1, None, 100), (2, 1, 200), (3, 2, 300), (4, 3, 400), (9, 2, 250)]
MAIN = {"main": {"snapshot-id": 4, "type": "branch"}}


def test_a_branch_keeps_its_newest_snapshots_and_the_young_ones():
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=1000)[0] == {4}
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=1000, retain_last=3)[0] == {4, 3, 2}
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=300)[0] == {4, 3}
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=250)[0] == {4, 3, 9}
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=0)[0] == {1, 2, 3, 4, 9}


def test_defaults_come_from_the_table_properties():
    properties = {"history.expire.max-snapshot-age-ms": "700", "history.expire.min-snapshots-to-keep": "2"}
    assert md.retained(table(CHAIN, MAIN, properties), 1000)[0] == {4, 3}
    assert md.retained(table(CHAIN, MAIN, properties), 900)[0] == {4, 3, 2, 9}


def test_tags_keep_their_snapshot_and_old_refs_are_dropped():
    refs = {**MAIN, "t": {"snapshot-id": 1, "type": "tag"}, "old": {"snapshot-id": 9, "type": "tag", "max-ref-age-ms": 10},
            "b": {"snapshot-id": 9, "type": "branch", "min-snapshots-to-keep": 2}}
    kept, names = md.retained(table(CHAIN, refs), 1000, older_than_ms=1000)
    assert kept == {4, 1, 9, 2} and names == {"main", "t", "b"}
    properties = {"history.expire.max-ref-age-ms": "5"}
    kept, names = md.retained(table(CHAIN, refs, properties), 1000, older_than_ms=1000)
    assert kept == {4} and names == {"main"}


def test_the_ancestors_of_a_tag_are_kept_only_while_young():
    snapshots = [*CHAIN, (10, 9, 350)]
    refs = {**MAIN, "t": {"snapshot-id": 10, "type": "tag"}}
    assert md.retained(table(snapshots, refs), 1000, older_than_ms=1000)[0] == {4, 10}
    assert md.retained(table(snapshots, refs), 1000, older_than_ms=250, retain_last=1)[0] == {4, 3, 10, 9}


def test_a_variant_takes_the_value_of_the_last_write():
    column = model.Column("c", "variant")
    one, other = (column.expected(np.array([5]), np.array([stamp])).to_pylist() for stamp in (1, 9))
    assert one != other


def test_listed_snapshots_expire_unless_a_ref_names_them():
    assert md.retained(table(CHAIN, MAIN), 1000, older_than_ms=0, snapshot_ids=[3, 9])[0] == {1, 2, 4}
    with pytest.raises(ValueError):
        md.retained(table(CHAIN, MAIN), 1000, older_than_ms=0, snapshot_ids=[4])
