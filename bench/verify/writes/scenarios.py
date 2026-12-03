"""The scenario matrix of the write suite.

A scenario names its per-copy tables ({t}, and {u} where a statement makes a second one),
Spark's setup of both copies and the steps each engine then runs on its own copy. Statements
are SQL with placeholders ({t}, {u}, {db}, the fixtures {src}, {more}, {types}, {location}) or
functions of (session, context) for DataFrame writers and procedures that need snapshot ids.

`xfail` marks a scenario expected to fail, with the reason; `known` marks single checks expected
to fail in it. KNOWN lists checks that fail across the matrix for one known reason; they are
reported apart and do not fail the suite.
"""

import dataclasses
import re

KNOWN = {}

# Properties an engine may leave unset: an unset one compares as its default.
DEFAULT_PROPERTIES = {"write.parquet.compression-codec": "zstd"}

BRANCH = "writes to branches and WAP are rejected (W3)"
PROCEDURE = "procedure not implemented (W4)"
MAINTENANCE = "table maintenance, which Lakeserve leaves to Spark or the catalog's table optimizers"


@dataclasses.dataclass
class Step:
    sql: object  # SQL text or a function (session, context) -> rows
    error: str = None  # Spark's error class the statement raises (a prefix), or "any"
    result: object = False  # compare the statement's rows (True, or a function selecting what to compare)
    label: str = ""
    write: bool = True  # the statement changes a table: read-your-writes follows


@dataclasses.dataclass
class Scenario:
    name: str
    steps: list
    setup: list = dataclasses.field(default_factory=list)
    tables: tuple = ("t",)
    compare: tuple = ("t",)
    reads: tuple = ("SELECT * FROM {t}",)
    conf: dict = dataclasses.field(default_factory=dict)
    xfail: object = None  # reason, or {mode: reason}
    known: dict = dataclasses.field(default_factory=dict)
    lineage: bool = False
    ryw: bool = True

    def __post_init__(self):
        self.steps = [s if isinstance(s, Step) else Step(s) for s in self.steps]

    @property
    def slug(self):
        return re.sub(r"[^a-z0-9]+", "_", self.name.lower()).strip("_")

    def expected_failure(self, mode):
        if isinstance(self.xfail, dict):
            return self.xfail.get(mode)
        return self.xfail


# Data.

BASE_COLUMNS = ("id BIGINT, cat STRING, d DATE, ts TIMESTAMP, amount DECIMAL(12, 2), name STRING, "
                "tags ARRAY<STRING>, info STRUCT<a: INT, b: STRING>")


def row(name="CASE id % 7 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN CONCAT('ünïcødé ✓ 日本 ', id) "
             "ELSE CONCAT('name-', id) END", amount="id * 1.25 - 100"):
    """The base columns of row `id`: nulls, empty strings and arrays and unicode included."""
    return f"""id, CASE WHEN id % 17 = 0 THEN NULL ELSE CONCAT('c', id % 5) END AS cat,
        DATE_ADD(DATE '2024-01-01', CAST(id % 40 AS INT)) AS d,
        TIMESTAMP_MICROS(1704067200000000 + id * 1203000123) AS ts,
        CAST({amount} AS DECIMAL(12, 2)) AS amount, {name} AS name,
        CASE id % 6 WHEN 0 THEN NULL WHEN 1 THEN CAST(ARRAY() AS ARRAY<STRING>)
          ELSE ARRAY(CONCAT('t', id % 3), 'x') END AS tags,
        CASE WHEN id % 9 = 0 THEN NULL ELSE NAMED_STRUCT('a', CAST(id AS INT),
          'b', CASE WHEN id % 4 = 0 THEN NULL ELSE CONCAT('b', id) END) END AS info"""


TYPES_COLUMNS = """id BIGINT, b BOOLEAN, i8 TINYINT, i16 SMALLINT, i INT, l BIGINT, f FLOAT, dbl DOUBLE,
    d1 DECIMAL(1, 0), d9 DECIMAL(9, 4), d18 DECIMAL(18, 9), d38 DECIMAL(38, 10), dt DATE,
    ts TIMESTAMP, tsn TIMESTAMP_NTZ, s STRING, bin BINARY, arr ARRAY<INT>,
    arr_s ARRAY<STRUCT<x: INT, y: STRING>>, m MAP<STRING, INT>, m2 MAP<INT, ARRAY<STRING>>,
    st STRUCT<a: INT, b: STRUCT<c: STRING, d: ARRAY<DOUBLE>>>"""

TYPES_ROWS = """(1, true, CAST(127 AS TINYINT), CAST(32767 AS SMALLINT), 2147483647, 9223372036854775807,
      CAST(1.5 AS FLOAT), 1.0E300, 9, 12345.6789, 123456789.123456789,
      CAST('1234567890123456789012345678.0123456789' AS DECIMAL(38, 10)), DATE '2024-02-29',
      TIMESTAMP '2024-03-10 02:30:00.123456', TIMESTAMP_NTZ '2024-03-10 02:30:00.654321',
      'ünïcødé ✓ 日本 🚀', X'00FF10', ARRAY(1, NULL, 3), ARRAY(NAMED_STRUCT('x', 1, 'y', 'a'), NULL),
      MAP('k', 1, 'é', NULL), MAP(1, ARRAY('a'), 2, ARRAY()),
      NAMED_STRUCT('a', 1, 'b', NAMED_STRUCT('c', 'x', 'd', ARRAY(1.5D, NULL)))),
    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
      NULL, NULL, NULL, NULL, NULL),
    (3, false, CAST(-128 AS TINYINT), CAST(-32768 AS SMALLINT), CAST('-2147483648' AS INT),
      CAST('-9223372036854775808' AS BIGINT), CAST('NaN' AS FLOAT), CAST('-Infinity' AS DOUBLE), -9,
      -99999.9999, -999999999.999999999,
      CAST('-9999999999999999999999999999.9999999999' AS DECIMAL(38, 10)), DATE '1900-01-01',
      TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP_NTZ '1970-01-01 00:00:00', '', X'',
      CAST(ARRAY() AS ARRAY<INT>), CAST(ARRAY() AS ARRAY<STRUCT<x: INT, y: STRING>>),
      CAST(MAP() AS MAP<STRING, INT>), CAST(MAP() AS MAP<INT, ARRAY<STRING>>),
      NAMED_STRUCT('a', NULL, 'b', NULL)),
    (4, true, CAST(0 AS TINYINT), CAST(0 AS SMALLINT), 0, 0, CAST('Infinity' AS FLOAT), -0.0D, 0, 0, 0,
      0, DATE '9999-12-31', TIMESTAMP '9999-12-31 23:59:59.999999',
      TIMESTAMP_NTZ '0001-01-01 00:00:00', REPEAT('long ✓ ', 2000), UNHEX(REPEAT('AB', 3000)),
      ARRAY(NULL), ARRAY(NAMED_STRUCT('x', NULL, 'y', NULL)), MAP('', 0), MAP(0, ARRAY(NULL, '')),
      NAMED_STRUCT('a', 0, 'b', NAMED_STRUCT('c', NULL, 'd', CAST(ARRAY() AS ARRAY<DOUBLE>))))"""

MORE_ROW = row(name="CONCAT('more-', id)", amount="id * 1.25 - 99")
FIXTURES = {
    "src": [f"CREATE TABLE {{f}} ({BASE_COLUMNS}) USING iceberg",
            f"INSERT INTO {{f}} SELECT {row()} FROM range(0, 300, 1, 1)"],
    "more": [f"CREATE TABLE {{f}} ({BASE_COLUMNS}) USING iceberg",
             f"INSERT INTO {{f}} SELECT {MORE_ROW} FROM range(250, 400, 1, 1)"],
    "types": [f"CREATE TABLE {{f}} ({TYPES_COLUMNS}) USING iceberg",
              f"INSERT INTO {{f}} VALUES {TYPES_ROWS}"],
}

COW = {"write.delete.mode": "copy-on-write", "write.update.mode": "copy-on-write",
       "write.merge.mode": "copy-on-write"}
MOR = {"write.delete.mode": "merge-on-read", "write.update.mode": "merge-on-read",
       "write.merge.mode": "merge-on-read"}


def table(columns=BASE_COLUMNS, partition="", version=2, properties=None, name="{t}"):
    props = {"format-version": str(version), **(properties or {})}
    text = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
    return (f"CREATE TABLE {name} ({columns}) USING iceberg"
            + (f" PARTITIONED BY ({partition})" if partition else "") + f" TBLPROPERTIES ({text})")


def base(partition="", version=2, properties=None, rows="id < 280"):
    """The base table, filled by Spark with rows of {src}."""
    return [table(partition=partition, version=version, properties=properties),
            f"INSERT INTO {{t}} SELECT * FROM {{src}} WHERE {rows}"]


ALL = []


def add(*scenarios):
    ALL.extend(scenarios)


# INSERT

for layout, partition in [("unpartitioned", ""), ("identity", "cat"), ("days", "days(ts)"),
                          ("hours", "hours(ts)"), ("months", "months(d)"), ("years", "years(d)"),
                          ("identity-date", "d"), ("bucket-long", "bucket(4, id)"),
                          ("bucket-string", "bucket(3, name)"), ("bucket-date", "bucket(5, d)"),
                          ("bucket-decimal", "bucket(3, amount)"), ("truncate-string", "truncate(2, name)"),
                          ("truncate-long", "truncate(10, id)"), ("truncate-decimal", "truncate(50, amount)"),
                          ("multi", "cat, bucket(2, id)"), ("nested-identity", "info.a")]:
    add(Scenario(f"insert/select/{layout}", setup=[table(partition=partition)],
                 steps=["INSERT INTO {t} SELECT * FROM {src}"]))

# Partition fields whose sources are inside a struct.
NESTED_COLUMNS = "id BIGINT, cat STRING, info STRUCT<a: INT, b: STRING, t: TIMESTAMP, d: DATE, n: DECIMAL(12, 2)>"
NESTED_ROW = ("id, cat, IF(info IS NULL, NULL, NAMED_STRUCT('a', info.a, 'b', info.b, 't', ts, 'd', d, "
              "'n', amount)) AS info")
NESTED_READS = ("SELECT * FROM {t}", "SELECT * FROM {t} WHERE info.a < 100",
                "SELECT * FROM {t} WHERE info.t >= TIMESTAMP '2024-01-02 00:00:00'",
                "SELECT partition, SUM(record_count) FROM {t}.files GROUP BY partition")
for layout, partition in [("identity", "info.a"), ("bucket", "bucket(4, info.b)"),
                          ("truncate", "truncate(2, info.b)"), ("truncate-decimal", "truncate(50, info.n)"),
                          ("years", "years(info.d)"), ("months", "months(info.t)"), ("days", "days(info.t)"),
                          ("hours", "hours(info.t)"), ("multi", "cat, info.a, bucket(3, info.b)")]:
    add(Scenario(f"nested-partition/insert-{layout}", setup=[table(NESTED_COLUMNS, partition)],
                 steps=[f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{src}}"], reads=NESTED_READS))
NESTED = [table(NESTED_COLUMNS, "days(info.t), bucket(2, info.a)", 2, MOR),
          f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{src}} WHERE id < 280"]
add(
    Scenario("nested-partition/delete-mor", setup=NESTED, reads=NESTED_READS,
             steps=["DELETE FROM {t} WHERE info.a % 3 = 0", "DELETE FROM {t} WHERE info.b LIKE 'b1%'"]),
    Scenario("nested-partition/update-cow", setup=[table(NESTED_COLUMNS, "truncate(2, info.b)", 2, COW),
                                                   f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{src}}"],
             reads=NESTED_READS, steps=["UPDATE {t} SET cat = 'u' WHERE info.a % 4 = 1"]),
    Scenario("nested-partition/merge-v3", setup=[table(NESTED_COLUMNS, "info.a", 3, MOR),
                                                 f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{src}} WHERE id < 280"],
             reads=NESTED_READS, lineage=True,
             steps=[f"MERGE INTO {{t}} t USING (SELECT {NESTED_ROW} FROM {{more}}) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("nested-partition/overwrite-dynamic", setup=NESTED, reads=NESTED_READS, conf={
        "spark.sql.sources.partitionOverwriteMode": "dynamic"},
        steps=[f"INSERT OVERWRITE {{t}} SELECT {NESTED_ROW} FROM {{more}} WHERE id < 300"]),
    Scenario("nested-partition/add-field", setup=[table(NESTED_COLUMNS, "cat"),
                                                  f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{src}} WHERE id < 280"],
             reads=NESTED_READS, steps=["ALTER TABLE {t} ADD PARTITION FIELD months(info.t)",
                                        f"INSERT INTO {{t}} SELECT {NESTED_ROW} FROM {{more}} WHERE id >= 280"]),
)
add(
    Scenario("insert/select/v3", setup=[table(partition="cat", version=3)],
             steps=["INSERT INTO {t} SELECT * FROM {src}"], lineage=True),
    Scenario("insert/values", setup=[table(partition="cat")], steps=["""INSERT INTO {t} VALUES
        (1, 'a', DATE '2024-01-01', TIMESTAMP '2024-01-01 10:00:00', 1.25, 'ünïcødé ✓', ARRAY('x', NULL),
         NAMED_STRUCT('a', 1, 'b', 'q')),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (3, '', DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59.999999', -0.01, '',
         CAST(ARRAY() AS ARRAY<STRING>), NAMED_STRUCT('a', NULL, 'b', NULL))"""]),
    Scenario("insert/by-name", setup=base("cat"),
             steps=["INSERT INTO {t} BY NAME SELECT info, tags, name, amount, ts, d, cat, id + 1000 AS id "
                    "FROM {more}"]),
    Scenario("insert/column-list", setup=base("cat"),
             steps=["INSERT INTO {t} (id, cat, name) SELECT id + 1000, cat, name FROM {more}"]),
    Scenario("insert/column-list-reordered", setup=base("cat"),
             steps=["INSERT INTO {t} (name, info, id, tags, cat, amount, ts, d) "
                    "SELECT name, info, id + 1000, tags, cat, amount, ts, d FROM {more}"]),
    # Spark fills the columns a write by name omits, and matches nested fields by name.
    Scenario("insert/by-name-omitted-columns", setup=base("cat"),
             steps=["INSERT INTO {t} BY NAME SELECT NAMED_STRUCT('b', name, 'a', CAST(id AS INT)) AS info, "
                    "id + 1000 AS id, cat FROM {more}"]),
    # A column list matches nested fields by position.
    Scenario("insert/column-list-nested", setup=base("cat"),
             steps=["INSERT INTO {t} (info, id, cat) SELECT NAMED_STRUCT('x', CAST(id AS INT), 'y', name), "
                    "id + 1000, cat FROM {more}"]),
    Scenario("insert/from-itself", setup=base("cat"),
             steps=["INSERT INTO {t} SELECT id + 1000, cat, d, ts, amount, name, tags, info FROM {t} "
                    "WHERE id % 3 = 0"]),
    Scenario("insert/select-star-and-more", setup=[table(BASE_COLUMNS + ", extra INT")],
             steps=["INSERT INTO {t} SELECT *, CAST(id AS INT) FROM {more}"]),
    Scenario("insert/empty", setup=base("cat"), steps=["INSERT INTO {t} SELECT * FROM {src} WHERE id < 0"]),
    Scenario("insert/twice", setup=base("cat"),
             steps=["INSERT INTO {t} SELECT * FROM {more} WHERE id < 300",
                    "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 300"]),
    Scenario("insert/store-assignment", setup=[table()],
             steps=["INSERT INTO {t} (id, amount, name, cat) VALUES (1, 2.345, 12, 1.0E10), "
                    "(CAST(7 AS INT), CAST(-1 AS TINYINT), 1.5, 2)"]),
    Scenario("insert/sorted-table", setup=base("cat") + ["ALTER TABLE {t} WRITE ORDERED BY id DESC NULLS LAST"],
             steps=["INSERT INTO {t} SELECT * FROM {more}"]),
    Scenario("insert/static-partition", setup=base("cat"),
             steps=["INSERT INTO {t} PARTITION (cat = 'c9') SELECT id + 1000, d, ts, amount, name, tags, info "
                    "FROM {more}"]),
    Scenario("insert/small-files", setup=[table(partition="cat", properties={
        "write.target-file-size-bytes": "2048", "write.parquet.row-group-size-bytes": "1024",
        "write.parquet.compression-codec": "snappy"})], steps=["INSERT INTO {t} SELECT * FROM {src}"]),
    # Without adaptive compression every data column keeps the table's codec, as in Spark.
    Scenario("insert/codec-not-adaptive", setup=[table(partition="cat", properties={
        "write.parquet.adaptive-compression.enabled": "false"})], steps=["INSERT INTO {t} SELECT * FROM {src}"]),
)

# INSERT OVERWRITE, REPLACE WHERE

DYNAMIC = {"spark.sql.sources.partitionOverwriteMode": "dynamic"}
add(
    Scenario("overwrite/static-unpartitioned", setup=base(),
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more}"]),
    Scenario("overwrite/static-partitioned", setup=base("cat"),
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE cat = 'c1'"]),
    Scenario("overwrite/static-partition-clause", setup=base("cat"),
             steps=["INSERT OVERWRITE {t} PARTITION (cat = 'c1') SELECT id, d, ts, amount, name, tags, info "
                    "FROM {more}"]),
    Scenario("overwrite/dynamic-identity", setup=base("cat"), conf=DYNAMIC,
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE cat IN ('c1', 'c2') OR cat IS NULL"]),
    Scenario("overwrite/dynamic-days", setup=base("days(ts)"), conf=DYNAMIC,
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE id < 300"]),
    Scenario("overwrite/dynamic-bucket", setup=base("bucket(4, id)"), conf=DYNAMIC,
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE id % 4 = 0"]),
    Scenario("overwrite/dynamic-unpartitioned", setup=base(), conf=DYNAMIC,
             steps=["INSERT OVERWRITE {t} SELECT * FROM {more}"]),
    Scenario("overwrite/v3-mor", setup=base("cat", 3, MOR) + ["DELETE FROM {t} WHERE id % 10 = 0"],
             conf=DYNAMIC, steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE cat = 'c3'"], lineage=True),
    Scenario("overwrite/v2-mor", setup=base("cat", 2, MOR) + ["DELETE FROM {t} WHERE id % 10 = 0",
                                                              "UPDATE {t} SET name = 'u' WHERE id % 7 = 3"],
             conf=DYNAMIC, steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE cat IN ('c3', 'c4')"]),
    Scenario("overwrite/v2-mor-partition-deletes", setup=base("cat", 2, {
        **MOR, "write.delete.granularity": "partition"}) + ["DELETE FROM {t} WHERE id % 10 = 0"],
             conf=DYNAMIC, steps=["INSERT OVERWRITE {t} SELECT * FROM {more} WHERE cat = 'c3'"]),
    Scenario("overwrite/unpartitioned-mor", setup=base("", 3, MOR) + ["DELETE FROM {t} WHERE id % 10 = 0"],
             conf=DYNAMIC, steps=["INSERT OVERWRITE {t} SELECT * FROM {more}"], lineage=True),
    Scenario("replace-where/identity", setup=base("cat"),
             steps=["INSERT INTO {t} REPLACE WHERE cat = 'c1' SELECT * FROM {more} WHERE cat = 'c1'"]),
    Scenario("replace-where/days", setup=base("days(ts)"),
             steps=["INSERT INTO {t} REPLACE WHERE ts >= TIMESTAMP '2024-01-02' AND ts < TIMESTAMP '2024-01-03' "
                    "SELECT * FROM {src} WHERE ts >= TIMESTAMP '2024-01-02' AND ts < TIMESTAMP '2024-01-03' "
                    "AND id % 2 = 0"],
             xfail="predicate overwrite accepts only identity partition columns (W3)"),
    Scenario("replace-where/not-aligned", setup=base("cat"),
             steps=[Step("INSERT INTO {t} REPLACE WHERE id < 50 SELECT * FROM {more} WHERE id < 260",
                         error="any")]),
)

# DELETE, UPDATE, MERGE in each mode, format version and layout

DELETE = "DELETE FROM {t} WHERE id % 7 = 3 OR name = ''"
UPDATE = ("UPDATE {t} SET amount = amount + 1, name = CONCAT(COALESCE(name, 'null'), '-u'), "
          "info = NAMED_STRUCT('a', 0, 'b', 'upd') WHERE id % 5 = 1")
MERGE = """MERGE INTO {t} AS t USING {more} AS s ON t.id = s.id
    WHEN MATCHED AND s.id % 3 = 0 THEN DELETE
    WHEN MATCHED THEN UPDATE SET t.amount = s.amount, t.name = s.name
    WHEN NOT MATCHED AND s.id % 4 <> 1 THEN INSERT *
    WHEN NOT MATCHED BY SOURCE AND t.id < 20 THEN DELETE
    WHEN NOT MATCHED BY SOURCE AND t.id >= 270 THEN UPDATE SET t.name = 'orphan'"""
for op, statement in [("delete", DELETE), ("update", UPDATE), ("merge", MERGE)]:
    for mode, properties in [("cow", COW), ("mor", MOR)]:
        for version in (2, 3):
            for layout, partition in [("unpartitioned", ""), ("identity", "cat")]:
                add(Scenario(f"{op}/{mode}-v{version}/{layout}", setup=base(partition, version, properties),
                             steps=[statement], lineage=version == 3))
    for layout, partition in [("days", "days(ts)"), ("bucket", "bucket(4, id)")]:
        add(Scenario(f"{op}/mor-v3/{layout}", setup=base(partition, 3, MOR), steps=[statement], lineage=True))

add(
    Scenario("delete/whole-partitions", setup=base("cat"), steps=["DELETE FROM {t} WHERE cat = 'c1' OR cat IS NULL"]),
    Scenario("delete/whole-partitions-mor", setup=base("cat", 2, MOR), steps=["DELETE FROM {t} WHERE cat = 'c1'"]),
    Scenario("delete/no-match", setup=base("cat"), steps=["DELETE FROM {t} WHERE id < 0"]),
    Scenario("delete/all", setup=base("cat", 2, MOR), steps=["DELETE FROM {t}"]),
    Scenario("delete/subquery", setup=base("cat", 3, MOR),
             steps=["DELETE FROM {t} WHERE id IN (SELECT id FROM {more} WHERE id % 2 = 0)"], lineage=True),
    Scenario("delete/after-spark-deletes-v2", setup=base("cat", 2, MOR) + ["DELETE FROM {t} WHERE id % 4 = 0"],
             steps=["DELETE FROM {t} WHERE id % 3 = 0"]),
    Scenario("delete/after-spark-deletes-v3", setup=base("cat", 3, MOR) + ["DELETE FROM {t} WHERE id % 4 = 0"],
             steps=["DELETE FROM {t} WHERE id % 3 = 0"], lineage=True),
    Scenario("delete/file-granularity", setup=base("cat", 2, {**MOR, "write.delete.granularity": "file"}),
             steps=["DELETE FROM {t} WHERE id % 3 = 0"]),
    Scenario("delete/twice", setup=base("cat", 3, MOR),
             steps=["DELETE FROM {t} WHERE id % 3 = 0", "DELETE FROM {t} WHERE id % 5 = 0"]),
    Scenario("update/nested-field", setup=base("cat", 2, COW),
             steps=["UPDATE {t} SET info.b = 'upd', tags = ARRAY('u') WHERE id % 5 = 0"]),
    Scenario("update/list-constant-cow", setup=base("", 2, COW),
             steps=["UPDATE {t} SET tags = ARRAY('a', 'b') WHERE id % 4 = 1"]),
    Scenario("update/partition-column", setup=base("cat", 3, MOR),
             steps=["UPDATE {t} SET cat = 'moved' WHERE id % 4 = 0"], lineage=True),
    Scenario("update/all-rows", setup=base("cat", 2, COW), steps=["UPDATE {t} SET amount = amount * 2"]),
    Scenario("update/after-spark-deletes-v3", setup=base("cat", 3, MOR) + ["DELETE FROM {t} WHERE id % 4 = 0"],
             steps=["UPDATE {t} SET name = 'u' WHERE id % 3 = 0"], lineage=True),
    Scenario("merge/insert-only", setup=base("cat"),
             steps=["MERGE INTO {t} t USING {more} s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("merge/update-star", setup=base("cat", 3, MOR),
             steps=["MERGE INTO {t} t USING {more} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * "
                    "WHEN NOT MATCHED THEN INSERT *"], lineage=True),
    Scenario("merge/delete-only", setup=base("cat", 2, MOR),
             steps=["MERGE INTO {t} t USING {more} s ON t.id = s.id WHEN MATCHED THEN DELETE"]),
    Scenario("merge/not-matched-by-source", setup=base("", 2, COW),
             steps=["MERGE INTO {t} t USING (SELECT * FROM {more} WHERE id < 270) s ON t.id = s.id "
                    "WHEN NOT MATCHED BY SOURCE AND t.id % 2 = 0 THEN DELETE "
                    "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.name = 'gone'"]),
    Scenario("merge/source-is-target", setup=base("cat", 2, MOR),
             steps=["MERGE INTO {t} t USING (SELECT * FROM {t} WHERE id < 100) s ON t.id = s.id + 1 "
                    "WHEN MATCHED THEN UPDATE SET t.name = s.name"]),
    Scenario("merge/schema-evolution", setup=base("cat"),
             steps=["MERGE WITH SCHEMA EVOLUTION INTO {t} t USING "
                    "(SELECT *, CAST(id AS STRING) AS extra FROM {more}) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("merge/schema-evolution-widen", setup=base("cat", 2, MOR),
             steps=["MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT id, cat, d, ts, "
                    "CAST(amount AS DECIMAL(14, 2)) AS amount, name, tags, IF(info IS NULL, NULL, "
                    "NAMED_STRUCT('a', CAST(info.a AS BIGINT), 'b', info.b, 'c', id / 2)) AS info, "
                    "CAST(id AS INT) AS n FROM {more}) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("merge/schema-evolution-v3", setup=base("cat", 3, COW), lineage=True,
             steps=["MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT id, name, id * 2 AS extra "
                    "FROM {more}) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("merge/schema-evolution-empty", setup=base("cat", 3, COW), lineage=True,
             steps=["MERGE WITH SCHEMA EVOLUTION INTO {t} t USING "
                    "(SELECT *, CAST(id AS STRING) AS extra FROM {more} WHERE false) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]),
    Scenario("merge/schema-evolution-narrowing", setup=base("cat"), steps=[
        Step("MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT id, CAST(id AS INT) AS id2, "
             "CAST(amount AS DECIMAL(10, 2)) AS amount FROM {more}) s ON t.id = s.id "
             "WHEN MATCHED THEN UPDATE SET *", error="any"),
        Step("MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT id, CAST(id AS STRING) AS d FROM {more}) s "
             "ON t.id = s.id WHEN MATCHED THEN UPDATE SET *", error="any")]),
    Scenario("merge/insert-values-cow-v3", setup=base("cat", 3, COW),
             steps=["MERGE INTO {t} t USING (SELECT 5L AS id, 'zz' AS name) s ON t.id = s.id "
                    "WHEN MATCHED THEN UPDATE SET t.name = s.name"], lineage=True),
)

# TRUNCATE

add(
    Scenario("truncate/unpartitioned", setup=base(), steps=["TRUNCATE TABLE {t}"]),
    Scenario("truncate/partitioned", setup=base("cat"), steps=["TRUNCATE TABLE {t}"]),
    Scenario("truncate/v3-with-deletes", setup=base("cat", 3, MOR) + ["DELETE FROM {t} WHERE id % 4 = 0"],
             steps=["TRUNCATE TABLE {t}"]),
)

# CREATE TABLE, CTAS, CREATE OR REPLACE / RTAS


def created(name, partition="", version=2, properties=None, columns=BASE_COLUMNS, xfail=None, **kw):
    """A CREATE TABLE both engines run, then an INSERT into the new table."""
    return Scenario(name, steps=[table(columns, partition, version, properties),
                                 "INSERT INTO {t} SELECT * FROM {src}"], xfail=xfail, **kw)


for layout, partition in [("unpartitioned", ""), ("identity", "cat"), ("years", "years(d)"),
                          ("months", "months(d)"), ("days", "days(ts)"), ("hours", "hours(ts)"),
                          ("bucket", "bucket(8, id)"), ("truncate", "truncate(3, name)"),
                          ("multi", "cat, days(ts), bucket(4, id)")]:
    add(created(f"create/{layout}", partition))
add(
    created("create/v3", "cat", 3, lineage=True),
    created("create/properties", "cat", 2, {"write.target-file-size-bytes": "1048576",
                                             "write.parquet.compression-codec": "snappy", "owner.note": "a b"}),
    Scenario("create/not-null-comments", steps=[
        "CREATE TABLE {t} (id BIGINT NOT NULL COMMENT 'key', name STRING COMMENT 'ünïcødé', "
        "info STRUCT<a: INT NOT NULL, b: STRING>) USING iceberg COMMENT 'a table' TBLPROPERTIES ('format-version' = '2')",
        "INSERT INTO {t} SELECT id, name, NAMED_STRUCT('a', CAST(id AS INT), 'b', name) FROM {src}"]),
    Scenario("create/location", steps=[
        f"CREATE TABLE {{t}} ({BASE_COLUMNS}) USING iceberg LOCATION '{{location}}'",
        "INSERT INTO {t} SELECT * FROM {src}"]),
    Scenario("create/all-types", steps=[table(TYPES_COLUMNS), "INSERT INTO {t} SELECT * FROM {types}"]),
    Scenario("create/if-not-exists-existing", setup=base("cat"),
             steps=[f"CREATE TABLE IF NOT EXISTS {{t}} (id BIGINT) USING iceberg"]),
    Scenario("create/existing", setup=base("cat"),
             steps=[Step("CREATE TABLE {t} (id BIGINT) USING iceberg", error="TABLE_OR_VIEW_ALREADY_EXISTS")]),
    Scenario("ctas/plain", steps=["CREATE TABLE {t} USING iceberg AS SELECT * FROM {src}"]),
    Scenario("ctas/partitioned", steps=["CREATE TABLE {t} USING iceberg PARTITIONED BY (cat, bucket(4, id)) "
                                        "TBLPROPERTIES ('format-version' = '3') AS SELECT * FROM {src}"], lineage=True),
    Scenario("ctas/no-using", steps=["CREATE TABLE {t} AS SELECT * FROM {src}"]),
    Scenario("ctas/aggregate", steps=["CREATE TABLE {t} USING iceberg AS SELECT cat, COUNT(*) AS n, "
                                      "SUM(amount) AS total, MIN(ts) AS first, COLLECT_LIST(id) AS ids "
                                      "FROM {src} GROUP BY cat"],
             reads=("SELECT cat, n, total, first, ARRAY_SORT(ids) FROM {t}",)),
    Scenario("ctas/types", steps=["CREATE TABLE {t} USING iceberg AS SELECT * FROM {types}"]),
    Scenario("ctas/existing", setup=base("cat"),
             steps=[Step("CREATE TABLE {t} USING iceberg AS SELECT * FROM {more}",
                         error="TABLE_OR_VIEW_ALREADY_EXISTS")]),
    Scenario("ctas/if-not-exists-existing", setup=base("cat"),
             steps=["CREATE TABLE IF NOT EXISTS {t} USING iceberg AS SELECT * FROM {more}"]),
    Scenario("rtas/create-or-replace-existing", setup=base("cat"),
             steps=["CREATE OR REPLACE TABLE {t} USING iceberg PARTITIONED BY (bucket(4, id)) "
                    "AS SELECT id, name, amount FROM {more}"]),
    Scenario("rtas/create-or-replace-missing",
             steps=["CREATE OR REPLACE TABLE {t} USING iceberg AS SELECT * FROM {src}"]),
    Scenario("rtas/replace", setup=base("cat", 3, MOR) + ["DELETE FROM {t} WHERE id % 3 = 0"],
             steps=["REPLACE TABLE {t} USING iceberg TBLPROPERTIES ('format-version' = '3') "
                    "AS SELECT id, cat, name FROM {more}"]),
    Scenario("rtas/replace-missing",
             steps=[Step("REPLACE TABLE {t} USING iceberg AS SELECT * FROM {src}", error="TABLE_OR_VIEW_NOT_FOUND")]),
    Scenario("rtas/create-or-replace-schema", setup=base("cat"),
             steps=["CREATE OR REPLACE TABLE {t} (id BIGINT, x STRING) USING iceberg PARTITIONED BY (x)",
                    "INSERT INTO {t} SELECT id, name FROM {src}"]),
)

# INSERT by position from query shapes whose output columns are named or ordered unlike the
# target's. The target mixes upper- and lower-case names, and every column has the same type, so a
# column written to the wrong place shows only in the contents.
POSITIONAL_COLUMNS = "Grp BIGINT, n BIGINT, Total BIGINT, top BIGINT, Extra BIGINT"
POSITIONAL = {
    "group-by": "SELECT id % 7 AS top, count(*) AS Grp, sum(id) AS n, max(id), min(id) AS Total FROM {src} "
                "GROUP BY id % 7",
    "group-by-keys-last": "SELECT count(*), sum(id), max(id), id % 7, id % 3 FROM {src} GROUP BY id % 7, id % 3",
    "order-by": "SELECT id * 5 AS Grp, id AS top, id * 2, id * 3 AS n, id * 4 FROM {src} ORDER BY id DESC",
    "window": "SELECT id, CAST(row_number() OVER (PARTITION BY cat ORDER BY id) AS BIGINT) AS Total, "
              "sum(id) OVER (PARTITION BY cat) AS Grp, id * 3, count(*) OVER (PARTITION BY cat) AS n FROM {src}",
    "union": "SELECT id AS Extra, id + 1 AS top, id + 2, id + 3, id + 4 AS Grp FROM {src} WHERE id < 50 "
             "UNION ALL SELECT id, id - 1, id - 2, id - 3, id - 4 FROM {more}",
    "subquery": "SELECT a, b, c, d, e FROM (SELECT id AS e, id * 2 AS d, id * 3 AS c, id * 4 AS b, id * 5 AS a "
                "FROM {src}) s WHERE a > 10",
    "join": "SELECT m.id * 2 AS n, s.id AS Total, s.id + m.id, s.id * 2 AS Grp, m.id FROM {src} s "
            "JOIN {more} m ON s.id = m.id",
}
for shape, query in POSITIONAL.items():
    add(Scenario(f"insert/positional/{shape}", setup=[table(POSITIONAL_COLUMNS)],
                 steps=[f"INSERT INTO {{t}} {query}"]))
add(
    Scenario("insert/positional/group-by-lower-case", setup=[table(POSITIONAL_COLUMNS.lower())],
             steps=[f"INSERT INTO {{t}} {POSITIONAL['group-by']}"]),
    Scenario("insert/mixed-case/partitioned", setup=[table(POSITIONAL_COLUMNS, "bucket(3, Grp), truncate(400, Extra)")],
             steps=[f"INSERT INTO {{t}} {POSITIONAL['order-by']}"]),
    Scenario("insert/mixed-case/sorted", setup=[table(POSITIONAL_COLUMNS),
                                                "ALTER TABLE {t} WRITE ORDERED BY Total DESC, Grp"],
             steps=[f"INSERT INTO {{t}} {POSITIONAL['order-by']}"]),
)


# ALTER TABLE

PROMO_COLUMNS = "id BIGINT, i INT, f FLOAT, dec DECIMAL(10, 2), d DATE, s STRING"
PROMO = [table(PROMO_COLUMNS, "bucket(2, i)"),
         "INSERT INTO {t} SELECT id, CAST(id AS INT), CAST(id / 3 AS FLOAT), CAST(id / 7 AS DECIMAL(10, 2)), "
         "DATE_ADD(DATE '2024-01-01', CAST(id AS INT)), CAST(id AS STRING) FROM {src}"]
PROMO_V3 = [table(PROMO_COLUMNS, "bucket(2, i), days(d)", 3), PROMO[1]]
NOT_NULL = [table("id BIGINT NOT NULL, cat STRING, name STRING", "cat"),
            "INSERT INTO {t} SELECT id, cat, name FROM {src}"]
add(
    Scenario("alter/add-column", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD COLUMN extra INT COMMENT 'added'",
        "INSERT INTO {t} SELECT id, cat, d, ts, amount, name, tags, info, CAST(id AS INT) FROM {more} "
        "WHERE id >= 280"]),
    Scenario("alter/add-column-first", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD COLUMN first_col STRING FIRST",
        "INSERT INTO {t} SELECT CONCAT('f', id), * FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-column-after", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD COLUMN mid DOUBLE AFTER cat",
        "INSERT INTO {t} BY NAME SELECT *, id / 4 AS mid FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-nested", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD COLUMN info.c DOUBLE",
        "INSERT INTO {t} SELECT id, cat, d, ts, amount, name, tags, "
        "IF(info IS NULL, NULL, NAMED_STRUCT('a', info.a, 'b', info.b, 'c', id / 2)) FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-columns", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD COLUMNS (x1 BIGINT, x2 MAP<STRING, STRING>, x3 ARRAY<STRUCT<p: INT>>)",
        "INSERT INTO {t} SELECT *, id * 2, MAP('k', name), ARRAY(NAMED_STRUCT('p', CAST(id AS INT))) "
        "FROM {more} WHERE id >= 280"]),
    Scenario("alter/drop-column", setup=base("cat"), steps=[
        "ALTER TABLE {t} DROP COLUMN name",
        "INSERT INTO {t} SELECT id, cat, d, ts, amount, tags, info FROM {more} WHERE id >= 280"]),
    Scenario("alter/drop-nested", setup=base("cat"), steps=[
        "ALTER TABLE {t} DROP COLUMN info.b",
        "INSERT INTO {t} SELECT id, cat, d, ts, amount, name, tags, "
        "IF(info IS NULL, NULL, NAMED_STRUCT('a', info.a)) FROM {more} WHERE id >= 280"]),
    Scenario("alter/rename-column", setup=base("cat"), steps=[
        "ALTER TABLE {t} RENAME COLUMN name TO full_name",
        "INSERT INTO {t} BY NAME SELECT * EXCEPT (name), name AS full_name FROM {more} WHERE id >= 280"]),
    Scenario("alter/rename-nested", setup=base("cat"), steps=[
        "ALTER TABLE {t} RENAME COLUMN info.a TO aa",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/reorder", setup=base("cat"), steps=[
        "ALTER TABLE {t} ALTER COLUMN amount FIRST", "ALTER TABLE {t} ALTER COLUMN name AFTER amount",
        "INSERT INTO {t} BY NAME SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/comment", setup=base("cat"), steps=["ALTER TABLE {t} ALTER COLUMN name COMMENT 'a name'"]),
    Scenario("alter/promote-int-long", setup=PROMO, steps=[
        "ALTER TABLE {t} ALTER COLUMN i TYPE BIGINT",
        "INSERT INTO {t} (id, i) VALUES (1000, 3000000000), (1001, -3000000000)"]),
    Scenario("alter/promote-nested-int-long", setup=base("cat"), steps=[
        "ALTER TABLE {t} ALTER COLUMN info.a TYPE BIGINT",
        "INSERT INTO {t} (id, info) VALUES (1000, NAMED_STRUCT('a', 3000000000, 'b', 'big'))"]),
    Scenario("alter/promote-float-double", setup=PROMO, steps=[
        "ALTER TABLE {t} ALTER COLUMN f TYPE DOUBLE",
        "INSERT INTO {t} (id, f) VALUES (1000, 1.0E300)"]),
    Scenario("alter/promote-decimal", setup=PROMO, steps=[
        "ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(14, 2)",
        "INSERT INTO {t} (id, dec) VALUES (1000, 123456789012.34)"]),
    Scenario("alter/promote-date-timestamp", setup=PROMO,
             steps=[Step("ALTER TABLE {t} ALTER COLUMN d TYPE TIMESTAMP_NTZ", error="any")]),
    Scenario("alter/promote-v3", setup=PROMO_V3, steps=[
        "ALTER TABLE {t} ALTER COLUMN i TYPE BIGINT", "ALTER TABLE {t} ALTER COLUMN f TYPE DOUBLE",
        "ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(38, 2)",
        "INSERT INTO {t} (id, i, f, dec) VALUES (1000, 3000000000, 1.0E300, 123456789012345678901234567890.12)"],
        reads=("SELECT * FROM {t}", "SELECT * FROM {t} WHERE i > 100 AND dec < 50")),
    Scenario("alter/promote-refused", setup=PROMO_V3, steps=[
        Step("ALTER TABLE {t} ALTER COLUMN i TYPE DOUBLE", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN i TYPE DECIMAL(12, 2)", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN id TYPE DECIMAL(20, 0)", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(12, 3)", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(9, 2)", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN d TYPE TIMESTAMP", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN s TYPE BINARY", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN i TYPE SMALLINT", error="any")]),
    # The v3 spec allows date to timestamp; Iceberg Java neither applies nor reads it.
    Scenario("alter/promote-date-timestamp-v3", setup=PROMO_V3,
             steps=[Step("ALTER TABLE {t} ALTER COLUMN d TYPE TIMESTAMP_NTZ", error="any")]),
    Scenario("alter/narrow-type", setup=PROMO,
             steps=[Step("ALTER TABLE {t} ALTER COLUMN id TYPE INT", error="any")]),
    Scenario("alter/string-to-int", setup=PROMO,
             steps=[Step("ALTER TABLE {t} ALTER COLUMN s TYPE INT", error="NOT_SUPPORTED_CHANGE_COLUMN")]),
    Scenario("alter/drop-not-null", setup=NOT_NULL, steps=[
        "ALTER TABLE {t} ALTER COLUMN id DROP NOT NULL", "INSERT INTO {t} VALUES (NULL, 'c1', 'no id')"]),
    Scenario("alter/set-not-null", setup=NOT_NULL,
             steps=[Step("ALTER TABLE {t} ALTER COLUMN name SET NOT NULL", error="any")]),
    Scenario("alter/set-properties", setup=base("cat"), steps=[
        "ALTER TABLE {t} SET TBLPROPERTIES ('k1' = 'v1', 'write.target-file-size-bytes' = '1048576')"]),
    Scenario("alter/unset-properties", setup=base("cat") + ["ALTER TABLE {t} SET TBLPROPERTIES ('k1' = 'v1')"],
             steps=["ALTER TABLE {t} UNSET TBLPROPERTIES ('k1')"]),
    Scenario("alter/upgrade-v3", setup=base("cat"), steps=[
        "ALTER TABLE {t} SET TBLPROPERTIES ('format-version' = '3')",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-partition-field", setup=base("cat"), steps=[
        "ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-partition-field-transforms", setup=base(), steps=[
        "ALTER TABLE {t} ADD PARTITION FIELD truncate(2, name)", "ALTER TABLE {t} ADD PARTITION FIELD years(d)",
        "ALTER TABLE {t} ADD PARTITION FIELD hours(ts)", "ALTER TABLE {t} ADD PARTITION FIELD truncate(10, amount)",
        "ALTER TABLE {t} ADD PARTITION FIELD cat", "ALTER TABLE {t} ADD PARTITION FIELD bucket(3, info.b)",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/add-partition-field-named", setup=base(), steps=[
        "ALTER TABLE {t} ADD PARTITION FIELD truncate(2, name) AS name_prefix",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/drop-partition-field", setup=base("cat"), steps=[
        "ALTER TABLE {t} DROP PARTITION FIELD cat",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/replace-partition-field", setup=base("days(ts)"), steps=[
        "ALTER TABLE {t} REPLACE PARTITION FIELD ts_day WITH hours(ts)",
        "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"]),
    Scenario("alter/evolved-spec-delete", setup=base("cat", 2, MOR) + [
        "ALTER TABLE {t} ADD PARTITION FIELD bucket(2, id)", "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"],
        steps=["DELETE FROM {t} WHERE id % 5 = 0"]),
    Scenario("alter/write-ordered-by", setup=base("cat"), steps=[
        "ALTER TABLE {t} WRITE ORDERED BY id DESC NULLS LAST, name", "INSERT INTO {t} SELECT * FROM {more}"]),
    Scenario("alter/write-locally-ordered", setup=base("cat"), steps=[
        "ALTER TABLE {t} WRITE LOCALLY ORDERED BY ts", "INSERT INTO {t} SELECT * FROM {more}"]),
    Scenario("alter/write-distributed", setup=base("cat"), steps=[
        "ALTER TABLE {t} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id"]),
    Scenario("alter/write-unordered", setup=base("cat") + ["ALTER TABLE {t} WRITE ORDERED BY id"],
             steps=["ALTER TABLE {t} WRITE UNORDERED"]),
    Scenario("alter/identifier-fields", setup=NOT_NULL, steps=["ALTER TABLE {t} SET IDENTIFIER FIELDS id"]),
    Scenario("alter/drop-identifier-fields", setup=NOT_NULL + ["ALTER TABLE {t} SET IDENTIFIER FIELDS id"],
             steps=["ALTER TABLE {t} DROP IDENTIFIER FIELDS id"]),
    Scenario("alter/rename-table", setup=base("cat"), tables=("t", "u"), compare=("u",),
             steps=["ALTER TABLE {t} RENAME TO {u}"]),
)

# Column defaults: Spark cannot set them on Iceberg tables, other engines can (REST below).


def add_default_columns(session, ctx):
    """Adds columns with initial and write defaults through the REST catalog, as another engine would."""
    metadata = ctx.metadata()
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    last = metadata["last-column-id"]
    fields = schema["fields"] + [
        {"id": last + 1, "name": "x", "required": False, "type": "int", "initial-default": 7, "write-default": 8},
        {"id": last + 2, "name": "y", "required": False, "type": "string", "initial-default": "init",
         "write-default": "wd"},
        {"id": last + 3, "name": "r", "required": True, "type": "long", "initial-default": 5, "write-default": 6}]
    new = {"type": "struct", "schema-id": max(s["schema-id"] for s in metadata["schemas"]) + 1, "fields": fields}
    ctx.run.catalog.commit_table(ctx.run.database, ctx.names["t_name"], {
        "requirements": [{"type": "assert-current-schema-id", "current-schema-id": metadata["current-schema-id"]}],
        "updates": [{"action": "add-schema", "schema": new, "last-column-id": last + 3},
                    {"action": "set-current-schema", "schema-id": -1}]})


# Spark's catalog caches the table it set up: it would write the schema without the new columns.
DEFAULTS = base("cat", 3, COW) + [add_default_columns, "REFRESH TABLE {t}"]
add(
    Scenario("defaults/read", setup=DEFAULTS, steps=[], reads=("SELECT * FROM {t}", "SELECT * FROM {t} WHERE x = 7")),
    Scenario("defaults/insert", setup=DEFAULTS, lineage=True, steps=[
        "INSERT INTO {t} (id, cat, name) SELECT id, cat, name FROM {more} WHERE id >= 280",
        "INSERT INTO {t} (id, r) VALUES (1000, 9)",
        "INSERT INTO {t} VALUES (1001, 'c1', NULL, NULL, NULL, 'n', NULL, NULL, DEFAULT, DEFAULT, DEFAULT)",
        "INSERT INTO {t} BY NAME SELECT 1002L AS id, 'by-name' AS name"]),
    Scenario("defaults/row-level", setup=DEFAULTS, lineage=True, steps=[
        "DELETE FROM {t} WHERE id % 5 = 0", "UPDATE {t} SET x = DEFAULT, name = 'u' WHERE id % 7 = 1",
        "MERGE INTO {t} t USING (SELECT id, name FROM {more}) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.name = s.name WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)"]),
    Scenario("defaults/merge-evolve", setup=DEFAULTS, lineage=True, steps=[
        "MERGE WITH SCHEMA EVOLUTION INTO {t} t USING (SELECT id, CAST(id AS BIGINT) AS x FROM {more}) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET *",
        "INSERT INTO {t} (id, r) VALUES (1000, 9)"]),
    Scenario("defaults/promote", setup=DEFAULTS, steps=[
        "ALTER TABLE {t} ALTER COLUMN x TYPE BIGINT",
        "INSERT INTO {t} (id, r) VALUES (1000, 9)"]),
    Scenario("defaults/ddl-refused", setup=base("cat", 3), steps=[
        Step("ALTER TABLE {t} ADD COLUMN x INT DEFAULT 7", error="any"),
        Step("ALTER TABLE {t} ALTER COLUMN name SET DEFAULT 'n'", error="any"),
        Step("CREATE TABLE {u} (id BIGINT, s STRING DEFAULT 'q') USING iceberg "
             "TBLPROPERTIES ('format-version' = '3')", error="any")], tables=("t", "u")),
)

# Errors Spark defines for writes

add(
    Scenario("error/cannot-safely-cast", setup=base(), steps=[
        Step("INSERT INTO {t} (id, info) VALUES (1, 'abc')", error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
        Step("INSERT INTO {t} (id, d) VALUES (1, '2024-01-01')", error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"),
        Step("INSERT INTO {t} (id, amount) VALUES ('7', 1)", error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")]),
    Scenario("error/cast-overflow", setup=PROMO, steps=[
        Step("INSERT INTO {t} (id, i) SELECT 1, 3000000000L", error="CAST_OVERFLOW_IN_TABLE_INSERT"),
        Step("INSERT INTO {t} (id, dec) VALUES (1, 123456789012.5)", error="CAST_OVERFLOW_IN_TABLE_INSERT")]),
    Scenario("error/arity", setup=base(), steps=[
        Step("INSERT INTO {t} VALUES (1, 'a')", error="INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS"),
        Step("INSERT INTO {t} SELECT *, 1 FROM {src}", error="INSERT_COLUMN_ARITY_MISMATCH.TOO_MANY_DATA_COLUMNS"),
        Step("INSERT INTO {t} (id, name) VALUES (1)", error="INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS")]),
    Scenario("error/extra-column-by-name", setup=base(), steps=[
        Step("INSERT INTO {t} BY NAME SELECT 1L AS id, 'x' AS nope", error="INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS")]),
    Scenario("error/struct-fields", setup=base(), steps=[
        Step("INSERT INTO {t} SELECT id, cat, d, ts, amount, name, tags, NAMED_STRUCT('a', 1) FROM {src}",
             error="INCOMPATIBLE_DATA_FOR_TABLE.STRUCT_MISSING_FIELDS"),
        Step("INSERT INTO {t} SELECT id, cat, d, ts, amount, name, tags, NAMED_STRUCT('a', 1, 'b', 'x', 'c', 2) "
             "FROM {src}", error="INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_STRUCT_FIELDS"),
        Step("INSERT INTO {t} (id, info) VALUES (1, NAMED_STRUCT('a', 1))",
             error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA"),
        Step("INSERT INTO {t} BY NAME SELECT 1L AS id, NAMED_STRUCT('a', 1) AS info",
             error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA"),
        Step("INSERT INTO {t} (id, info) VALUES (1, NAMED_STRUCT('a', 'x', 'b', 'y'))",
             error="INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")]),
    Scenario("error/unknown-column", setup=base(), steps=[
        Step("INSERT INTO {t} (id, nope) VALUES (1, 2)", error="any")]),
    Scenario("error/not-null", setup=NOT_NULL, steps=[
        Step("INSERT INTO {t} VALUES (NULL, 'c1', 'x')", error="NOT_NULL_ASSERT_VIOLATION"),
        Step("INSERT INTO {t} SELECT IF(id = 5, NULL, id + 1000), cat, name FROM {src}",
             error="NOT_NULL_ASSERT_VIOLATION"),
        Step("UPDATE {t} SET id = NULL WHERE id = 3", error="any")]),
    Scenario("error/merge-cardinality", setup=base("cat"), steps=[
        Step("MERGE INTO {t} t USING (SELECT id FROM {src} UNION ALL SELECT id FROM {src}) s ON t.id = s.id "
             "WHEN MATCHED THEN UPDATE SET t.name = 'dup'", error="MERGE_CARDINALITY_VIOLATION")]),
    # Spark checks cardinality only when a matched row can be updated.
    Scenario("merge/duplicate-source-delete-only", setup=base("cat", 3, MOR), steps=[
        "MERGE INTO {t} t USING (SELECT id FROM {src} UNION ALL SELECT 5L) s ON t.id = s.id "
        "WHEN MATCHED THEN DELETE"]),
    Scenario("error/merge-cardinality-mor", setup=base("cat", 3, MOR), steps=[
        Step("MERGE INTO {t} t USING (SELECT id FROM {src} UNION ALL SELECT 5L) s ON t.id = s.id "
             "WHEN MATCHED AND t.id > 3 THEN UPDATE SET t.name = 'x' WHEN MATCHED THEN DELETE",
             error="MERGE_CARDINALITY_VIOLATION")]),
    Scenario("error/table-not-found", setup=base(), steps=[
        Step("INSERT INTO {db}.w_no_such_table VALUES (1)", error="TABLE_OR_VIEW_NOT_FOUND")]),
)

# Types

add(
    Scenario("types/insert-select", setup=[table(TYPES_COLUMNS)], steps=["INSERT INTO {t} SELECT * FROM {types}"]),
    Scenario("types/insert-values", setup=[table(TYPES_COLUMNS)], steps=[f"INSERT INTO {{t}} VALUES {TYPES_ROWS}"]),
    Scenario("types/v3", setup=[table(TYPES_COLUMNS, version=3)],
             steps=[f"INSERT INTO {{t}} VALUES {TYPES_ROWS}"], lineage=True),
    Scenario("types/partitioned", setup=[table(TYPES_COLUMNS, "b, i8, dt, bucket(3, bin), truncate(4, s)")],
             steps=["INSERT INTO {t} SELECT * FROM {types}"]),
    Scenario("types/variant", setup=[table("id BIGINT, v VARIANT", version=3)], steps=[
        """INSERT INTO {t} SELECT id, PARSE_JSON(j) FROM VALUES
            (1, '{"a": 1, "b": [1, "x", null, {"c": 2.5}], "s": "ünïcødé"}'), (2, 'null'), (3, '[]'),
            (4, '"text"'), (5, '12345678901234567890'), (6, '{"nested": {"deep": {"x": [true, false]}}}'),
            (7, '-0.0'), (8, '{}'), (9, NULL) AS v(id, j)"""],
        reads=("SELECT id, TO_JSON(v) FROM {t}",)),
    # Iceberg stores CHAR and VARCHAR as strings: Spark neither pads nor checks lengths.
    Scenario("types/char-varchar", setup=[table("id BIGINT, c CHAR(4), v VARCHAR(4)")], steps=[
        "INSERT INTO {t} VALUES (1, 'ab', 'ab'), (2, 'abcd', 'abcd'), (3, NULL, ''), (4, 'abcde', 'x')"]),
)

# DataFrame writers v1 and v2


def df(session, ctx, where="id >= 280"):
    return session.table(ctx.names["more"]).where(where)


def v1_append(session, ctx):
    df(session, ctx).write.format("iceberg").mode("append").saveAsTable(ctx.names["t"])


def v1_insert_into(session, ctx):
    df(session, ctx).write.insertInto(ctx.names["t"])


def v1_insert_into_overwrite(session, ctx):
    df(session, ctx, "cat = 'c2'").write.insertInto(ctx.names["t"], overwrite=True)


def v1_overwrite(session, ctx):
    df(session, ctx).write.format("iceberg").mode("overwrite").saveAsTable(ctx.names["t"])


def v1_create(session, ctx):
    df(session, ctx, "true").write.format("iceberg").partitionBy("cat").saveAsTable(ctx.names["t"])


def v1_error_if_exists(session, ctx):
    df(session, ctx).write.format("iceberg").mode("errorifexists").saveAsTable(ctx.names["t"])


def v1_ignore(session, ctx):
    df(session, ctx).write.format("iceberg").mode("ignore").saveAsTable(ctx.names["t"])


def v2_append(session, ctx):
    df(session, ctx).writeTo(ctx.names["t"]).append()


def v2_overwrite(session, ctx):
    from pyspark.sql import functions as F
    df(session, ctx, "cat = 'c1'").writeTo(ctx.names["t"]).overwrite(F.col("cat") == "c1")


def v2_overwrite_partitions(session, ctx):
    df(session, ctx, "cat IN ('c1', 'c3')").writeTo(ctx.names["t"]).overwritePartitions()


def v2_create(session, ctx):
    from pyspark.sql import functions as F
    (df(session, ctx, "true").writeTo(ctx.names["t"]).using("iceberg").partitionedBy(F.col("cat"))
     .tableProperty("format-version", "2").create())


def v2_create_transforms(session, ctx):
    from pyspark.sql.functions import partitioning as P
    (df(session, ctx, "true").writeTo(ctx.names["t"]).using("iceberg")
     .partitionedBy(P.days("ts"), P.bucket(4, "id")).create())


def v2_replace(session, ctx):
    df(session, ctx).writeTo(ctx.names["t"]).using("iceberg").replace()


def v2_create_or_replace(session, ctx):
    df(session, ctx).writeTo(ctx.names["t"]).using("iceberg").createOrReplace()


def v2_merge_into(session, ctx):
    from pyspark.sql import functions as F
    target = ctx.names["t"]
    (session.table(ctx.names["more"]).alias("s").mergeInto(target, F.expr(f"{target}.id = s.id"))
     .whenMatched().updateAll().whenNotMatched().insertAll().merge())


add(
    Scenario("dataframe/v1-append", setup=base("cat"), steps=[v1_append]),
    Scenario("dataframe/v1-insert-into", setup=base("cat"), steps=[v1_insert_into]),
    Scenario("dataframe/v1-insert-into-overwrite", setup=base("cat"), steps=[v1_insert_into_overwrite]),
    Scenario("dataframe/v1-insert-into-overwrite-dynamic", setup=base("cat"), conf=DYNAMIC,
             steps=[v1_insert_into_overwrite]),
    Scenario("dataframe/v1-overwrite", setup=base("cat"), steps=[v1_overwrite]),
    Scenario("dataframe/v1-create", steps=[v1_create]),
    Scenario("dataframe/v1-error-if-exists", setup=base("cat"),
             steps=[Step(v1_error_if_exists, error="UNSUPPORTED_OPERATION")]),
    Scenario("dataframe/v1-ignore", setup=base("cat"), steps=[v1_ignore]),
    Scenario("dataframe/v2-append", setup=base("cat"), steps=[v2_append]),
    Scenario("dataframe/v2-overwrite", setup=base("cat"), steps=[v2_overwrite]),
    Scenario("dataframe/v2-overwrite-partitions", setup=base("cat"), steps=[v2_overwrite_partitions]),
    Scenario("dataframe/v2-overwrite-partitions-mor", setup=base("cat", 3, MOR) + [
        "DELETE FROM {t} WHERE id % 10 = 0"], steps=[v2_overwrite_partitions], lineage=True),
    Scenario("dataframe/v2-create", steps=[v2_create]),
    Scenario("dataframe/v2-create-transforms", steps=[v2_create_transforms]),
    Scenario("dataframe/v2-replace", setup=base("cat"), steps=[v2_replace]),
    Scenario("dataframe/v2-create-or-replace", setup=base("cat"), steps=[v2_create_or_replace]),
    Scenario("dataframe/v2-merge-into", setup=base("cat", 2, MOR), steps=[v2_merge_into]),
)

# Branches and tags

BRANCH_READS = ("SELECT * FROM {t}", "SELECT * FROM {t} VERSION AS OF 'b1'")
add(
    Scenario("branch/create", setup=base("cat"), steps=["ALTER TABLE {t} CREATE BRANCH b1"], reads=BRANCH_READS),
    Scenario("branch/create-retain", setup=base("cat"),
             steps=["ALTER TABLE {t} CREATE BRANCH b1 RETAIN 7 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS"],
             reads=BRANCH_READS),
    Scenario("branch/insert", setup=base("cat") + ["ALTER TABLE {t} CREATE BRANCH b1"],
             steps=["INSERT INTO {t}.branch_b1 SELECT * FROM {more}"], reads=BRANCH_READS, xfail=BRANCH),
    Scenario("branch/delete", setup=base("cat", 2, MOR) + ["ALTER TABLE {t} CREATE BRANCH b1"],
             steps=["DELETE FROM {t}.branch_b1 WHERE id % 3 = 0"], reads=BRANCH_READS, xfail=BRANCH),
    Scenario("branch/wap", setup=base("cat") + ["ALTER TABLE {t} SET TBLPROPERTIES ('write.wap.enabled' = 'true')",
                                                 "ALTER TABLE {t} CREATE BRANCH b1"],
             conf={"spark.wap.branch": "b1"}, steps=["INSERT INTO {t} SELECT * FROM {more}"],
             reads=BRANCH_READS, xfail=BRANCH),
    Scenario("branch/replace", setup=base("cat") + ["ALTER TABLE {t} CREATE BRANCH b1",
                                                     "INSERT INTO {t} SELECT * FROM {more} WHERE id >= 280"],
             steps=["ALTER TABLE {t} REPLACE BRANCH b1"], reads=BRANCH_READS),
    Scenario("branch/drop", setup=base("cat") + ["ALTER TABLE {t} CREATE BRANCH b1"],
             steps=["ALTER TABLE {t} DROP BRANCH b1"]),
    Scenario("tag/create", setup=base("cat"),
             steps=["ALTER TABLE {t} CREATE TAG t1 RETAIN 30 DAYS"],
             reads=("SELECT * FROM {t}", "SELECT * FROM {t} VERSION AS OF 't1'")),
    Scenario("tag/drop", setup=base("cat") + ["ALTER TABLE {t} CREATE TAG t1"], steps=["ALTER TABLE {t} DROP TAG t1"]),
)

# Procedures


def first_snapshot(ctx):
    return ctx.snapshot_ids()[0]


def rollback_to_snapshot(session, ctx):
    return session.sql(f"CALL bench.system.rollback_to_snapshot('{ctx.names['t']}', {first_snapshot(ctx)})").collect()


def compute_table_stats_of_first_snapshot(session, ctx):
    return session.sql(f"CALL bench.system.compute_table_stats(table => '{ctx.names['t']}', "
                       f"snapshot_id => {first_snapshot(ctx)})").collect()


def set_current_snapshot(session, ctx):
    return session.sql(f"CALL bench.system.set_current_snapshot('{ctx.names['t']}', {first_snapshot(ctx)})").collect()


def rollback_to_timestamp(session, ctx):
    millis = ctx.snapshots()[0]["timestamp-ms"] + 1
    return session.sql(f"CALL bench.system.rollback_to_timestamp('{ctx.names['t']}', "
                       f"TIMESTAMP_MILLIS({millis}))").collect()


def cherrypick(session, ctx):
    staged = next(s["snapshot-id"] for s in ctx.snapshots() if s["summary"].get("wap.id") == "w1")
    return session.sql(f"CALL bench.system.cherrypick_snapshot('{ctx.names['t']}', {staged})").collect()


def counts(*indexes):
    """Compares only some columns of a procedure's result rows."""
    return lambda rows: [tuple(r[i] for i in indexes) for r in rows]


MANY_FILES = [table(partition="cat")] + [f"INSERT INTO {{t}} SELECT * FROM {{src}} WHERE id % 4 = {i}"
                                         for i in range(4)]
add(
    Scenario("procedure/rollback-to-snapshot", setup=base("cat") + ["INSERT INTO {t} SELECT * FROM {more}"],
             steps=[Step(rollback_to_snapshot, result=counts())]),
    Scenario("procedure/set-current-snapshot", setup=base("cat") + ["INSERT INTO {t} SELECT * FROM {more}"],
             steps=[Step(set_current_snapshot, result=counts())]),
    Scenario("procedure/rollback-to-timestamp", setup=base("cat") + ["INSERT INTO {t} SELECT * FROM {more}"],
             steps=[Step(rollback_to_timestamp, result=counts())]),
    Scenario("procedure/fast-forward", setup=base("cat") + [
        "ALTER TABLE {t} CREATE BRANCH b1", "INSERT INTO {t}.branch_b1 SELECT * FROM {more}"],
        steps=[Step("CALL bench.system.fast_forward('{t}', 'main', 'b1')", result=counts(0))], reads=BRANCH_READS),
    Scenario("procedure/cherrypick", setup=base("cat") + [
        "ALTER TABLE {t} SET TBLPROPERTIES ('write.wap.enabled' = 'true')", "SET spark.wap.id = w1",
        "INSERT INTO {t} SELECT * FROM {more}", "RESET spark.wap.id"],
        steps=[Step(cherrypick, result=counts())], xfail=PROCEDURE),
    Scenario("procedure/ancestors-of", setup=MANY_FILES,
             steps=[Step("CALL bench.system.ancestors_of('{t}')", result=lambda rows: [(len(rows),)], write=False)]),
    Scenario("procedure/rewrite-data-files", setup=MANY_FILES,
             steps=[Step("CALL bench.system.rewrite_data_files(table => '{t}', options => map('min-input-files', '2'))",
                         result=counts(0, 1, 3))], xfail=MAINTENANCE),
    Scenario("procedure/rewrite-data-files-v3", setup=MANY_FILES[:1] + [
        "ALTER TABLE {t} SET TBLPROPERTIES ('format-version' = '3')"] + MANY_FILES[1:],
        steps=[Step("CALL bench.system.rewrite_data_files(table => '{t}', options => map('min-input-files', '2'))",
                    result=counts(0, 1, 3))], lineage=True,
        xfail=MAINTENANCE),
    Scenario("procedure/rewrite-data-files-sort", setup=MANY_FILES,
             steps=[Step("CALL bench.system.rewrite_data_files(table => '{t}', strategy => 'sort', "
                         "sort_order => 'id DESC', options => map('min-input-files', '2'))", result=counts(0, 1, 3))],
             xfail=MAINTENANCE),
    Scenario("procedure/expire-snapshots", setup=MANY_FILES,
             steps=[Step("CALL bench.system.expire_snapshots(table => '{t}', older_than => TIMESTAMP '2999-01-01', "
                         "retain_last => 1)", result=counts(0, 3))], xfail=MAINTENANCE),
    Scenario("procedure/rewrite-manifests", setup=MANY_FILES,
             steps=[Step("CALL bench.system.rewrite_manifests('{t}')", result=counts(0, 1))], xfail=MAINTENANCE),
    Scenario("procedure/rewrite-position-delete-files", setup=base("cat", 2, MOR) + [
        "DELETE FROM {t} WHERE id % 4 = 0", "DELETE FROM {t} WHERE id % 4 = 1"],
        steps=[Step("CALL bench.system.rewrite_position_delete_files(table => '{t}', "
                    "options => map('rewrite-all', 'true'))", result=counts(0, 1))], xfail=MAINTENANCE),
    Scenario("procedure/compute-table-stats", setup=MANY_FILES,
             steps=[Step("CALL bench.system.compute_table_stats(table => '{t}')", result=lambda rows: [(len(rows),)])]),
    Scenario("procedure/compute-table-stats-columns", setup=MANY_FILES,
             steps=[Step("CALL bench.system.compute_table_stats(table => '{t}', columns => array('cat', 'amount', 'd'))",
                         result=lambda rows: [(len(rows),)])]),
    Scenario("procedure/compute-table-stats-snapshot", setup=MANY_FILES,
             steps=[Step(compute_table_stats_of_first_snapshot, result=lambda rows: [(len(rows),)])]),
    Scenario("procedure/compute-table-stats-types", setup=[table(TYPES_COLUMNS), "INSERT INTO {t} SELECT * FROM {types}"],
             steps=[Step("CALL bench.system.compute_table_stats(table => '{t}')", result=lambda rows: [(len(rows),)])]),
    # Enough distinct values that the sketches estimate rather than count.
    Scenario("procedure/compute-table-stats-estimated",
             setup=[table(partition="cat"), f"INSERT INTO {{t}} SELECT {row()} FROM range(0, 200000, 1, 4)"],
             steps=[Step("CALL bench.system.compute_table_stats(table => '{t}')", result=lambda rows: [(len(rows),)]),
                    "INSERT INTO {t} SELECT * FROM {src}",
                    Step("CALL bench.system.compute_table_stats(table => '{t}', columns => array('id', 'name'))",
                         result=lambda rows: [(len(rows),)])],
             reads=("SELECT count(*), count(DISTINCT id) FROM {t}",)),
)

# Types Spark SQL cannot declare (uuid, fixed), made through the REST catalog.


def rest_table(fields, version):
    def create(session, ctx):
        ctx.run.catalog.create_table(ctx.run.database, {
            "name": ctx.names["t_name"], "stage-create": False, "location": ctx.names["location"],
            "schema": {"type": "struct", "schema-id": 0, "fields": [
                {"id": i + 1, "name": n, "required": False, "type": t} for i, (n, t) in enumerate(fields)]},
            "properties": {"format-version": str(version)}})
    create.__name__ = "create through the REST catalog"
    return create


add(
    Scenario("types/uuid-fixed", setup=[rest_table([("id", "long"), ("u", "uuid"), ("fx", "fixed[16]")], 2)],
             steps=["INSERT INTO {t} VALUES (1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7', "
                    "X'00112233445566778899AABBCCDDEEFF'), (2, NULL, NULL)"]),
)

add(
    Scenario("types/uuid-input-forms", setup=[rest_table([("id", "long"), ("u", "uuid")], 2)], steps=[
        "INSERT INTO {t} VALUES (1, 'F79C3E09-677C-4BBD-A479-3F349CB785E7'), (2, '1-1-1-1-1'), "
        "(3, '+1-1-1-1-1'), (4, '1f79c3e09-1-1-1-1'), (5, '１-１-１-１-１'), (6, '١-١-١-١-١'), (7, NULL)",
        Step("INSERT INTO {t} VALUES (8, 'f79c3e09677c4bbda4793f349cb785e7')", error="any"),
        Step("INSERT INTO {t} VALUES (8, '{f79c3e09-677c-4bbd-a479-3f349cb785e7}')", error="any"),
        Step("INSERT INTO {t} VALUES (8, 'urn:uuid:f79c3e09-677c-4bbd-a479-3f349cb785e7')", error="any"),
        Step("INSERT INTO {t} VALUES (8, 'ffffffffffffffff-1-1-1-1')", error="any"),
        Step("INSERT INTO {t} VALUES (8, 'g-1-1-1-1')", error="any"),
        Step("INSERT INTO {t} VALUES (8, '')", error="any"),
    ]),
    Scenario("types/uuid-row-level", setup=[rest_table([("id", "long"), ("u", "uuid")], 2),
        "INSERT INTO {t} VALUES (1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7'), (2, NULL)"], steps=[
        "UPDATE {t} SET u = '1-1-1-1-1' WHERE id = 1",
        "MERGE INTO {t} t USING (SELECT 3L AS id, '+1-1-1-1-1' AS u) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        "DELETE FROM {t} WHERE u = '00000001-0001-0001-0001-000000000001'",
    ]),
)
