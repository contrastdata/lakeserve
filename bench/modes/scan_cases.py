"""Write the same generated columns in three Parquet layouts for bench/modes."""

import argparse
import collections
import json
import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def columns(rows, rng):
    # A repeated key can stop being common part way through a scan.
    hot = rng.randrange(rows // 4, 3 * rows // 4)
    labels = [f"station-{i:06d}" for i in range(rng.randint(300, 3000))]
    popular = labels[:rng.randint(2, 32)]
    run = rng.choice([1, 4, 32, 128])
    keys = []
    for i in range(rows):
        if i % run == 0:
            key = rng.choice(popular if i < hot else labels)
        keys.append(None if rng.randrange(9) == 0 else key)

    # Straddle the inline limit. Include empty strings and nulls alongside long views.
    widths = [0, 1, 7, 11, 12, 13, 14, 23, 61]
    codes = []
    for _ in range(rows):
        width = rng.choice(widths)
        code = rng.randbytes((width + 1) // 2).hex()[:width]
        codes.append(None if rng.randrange(5) == 0 else code)

    words = ["dépôt", "転送", "تقرير", "e\u0301tat", "αρχείο", "🚲", "route"]
    missing = rng.randint(3, 40)
    max_words = rng.randint(4, 24)
    notes = []
    for i in range(rows):
        if rng.randrange(missing) == 0:
            notes.append(None)
            continue
        # A match for "!~" across two consecutive values must never count.
        sentence = " ".join(rng.choices(words, k=rng.randint(2, max_words)))
        notes.append(f"~{i} {sentence}!")
    return dict(code=codes, station=keys, note=notes, units=[rng.randrange(100) for _ in range(rows)])


def cases(data):
    """SQL returning one integer, with an independent reference for each result."""
    notes = [s for s in data["note"] if s is not None]
    codes = [s for s in data["code"] if s is not None]
    counts = collections.Counter(data["station"])
    yield ("mixed_width", "SELECT count(*) FROM {src} WHERE code LIKE '%a%'",
           sum("a" in s for s in codes))
    yield ("empty", "SELECT count(*) FROM {src} WHERE code = ''", codes.count(""))
    yield ("unicode", "SELECT count(*) FROM {src} WHERE note LIKE '%転送%'",
           sum("転送" in s for s in notes))
    yield ("boundary", "SELECT count(*) FROM {src} WHERE note LIKE '%!~%'",
           sum("!~" in s for s in notes))
    yield ("filtered_text",
           "SELECT coalesce(sum(length(note)), 0) FROM {src} WHERE note LIKE '%🚲!'",
           sum(len(s) for s in notes if s.endswith("🚲!")))
    yield ("repeated", "SELECT count(*) FROM {src} WHERE station = 'station-000003'",
           counts["station-000003"])
    # Count the null group too. Weight large groups more than small ones.
    yield ("group_sizes",
           "SELECT sum(n * n) FROM (SELECT station, count(*) AS n FROM {src} GROUP BY station) g",
           sum(n * n for n in counts.values()))
    yield ("semi",
           "SELECT count(*) FROM {src} t LEFT SEMI JOIN "
           "(VALUES (2), (3), (3), (7), (19)) d(k) ON t.units = d.k",
           sum(x in {2, 3, 7, 19} for x in data["units"]))
    yield ("numbers", "SELECT sum(units) FROM {src}", sum(data["units"]))


def generate(out, rows, seed):
    rng = random.Random(seed)
    data = columns(rows, rng)
    table = pa.table(data)
    tests = list(cases(data))
    row_group = rng.randint(16_384, 131_072)
    queries, checks = [], []
    # PLAIN stores each length just before its bytes. DELTA_LENGTH_BYTE_ARRAY
    # groups the lengths together, leaving the strings adjacent in the page.
    layouts = {
        "plain": dict(use_dictionary=False),
        "dictionary": dict(use_dictionary=True),
        "delta": dict(use_dictionary=False, column_encoding={
            field.name: "DELTA_LENGTH_BYTE_ARRAY"
            for field in table.schema if pa.types.is_string(field.type)
        }),
    }
    for layout, encoding in layouts.items():
        path = out / f"{layout}.parquet"
        pq.write_table(table, path, row_group_size=row_group, compression="snappy", **encoding)
        source = "parquet.`" + str(path.resolve()).replace("`", "``") + "`"
        for name, sql, expected in tests:
            name = layout + "_" + name
            query = sql.format(src=source)
            queries.append([name, query])
            checks.append([name, f"SELECT assert_true(({query}) <=> {expected}, '{name}')"])
    for name, suite in [("queries", queries), ("checks", checks)]:
        (out / f"{name}.json").write_text(json.dumps(suite, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--rows", type=int, default=262144)
    args = parser.parse_args()
    if args.rows < 1024:
        parser.error("choose at least 1024 rows")
    args.directory.mkdir(parents=True)
    generate(args.directory, args.rows, args.seed)
