#!/usr/bin/env python3
"""What each of the first runs of a query brings into the page cache, over a native table of all columns.

Usage: tries.py DATA_DIR NAME=BINARY,... SLOTS ROUNDS    (needs sudo, systemd and pyarrow; from the repository root)
"""

import collections
import ctypes
import json
import mmap
import os
import pathlib
import random
import statistics
import sys
import time

import coldio
import pyarrow.parquet as pq

QUERIES = [int(q) for q in os.environ["QUERIES"].split()]
TRIES = 6
PAGE = 4096
libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]


class Table:
    """The data files of a table and which of their pages the page cache holds."""

    def __init__(self, home):
        self.files, self.chunks = [], []
        for path in sorted(pathlib.Path(home).rglob("*.parquet")):
            fd, size = os.open(path, os.O_RDONLY), path.stat().st_size
            at = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
            metadata, chunks = pq.read_metadata(path), []
            for g in range(metadata.num_row_groups):
                group = metadata.row_group(g)
                for c in range(group.num_columns):
                    column = group.column(c)
                    start = min(x for x in (column.dictionary_page_offset, column.data_page_offset) if x)
                    chunks.append((start, start + column.total_compressed_size, g, column.path_in_schema))
            self.files.append((at, size))
            self.chunks.append((sum(1 for _ in range(metadata.num_row_groups)), chunks))

    def held(self):
        out = []
        for at, size in self.files:
            pages = (size + PAGE - 1) // PAGE
            vector = ctypes.create_string_buffer(pages)
            libc.mincore(at, size, vector)
            out.append(vector.raw[:pages].translate(ODD))
        return out

    def new(self, before, after):
        """The bytes that came, by column, and the number of row groups they came to."""
        size, groups = collections.Counter(), collections.defaultdict(set)
        for f, (a, b) in enumerate(zip(before, after)):
            if a == b:
                continue
            for start, end, g, name in self.chunks[f][1]:
                i, j = start // PAGE, (end + PAGE - 1) // PAGE
                if n := b.count(1, i, j) - a.count(1, i, j):
                    size[name] += n * PAGE
                    groups[name].add((f, g))
            tail = max(e for _, e, _, _ in self.chunks[f][1]) // PAGE
            if n := b.count(1, tail) - a.count(1, tail):
                size["(footer)"] += n * PAGE
                groups["(footer)"].add(f)
        return size, groups


ODD = bytes(i & 1 for i in range(256))


def main():
    data, slots, rounds = os.path.abspath(sys.argv[1]), sys.argv[3], int(sys.argv[4])
    arms = {n: os.path.abspath(b) for n, b in (a.split("=") for a in sys.argv[2].split(","))}
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("wide")
    os.makedirs(home)
    wide, first = os.environ.pop("THREADS", None), next(iter(arms.values()))
    server = coldio.Server(first, home, "8", False)
    names = [c["name"] for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"]]
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(n, n) for n in names)
    begun = time.time()
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    if wide:
        os.environ["THREADS"] = wide
    coldio.sh(f"rm -rf {data}; sync")
    coldio.sh(f"echo 128 | sudo tee /sys/block/{coldio.DEVICE}/queue/read_ahead_kb")
    table = Table(home)
    print(f"{len(names)} columns in {len(table.files)} files, {sum(s for _, s in table.files) / 1e9:.2f} GB, {sum(n for n, _ in table.chunks)} row groups, loaded in {time.time() - begun:.0f} s", flush=True)
    seen = collections.defaultdict(list)
    for r in range(rounds):
        cases = [(q, n) for q in QUERIES for n in arms]
        for q, n in random.Random(r).sample(cases, len(cases)):
            coldio.sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
            server = coldio.Server(arms[n], home, slots, True)
            time.sleep(1.5)
            tries, held = [], table.held()
            for _ in range(TRIES):
                a, begun = coldio.disk(), time.perf_counter()
                coldio.ask(lines[q])
                took, b = time.perf_counter() - begun, coldio.disk()
                now = table.held()
                size, groups = table.new(held, now)
                held = now
                tries.append((took * 1000, b[0] - a[0], b[2] - a[2], [(c, round(s / 1e6, 2), len(groups[c])) for c, s in size.most_common(6)], len(size)))
            server.stop()
            seen[f"{q} {n}"].append(tries)
            print(f"\nquery {q}, {n}, round {r + 1}")
            for i, (took, reads, mb, top, many) in enumerate(tries):
                print(f"  try {i + 1}: {took:8.1f} ms, {reads:5} reads, {mb:7.1f} MB, {many:3} columns: " + ", ".join(f"{c} {s} MB in {g}" for c, s, g in top))
            sys.stdout.flush()
    json.dump(seen, open("tries.json", "w"))
    print("\n| query | arm | " + " | ".join(f"try {i + 1} ms | MB" for i in range(TRIES)) + " |\n" + "|---" * (2 + 2 * TRIES) + "|")
    for case, runs in seen.items():
        print("| " + case.replace(" ", " | ") + " | " + " | ".join(f"{statistics.median(t[i][0] for t in runs):.1f} | {statistics.median(t[i][2] for t in runs):.1f}" for i in range(TRIES)) + " |")


if __name__ == "__main__":
    main()
