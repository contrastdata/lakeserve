"""Splits a Lakeserve server log of a `MARK=1 ddl.py` run by statement: per statement, the
server's time, the Glue calls it made and their time.

The server logs at RUST_LOG=info,lakeserve::query=debug,lakeserve_catalog_glue=debug and, for
object store requests, lakeserve_object_store::layers::logging=debug.
Usage: python ddl_profile.py SERVER_LOG
"""

import collections
import re
import statistics
import sys

from ddl import MARK_BASE, statements

FINISHED = re.compile(r"query \S+ \(session \S+\) finished in ([0-9.]+) ms: (\d+) rows")
GLUE = re.compile(r"Glue (\w+): \d+ in (\d+) ms")
STORE = re.compile(r"layers::logging\] (\w+): ")


def main():
    names = [name for name, _ in statements("t", "u")]
    server = collections.defaultdict(list)
    calls = collections.defaultdict(list)
    glue_ms = collections.defaultdict(list)
    current, pending_calls, pending_ms = None, collections.Counter(), 0
    for line in open(sys.argv[1]):
        if m := GLUE.search(line):
            pending_calls[m.group(1)] += 1
            pending_ms += int(m.group(2))
            continue
        if m := STORE.search(line):
            pending_calls[f"s3.{m.group(1)}"] += 1
            continue
        m = FINISHED.search(line)
        if not m:
            continue
        rows = int(m.group(2))
        if MARK_BASE <= rows < MARK_BASE + len(names):
            current, pending_calls, pending_ms = names[rows - MARK_BASE], collections.Counter(), 0
            continue
        if current is None:
            continue
        server[current].append(float(m.group(1)))
        calls[current].append(pending_calls)
        glue_ms[current].append(pending_ms)
        current, pending_calls, pending_ms = None, collections.Counter(), 0
    print(f"{'statement':<14}{'server ms':>10}{'glue ms':>9}  glue calls (median per statement)")
    for name in names:
        if not server[name]:
            continue
        ops = collections.Counter()
        for c in calls[name]:
            ops.update(c)
        n = len(calls[name])
        detail = " ".join(f"{op}x{count / n:.1f}" for op, count in sorted(ops.items()))
        print(f"{name:<14}{statistics.median(server[name]):>10.0f}"
              f"{statistics.median(glue_ms[name]):>9.0f}  {detail}")


if __name__ == "__main__":
    main()
