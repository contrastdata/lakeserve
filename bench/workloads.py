"""The benchmark queries, shared by the runners in bench/ and the checks in bench/verify.

Scripts in bench/ subdirectories import this module after adding bench/ to sys.path.
"""

import os
import pathlib
import re
import urllib.request

BENCH = pathlib.Path(__file__).resolve().parent

# ClickBench is licensed CC BY-NC-SA 4.0, so its queries are fetched from this commit of
# https://github.com/ClickHouse/ClickBench and not kept in this repository.
CLICKBENCH_COMMIT = "44da44eb6d8b19a369ef9cf16ef2c12fadd9ca43"


def clickbench(system="spark"):
    """The lines of ClickBench's 43 queries as its `system` entry has them: those of the file
    CLICKBENCH_QUERIES if it is set, else fetched once and kept in the user's cache directory."""
    path = os.environ.get("CLICKBENCH_QUERIES")
    if not path:
        cache = pathlib.Path(os.environ.get("XDG_CACHE_HOME") or pathlib.Path.home() / ".cache")
        path = cache / "lakeserve-bench" / f"clickbench-{CLICKBENCH_COMMIT[:12]}-{system}.sql"
        if not path.exists():
            url = ("https://raw.githubusercontent.com/ClickHouse/ClickBench/"
                   f"{CLICKBENCH_COMMIT}/{system}/queries.sql")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(urllib.request.urlopen(url, timeout=60).read())
    return pathlib.Path(path).read_text().splitlines()


TPCH_TABLES = ["lineitem", "orders", "customer", "partsupp", "supplier", "nation", "region", "part"]

# Table names appear right after FROM or JOIN, or after a comma in a FROM list. Matching only
# there keeps column aliases such as `n_name AS nation` intact.
TABLE_REFERENCE = re.compile(
    r"(?i)(\bfrom\s+|\bjoin\s+|,\s*)(" + "|".join(TPCH_TABLES) + r")\b(?!\s*\.)"
)
ALIAS = re.compile(
    r"(?i)\s+(?!(?:where|join|left|right|inner|outer|full|cross|on|group|order|limit|union|having)\b)"
    r"(?:as\s+)?[a-z_][a-z0-9_]*"
)


def qualify(sql, fmt):
    """`sql` with each TPC-H table name replaced by `fmt.format(name)`."""

    def table(m):
        name = fmt.format(m.group(2))
        # A table function needs an alias: its table's name, unless the query gives one.
        if "(" in name and not ALIAS.match(sql, m.end()):
            name += " AS " + m.group(2)
        return m.group(1) + name

    return TABLE_REFERENCE.sub(table, sql)


def scale_factor(database):
    """The TPC-H scale factor in a database name such as lakeserve_tpch_sf100; 1 if none."""
    found = re.search(r"sf(\d+)", database)
    return int(found.group(1)) if found else 1


def tpch(fmt, database, numbers=range(1, 23)):
    """The TPC-H queries `numbers` for `database` as (number, sql), tables named by `fmt`."""
    for n in numbers:
        sql = (BENCH / "tpch" / "queries" / f"q{n}.sql").read_text().strip().rstrip(";")
        if n == 11:
            # FRACTION is 0.0001 / SF by the TPC-H specification.
            sql = sql.replace("0.0001", f"{0.0001 / scale_factor(database):.10f}")
        yield n, qualify(sql, fmt)


def tpcds(queries_dir, number):
    """The statements of TPC-DS query `number` in `queries_dir`, named 14, or 14a and 14b."""
    text = (pathlib.Path(queries_dir) / f"{number}.sql").read_text()
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    text = re.sub(r'"([^"]*)"', r"`\1`", "\n".join(lines))
    text = re.sub(r"(?i)(\bas\s+)'([^']*)'", r"\1`\2`", text)
    parts = [part.strip() for part in text.split(";") if part.strip()]
    if len(parts) == 1:
        return [(str(number), parts[0])]
    return [(f"{number}{chr(ord('a') + i)}", part) for i, part in enumerate(parts)]
