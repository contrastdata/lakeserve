"""Spark as the reference for the gold-data cases of crates/lakeserve-spark-connect/tests/gold_data.

Each case is checked against what Spark does with it:

- Function cases (`function/*.json`, a query from Spark's function documentation): the query runs
  on Lakeserve, and its rows, column types and error class must equal Spark's. Rows of a query
  that gives Spark different answers on two runs (rand(), uuid(), ...) are compared by count.
- Plan, expression, data type and table schema cases: Lakeserve must parse what Spark parses and
  refuse what Spark refuses. Whether Lakeserve parses a case is its gold output (`success` or
  `failure`), which the crate's tests keep current; whether Spark does is whether `EXPLAIN` of the
  statement (a SELECT of the expression, a cast to the data type, a table of the schema) raises a
  ParseException.

`record` runs every case on a Spark Connect server and writes Spark's outcomes to
spark-reference.json. `check` runs the function cases on Lakeserve and compares every case with
the recording. A case named in known-gaps.txt fails without failing the run; one that passes is
reported, so that the list only shrinks. `check --update-known` rewrites the list with today's
failures.

Usage: python cases.py record [SPARK_URL]          (default sc://localhost:15004: Spark 4.2.1, which
                                                    spark-connect.sh starts with SPARK_HOME and
                                                    CATALOG=none)
       python cases.py check [LAKESERVE_URL]        (default sc://localhost:15002)
Environment: JOBS (8), TIMEOUT (60 seconds a statement), OUT (cases: OUT.csv and OUT.txt),
ONLY (a regular expression over case ids).
"""

import base64
import collections
import concurrent.futures
import csv
import datetime
import decimal
import hashlib
import json
import logging
import math
import os
import pathlib
import re
import sys
import threading

from pyspark.errors.exceptions.connect import ParseException
from pyspark.sql import SparkSession

HERE = pathlib.Path(__file__).resolve().parent
GOLD = HERE.parents[1] / "crates" / "lakeserve-spark-connect" / "tests" / "gold_data"
REFERENCE = HERE / "cases" / "spark-reference.json"
KNOWN = HERE / "cases" / "known-gaps.txt"
TIMEOUT = float(os.environ.get("TIMEOUT", "60"))
JOBS = int(os.environ.get("JOBS", "8"))
REL_TOL = 1e-9
# The client logs every error the server returns; the outcomes are recorded instead.
logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)


class Case:
    def __init__(self, path, entry):
        self.area = str(path.relative_to(GOLD).with_suffix(""))
        self.input = entry["input"]
        text = json.dumps(self.input, sort_keys=True)
        self.id = f"{self.area}:{hashlib.sha1(text.encode()).hexdigest()[:10]}"
        self.function = isinstance(self.input, dict)
        output = entry.get("output", {})
        # Lakeserve's own outcome, as the crate's gold tests record it.
        self.lakeserve_parses = "success" in output
        self.lakeserve_failure = output.get("failure")

    @property
    def text(self):
        return self.input["query"] if self.function else self.input

    def probe(self):
        """The statement whose ParseException says that Spark does not parse the case."""
        if self.area.startswith("expression"):
            return f"EXPLAIN SELECT {self.input}"
        if self.area == "data_type":
            return f"EXPLAIN SELECT CAST(NULL AS {self.input})"
        if self.area == "table_schema":
            return f"EXPLAIN CREATE TABLE cases_schema_probe ({self.input}) USING parquet"
        if re.match(r"\s*EXPLAIN\b", self.input, re.IGNORECASE):
            return self.input
        return f"EXPLAIN {self.input}"


def cases():
    found = {}
    for path in sorted(GOLD.rglob("*.json")):
        for entry in json.loads(path.read_text())["tests"]:
            case = Case(path, entry)
            found.setdefault(case.id, case)
    return list(found.values())


# Values, encoded so that both engines' rows compare after a JSON round trip.

def encode(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return ["b", value]
    if isinstance(value, float):
        return ["f", "nan" if math.isnan(value) else value]
    if isinstance(value, int):
        return ["i", str(value)]
    if isinstance(value, decimal.Decimal):
        return ["d", str(value.normalize()) if value.is_finite() else str(value)]
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return ["t", value.isoformat()]
    if isinstance(value, datetime.timedelta):
        return ["delta", value.total_seconds()]
    if isinstance(value, (bytes, bytearray)):
        return ["x", base64.b16encode(bytes(value)).decode()]
    if isinstance(value, dict):
        return ["m", sorted(([encode(k), encode(v)] for k, v in value.items()), key=json.dumps)]
    if hasattr(value, "asDict"):
        return ["r", [encode(v) for v in value]]
    if isinstance(value, (list, tuple)):
        return ["l", [encode(v) for v in value]]
    return ["s", str(value)]


def same(a, b):
    if a is None or b is None:
        return a is b
    if a[0] == "f" and b[0] == "f":
        if "nan" in (a[1], b[1]) or math.isinf(a[1]) or math.isinf(b[1]):
            return a[1] == b[1]
        return math.isclose(a[1], b[1], rel_tol=REL_TOL, abs_tol=REL_TOL)
    if a[0] != b[0]:
        return False
    if a[0] in ("l", "r"):
        return len(a[1]) == len(b[1]) and all(same(x, y) for x, y in zip(a[1], b[1]))
    if a[0] == "m":
        return len(a[1]) == len(b[1]) and all(same(x[0], y[0]) and same(x[1], y[1])
                                              for x, y in zip(a[1], b[1]))
    return a[1] == b[1]


def same_rows(expected, actual):
    """Rows as multisets: sorted by their JSON, which orders equal values together."""
    if len(expected) != len(actual):
        return False
    key = lambda row: json.dumps(row, sort_keys=True)  # noqa: E731
    return all(len(x) == len(y) and all(same(p, q) for p, q in zip(x, y))
               for x, y in zip(sorted(expected, key=key), sorted(actual, key=key)))


# Running statements.

def error_class(error):
    for name in ("getCondition", "getErrorClass"):
        method = getattr(error, name, None)
        if method:
            try:
                value = method()
            except Exception:  # noqa: BLE001 - an exception without error info
                value = None
            if value:
                return value
    match = re.match(r"\s*(?:\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]|([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*):)",
                     str(error))
    return (match.group(1) or match.group(2)) if match else None


def first_line(error):
    text = str(error).strip()
    return (text.splitlines()[0] if text else type(error).__name__)[:300]


class Sessions:
    """A Spark Connect session per thread, set as the reference server is. Spark's sessions also
    enable the TIME type, which Lakeserve always has and Spark only behind a flag. A case that sets
    the session's configuration (`SET ...`) leaves its session behind, so that every case runs
    with the defaults whatever ran before it on the thread."""

    def __init__(self, url, spark=False):
        self.url, self.spark, self.local = url, spark, threading.local()

    def get(self):
        if not hasattr(self.local, "session"):
            self.local.session = SparkSession.builder.remote(self.url).create()
        session = self.local.session
        session.conf.set("spark.sql.session.timeZone", "UTC")
        session.conf.set("spark.sql.ansi.enabled", "true")
        if self.spark:
            session.conf.set("spark.sql.timeType.enabled", "true")
        return session

    def after(self, case, result=None):
        """Drops the thread's session after a case that set its configuration, or one that found
        the server no longer has the session, as after a restart: the server refuses the session's
        requests from then on (`INVALID_HANDLE.SESSION_CHANGED`)."""
        lost = "SESSION_CHANGED" in str((result or {}).get("error", ""))
        if (lost or re.match(r"\s*(SET|RESET)\b", case.text, re.IGNORECASE)) and hasattr(self.local, "session"):
            del self.local.session


def run(session, sql, rows=True):
    """{"rows", "types"} or {"error", "class", "parse"}, interrupting it after TIMEOUT seconds."""
    expired = threading.Event()

    def interrupt():
        expired.set()
        session.interruptAll()

    timer = threading.Timer(TIMEOUT, interrupt)
    timer.start()
    try:
        frame = session.sql(sql)
        if not rows:
            frame.collect()
            return {}
        values = [[encode(v) for v in row] for row in frame.collect()]
        return {"rows": values, "types": [f.dataType.simpleString() for f in frame.schema.fields]}
    except Exception as error:  # noqa: BLE001 - every outcome is recorded
        if expired.is_set():
            return {"error": f"no answer within {TIMEOUT:.0f} s", "class": "TIMEOUT", "parse": False}
        return {"error": first_line(error), "class": error_class(error),
                "parse": isinstance(error, ParseException)}
    finally:
        timer.cancel()


def parallel(function, items):
    with concurrent.futures.ThreadPoolExecutor(JOBS) as pool:
        return list(pool.map(function, items))


# Recording Spark's outcomes.

CLOCK = re.compile(r"\b(current_date|curdate|current_time|current_timestamp|localtimestamp|now)\b",
                   re.IGNORECASE)
# Functions whose rows name the user that runs the query, which differs between hosts.
USER = re.compile(r"\b(current_user|session_user|user)\s*\(", re.IGNORECASE)


def reads_clock(text):
    """Whether a query reads the current date or time, so its rows change between days, or the
    current user, so they change between hosts."""
    return bool(CLOCK.search(text) or USER.search(text))


def record(url):
    sessions = Sessions(url, spark=True)

    def outcome(case):
        session = sessions.get()
        if not case.function:
            result = run(session, case.probe(), rows=False)
            return case.id, {"parses": not result.get("parse"), "class": result.get("class")}
        first = run(session, case.text)
        if "rows" in first:
            second = run(session, case.text)
            first["deterministic"] = (not reads_clock(case.text) and "rows" in second
                                      and same_rows(first["rows"], second["rows"]))
        sessions.after(case, first)
        return case.id, first

    selected = [c for c in cases() if re.search(os.environ.get("ONLY", ""), c.id)]
    reference = json.loads(REFERENCE.read_text()) if REFERENCE.exists() else {"cases": {}}
    reference["cases"].update(parallel(outcome, selected))
    reference["spark"] = sessions.get().version
    REFERENCE.parent.mkdir(exist_ok=True)
    REFERENCE.write_text(json.dumps(reference, indent=0, sort_keys=True) + "\n")
    print(f"recorded {len(selected)} cases on Spark {reference['spark']} in {REFERENCE}")


# Checking Lakeserve against the recording.

def gap(case, spark, lakeserve):
    """(status, detail) of a case: status is "pass" or the kind of difference."""
    if not case.function:
        if spark["parses"] and not case.lakeserve_parses:
            # Spark's parser took the case and Spark refused it after: the same refusal matches.
            if spark.get("class") and f"[{spark['class']}]" in (case.lakeserve_failure or ""):
                return "pass", ""
            return "unparsed", case.lakeserve_failure or ""
        if not spark["parses"] and case.lakeserve_parses:
            return "accepted", f"Spark: {spark.get('class')}"
        return "pass", ""
    if "error" in spark and "error" in lakeserve:
        if spark.get("class") and spark["class"] != lakeserve.get("class"):
            return "error-class", f"Spark {spark['class']}, Lakeserve {lakeserve.get('class')}: {lakeserve['error']}"
        return "pass", ""
    if "error" in spark:
        return "accepted", f"Spark: {spark.get('class')}: {spark['error']}"
    if "error" in lakeserve:
        return "error", lakeserve["error"]
    if spark["types"] != lakeserve["types"]:
        return "types", f"Spark {spark['types']}, Lakeserve {lakeserve['types']}"
    if spark.get("deterministic", True):
        if not same_rows(spark["rows"], lakeserve["rows"]):
            return "rows", f"Spark {json.dumps(spark['rows'])[:150]}, Lakeserve {json.dumps(lakeserve['rows'])[:150]}"
    elif len(spark["rows"]) != len(lakeserve["rows"]):
        return "rows", f"{len(lakeserve['rows'])} rows, Spark {len(spark['rows'])}"
    return "pass", ""


def theme(status, detail):
    """What a gap is about, for the ranked list: the function or token it concerns."""
    for pattern in (r"unknown function: (\w+)", r"function: (\w+)", r"found (\S+) at \d+:\d+",
                    r"^(Spark \w+), Lakeserve"):
        match = re.search(pattern, detail)
        if match:
            return f"{status}: {match.group(1)}"
    return f"{status}: {re.sub(r'[0-9]+', 'N', detail)[:60]}"


def check(url, update_known):
    reference = json.loads(REFERENCE.read_text())["cases"]
    known = set(KNOWN.read_text().split()) if KNOWN.exists() else set()
    selected = [c for c in cases() if c.id in reference and re.search(os.environ.get("ONLY", ""), c.id)]
    sessions = Sessions(url)

    def outcome(case):
        lakeserve = run(sessions.get(), case.text) if case.function else {}
        sessions.after(case, lakeserve)
        return (case, *gap(case, reference[case.id], lakeserve))

    results = parallel(outcome, selected)
    out = os.environ.get("OUT", "cases")
    by_status, by_area, themes = collections.Counter(), collections.Counter(), collections.Counter()
    regressions, fixed = [], []
    with open(f"{out}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "status", "known", "detail", "input"])
        for case, status, detail in results:
            by_status[status] += 1
            if status != "pass":
                by_area[case.area.split("/")[0]] += 1
                themes[theme(status, detail)] += 1
                if case.id not in known:
                    regressions.append((case, status, detail))
            elif case.id in known:
                fixed.append(case)
            writer.writerow([case.id, status, case.id in known, detail, case.text[:500]])
    lines = [f"{len(results)} cases against Spark: " + ", ".join(f"{n} {s}" for s, n in by_status.most_common())]
    lines.append("by area: " + ", ".join(f"{a} {n}" for a, n in by_area.most_common()))
    lines.append("largest gaps:")
    lines += [f"  {n:4d}  {t}" for t, n in themes.most_common(40)]
    if fixed:
        lines.append(f"{len(fixed)} known gaps now pass: remove them from {KNOWN.name}")
    for case, status, detail in regressions[:50]:
        lines.append(f"NEW {status} {case.id}: {detail[:200]}\n    {case.text.strip()[:200]}")
    summary = "\n".join(lines)
    pathlib.Path(f"{out}.txt").write_text(summary + "\n")
    print(summary)
    if update_known:
        failing = sorted(c.id for c, s, _ in results if s != "pass")
        KNOWN.write_text("".join(f"{i}\n" for i in failing))
        print(f"wrote {len(failing)} known gaps to {KNOWN}")
        return 0
    return 1 if regressions else 0


def main():
    command = sys.argv[1] if len(sys.argv) > 1 else "check"
    if command == "record":
        record(sys.argv[2] if len(sys.argv) > 2 else "sc://localhost:15004")
        return 0
    args = [a for a in sys.argv[2:] if not a.startswith("--")]
    return check(args[0] if args else "sc://localhost:15002", "--update-known" in sys.argv)


if __name__ == "__main__":
    sys.exit(main())
