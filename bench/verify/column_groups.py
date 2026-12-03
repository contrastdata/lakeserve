"""Column groups: the counts of distinct combinations of groups of columns that table statistics
keep, through computations and writes, and the estimates and answers of queries that use them.

Every check compares Lakeserve with itself: a group's count with the exact number of its
combinations (`GROUP BY`, NULL a value), an estimate with the rows its query returns, and the
answers and estimates with `lakeserve.optimizer.column_group_statistics` on against off. The
tables are a few million rows written from scans of tables of `range`, of several files each, so
that a cluster distributes the scans, the computations of statistics and the writes (DELETE runs
on the coordinator). Each check prints PASS or FAIL with what it saw; the exit status is 1 on any
FAIL.

  compute     compute_table_stats(column_groups => ...) counts each group (over integers, a string,
              a date, columns with NULLs, and one of millions of combinations) within the sketch's
              error of the exact number
  append      an INSERT of new combinations: the counts follow without a computation
  delete      a DELETE keeps the groups and their counts, and the statistics report unreflected rows
  analyze     ANALYZE ... FOR COLUMNS of some columns recounts the groups of only those and keeps
              the others; FOR ALL COLUMNS recounts every group
  overwrite   an INSERT OVERWRITE: the counts are those of the new rows; column_groups => array()
              removes the groups
  adoption    on a fresh table, a GROUP BY of two columns and a join on two keys, then ANALYZE ...
              FOR ALL COLUMNS: the groups they wanted are counted
  estimates   the planner's estimate (EXPLAIN COST, before the query first runs) of a GROUP BY of
              correlated columns and of a join on correlated keys is close to the rows the query
              returns with the option on, and with it off is the estimate before the table had
              groups
  answers     joins on several keys, aggregations on several columns, semi and anti joins and a
              join of three tables answer alike with the option on and off

Usage: python column_groups.py [CHECK ...]   (default: all; adoption, estimates and answers share
the adoption table, so estimates and answers need adoption)
Environment: LAKESERVE (sc://localhost:15002), DATABASE (lakeserve_cgv_verify; `catalog.database`
names the catalog too), CATALOG (the catalog of DATABASE, else the session's current catalog),
LOCATION (where the database is, if the suite creates it: a catalog without a warehouse for
Iceberg tables, such as the default memory catalog, needs one, e.g. file:///tmp/cgv),
ROWS (4000000), TOLERANCE (0.08, of a count against the exact number), ESTIMATE_ERROR (1.5, the
q-error an estimate may have with the option on), SINGLE_WORKER_THRESHOLD (0: the session's
`lakeserve.distributed.single_worker_threshold`, the bytes below which a cluster runs a query on
one worker; the tables are smaller than the default, and every query is spread over the workers).
"""

import os
import re
import sys
import time

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from estimates import ESTIMATE, OPERATOR  # noqa: E402

LAKESERVE = os.environ.get("LAKESERVE", "sc://localhost:15002")
DATABASE = os.environ.get("DATABASE", "lakeserve_cgv_verify")
ROWS = int(os.environ.get("ROWS", "4000000"))
TOLERANCE = float(os.environ.get("TOLERANCE", "0.08"))
ESTIMATE_ERROR = float(os.environ.get("ESTIMATE_ERROR", "1.5"))
SINGLE_WORKER_THRESHOLD = int(os.environ.get("SINGLE_WORKER_THRESHOLD", "0"))
LOCATION = os.environ.get("LOCATION")
OPTION = "lakeserve.optimizer.column_group_statistics"
results = []

# Files of a few MiB, so that the tables have several and a cluster spreads their scans.
PROPERTIES = {
    "write.target-file-size-bytes": str(4 << 20),
    "write.parquet.row-group-size-bytes": str(1 << 20),
}

# Columns in field-ID order; the statistics table names a group by its columns in that order.
COLUMNS = "id BIGINT, a BIGINT, b BIGINT, s STRING, d DATE, n BIGINT, m STRING, k BIGINT, p STRING"


def row(b_offset=0, s_offset=0):
    """The columns of row `id`: b is a function of a (a % 500), so (a, b) hold as many combinations
    as a; s and d repeat with periods 300 and 730; n and m are NULL for some rows; k has 200,003
    values, so (a, k) holds about a combination per row; p, a hash of the source's, gives the
    files some bulk, so that writes have several writers."""
    return f"""id, id % 1000 AS a, id % 500 + {b_offset} AS b, CONCAT('s', id % 300 + {s_offset}) AS s,
    DATE_ADD(DATE '2024-01-01', CAST(id % 730 AS INT)) AS d,
    CASE WHEN id % 7 = 0 THEN NULL ELSE id % 50 END AS n,
    CASE WHEN id % 11 = 0 THEN NULL ELSE CONCAT('m', id % 40) END AS m, id % 200003 AS k, p"""


GROUPS = ["a,b", "a,s", "s,d", "n,m", "a,k"]
SOURCE, SOURCE_MORE = "cg_source", "cg_source_more"


def check(label, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + detail if detail else ''}", flush=True)


class Suite:
    def __init__(self, session):
        self.session = session
        self.sql(f"SET lakeserve.distributed.single_worker_threshold = {SINGLE_WORKER_THRESHOLD}")
        catalog, schema = os.environ.get("CATALOG"), DATABASE
        if "." in DATABASE:
            named, schema = DATABASE.split(".", 1)
            catalog = catalog or named
        self.catalog = catalog or self.value("SELECT current_catalog()")
        self.schema = schema
        self.source_made = False

    def name(self, table):
        return f"{self.catalog}.{self.schema}.{table}"

    def sql(self, sql):
        return self.session.sql(sql).collect()

    def value(self, sql):
        return self.sql(sql)[0][0]

    def set_option(self, value):
        self.sql(f"SET {OPTION} = {'true' if value else 'false'}")

    def create(self, table, select):
        properties = ", ".join(f"'{key}' = '{value}'" for key, value in PROPERTIES.items())
        self.sql(f"DROP TABLE IF EXISTS {self.name(table)} PURGE")
        self.sql(f"CREATE TABLE {self.name(table)} ({COLUMNS}) USING iceberg TBLPROPERTIES ({properties})")
        self.sql(f"INSERT INTO {self.name(table)} {select}")

    def source(self, more=False):
        """A table of the ids 0 to ROWS, or of ROWS to 1.25 ROWS if `more`, of several files, that
        the writes select from whole: a cluster runs a write of rows from `range`, or of a scan
        with a filter, on the coordinator, and one of a scan's rows on the workers that scan it."""
        if not self.source_made:
            properties = ", ".join(f"'{key}' = '{value}'" for key, value in PROPERTIES.items())
            for table, (low, high) in ((SOURCE, (0, ROWS)), (SOURCE_MORE, (ROWS, ROWS + ROWS // 4))):
                self.sql(f"DROP TABLE IF EXISTS {self.name(table)} PURGE")
                self.sql(f"CREATE TABLE {self.name(table)} USING iceberg TBLPROPERTIES ({properties}) "
                         f"AS SELECT id, MD5(CAST(id AS STRING)) AS p FROM range({low}, {high})")
            self.source_made = True
        return self.name(SOURCE_MORE if more else SOURCE)

    def compute(self, table, groups=None):
        argument = "" if groups is None else \
            ", column_groups => array(" + ", ".join(f"'{group}'" for group in groups) + ")"
        self.sql(f"CALL {self.catalog}.system.compute_table_stats("
                 f"table => '{self.schema}.{table}'{argument})")

    def statistics(self, table):
        """The groups and counts, and the unreflected rows, of the current statistics of `table`."""
        rows = self.sql(f"SELECT column_groups, unreflected_rows FROM {self.name(table)}.statistics "
                        "WHERE current")
        if not rows:
            return None, None
        return dict(rows[0][0] or {}), rows[0][1]

    def exact(self, table, groups):
        return {group: self.value(f"SELECT COUNT(*) FROM (SELECT {group} FROM {self.name(table)} "
                                  f"GROUP BY {group})")
                for group in groups}

    def files(self, table):
        return self.value(f"SELECT COUNT(*) FROM {self.name(table)}.files")

    def within(self, label, table, groups, exact=None):
        """Checks that the groups' counts are within the sketch's error of the exact numbers, those
        of `exact` or else counted by SQL; returns the counts."""
        listed, _ = self.statistics(table)
        listed = listed or {}
        exact = exact or self.exact(table, groups)
        wrong = {group: (listed.get(group), want) for group, want in exact.items()
                 if listed.get(group) is None or abs(listed[group] - want) > TOLERANCE * want}
        check(label, not wrong,
              f"wrong (count, exact): {wrong}; listed {listed}" if wrong else
              ", ".join(f"{group} {listed[group]} of {exact[group]}" for group in groups))
        return listed

    def estimate(self, sql, operator):
        """The planner's estimate of the rows of the outermost `operator` of `sql`.

        EXPLAIN COST plans without running. EXPLAIN ANALYZE would not do: it prints the statistics
        after the query ran, when the history statistics hold the rows the query's own joins and
        aggregations returned, and planning takes those over the estimates (a query that ran plans
        with them too, which is why every estimate here is taken before its query runs).
        """
        plan = "\n".join(r[0] for r in self.sql(f"EXPLAIN COST {sql}"))
        for line in plan.splitlines():
            found, estimate = OPERATOR.match(line), ESTIMATE.search(line)
            if found and found.group(2) == operator and estimate and estimate.group(2):
                return int(estimate.group(2))
        raise RuntimeError(f"no {operator} with an estimate in:\n{plan[:3000]}")


def compute(suite):
    t = "cg_t"
    suite.create(t, f"SELECT {row()} FROM {suite.source()}")
    suite.compute(t, GROUPS)
    files = suite.files(t)
    check("compute: the table has several files", files >= 4, f"{files} files")
    suite.within("compute: each group's count is that of its combinations", t, GROUPS)


def append(suite):
    t = "cg_t"
    # (a, b) and (a, k) gain combinations; the other groups' are those the table has.
    suite.sql(f"INSERT INTO {suite.name(t)} SELECT {row(b_offset=500)} FROM {suite.source(more=True)}")
    listed = suite.within("append: the counts follow an append without a computation", t, GROUPS)
    check("append: (a, b) has the appended combinations", (listed.get("a,b") or 0) >= 1900,
          f"{listed.get('a,b')}")


def delete(suite):
    t = "cg_t"
    before, _ = suite.statistics(t)
    deleted = suite.value(f"SELECT COUNT(*) FROM {suite.name(t)} WHERE a < 300")
    suite.sql(f"DELETE FROM {suite.name(t)} WHERE a < 300")
    after, unreflected = suite.statistics(t)
    check("delete: the groups and their counts stay", after == before, f"{before} -> {after}")
    check("delete: the statistics report the deleted rows unreflected",
          unreflected is not None and unreflected >= deleted,
          f"{unreflected} unreflected, {deleted} deleted")


def analyze(suite):
    t = "cg_t"
    before, _ = suite.statistics(t)
    suite.sql(f"ANALYZE TABLE {suite.name(t)} COMPUTE STATISTICS FOR COLUMNS a, b")
    after, _ = suite.statistics(t)
    exact = suite.exact(t, ["a,b"])["a,b"]
    count = (after or {}).get("a,b")
    check("analyze: FOR COLUMNS a, b recounts (a, b)",
          count is not None and abs(count - exact) <= TOLERANCE * exact and count != before.get("a,b"),
          f"{before.get('a,b')} -> {count}, exact {exact}")
    kept = {group: ((after or {}).get(group), before.get(group)) for group in GROUPS if group != "a,b"}
    check("analyze: FOR COLUMNS a, b keeps the other groups' counts",
          all(now == then for now, then in kept.values()), f"(now, before) {kept}")
    suite.sql(f"ANALYZE TABLE {suite.name(t)} COMPUTE STATISTICS FOR ALL COLUMNS")
    suite.within("analyze: FOR ALL COLUMNS recounts every group", t, GROUPS)
    _, unreflected = suite.statistics(t)
    check("analyze: FOR ALL COLUMNS leaves no unreflected rows", not unreflected, f"{unreflected}")


def overwrite(suite):
    t = "cg_t"
    suite.sql(f"INSERT OVERWRITE {suite.name(t)} SELECT {row(s_offset=1000)} FROM {suite.source(more=True)}")
    # The appended ids again, with other strings, and (a, b) none of the appended combinations.
    suite.within("overwrite: the counts are those of the new rows", t, GROUPS)
    suite.compute(t, [])
    listed, _ = suite.statistics(t)
    check("overwrite: column_groups => array() removes the groups", listed == {}, f"{listed}")
    suite.sql(f"DROP TABLE IF EXISTS {suite.name(t)} PURGE")


# The adoption table, and a table of each (a, b) combination twice. Nothing runs a query of the
# estimated shapes over them before the estimates are taken: a query that ran plans with the rows
# it returned (history statistics) in place of the estimates.
U, V = "cg_u", "cg_v"
# (s, d): 21,900 combinations, of 219,000 as independent columns.
GROUP_BY = "SELECT s, d, COUNT(*) AS c FROM {u} GROUP BY s, d"
# (a, b): 1,000 combinations, of 500,000 as independent columns; each u row joins four v rows. A
# join's keys hold as many combinations as they hold on the side that holds fewer: without groups
# v's 4,000 rows, so a quarter of the rows; with u's group 1,000.
JOIN = "SELECT u.k, v.x FROM {u} u JOIN {v} v ON u.a = v.a AND u.b = v.b"
ESTIMATED = {"aggregate": (GROUP_BY, "AggregateExec", "a GROUP BY of correlated columns"),
             "join": (JOIN, "HashJoinExec", "a join on correlated keys")}
estimated_before = {}


def estimated(suite, kind):
    sql, operator, _ = ESTIMATED[kind]
    return suite.estimate(sql.format(u=suite.name(U), v=suite.name(V)), operator)


def adoption(suite):
    suite.create(U, f"SELECT {row()} FROM {suite.source()}")
    v = suite.name(V)
    suite.sql(f"DROP TABLE IF EXISTS {v} PURGE")
    suite.sql(f"CREATE TABLE {v} USING iceberg AS SELECT id AS x, id % 1000 AS a, id % 500 AS b, "
              f"CONCAT('v', id % 3) AS label FROM range(4000)")
    # Statistics of every column and of no group, computed as ANALYZE computes them, so that the
    # estimates without groups are of the same sketches of single columns as those with them.
    suite.compute(U, [])
    listed, _ = suite.statistics(U)
    check("adoption: the fresh table counts no groups", listed == {}, f"{listed}")
    # The planning of each wants its group of u.
    for kind in ESTIMATED:
        estimated_before[kind] = estimated(suite, kind)
    suite.sql(f"ANALYZE TABLE {suite.name(U)} COMPUTE STATISTICS FOR ALL COLUMNS")
    listed, _ = suite.statistics(U)
    missing = [group for group in ("a,b", "s,d") if group not in (listed or {})]
    check("adoption: ANALYZE ... FOR ALL COLUMNS counts the groups planning wanted", not missing,
          f"missing {missing}; listed {listed}" if missing else f"{listed}")
    # Of the rows' definition: a SQL count would run the estimated aggregation.
    suite.within("adoption: the adopted groups' counts are those of their combinations", U,
                 ["a,b", "s,d"], exact={"a,b": 1000, "s,d": 21900})


def estimates(suite):
    if not estimated_before:
        check("estimates: the adoption table exists", False, "run adoption first")
        return
    for kind, (sql, _, label) in ESTIMATED.items():
        on = estimated(suite, kind)
        suite.set_option(False)
        try:
            off = estimated(suite, kind)
        finally:
            suite.set_option(True)
        sql = sql.format(u=suite.name(U), v=suite.name(V))
        actual = suite.value(f"SELECT COUNT(*) FROM ({sql})")
        before = estimated_before[kind]
        q_error = max(on, actual, 1) / max(min(on, actual), 1)
        check(f"estimates: {label} is estimated close to its rows with the option on",
              q_error <= ESTIMATE_ERROR,
              f"estimate {on}, actual {actual}, q-error {q_error:.2f}; without groups {before}")
        check(f"estimates: {label} is estimated without groups with the option off", off == before,
              f"off {off}, before the groups {before}, on {on}")


def answers(suite):
    if not estimated_before:
        check("answers: the adoption table exists", False, "run adoption first")
        return
    u, v = suite.name(U), suite.name(V)
    queries = {
        "join on two keys": f"""SELECT v.label, COUNT(*), SUM(u.k) FROM {u} u JOIN {v} v
            ON u.a = v.a AND u.b = v.b GROUP BY v.label""",
        "self join on two keys": f"""SELECT COUNT(*), SUM(x.k - y.k) FROM {u} x JOIN {u} y
            ON x.a = y.a AND x.b = y.b WHERE x.id % 1000 = 7 AND y.id % 997 = 3""",
        "aggregation on two columns": f"SELECT a, b, COUNT(*), SUM(k) FROM {u} GROUP BY a, b",
        "aggregation on three columns": f"""SELECT s, d, n, COUNT(*), MAX(k) FROM {u}
            WHERE a < 50 GROUP BY s, d, n""",
        "aggregation with NULL keys": f"SELECT n, m, COUNT(*) FROM {u} GROUP BY n, m",
        "semi join": f"""SELECT COUNT(*), SUM(k) FROM {u} u LEFT SEMI JOIN
            (SELECT a, b FROM {v} WHERE label = 'v1') v ON u.a = v.a AND u.b = v.b""",
        "anti join": f"""SELECT COUNT(*), SUM(k) FROM {u} u WHERE NOT EXISTS
            (SELECT 1 FROM {v} v WHERE v.a = u.a AND v.b = u.b AND v.label = 'v2')""",
        "three tables": f"""SELECT v.label, u.s, COUNT(*), SUM(g.c) FROM {u} u
            JOIN {v} v ON u.a = v.a AND u.b = v.b
            JOIN (SELECT s, d, COUNT(*) AS c FROM {u} GROUP BY s, d) g ON u.s = g.s AND u.d = g.d
            WHERE u.n IS NOT NULL AND v.x < 2000 GROUP BY v.label, u.s""",
    }
    for label, sql in queries.items():
        got = {}
        for value in (True, False):
            suite.set_option(value)
            try:
                got[value] = sorted((tuple(r) for r in suite.sql(sql)), key=repr)
            except Exception as error:  # noqa: BLE001 - a query that fails fails its check
                got[value] = f"error: {str(error).splitlines()[0][:300]}"
        suite.set_option(True)
        same = got[True] == got[False] and not isinstance(got[True], str)
        size = len(got[True]) if isinstance(got[True], list) else got[True]
        check(f"answers: {label} answers alike with the option on and off", same,
              f"{size} rows" if same else f"on {str(got[True])[:200]}; off {str(got[False])[:200]}")


CHECKS = {"compute": compute, "append": append, "delete": delete, "analyze": analyze,
          "overwrite": overwrite, "adoption": adoption, "estimates": estimates, "answers": answers}


def main():
    selected = sys.argv[1:] or list(CHECKS)
    unknown = [name for name in selected if name not in CHECKS]
    if unknown:
        sys.exit(f"unknown checks {unknown}; the checks are {list(CHECKS)}")
    session = SparkSession.builder.remote(LAKESERVE).create()
    suite = Suite(session)
    print(f"column groups: {suite.catalog}.{suite.schema}, {ROWS} rows", flush=True)
    database = f"{suite.catalog}.{suite.schema}"
    created = not suite.sql(f"SHOW DATABASES IN {suite.catalog} LIKE '{suite.schema}'")
    suite.sql(f"CREATE DATABASE IF NOT EXISTS {database}" + (f" LOCATION '{LOCATION}'" if LOCATION else ""))
    started = time.time()
    failed_table = False
    for name in selected:
        if failed_table and name in ("append", "delete", "analyze", "overwrite"):
            check(f"{name}: finished", False, "compute, which makes its table, did not finish")
            continue
        try:
            CHECKS[name](suite)
        except Exception as error:  # a check that cannot finish fails
            check(f"{name}: finished", False, re.sub(r"\s+", " ", str(error))[:400])
            failed_table = failed_table or name == "compute"
    for table in ("cg_t", U, V, SOURCE, SOURCE_MORE):
        try:
            suite.sql(f"DROP TABLE IF EXISTS {suite.name(table)} PURGE")
        except Exception as error:  # noqa: BLE001
            check(f"cleanup: drop {table}", False, str(error).splitlines()[0][:200])
    if created:
        try:
            suite.sql(f"DROP DATABASE IF EXISTS {database}")
        except Exception as error:  # noqa: BLE001
            check(f"cleanup: drop {database}", False, str(error).splitlines()[0][:200])
    print(f"{sum(results)} of {len(results)} checks passed in {time.time() - started:.0f} s")
    try:
        session.stop()
    except Exception:  # noqa: BLE001
        pass
    sys.stdout.flush()
    os._exit(0 if results and all(results) else 1)


if __name__ == "__main__":
    main()
