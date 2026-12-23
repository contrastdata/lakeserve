"""The write suite: Lakeserve writes Iceberg tables as Spark does.

Every scenario (scenarios.py) runs the same statements on two copies of a table: Spark writes
one, Lakeserve the other, after Spark has set both up alike. The suite then compares the
copies: rows (read by both engines, each also reading the other's copy), schema, partition
specs, sort order, properties, refs, the snapshots the statements added, the files' kinds,
metrics and Parquet schemas, row lineage on v3, and the statements' errors. After each of
Lakeserve's writes Lakeserve reads its copy at once (read-your-writes).

A scenario passes, fails, or is expected to fail (xfail, with a reason); one expected to fail
that passes is reported as XPASS. Checks that fail everywhere for a known reason (KNOWN in
scenarios.py) are reported apart. The exit status is non-zero on any unexpected failure.

Usage: python run.py [options]   (see --help; README.md in this directory)
"""

import argparse
import concurrent.futures
import csv
import dataclasses
import faulthandler
import json
import os
import re
import signal
import sys
import threading
import time
import traceback

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aws  # noqa: E402
import checks  # noqa: E402
import scenarios  # noqa: E402

PROTECTED = re.compile(r"^lakeserve_(tpch|tpcds|clickbench|s1|verify)")


@dataclasses.dataclass
class Outcome:
    """What one engine's run of a statement gave: rows, or an error and its class."""

    rows: list = None
    error: str = None
    error_class: str = None
    seconds: float = 0.0

    @property
    def ok(self):
        return self.error is None

    def brief(self):
        return "ok" if self.ok else f"{self.error_class or '-'}: {self.error}"


def bounded(function, timeout=60):
    """Calls `function` in a thread for at most `timeout` seconds; whether it returned."""
    thread = threading.Thread(target=function, daemon=True)
    thread.start()
    thread.join(timeout)
    return not thread.is_alive()


def execute(session, statement, ctx, timeout):
    """Runs a statement (SQL text or a function of the session and context) with a deadline."""
    result = {}

    def target():
        try:
            if callable(statement):
                rows = statement(session, ctx)
            else:
                rows = session.sql(ctx.format(statement) if ctx else statement).collect()
            result["rows"] = rows if isinstance(rows, list) else None
        except Exception as error:  # noqa: BLE001 - every failure is an outcome
            result["error"] = error

    start = time.time()
    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    seconds = time.time() - start
    if thread.is_alive():
        bounded(lambda: _quietly(session.interruptAll))
        return Outcome(error=f"timed out after {timeout:.0f} s", error_class="TIMEOUT", seconds=seconds)
    if "error" in result:
        error = result["error"]
        return Outcome(error=checks.first_line(error), error_class=checks.error_class(error), seconds=seconds)
    return Outcome(rows=result.get("rows"), seconds=seconds)


def _quietly(function):
    try:
        function()
    except Exception:  # noqa: BLE001 - cleanup of a session that may be gone
        pass


class Context:
    """One copy's names and services, as statements and steps see them."""

    def __init__(self, run, scenario, engine):
        self.run, self.engine = run, engine
        prefix = f"w_{scenario.slug}_{'s' if engine == 'spark' else 'l'}"
        self.names = {"db": run.database, **{k: f"{run.database}.{v}" for k, v in run.fixtures.items()}}
        for key in scenario.tables:
            self.names[key] = f"{run.database}.{prefix}" + ("" if key == "t" else f"_{key}")
            self.names[f"{key}_name"] = self.names[key].split(".", 1)[1]
        self.names["location"] = f"{run.warehouse}/{run.database}.db/{prefix}_loc"

    def format(self, text):
        return re.sub(r"\{(\w+)\}", lambda m: self.names.get(m.group(1), m.group(0)), text)

    def metadata(self, key="t"):
        """The table's current metadata JSON, or None if it does not exist."""
        try:
            return self.run.catalog.load_table(self.run.database, self.names[f"{key}_name"])["metadata"]
        except RuntimeError as error:
            if " 404 " in str(error) or "NoSuchTable" in str(error) or "EntityNotFound" in str(error):
                return None
            raise

    def snapshot_ids(self, key="t"):
        """The table's snapshot ids in commit order."""
        return [s["snapshot-id"] for s in checks.snapshots_by_sequence(self.metadata(key) or {})]

    def snapshots(self, key="t"):
        return checks.snapshots_by_sequence(self.metadata(key) or {})


class Run:
    def __init__(self, args):
        self.args = args
        self.database = args.database
        self.warehouse = args.warehouse.rstrip("/")
        self.catalog = aws.catalog(args.glue_account)
        self.fixtures = {name: f"w_fixture_{name}" for name in scenarios.FIXTURES}
        self.local, self.lock, self.sessions = threading.local(), threading.Lock(), []

    def session(self, url, conf=None):
        """This thread's session on `url`, with `conf` set (unset it with `reset`).

        Sessions live as long as the run: closing a Spark Connect session shuts down the
        client's process-wide release pool under a lock that the other sessions' calls wait for.
        """
        sessions = self.local.__dict__.setdefault("sessions", {})
        if url not in sessions:
            sessions[url] = SparkSession.builder.remote(url).create()
            sessions[url].conf.set("spark.sql.session.timeZone", "UTC")
            with self.lock:
                self.sessions.append(sessions[url])
        for key, value in (conf or {}).items():
            sessions[url].conf.set(key, value)
        return sessions[url]

    @staticmethod
    def reset(session, conf):
        for key in conf:
            _quietly(lambda key=key: session.conf.unset(key))

    def spark_sql(self, session, sql, timeout=None):
        outcome = execute(session, sql, None, timeout or self.args.timeout)
        if not outcome.ok:
            raise RuntimeError(f"{sql[:120]}: {outcome.brief()}")
        return outcome.rows

    def drop(self, session, table):
        """Drops a table and its files; through the REST catalog if Spark cannot load it."""
        outcome = execute(session, f"DROP TABLE IF EXISTS {table} PURGE", None, self.args.timeout)
        if not outcome.ok:
            namespace, name = table.split(".", 1)
            try:
                self.catalog.drop_table(namespace, name)
            except Exception:  # noqa: BLE001 - leftovers are removed with the database's prefix
                pass

    def create_fixtures(self, spark):
        self.spark_sql(spark, f"CREATE NAMESPACE IF NOT EXISTS {self.database}")
        for name, statements in scenarios.FIXTURES.items():
            table = f"{self.database}.{self.fixtures[name]}"
            self.drop(spark, table)
            for statement in statements:
                self.spark_sql(spark, statement.format(f=table, db=self.database), timeout=600)

    def cleanup(self, spark):
        tables = [row[1] for row in self.spark_sql(spark, f"SHOW TABLES IN {self.database}")]
        for table in tables:
            self.drop(spark, f"{self.database}.{table}")
        outcome = execute(spark, f"DROP NAMESPACE IF EXISTS {self.database}", None, self.args.timeout)
        prefix = f"{self.warehouse}/{self.database}.db/"
        # Files of failed writes are referenced by no table: remove what is left under the prefix.
        os.system(f"aws s3 rm --quiet --recursive '{prefix}' > /dev/null 2>&1")
        return outcome


@dataclasses.dataclass
class Copy:
    """One engine's copy of a scenario's tables, and what the suite observed of it."""

    engine: str
    ctx: Context
    session: object
    before: dict = dataclasses.field(default_factory=dict)
    lineage: dict = dataclasses.field(default_factory=dict)


def read_all(session, ctx, reads, key, timeout):
    """The rows of each read of table `key`, normalised, or an Outcome on the first failure."""
    out = []
    for read in reads:
        outcome = execute(session, read.replace("{t}", "{" + key + "}"), ctx, timeout)
        if not outcome.ok:
            return outcome
        out.append(checks.rows_of(outcome.rows))
    return out


def compare_reads(got, want, label):
    if isinstance(got, Outcome):
        return [f"{label}: {got.brief()}"]
    return [d for i, (g, w) in enumerate(zip(got, want)) if (d := checks.diff_rows(g, w, f"{label} read {i}"))]


class ScenarioRun:
    def __init__(self, run, scenario):
        self.run, self.scenario, self.args = run, scenario, run.args
        self.failures = {}
        self.variant_metrics = []
        self.raw_variant_file_metrics = []
        self.steps = []

    def fail(self, check, detail):
        self.failures.setdefault(check, []).append(detail)

    def spark_reads(self, spark, copy, key):
        """Spark's reads of a copy's table `key`, after dropping what Spark cached of it."""
        execute(spark.session, f"REFRESH TABLE {copy.ctx.names[key]}", None, self.args.timeout)
        return read_all(spark.session, copy.ctx, self.scenario.reads, key, self.args.timeout)

    def lakeserve_reads(self, lakeserve_session, copy, key, want, wait):
        """Lakeserve's reads of a copy, polled until they equal `want` for up to `wait` seconds."""
        deadline = time.time() + wait
        while True:
            got = read_all(lakeserve_session, copy.ctx, self.scenario.reads, key, self.args.timeout)
            if isinstance(want, Outcome) or got == want or time.time() >= deadline:
                return got
            time.sleep(1)

    def lineage(self, spark_session, ctx):
        rows = execute(spark_session, "SELECT id, _row_id, _last_updated_sequence_number FROM {t}", ctx,
                       self.args.timeout)
        return rows if not rows.ok else {"rows": [tuple(r) for r in rows.rows]}

    def run_steps(self, spark, lakeserve):
        for index, step in enumerate(self.scenario.steps):
            s = execute(spark.session, step.sql, spark.ctx, self.args.timeout)
            l = execute(lakeserve.session, step.sql, lakeserve.ctx, self.args.timeout)
            label = f"step {index + 1} ({step.label or (step.sql if isinstance(step.sql, str) else step.sql.__name__)[:60]})"
            self.steps.append({"step": label, "spark": s.brief(), "lakeserve": l.brief(),
                               "spark_s": round(s.seconds, 2), "lakeserve_s": round(l.seconds, 2)})
            if step.error is None and not s.ok:
                self.fail("spark", f"{label}: Spark failed: {s.brief()}")
            elif step.error is not None and s.ok:
                self.fail("spark", f"{label}: Spark succeeded where {step.error} was expected")
            elif step.error not in (None, "any") and not (s.error_class or "").startswith(step.error):
                self.fail("spark", f"{label}: Spark raised {s.brief()}, expected {step.error}")
            if s.ok and not l.ok:
                self.fail("statement", f"{label}: {l.brief()}")
            elif not s.ok and l.ok:
                self.fail("error", f"{label}: Spark raised {s.error_class}, Lakeserve succeeded")
            elif not s.ok and not l.ok and step.error != "any" and s.error_class \
                    and l.error_class != s.error_class:
                self.fail("error-class", f"{label}: Spark {s.error_class}, Lakeserve {l.brief()}")
            if step.result and s.ok and l.ok:
                project = step.result if callable(step.result) else (lambda rows: rows)
                diff = checks.diff_rows(checks.rows_of(project(l.rows)), checks.rows_of(project(s.rows)),
                                        f"{label} result")
                if diff:
                    self.fail("result", diff)
            if l.ok and step.write and self.scenario.ryw:
                self.read_your_writes(spark, lakeserve, label)

    def read_your_writes(self, spark, lakeserve, label):
        for key in self.scenario.compare:
            got = read_all(lakeserve.session, lakeserve.ctx, self.scenario.reads, key, self.args.timeout)
            want = self.spark_reads(spark, lakeserve, key)
            if isinstance(want, Outcome):
                continue  # Spark cannot read the table: the final checks report it
            for detail in compare_reads(got, want, f"{label}, {key}"):
                self.fail("ryw", detail)

    def compare_copies(self, spark, lakeserve):
        for key in self.scenario.compare:
            reference = self.spark_reads(spark, spark, key)
            of_lakeserve = self.spark_reads(spark, lakeserve, key)
            if isinstance(reference, Outcome):
                if not isinstance(of_lakeserve, Outcome):
                    self.fail("contents", f"{key}: Spark cannot read its own copy ({reference.brief()}), "
                              "but reads Lakeserve's")
                continue
            if isinstance(of_lakeserve, Outcome):
                self.fail("contents", f"{key}: Spark cannot read Lakeserve's copy: {of_lakeserve.brief()}")
            else:
                for detail in compare_reads(of_lakeserve, reference, f"{key}, Spark reading Lakeserve's"):
                    self.fail("contents", detail)
            got = self.lakeserve_reads(lakeserve.session, spark, key, reference, self.args.staleness)
            for detail in compare_reads(got, reference, f"{key}, Lakeserve reading Spark's"):
                self.fail("read-spark", detail)
            if not isinstance(of_lakeserve, Outcome):
                got = self.lakeserve_reads(lakeserve.session, lakeserve, key, of_lakeserve, self.args.staleness)
                for detail in compare_reads(got, of_lakeserve, f"{key}, Lakeserve reading its own"):
                    self.fail("read-own", detail)
            self.compare_metadata(spark, lakeserve, key)

    def compare_metadata(self, spark, lakeserve, key):
        s_meta, l_meta = spark.ctx.metadata(key), lakeserve.ctx.metadata(key)
        if s_meta is None or l_meta is None:
            if (s_meta is None) != (l_meta is None):
                self.fail("exists", f"{key}: Spark's copy {'exists' if s_meta else 'missing'}, "
                          f"Lakeserve's {'exists' if l_meta else 'missing'}")
            return
        for check, details in checks.metadata_checks(s_meta, l_meta, scenarios.DEFAULT_PROPERTIES).items():
            for detail in details:
                self.fail(check, f"{key}: {detail}")
        described = []
        for engine, meta in (("Spark", s_meta), ("Lakeserve", l_meta)):
            statistics, errors = checks.describe_statistics(meta, aws.get_object)
            described.append(statistics)
            for detail in errors:
                self.fail("statistics", f"{key}, {engine}: {detail}")
        for detail in checks.statistics_checks(*described):
            self.fail("statistics", f"{key}: {detail}")
        self.compare_written_statistics(lakeserve, key, checks.written_statistics(l_meta, *described))
        added = [checks.new_snapshots(m, c.before.get(key, set())) for m, c in ((s_meta, spark), (l_meta, lakeserve))]
        for check, details in checks.summary_checks(*added).items():
            for detail in details:
                self.fail(check, f"{key}: {detail}")
        s_files, l_files = self.files(spark, key, s_meta), self.files(lakeserve, key, l_meta)
        if s_files is None or l_files is None:
            self.fail("files", f"{key}: cannot list the files of {'Spark' if s_files is None else 'Lakeserve'}'s copy")
            return
        repeated = checks.repeated_field_ids(s_meta) | checks.repeated_field_ids(l_meta)
        for check, details in {**checks.files_checks(s_files, l_files, repeated),
                               **checks.parquet_checks(s_files["parquet"], l_files["parquet"],
                                                       checks.adaptive_compression(l_meta))}.items():
            for detail in details:
                self.fail(check, f"{key}: {detail}")
        if s_files["partitions"] != l_files["partitions"]:
            self.fail("partitions", f"{key}: " + (checks.diff_rows(l_files["partitions"], s_files["partitions"],
                                                                     "partitions") or ""))
        if self.scenario.lineage and key == "t":
            self.compare_lineage(spark, lakeserve)

    def compare_written_statistics(self, copy, key, written):
        """The distinct counts Lakeserve's writes left against those Spark counts in the snapshots."""
        for snapshot, columns in written.items():
            counts = ", ".join(f"count(DISTINCT `{c.replace('`', '``')}`)" for c in columns)
            outcome = execute(self.spark_session, f"SELECT {counts} FROM {copy.ctx.names[key]} "
                              f"VERSION AS OF {snapshot}", None, self.args.timeout)
            if not outcome.ok:
                self.fail("statistics", f"{key}: cannot count snapshot {snapshot}: {outcome.brief()}")
                continue
            for detail in checks.distinct_count_checks(columns, dict(zip(columns, outcome.rows[0]))):
                self.fail("statistics", f"{key}, snapshot {snapshot}, {detail}")

    def files(self, copy, key, metadata):
        """What the files and partitions tables (read by Spark) and the files' footers show."""
        session = self.spark_session
        name = copy.ctx.names[key]
        files = execute(session, f"SELECT * EXCEPT (readable_metrics) FROM {name}.files", None, self.args.timeout)
        partitions = execute(session, f"SELECT * FROM {name}.partitions", None, self.args.timeout)
        entries = execute(session, f"SELECT data_file.file_path, snapshot_id FROM {name}.entries WHERE status < 2",
                          None, self.args.timeout)
        if not files.ok or not partitions.ok or not entries.ok:
            return None
        added_by = {path: snapshot for path, snapshot in entries.rows}
        location = metadata["location"].rstrip("/") + "/"
        out = {"kinds": set(), "sort_orders": set(), "outside": [], "metrics": {}, "parquet": {}}
        samples = {}
        variant_ids = checks.variant_field_ids(metadata)
        validated_variant_sizes, invalid_variant_sizes = set(), set()
        for row in (r.asDict() for r in files.rows):
            fmt = str(row["file_format"]).upper()
            kind = {0: "data", 1: "position-deletes", 2: "equality-deletes"}[row["content"]]
            out["kinds"].add((kind, fmt, row.get("spec_id")))
            if row["content"] == 0:
                out["sort_orders"].add(row.get("sort_order_id"))
                for metric in checks.METRICS + ["nan_value_counts"]:
                    out["metrics"].setdefault(metric, set()).update((row.get(metric) or {}).keys())
            if not aws.under(row["file_path"], location):
                out["outside"].append(row["file_path"])
            if fmt == "PARQUET":
                samples.setdefault(kind, []).append((row["file_path"], row["file_size_in_bytes"],
                                                     added_by.get(row["file_path"], 0)))
                if row["content"] == 0 and variant_ids:
                    self.raw_variant_file_metrics.append({"engine": copy.engine, "file": row["file_path"],
                        "metrics": {metric: row.get(metric) for metric in checks.METRICS + ["nan_value_counts"]}})
                reported_variant_ids = variant_ids & set(row.get("column_sizes") or {})
                if row["content"] == 0 and reported_variant_ids:
                    try:
                        footer = checks.pq.ParquetFile(checks.io.BufferedReader(checks.RangeFile(
                            lambda r, p=row["file_path"]: aws.get_object(p, r), row["file_size_in_bytes"]),
                            1 << 20)).metadata
                        errors, evidence, valid = checks.variant_metrics_checks(row, variant_ids, footer)
                        for detail in errors:
                            self.fail("metrics", f"{key}, {copy.engine}: {detail}")
                        self.variant_metrics.extend({"engine": copy.engine, **item} for item in evidence)
                        validated_variant_sizes.update(valid)
                        invalid_variant_sizes.update(reported_variant_ids - valid)
                    except Exception as error:
                        invalid_variant_sizes.update(reported_variant_ids)
                        self.fail("metrics", f"{key}, {copy.engine}: cannot validate Variant metrics: {error}")
        out["validated_variant_sizes"] = validated_variant_sizes - invalid_variant_sizes
        for kind, paths in samples.items():
            for path, size in checks.sample_files(paths, self.args.footers):
                try:
                    found = checks.parquet_columns(lambda r, p=path: aws.get_object(p, r), size)
                except Exception as error:  # noqa: BLE001 - an unreadable file is a difference
                    self.fail("parquet.footer", f"{key}, {copy.engine}, {kind} {path}: "
                              f"{type(error).__name__}: {checks.first_line(error)}")
                    continue
                columns = out["parquet"].setdefault(kind, {})
                for column, description in found.items():
                    columns.setdefault(column, set()).add(description)
        keep = ("partition", "spec_id", "record_count", "position_delete_record_count",
                "equality_delete_record_count")
        out["partitions"] = checks.rows_of(tuple(r.asDict().get(k) for k in keep) for r in partitions.rows)
        return out

    def compare_lineage(self, spark, lakeserve):
        def properties(copy):
            final = self.lineage(self.spark_session, copy.ctx)
            if isinstance(final, Outcome):
                return f"unreadable: {final.brief()}"
            before = {r[0]: r[1:] for r in copy.lineage.get("rows", [])}
            rows = final["rows"]
            ids = [r[1] for r in rows if r[1] is not None]
            kept = [r for r in rows if r[0] in before]
            return {"rows": len(rows), "null row ids": len(rows) - len(ids),
                    "duplicate row ids": len(ids) - len(set(ids)),
                    "kept rows with a new row id": sum(1 for r in kept if before[r[0]][0] != r[1]),
                    "kept rows with a new sequence number": sum(1 for r in kept if before[r[0]][1] != r[2]),
                    "null sequence numbers": sum(1 for r in rows if r[2] is None)}

        for detail in checks.compare_dicts("lineage", properties(spark), properties(lakeserve)):
            self.fail("lineage", detail)

    def execute_scenario(self):
        scenario, run = self.scenario, self.run
        spark_session = run.session(self.args.spark, scenario.conf)
        lakeserve_session = run.session(self.args.lakeserve, scenario.conf)
        self.spark_session = spark_session
        spark = Copy("spark", Context(run, scenario, "spark"), spark_session)
        lakeserve = Copy("lakeserve", Context(run, scenario, "lakeserve"), lakeserve_session)
        try:
            for copy in (spark, lakeserve):
                for key in scenario.tables:
                    run.drop(spark_session, copy.ctx.names[key])
                for statement in scenario.setup:
                    outcome = execute(spark_session, statement, copy.ctx, self.args.timeout)
                    if not outcome.ok:
                        raise RuntimeError(f"setup {statement if isinstance(statement, str) else statement.__name__}"
                                           f": {outcome.brief()}")
                for key in scenario.tables:
                    copy.before[key] = set(copy.ctx.snapshot_ids(key))
                if scenario.lineage:
                    found = self.lineage(spark_session, copy.ctx)
                    copy.lineage = found if isinstance(found, dict) else {}
            self.run_steps(spark, lakeserve)
            self.compare_copies(spark, lakeserve)
        finally:
            if not self.args.keep:
                for copy in (spark, lakeserve):
                    for key in scenario.tables:
                        run.drop(spark_session, copy.ctx.names[key])
            for session in (spark_session, lakeserve_session):
                bounded(lambda session=session: run.reset(session, scenario.conf))

    def result(self):
        start = time.time()
        error = None
        try:
            self.execute_scenario()
        except Exception as exc:  # noqa: BLE001 - a broken scenario is reported, not fatal
            error = f"{type(exc).__name__}: {exc}"
            traceback.print_exc()
        scenario = self.scenario
        failing = {c: d for c, d in self.failures.items() if d}
        known_global = {c: r for c, r in scenarios.KNOWN.items() if c not in scenario.known}
        own = set(failing) - set(known_global)
        xfail = scenario.expected_failure(self.args.mode)
        xpassed = sorted(c for c in scenario.known if c not in failing)
        if error:
            status, reason = "ERROR", error
        elif xfail:
            status, reason = ("XFAIL" if own else "XPASS"), xfail
        elif own - set(scenario.known):
            status, reason = "FAIL", ""
        elif xpassed:
            status, reason = "XPASS", "; ".join(f"{c}: {scenario.known[c]}" for c in xpassed)
        elif own:
            status, reason = "XFAIL", "; ".join(f"{c}: {scenario.known[c]}" for c in sorted(own))
        else:
            status, reason = "PASS", ""
        return {"scenario": scenario.name, "group": scenario.name.split("/", 1)[0], "mode": self.args.mode,
                "status": status, "reason": reason, "failing": failing,
                "unexpected": sorted(own - set(scenario.known)) if not xfail else [],
                "steps": self.steps, "variant_metrics": self.variant_metrics, "raw_variant_file_metrics": self.raw_variant_file_metrics, "seconds": round(time.time() - start, 1)}


def summarize(results, out):
    counts = {}
    for r in results:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    lines = [f"{len(results)} scenarios: " + ", ".join(f"{counts.get(s, 0)} {s}" for s in
                                                       ("PASS", "XFAIL", "XPASS", "FAIL", "ERROR"))]
    for r in results:
        if r["status"] in ("FAIL", "ERROR", "XPASS"):
            first = next((f"{c}: {d[0]}" for c in r["unexpected"] for d in [r["failing"][c]]), r["reason"])
            lines.append(f"{r['status']:5} {r['scenario']}: {first}"[:400])
    lines.append("known gaps (KNOWN): scenarios failing each")
    for check, reason in scenarios.KNOWN.items():
        n = sum(1 for r in results if check in r["failing"])
        lines.append(f"  {check}: {n} ({reason})")
    text = "\n".join(lines)
    print(text, flush=True)
    if out:
        with open(f"{out}.json", "w") as f:
            json.dump(results, f, indent=1, default=str)
        with open(f"{out}.csv", "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["scenario", "group", "mode", "status", "failing_checks", "unexpected",
                             "reason", "first_detail", "seconds"])
            for r in results:
                first = next((d[0] for c in (r["unexpected"] or list(r["failing"])) for d in [r["failing"][c]]), "")
                writer.writerow([r["scenario"], r["group"], r["mode"], r["status"], " ".join(sorted(r["failing"])),
                                 " ".join(r["unexpected"]), r["reason"], first[:500], r["seconds"]])
        with open(f"{out}.txt", "w") as f:
            f.write(text + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--lakeserve", default=os.environ.get("LAKESERVE", "sc://localhost:15002"))
    parser.add_argument("--spark", default=os.environ.get("SPARK", "sc://localhost:15003"))
    parser.add_argument("--database", default=os.environ.get("DATABASE", "lakeserve_w_suite"),
                        help="database the suite creates and drops (default lakeserve_w_suite)")
    parser.add_argument("--glue-account", default=os.environ.get("GLUE_ACCOUNT"),
                        help="AWS account of the Glue catalog (default: that of the credentials)")
    parser.add_argument("--warehouse", default=os.environ.get("WAREHOUSE"),
                        help="the catalog's warehouse (default WAREHOUSE)")
    parser.add_argument("--mode", default="one", help="label of the deployment (one, cluster): "
                        "selects mode-specific expected failures")
    parser.add_argument("--jobs", type=int, default=6, help="scenarios run at once")
    parser.add_argument("--timeout", type=float, default=300, help="seconds per statement")
    parser.add_argument("--staleness", type=float, default=15,
                        help="seconds Lakeserve may take to see another writer's commit")
    parser.add_argument("--scenario-timeout", type=float, default=900,
                        help="seconds without any scenario finishing after which the run reports the rest")
    parser.add_argument("--footers", type=int, default=3, help="Parquet footers read per commit and kind of file")
    parser.add_argument("--only", help="regular expression: run the scenarios whose names match")
    parser.add_argument("--list", action="store_true", help="list the scenarios and exit")
    parser.add_argument("--keep", action="store_true", help="keep the database and tables")
    parser.add_argument("--out", help="write OUT.csv, OUT.json and OUT.txt")
    args = parser.parse_args()

    selected = [s for s in scenarios.ALL if not args.only or re.search(args.only, s.name)]
    if args.list:
        for s in selected:
            print(f"{s.name}" + (f"   [xfail: {s.expected_failure(args.mode)}]" if s.expected_failure(args.mode) else ""))
        return
    if PROTECTED.match(args.database):
        sys.exit(f"refusing to write the shared database {args.database}")
    if not os.environ.get("REST_URI"):
        args.glue_account = args.glue_account or aws.account()
    args.warehouse = args.warehouse or aws.default_warehouse(args.glue_account)
    faulthandler.register(signal.SIGUSR1, all_threads=True)  # kill -USR1 prints every thread's stack
    run = Run(args)
    spark = run.session(args.spark)
    run.create_fixtures(spark)
    print(f"{len(selected)} scenarios, {args.jobs} at a time, database {args.database}", flush=True)
    results = []
    log = open(f"{args.out}.jsonl", "w") if args.out else None
    pool = concurrent.futures.ThreadPoolExecutor(args.jobs)
    futures = {pool.submit(ScenarioRun(run, s).result): s for s in selected}
    pending = set(futures)
    while pending:
        done, pending = concurrent.futures.wait(pending, timeout=args.scenario_timeout,
                                                return_when=concurrent.futures.FIRST_COMPLETED)
        if not done:  # nothing finished for a whole scenario timeout: report what still runs
            break
        for future in done:
            r = future.result()
            results.append(r)
            if log:
                log.write(json.dumps(r, default=str) + "\n")
                log.flush()
            print(f"{r['status']:5} {r['scenario']} ({r['seconds']} s)"
                  + (f": {' '.join(r['unexpected'] or sorted(r['failing']))}" if r["failing"] else ""), flush=True)
    for future in pending:
        faulthandler.dump_traceback(all_threads=True)
        results.append({"scenario": futures[future].name, "group": futures[future].name.split("/", 1)[0],
                        "mode": args.mode, "status": "ERROR", "reason": "no progress within the scenario timeout",
                        "failing": {}, "unexpected": [], "steps": [], "seconds": None})
    results.sort(key=lambda r: [s.name for s in selected].index(r["scenario"]))
    if not args.keep:
        run.cleanup(spark)
    summarize(results, args.out)
    sys.stdout.flush()
    # Threads stuck in a client call would keep the process alive.
    os._exit(1 if any(r["status"] in ("FAIL", "ERROR") for r in results) else 0)


if __name__ == "__main__":
    main()
