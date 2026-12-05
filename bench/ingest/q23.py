"""Questions 2 and 3: efficiency over long steady runs, and query latency at three sizes.

Per engine configuration (ls-on: Lakeserve branch with maintenance, ls-off: without, ch:
ClickHouse async insert with wait_for_async_insert=1):

  small   fresh table, load 1M wide rows, query suite during ingest / after / cold (Q3 at 1M)
  steady  fresh table, 60 min at 2,000 wide spans/s open loop, sampled every minute (Q2), settle,
          then load to 10M rows and run the query suite (Q3 at 10M)
  large   fresh table, load 100M narrow rows closed loop, sampled every minute (Q2 large), settle,
          then the query suite without the text search (Q3 at 100M)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import statistics
import subprocess
import threading
import time
from pathlib import Path

import lib
from lib import log

SEED = 23
DENSITY = 2000.0
# Simulated time of row 0 for every engine: 2026-12-01T00:00:00Z, so tables hold the same rows.
T0 = 1796083200.0


def mix(z: int) -> int:
    m = (1 << 64) - 1
    z &= m
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & m
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & m
    return z ^ (z >> 31)


def trace_id(seed: int, index: int) -> str:
    n = index // 8
    m = (1 << 64) - 1
    return f"{mix(seed ^ n ^ 0x7472616365000001):016x}{mix(((n + 0x7472616365000002) & m) ^ seed):016x}"


def ts(epoch: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(epoch)) + f".{int(round((epoch % 1) * 1e6)) % 1000000:06d}"


def queries(engine: str, anchor: float, tid: str, width: str) -> dict[str, str]:
    t, h, d = ts(anchor), ts(anchor - 3600), ts(anchor - 86400)
    if engine == "ls":
        lit = lambda x: f"TIMESTAMP '{x}'"
        p99 = "percentile_approx(duration_ns, 0.99)"
        hour = "date_trunc('hour', start_time)"
        err = "sum(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) / count(*)"
    else:
        lit = lambda x: f"toDateTime64('{x}', 6, 'UTC')"
        p99 = "quantile(0.99)(duration_ns)"
        hour = "toStartOfHour(start_time)"
        err = "countIf(status = 'ERROR') / count()"
    q = {
        "point_lookup": f"SELECT span_id, parent_span_id, name, service, start_time, duration_ns, status FROM spans WHERE trace_id = '{tid}' ORDER BY start_time, span_id",
        "service_last_hour": f"SELECT span_id, name, start_time, duration_ns, status FROM spans WHERE service = 'retriever' AND start_time >= {lit(h)} AND start_time < {lit(t)} ORDER BY start_time DESC, span_id LIMIT 1000",
        "p99_by_model_day": f"SELECT model, count(*) AS n, {p99} AS p99 FROM spans WHERE start_time >= {lit(d)} AND start_time < {lit(t)} AND model IS NOT NULL GROUP BY model ORDER BY model",
        "top100_traces_day": f"SELECT trace_id, sum(cost) AS total_cost, count(*) AS spans FROM spans WHERE start_time >= {lit(d)} AND start_time < {lit(t)} GROUP BY trace_id ORDER BY total_cost DESC, trace_id LIMIT 100",
        "error_rate_service_hour": f"SELECT service, {hour} AS hour, count(*) AS spans, {err} AS error_rate FROM spans WHERE start_time >= {lit(d)} AND start_time < {lit(t)} GROUP BY service, {hour} ORDER BY service, hour",
        "text_search_hour": f"SELECT count(*) FROM spans WHERE start_time >= {lit(h)} AND start_time < {lit(t)} AND input LIKE '%zebracorn%'",
        "count": "SELECT count(*) FROM spans",
    }
    if width == "narrow":
        q.pop("text_search_hour")
    return q


def normalize(rows: list[list]) -> list[tuple]:
    out = []
    for row in rows:
        r = []
        for v in row:
            if v is None:
                r.append(None)
                continue
            s = str(v)
            if len(s) >= 19 and s[4] == "-" and s[10] in "T ":
                s = s.replace("T", " ").rstrip("Z")
                if "." in s:
                    s = s.rstrip("0").rstrip(".")
                r.append(s)
                continue
            try:
                f = float(s)
                r.append(float(f"{f:.6g}"))
            except ValueError:
                r.append(s)
        out.append(tuple(r))
    return out


def time_query(server: lib.Server, sql: str) -> tuple[float, list | None, str | None]:
    t = time.perf_counter()
    try:
        rows = server.query(sql, timeout=900)
        return time.perf_counter() - t, rows, None
    except Exception as e:
        return time.perf_counter() - t, None, str(e)[:400]


class Background:
    """A generator run on its own thread."""

    def __init__(self, args: list[str], out: Path):
        self.args, self.out = args, out
        self.lines: list[dict] = []
        self.error: str | None = None
        self.procs: list = []
        self.thread = threading.Thread(target=self.run, daemon=True)

    def stop(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        self.thread.join()

    def run(self) -> None:
        try:
            self.lines = lib.gen(self.args, self.out, holder=self.procs)
        except Exception as e:
            self.error = str(e)

    def summary(self) -> dict | None:
        s = [l for l in self.lines if l.get("type") == "summary"]
        return s[-1] if s else None


def gen_pids() -> list[int]:
    out = lib.sh("pgrep -f 'lakeserve-bench ingest'")
    return [int(x) for x in out.split()] if out else []


class Run:
    def __init__(self, a, config: str, phase: str):
        self.a, self.config, self.phase = a, config, phase
        self.name = f"{phase}-{config}"
        self.out = a.out / self.name
        self.out.mkdir(parents=True, exist_ok=True)
        self.data = lib.ROOT / "data" / self.name
        self.expected: dict = {}
        self.next_index = 0
        self.t0 = T0
        self.server: lib.Server | None = None
        self.poller: lib.IngestPoller | None = None
        self.events = self.out / "events.jsonl"
        self.results = self.out / "results.jsonl"
        self.width = "narrow" if phase == "large" else "wide"

    def event(self, kind: str, **kw) -> None:
        row = {"t": time.time(), "event": kind, "uptime": lib.uptime(), **kw}
        if self.poller is not None:
            row["pauses_so_far"] = lib.pause_summary(self.poller.rows)
        with open(self.events, "a") as f:
            f.write(json.dumps(row) + "\n")
        log(f"[{self.name}] {kind} {kw if len(json.dumps(kw)) < 400 else ''}")

    def result(self, **kw) -> None:
        with open(self.results, "a") as f:
            f.write(json.dumps({"t": time.time(), **kw}) + "\n")

    def start(self, fresh: bool = True) -> None:
        if fresh:
            shutil.rmtree(self.data, ignore_errors=True)
        if self.config == "ch":
            self.server = lib.start_clickhouse(self.data, self.name, log_dir=self.out)
        else:
            self.server = lib.start_lakeserve(lib.LS_BRANCH_BIN, self.data, self.name,
                                              maintenance=self.config == "ls-on", log_dir=self.out)
            if self.poller is not None:
                self.poller.stop_event.set()
            self.poller = lib.IngestPoller(self.server, self.out / "ingest-poll.jsonl")
            self.poller.start()

    def mode(self) -> str:
        return "async1" if self.config == "ch" else "durable"

    def gen_args(self, extra: list[str]) -> list[str]:
        assert self.server is not None
        return lib.target_args(self.server, self.mode()) + [
            "--seed", str(SEED), "--row-offset", str(self.next_index), "--t0", f"{self.t0:.3f}",
            "--density", str(DENSITY), "--width", self.width, *extra]

    def account(self, summary: dict | None) -> None:
        if summary:
            lib.add_expected(self.expected, summary)
            self.next_index = summary["next_index"]

    def load(self, rows: int, label: str, clients: int = 32, batch: int = 100) -> dict:
        lines = lib.gen(self.gen_args(["--mode", "closed", "--clients", str(clients), "--batch", str(batch),
                                       "--total-rows", str(rows), "--duration", "86400", "--report-every", "60",
                                       "--label", label]), self.out / "gen.jsonl")
        s = [l for l in lines if l["type"] == "summary"][-1]
        self.account(s)
        return s

    def anchor(self) -> float:
        return self.t0 + self.next_index / DENSITY

    def check(self, label: str) -> dict:
        assert self.server is not None
        waited = lib.wait_published(self.server, self.expected.get("rows", 0), timeout=900)
        r = lib.check(self.server, self.expected)
        r["wait_visible_s"] = waited
        self.result(kind="check", label=label, **r)
        self.event("check", label=label, passed=r["pass"], exact=r["exact"], got=r["got"]["rows"],
                   expected=self.expected.get("rows"), unknown=self.expected.get("unknown_rows"))
        return r

    def suite(self, label: str, reps: int, during: bool) -> None:
        """Runs every query reps times (after one unmeasured run when not during ingest)."""
        assert self.server is not None
        bg = None
        if during:
            bg = Background(self.gen_args(["--mode", "open", "--clients", "32", "--batch", "20",
                                           "--rates", str(int(DENSITY)), "--duration", "100000",
                                           "--report-every", "0", "--label", f"during-{label}"]),
                            self.out / "gen.jsonl")
            bg.args[bg.args.index("--duration") + 1] = "3600"
            bg.thread.start()
            time.sleep(20)
        anchor = self.anchor()
        tid = trace_id(SEED, int(self.next_index * 0.37))
        qs = queries(self.server.engine, anchor, tid, self.width)
        load0 = lib.uptime()
        for name, sql in qs.items():
            times, errors, rows = [], [], None
            if not during:
                time_query(self.server, sql)
            for _ in range(reps):
                dt, r, err = time_query(self.server, sql)
                if err:
                    errors.append(err)
                else:
                    times.append(dt)
                    rows = r
            self.result(kind="query", label=label, query=name, during_ingest=during, reps=reps,
                        times=times, median=statistics.median(times) if times else None,
                        min=min(times) if times else None, errors=errors, anchor=ts(anchor), trace_id=tid,
                        rows_returned=len(rows) if rows is not None else None,
                        answer=normalize(rows)[:5] if rows is not None else None,
                        answer_hash=hashlib.md5(json.dumps(normalize(rows), sort_keys=True, default=str).encode()).hexdigest() if rows is not None else None,
                        answer_full=normalize(rows) if rows is not None and len(rows) <= 200 else None,
                        table_rows_approx=self.next_index)
            log(f"[{self.name}] {label} {name}: median {statistics.median(times) if times else None} min {min(times) if times else None} errors {len(errors)}")
        if bg:
            bg.stop()
            self.account(bg.summary())
            if bg.error:
                self.event("generator_error", error=bg.error)
            s = bg.summary()
            if s:
                self.result(kind="during_ingest_load", label=label, rows_per_s=s["rows_per_s"],
                            lat_p50_ms=s["lat_p50_ms"], lat_p99_ms=s["lat_p99_ms"], errors=s["errors"])
        self.event("suite_done", label=label, load_before=load0)

    def cold(self, label: str) -> None:
        """Each query once on a restarted server with the data's page cache dropped."""
        assert self.server is not None
        qs = queries(self.server.engine, self.anchor(), trace_id(SEED, int(self.next_index * 0.37)), self.width)
        for name, sql in qs.items():
            self.server.stop()
            if self.server.engine == "ls":
                shutil.rmtree(self.data / "cache", ignore_errors=True)
            n = lib.evict_page_cache(self.data)
            self.start(fresh=False)
            dt, r, err = time_query(self.server, sql)
            self.result(kind="query", label=label, query=name, during_ingest=False, reps=1, cold=True,
                        times=[dt] if not err else [], median=dt if not err else None, min=dt if not err else None,
                        errors=[err] if err else [], evicted_files=n, anchor=ts(self.anchor()))
            log(f"[{self.name}] {label} cold {name}: {dt:.3f} {err or ''}")

    def settle_sample(self, sampler: lib.Sampler, minutes: float) -> None:
        self.event("settle_start", minutes=minutes)
        time.sleep(minutes * 60)
        self.event("settle_end", sample=sampler.sample())

    def finish(self) -> None:
        if self.poller is not None:
            self.event("ingest_pauses", summary=self.poller.finish())
            self.poller = None
        if self.server:
            s = self.server.stop()
            self.event("stopped", seconds=s)
        self.event("data_deleted", bytes=lib.du(self.data))
        subprocess.run(["chmod", "-R", "u+w", str(self.data)], capture_output=True)
        shutil.rmtree(self.data, ignore_errors=True)


def run_small(a, config: str) -> None:
    r = Run(a, config, "small")
    r.event("start", host=lib.uptime())
    r.start()
    assert r.server
    r.server.create_table()
    s = r.load(a.small_rows, "load-1M")
    r.event("loaded", rows_per_s=s["rows_per_s"], seconds=s["seconds"], errors=s["errors"])
    r.check("after-1M")
    r.suite("1M-after", a.reps, during=False)
    r.cold("1M-cold")
    r.suite("1M-during", a.reps, during=True)
    r.check("after-during-1M")
    r.finish()


def run_steady(a, config: str) -> None:
    r = Run(a, config, "steady")
    r.event("start", host=lib.uptime())
    r.start()
    assert r.server
    r.server.create_table()
    sampler = lib.Sampler(r.server, r.out / "samples.jsonl", interval=60, my_pids=gen_pids)
    sampler.start()
    r.event("steady_start", sample=sampler.sample())
    lines = lib.gen(r.gen_args(["--mode", "open", "--clients", "32", "--batch", "20", "--rates", str(int(DENSITY)),
                                "--duration", str(a.steady_seconds), "--probe-interval-ms", "2000",
                                "--report-every", "60", "--max-backlog-seconds", "60", "--stop-p99-ms", "600000",
                                "--label", "steady"]), r.out / "gen.jsonl")
    s = [l for l in lines if l["type"] == "summary"][-1]
    r.account(s)
    r.event("steady_end", sample=sampler.sample(), gen_cpu_s=s.get("gen_cpu_s"), rows=s["rows"], errors=s["errors"], low_disk=sampler.low_disk)
    r.check("after-steady")
    r.settle_sample(sampler, a.settle_minutes)
    if a.steady_q3:
        s = r.load(max(0, a.mid_rows - r.next_index), "load-to-10M")
        r.event("loaded_10M", rows_per_s=s["rows_per_s"], seconds=s["seconds"], errors=s["errors"], sample=sampler.sample(),
                rows_in_table=r.next_index, low_disk=sampler.low_disk)
        r.check("after-10M")
        r.suite("10M-after", a.reps, during=False)
        sampler.finish()
        r.cold("10M-cold")
        r.suite("10M-during", a.reps, during=True)
        r.check("after-during-10M")
    else:
        sampler.finish()
    r.finish()


def run_large(a, config: str) -> None:
    r = Run(a, config, "large")
    r.event("start", host=lib.uptime())
    r.start()
    assert r.server
    r.server.create_table()
    sampler = lib.Sampler(r.server, r.out / "samples.jsonl", interval=60, my_pids=gen_pids)
    sampler.start()
    r.event("large_start", sample=sampler.sample())
    s = r.load(a.large_rows, "load-100M", clients=32, batch=1000)
    r.event("large_end", sample=sampler.sample(), gen_cpu_s=s.get("gen_cpu_s"), rows=s["rows"], errors=s["errors"],
            rows_per_s=s["rows_per_s"], seconds=s["seconds"], low_disk=sampler.low_disk)
    r.check("after-100M")
    r.settle_sample(sampler, a.settle_minutes)
    r.suite("100M-after", a.reps, during=False)
    sampler.finish()
    r.cold("100M-cold")
    r.suite("100M-during", a.reps, during=True)
    r.check("after-during-100M")
    r.finish()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--phases", default="small,steady,large")
    p.add_argument("--configs", default="ls-on,ls-off,ch")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--steady-seconds", type=float, default=3600)
    p.add_argument("--settle-minutes", type=float, default=11)
    p.add_argument("--large-rows", type=int, default=100_000_000)
    p.add_argument("--small-rows", type=int, default=1_000_000)
    p.add_argument("--mid-rows", type=int, default=10_000_000)
    p.add_argument("--steady-q3", action=argparse.BooleanOptionalAction, default=True)
    a = p.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    for phase in a.phases.split(","):
        for config in a.configs.split(","):
            log(f"=== {phase} {config} {lib.uptime()}")
            try:
                {"small": run_small, "steady": run_steady, "large": run_large}[phase](a, config)
            except Exception as e:
                log(f"!!! {phase} {config} failed: {e!r}")
                with open(a.out / "failures.jsonl", "a") as f:
                    f.write(json.dumps({"t": time.time(), "phase": phase, "config": config, "error": repr(e)}) + "\n")
                lib.sh(f"pkill -f 'data-dir {lib.ROOT}/data/{phase}-{config}'")
                lib.sh(f"pkill -f '{lib.ROOT}/data/{phase}-{config}/etc'")


if __name__ == "__main__":
    main()
