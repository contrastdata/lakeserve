"""Markdown tables from the JSON lines of q1.py, q23.py and q4.py.

    python3 report.py q1 RESULTS/q1/q1-cells.jsonl
    python3 report.py q23 RESULTS/q23
    python3 report.py q4 RESULTS/q4/q4-results.jsonl
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path


def fmt(v, nd=1):
    if v is None:
        return "-"
    if isinstance(v, float):
        if v < 0:
            return "-"
        if abs(v) >= 100:
            return f"{v:,.0f}"
        return f"{v:.{nd}f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def errors_text(step: dict) -> str:
    e = step.get("errors") or {}
    parts = [f"{k} x{v}" for k, v in e.items()]
    if step.get("unknown_requests"):
        parts.append(f"unknown x{step['unknown_requests']}")
    return ", ".join(parts) or "0"


def sustainable(steps: list[dict]) -> dict | None:
    """The highest step offered at most what was achieved (98%), without failures, and with a P99
    within max(2 x, +250 ms) of the first step's."""
    if not steps:
        return None
    base = steps[0]["lat_p99_ms"]
    limit = max(2 * base, base + 250)
    best = None
    for s in steps:
        ok = (s["rows_per_s"] >= 0.98 * s["offered_rows_per_s"] and not s.get("overloaded")
              and s["failed_requests"] == 0 and s["unknown_requests"] == 0 and 0 <= s["lat_p99_ms"] <= limit)
        if ok:
            best = s
        else:
            break
    return best


def q1(path: Path) -> str:
    rows = [json.loads(l) for l in path.read_text().splitlines() if l.strip()]
    out = []
    modes = []
    for r in rows:
        key = (r["mode"], r.get("width"))
        if key not in modes:
            modes.append(key)
    for mode, width in modes:
        cells = [r for r in rows if r["mode"] == mode and r.get("width") == width and r.get("phase") == "matrix"]
        checks = [r for r in rows if r["mode"] == mode and r.get("width") == width and r.get("phase") == "check"]
        ramps = [r for r in rows if r["mode"] == mode and r.get("width") == width and r.get("phase") == "ramp"]
        out.append(f"\n#### {mode}, {width} rows\n")
        out.append("| Clients | Batch | Rows/s | MB/s (NDJSON) | Ack p50 ms | Ack p99 ms | Ack max ms | Lag p50 ms | Lag p99 ms (n) | Engine cores | Gen cores | Other on 0-7 / 8-11 | Failed / retried |")
        out.append("|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|")
        lags = []
        for c in cells:
            s = c["steps"][-1] if c["steps"] else c["summary"]
            cores = c["engine_cpu_s"] / c["wall_s"]
            out.append("| " + " | ".join([
                fmt(c["clients"]), fmt(c["batch"]), fmt(s["rows_per_s"]), fmt(s["ndjson_mb_per_s"]),
                fmt(s["lat_p50_ms"]), fmt(s["lat_p99_ms"]), fmt(s["lat_max_ms"]),
                fmt(s["lag_p50_ms"]), f"{fmt(s['lag_p99_ms'])} ({s['lag_n']})", fmt(cores, 2), fmt(s.get("gen_cores"), 2),
                f"{c.get('other_on_cpus_0_7', 0):.1f} / {c.get('other_on_cpus_8_11', 0):.1f}",
                errors_text(s)]) + " |")
        for r in ramps:
            steps = r["steps"]
            best = sustainable(steps)
            peak = max(steps, key=lambda s: s["rows_per_s"]) if steps else None
            out.append(f"\nOpen-loop ramp, {r['clients']} clients x {r['batch']} rows ({len(steps)} steps of 30 s): "
                       + (f"sustainable {fmt(best['offered_rows_per_s'])} rows/s ({fmt(best['ndjson_mb_per_s'])} MB/s, p50 {fmt(best['lat_p50_ms'])} / p99 {fmt(best['lat_p99_ms'])} ms)" if best else "no sustainable step")
                       + (f"; peak achieved {fmt(peak['rows_per_s'])} rows/s at offered {fmt(peak['offered_rows_per_s'])} (p99 {fmt(peak['lat_p99_ms'])} ms)" if peak else "") + ".\n")
            out.append("| Offered rows/s | Achieved rows/s | MB/s | p50 ms | p99 ms | max ms | Lag p50 / p99 ms | Gen cores | Failed / retried | Overloaded |")
            out.append("|--:|--:|--:|--:|--:|--:|--:|--:|---|---|")
            for s in steps:
                out.append("| " + " | ".join([fmt(s["offered_rows_per_s"]), fmt(s["rows_per_s"]), fmt(s["ndjson_mb_per_s"]),
                                               fmt(s["lat_p50_ms"]), fmt(s["lat_p99_ms"]), fmt(s["lat_max_ms"]),
                                               f"{fmt(s['lag_p50_ms'])} / {fmt(s['lag_p99_ms'])}", fmt(s.get("gen_cores"), 2),
                                               errors_text(s), str(s.get("overloaded"))]) + " |")
        for ch in checks:
            out.append(f"\nCorrectness: {'PASS' if ch['pass'] else 'FAIL'} (exact={ch['exact']}): table {fmt(ch['got']['rows'])} rows, "
                       f"{fmt(ch['got']['distinct_span_ids'])} distinct span_ids; acknowledged {fmt(ch['expected'].get('rows'))}, "
                       f"unknown {fmt(ch['expected'].get('unknown_rows'))}; sums of duration_ns/input_tokens and rows per service "
                       f"{'equal' if ch['exact'] else 'differ'}. Visible after {fmt(ch.get('wait_visible_s'), 2)} s. "
                       f"Files {fmt(ch.get('live_files'))}, snapshots {fmt(ch.get('snapshots'))}, disk {fmt((ch.get('disk_bytes') or 0) / 1e9, 2)} GB."
                       + (f" Errors: {ch['errors']}" if ch.get("errors") else ""))
    return "\n".join(out)


def q4(path: Path) -> str:
    out = ["| Engine | Seconds | Requests | Rows | Rows/s | MB/s | Ack p50 / p99 / max ms | Lag p50 / p99 ms (n) | Failed / retried | Engine CPU s | Max RSS GB | Check |",
           "|---|--:|--:|--:|--:|--:|--:|--:|---|--:|--:|---|"]
    for l in path.read_text().splitlines():
        r = json.loads(l)
        s = r.get("step") or {}
        c = r.get("check") or {}
        out.append("| " + " | ".join([r["config"], fmt(s.get("seconds")), fmt(s.get("requests")), fmt(s.get("rows")), fmt(s.get("rows_per_s")),
                                       fmt(s.get("ndjson_mb_per_s")), f"{fmt(s.get('lat_p50_ms'))} / {fmt(s.get('lat_p99_ms'))} / {fmt(s.get('lat_max_ms'))}",
                                       f"{fmt(s.get('lag_p50_ms'))} / {fmt(s.get('lag_p99_ms'))} ({s.get('lag_n')})", errors_text(s) if s else "-",
                                       fmt(r.get("engine_cpu_s")), fmt(r.get("max_rss", 0) / 2**30, 2),
                                       ("PASS" if c.get("pass") else "FAIL") + f" ({fmt(c.get('got', {}).get('rows'))} of {fmt(c.get('expected', {}).get('rows'))})"]) + " |")
    return "\n".join(out)




QUERIES = ["point_lookup", "service_last_hour", "p99_by_model_day", "top100_traces_day",
           "error_rate_service_hour", "text_search_hour", "count"]


def q3(root: Path) -> str:
    """Query latency per size: one table per phase (after the load, cold, during ingest)."""
    res = []
    for f in sorted(root.glob("*/results.jsonl")):
        phase, config = f.parent.name.split("-", 1)
        for l in f.read_text().splitlines():
            r = json.loads(l)
            r["config"], r["phase"] = config, phase
            res.append(r)
    out = []
    configs = ["ls-on", "ls-off", "ch"]
    for size in ["1M", "10M", "100M"]:
        rows = [r for r in res if r.get("kind") == "query" and str(r.get("label", "")).startswith(size + "-")]
        if not rows:
            continue
        out.append(f"\n### {size} rows\n")
        for kind, title in [("after", "after ingest stopped: median (min) of warm repetitions, seconds"),
                            ("cold", "cold: one run after a restart and page-cache eviction, seconds"),
                            ("during", "while ingesting 2,000 rows/s: median (min), seconds")]:
            sel = [r for r in rows if r["label"].endswith(kind)]
            if not sel:
                continue
            out.append(f"\n{title}\n")
            out.append("| Query | " + " | ".join(configs) + " | answers equal (after) |")
            out.append("|---|" + "--:|" * len(configs) + "---|")
            for q in QUERIES:
                cells, hashes, answers = [], {}, {}
                for c in configs:
                    m = [r for r in sel if r["config"] == c and r["query"] == q]
                    if not m:
                        cells.append("-")
                        continue
                    r = m[-1]
                    if r.get("errors") and r.get("median") is None:
                        cells.append("ERR: " + r["errors"][0][:60])
                        continue
                    if kind == "cold":
                        cells.append(f"{r['median']:.3f}")
                    else:
                        cells.append(f"{r['median']:.3f} ({r['min']:.3f})" + (f" {len(r['errors'])} err" if r.get("errors") else ""))
                    hashes[c] = r.get("answer_hash")
                    answers[c] = r.get("answer_full") or r.get("answer")
                if all(c == "-" for c in cells):
                    continue
                eq = ""
                if kind == "after" and len(hashes) > 1:
                    if q in ("p99_by_model_day",):
                        eq = "n/a (approximate percentiles differ by engine)"
                    elif q == "count":
                        eq = "see check"
                    else:
                        eq = "yes" if len(set(hashes.values())) == 1 else _tolerant_equal(answers) or "NO: " + ", ".join(f"{k}={v[:6] if v else v}" for k, v in hashes.items())
                out.append(f"| {q} | " + " | ".join(cells) + f" | {eq} |")
    checks = [r for r in res if r.get("kind") == "check"]
    out.append("\nCorrectness checks:\n")
    out.append("| Run | Point | Rows in table | Acknowledged | Unknown | Result | Visible after (s) |")
    out.append("|---|---|--:|--:|--:|---|--:|")
    for r in checks:
        out.append(f"| {r['phase']}-{r['config']} | {r['label']} | {r['got']['rows']:,} | {r['expected'].get('rows', 0):,} | {r['expected'].get('unknown_rows', 0)} | {'PASS' if r['pass'] else 'FAIL'}{'' if r['exact'] else ' (not exact)'} | {r.get('wait_visible_s', -1):.1f} |")
    return "\n".join(out)


def _events(d: Path) -> list[dict]:
    p = d / "events.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


def _gen_summary(d: Path, label: str) -> dict | None:
    p = d / "gen.jsonl"
    if not p.exists():
        return None
    s = [json.loads(l) for l in p.read_text().splitlines()]
    s = [r for r in s if r.get("type") == "summary" and r.get("label") == label]
    return s[-1] if s else None


def _poll_pauses(d: Path, t0: float, t1: float) -> dict:
    import lib
    p = d / "ingest-poll.jsonl"
    if not p.exists():
        return {}
    rows = [json.loads(l) for l in p.read_text().splitlines()]
    return lib.pause_summary([r for r in rows if t0 <= r["t"] <= t1])


def _tolerant_equal(answers: dict, rel: float = 1e-5) -> str | None:
    vals = list(answers.values())
    if any(v is None for v in vals):
        return None
    base, worst, rows = vals[0], 0.0, set()
    for other in vals[1:]:
        if len(other) != len(base):
            return None
        for i, (x, y) in enumerate(zip(base, other)):
            if len(x) != len(y):
                return None
            for a, b in zip(x, y):
                if a == b:
                    continue
                if not (isinstance(a, (int, float)) and isinstance(b, (int, float))):
                    return None
                d = abs(a - b) / max(abs(a), abs(b))
                if d > rel:
                    return None
                worst, _ = max(worst, d), rows.add(i)
    return f"yes within {rel:g} relative: {len(rows)} row(s) differ by at most {worst:.1e} (float sum order)"


def q2(root: Path) -> str:
    out = []
    for phase, start, end, label in [("steady", "steady_start", "steady_end", "steady"), ("large", "large_start", "large_end", "load-100M")]:
        out.append(f"\n### {phase}\n")
        out.append("| | " + " | ".join(["ls-on", "ls-off", "ch"]) + " |")
        out.append("|---|--:|--:|--:|")
        cols = {}
        for c in ["ls-on", "ls-off", "ch"]:
            d = root / f"{phase}-{c}"
            ev = _events(d)
            e0 = next((e for e in ev if e["event"] == start), None)
            e1 = next((e for e in ev if e["event"] == end), None)
            es = next((e for e in ev if e["event"] == "settle_end"), None)
            g = _gen_summary(d, label)
            if not (e0 and e1 and g):
                continue
            a, b = e0["sample"], e1["sample"]
            secs = b["t"] - a["t"]
            nd = g["acked"]["ndjson_bytes"]
            samples = [json.loads(l) for l in (d / "samples.jsonl").read_text().splitlines()]
            samples = [x for x in samples if "rss" in x]
            win = [x for x in samples if a["t"] <= x["t"] <= b["t"]]
            last30 = [x for x in win if x["t"] >= b["t"] - 1800] or win
            med = lambda k: round(statistics.median([x[k] for x in last30 if x.get(k) is not None])) if any(x.get(k) is not None for x in last30) else None
            mx = lambda k: max([x[k] for x in win if x.get(k) is not None], default=None)
            busy = (b["host_busy_s"] - a["host_busy_s"]) - (b["cpu_s"] - a["cpu_s"]) - (b["gen_cpu_s"] - a["gen_cpu_s"])
            col = {
                "Duration (s)": f"{secs:,.0f}",
                "Rows acknowledged": f"{g['acked']['rows']:,}",
                "Rows/s achieved": f"{g['rows_per_s']:,.0f}",
                "NDJSON ingested (GB)": f"{nd / 1e9:.2f}",
                "Ack p50 / p99 / max (ms)": f"{g['lat_p50_ms']:.1f} / {g['lat_p99_ms']:.1f} / {g['lat_max_ms']:,.0f}",
                "Visibility lag p50 / p99 / max (ms), n": f"{g['lag_p50_ms']:,.0f} / {g['lag_p99_ms']:,.0f} / {g['lag_max_ms']:,.0f}, {g['lag_n']}" if g.get("lag_n") else "-",
                "Failed / retried requests": errors_text(g),
                "Engine CPU-seconds": f"{b['cpu_s'] - a['cpu_s']:,.0f}",
                "CPU-seconds per GB ingested": f"{(b['cpu_s'] - a['cpu_s']) / (nd / 1e9):.1f}",
                "Engine cores (average)": f"{(b['cpu_s'] - a['cpu_s']) / secs:.2f}",
                "Bytes written / byte ingested (process write_bytes)": f"{(b['io_write_bytes'] - a['io_write_bytes']) / nd:.2f}",
                "Disk at end of load (GB) / x raw": f"{b['disk_bytes'] / 1e9:.2f} / {b['disk_bytes'] / nd:.3f}",
                "Live files: median last 30 min / max": f"{med('live_files')} / {mx('live_files')}",
                "Snapshots: median last 30 min / max": f"{med('snapshots')} / {mx('snapshots')}" if c != "ch" else "-",
                "RSS GB: median / max": f"{statistics.median([x['rss'] for x in win]) / 2**30:.2f} / {max(x['rss'] for x in win) / 2**30:.2f}",
                "Other load on CPUs 0-11 (cores)": f"{busy / secs:.2f}",
                "Load average at start / end": f"{a['load1']} / {b['load1']}",
            }
            if c != "ch":
                pp = _poll_pauses(d, a["t"], b["t"])
                col["Publication pauses: count / total s / longest s"] = f"{pp.get('pauses')} / {pp.get('paused_s')} / {pp.get('longest_pause_s')}"
                col["Max L0 files (poll)"] = str(pp.get("max_l0_files"))
                ma = b.get("memory_areas") or {}
                col["Memory areas at end (MB): metadata / ingest / sessions / maintenance"] = " / ".join(f"{ma.get('area_bytes:' + k, 0) / 1e6:.0f}" for k in ["metadata", "ingest", "sessions", "maintenance"])
            if es:
                s3 = es["sample"]
                col[f"After settle: disk GB / x raw"] = f"{s3['disk_bytes'] / 1e9:.2f} / {s3['disk_bytes'] / nd:.3f}"
                col["After settle: write_bytes / byte ingested (incl. settle)"] = f"{(s3['io_write_bytes'] - a['io_write_bytes']) / nd:.2f}"
                col["After settle: live files / snapshots"] = f"{s3.get('live_files')} / {s3.get('snapshots', '-')}"
            cols[c] = col
        keys = []
        for col in cols.values():
            for k in col:
                if k not in keys:
                    keys.append(k)
        for k in keys:
            out.append(f"| {k} | " + " | ".join(cols.get(c, {}).get(k, "-") for c in ["ls-on", "ls-off", "ch"]) + " |")
    return "\n".join(out)


if __name__ == "__main__":
    kind, path = sys.argv[1], Path(sys.argv[2])
    print({"q1": q1, "q4": q4, "q3": q3, "q2": q2}[kind](path))
