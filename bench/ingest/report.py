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


if __name__ == "__main__":
    kind, path = sys.argv[1], Path(sys.argv[2])
    print({"q1": q1, "q4": q4}[kind](path))
