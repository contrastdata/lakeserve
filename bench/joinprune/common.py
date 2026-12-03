"""Join-pruning benchmark queries and counters."""
import os
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from robust.common import (
    Server, Timeout, apply_settings, error_text, prepare, run_query, session, tpcds_queries,
    tpch_queries,
)


def custom_queries(path, database):
    """(name, sql) of a file of statements, each after a `-- name: NAME` line; `{db}` in them is
    `database`."""
    out, name, lines = [], None, []
    for line in pathlib.Path(path).read_text().splitlines():
        if line.startswith("-- name:"):
            if name and "".join(lines).strip():
                out.append((name, "\n".join(lines).strip().rstrip(";").replace("{db}", database)))
            name, lines = line.split(":", 1)[1].strip(), []
        else:
            lines.append(line)
    if name and "".join(lines).strip():
        out.append((name, "\n".join(lines).strip().rstrip(";").replace("{db}", database)))
    return out


def queries(suite, database, query_file=None):
    if suite == "custom":
        return custom_queries(query_file, database)
    return tpch_queries(database) if suite == "tpch" else tpcds_queries()


def metrics(http_port):
    """The server's process counters and gauges at /metrics, by name."""
    import urllib.request

    out = {}
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{http_port}/metrics", timeout=10) as r:
            for line in r.read().decode().splitlines():
                if line.startswith("#") or not line.strip():
                    continue
                name, _, value = line.rpartition(" ")
                try:
                    out[name] = float(value)
                except ValueError:
                    pass
    except OSError:
        pass
    return out


COUNTERS = ("lakeserve_join_pruning_", "lakeserve_object_store_get_requests_total",
            "lakeserve_object_store_get_bytes_total")


def process_io(server):
    """The server's read counters (/proc/PID/io): bytes read through read calls, whether from the
    page cache or the disk, and the number of read calls."""
    out = {}
    try:
        with open(f"/proc/{server.pid}/io") as f:
            for line in f:
                key, _, value = line.partition(":")
                if key in ("rchar", "syscr", "read_bytes"):
                    out[key] = int(value)
    except OSError:
        pass
    return out


def io_deltas(before, after):
    return {f"io_{k}": after[k] - before.get(k, 0) for k in after}


def log_offset(server):
    try:
        return os.path.getsize(server.log)
    except OSError:
        return 0


def pruning_lines(server, offset):
    """The join-pruning log lines the server wrote after `offset` (``lakeserve start`` serves no
    /metrics), without their prefixes."""
    try:
        with open(server.log, "rb") as f:
            f.seek(offset)
            text = f.read().decode(errors="replace")
    except OSError:
        return []
    return [line.split("join pruning: ", 1)[1] for line in text.splitlines()
            if "join pruning: " in line]


def counter_deltas(before, after):
    return {k: after[k] - before.get(k, 0) for k in after
            if k.startswith(COUNTERS) and after[k] != before.get(k, 0)}
