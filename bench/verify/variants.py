"""Plan variants: queries answered by a one-node server and by servers that plan or run them
another way, which must answer the same and in time.

A query's plan depends on more than its text. With `optimizer.history_statistics.validate_plans`
(the default), a query's runs take turns at planning with all of what earlier queries observed,
without the joins they observed and without any of it, and keep the fastest, timing the others
again every 32 runs; what the history holds changes with every query. Copies of a part of a plan
share its rows or not, and a query runs on one node or fans out over workers. A bug that only one
of those plans has hides until a run takes it: a benchmark that runs a query a few times may never
see it, and a server runs into it later. Each variant here pins one way, so that every run of this
suite sees every plan.

Usage: python variants.py [VARIANT...]   (default: every variant)

Variants:
  without-history          one node, `lakeserve.optimizer.history_plan` without_history
  without-observed-joins   one node, without_observed_joins
  with-history             one node, with_history: after the queries before it, as a warm server
  unshared                 one node, copies of a part of a plan computing their own rows
  cluster                  fanned out over two workers however little a query reads
  cluster-without-history  fanned out, and planned without the history

Work (WORK, comma-separated, default `fuzz:200:1,join:60:1,suite:tpcds:tpcds_sf1`):
  fuzz:N:SEED       fuzz.py's queries, compared as it compares them
  join:N:SEED       join_fuzz.py's
  suite:SPEC        the queries of a bench/modes suite spec (`tpcds:DATABASE`, `tpch:DATABASE`),
                    by an order-insensitive digest of their rows

Environment: BINARY (the lakeserve binary, required), MODES_WAREHOUSE (the local Iceberg
warehouse, as bench/modes), DATASET and DATABASE (as fuzz.py; DATABASE also the servers' default),
TIMEOUT (seconds per query, 120), OUT_DIR (variants), VARIANT_SESSION (k=v,k=v for every server,
the reference too). The reference plans as a server does by default. A variant's query that times
out where the reference's did not fails. Exits non-zero if any variant failed.
"""
import contextlib, os, pathlib, subprocess, sys, time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'modes'))
import servers, suites  # noqa: E402
from run import digest  # noqa: E402

FAN_OUT = {'lakeserve.distributed.single_worker_threshold': '0'}
# name: (topology, session options)
VARIANTS = {
    'without-history': ('local', {'lakeserve.optimizer.history_plan': 'without_history'}),
    'without-observed-joins': ('local', {'lakeserve.optimizer.history_plan': 'without_observed_joins'}),
    'with-history': ('local', {'lakeserve.optimizer.history_plan': 'with_history'}),
    'unshared': ('local', {'lakeserve.reuse.shared_subplans': 'false'}),
    'cluster': ('cluster', FAN_OUT),
    'cluster-without-history': ('cluster', dict(FAN_OUT, **{
        'lakeserve.optimizer.history_plan': 'without_history'})),
}


def options(spec):
    return dict(kv.split('=', 1) for kv in spec.split(',') if kv)


@contextlib.contextmanager
def server(mode, session, out, label):
    config = out / f'{label}.toml'
    config.write_text(suites.config_text(os.environ.get('DATABASE'), session))
    # Results kept for reuse would answer later queries without running their plans.
    with servers.start(os.environ['BINARY'], mode, config, out / 'logs', label,
                       env={'LAKESERVE_MEMORY__REUSE_FRACTION': '0'}) as srv:
        yield srv


def fuzz(kind, count, seed, reference, candidate, out, label):
    """Runs one of the fuzzers with `candidate` as the engine under test and `reference` in
    Spark's place; returns its failures."""
    script = {'fuzz': 'fuzz.py', 'join': 'join_fuzz.py'}[kind]
    path = out / f'{label}-{kind}-{seed}.{"csv" if kind == "fuzz" else "jsonl"}'
    env = dict(os.environ, LAKESERVE=candidate.spark_connect, SPARK=reference.spark_connect,
               OUT=str(path), TIMEOUT=os.environ.get('TIMEOUT', '120'))
    r = subprocess.run([sys.executable, str(HERE / script), count, seed], env=env,
                       capture_output=True, text=True, cwd=HERE)
    lines = (r.stdout + r.stderr).strip().splitlines()
    failures = [line for line in lines if 'FAIL' in line or 'mismatch' in line.lower()]
    if r.returncode != 0 and not failures:
        failures = lines[-3:] or [f'{script} exited {r.returncode}']
    return failures


def suite(spec, reference, candidate, cache):
    """Runs the queries of a suite on both servers; returns those whose answers differ, or that
    failed or timed out on the candidate alone. The reference's answers are computed once."""
    name, queries, _ = suites.load(spec)
    timeout = float(os.environ.get('TIMEOUT', '120'))
    failures = []
    for query, sql in queries:
        key = (name, query)
        if key not in cache:
            ok, text = reference.client(sql, timeout)
            cache[key] = digest(text) if ok else None
        expected = cache[key]
        if expected is None:
            continue
        ok, text = candidate.client(sql, timeout)
        if not ok:
            failures.append(f'{query}: {text.strip()[-200:]}')
        elif digest(text) != expected:
            failures.append(f'{query}: answer differs')
    return failures


def main():
    names = sys.argv[1:] or list(VARIANTS)
    unknown = [name for name in names if name not in VARIANTS]
    if unknown:
        raise SystemExit(f'unknown variants {unknown}; known: {", ".join(VARIANTS)}')
    common = options(os.environ.get('VARIANT_SESSION', ''))
    work = os.environ.get('WORK', 'fuzz:200:1,join:60:1,suite:tpcds:tpcds_sf1').split(',')
    out = pathlib.Path(os.environ.get('OUT_DIR', 'variants')).resolve()
    out.mkdir(parents=True, exist_ok=True)
    failed, answers = False, {}
    with server('local', common, out, 'reference') as reference:
        for name in names:
            mode, session = VARIANTS[name]
            with server(mode, dict(common, **session), out, name) as candidate:
                for item in work:
                    kind, _, rest = item.partition(':')
                    started = time.monotonic()
                    if kind == 'suite':
                        failures = suite(rest, reference, candidate, answers)
                    else:
                        count, seed = rest.split(':')
                        failures = fuzz(kind, count, seed, reference, candidate, out, name)
                    print(f'== {name} {item}: {len(failures)} failed '
                          f'in {time.monotonic() - started:.0f}s', flush=True)
                    for failure in failures[:15]:
                        print('  ', failure[:400], flush=True)
                    failed |= bool(failures)
    sys.exit(1 if failed else 0)


if __name__ == '__main__':
    main()
