"""A/B benchmark of LakeServe binaries on one node and on a pinned cluster.

run.py --binary base=PATH --binary cand=PATH --mode local --mode cluster \
       --suite tpch:tpch_sf10 --suite tpcds:tpcds_sf1 --rounds 2 --passes 2 --out DIR

For each mode and round the binaries run in turn, in alternating order, each on fresh servers:
one warm-up and `passes` timed runs per query. Rows go to DIR/runs.jsonl.
"""
import argparse, fcntl, hashlib, json, os, pathlib, re, resource, sys, time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import servers, suites  # noqa: E402


FLOAT = re.compile(r'-?\d+\.\d+(?:[eE][-+]?\d+)?')


def digest(text):
    """An order-insensitive digest of a result, with floats rounded to 9 significant digits, so
    that summation order does not change it."""
    rows = sorted(FLOAT.sub(lambda m: f'{float(m.group()):.9g}', line) for line in text.splitlines())
    return hashlib.sha1('\n'.join(rows).encode()).hexdigest()[:12]


def own_cpu():
    """CPU seconds of this process and of the children it waited for: the benchmark's clients."""
    usage = [resource.getrusage(who) for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)]
    return sum(u.ru_utime + u.ru_stime for u in usage)


def busy_seconds():
    """CPU seconds the whole host has spent busy since boot."""
    fields = [int(x) for x in open('/proc/stat').readline().split()[1:]]
    idle = fields[3] + fields[4]
    return (sum(fields[:8]) - idle) / os.sysconf('SC_CLK_TCK')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--binary', action='append', required=True, help='LABEL=PATH')
    ap.add_argument('--mode', action='append', default=[])
    ap.add_argument('--suite', action='append', required=True)
    ap.add_argument('--rounds', type=int, default=2)
    ap.add_argument('--passes', type=int, default=2)
    ap.add_argument('--queries', default='')
    ap.add_argument('--timeout', type=float, default=300)
    ap.add_argument('--memory', default='6144,3072,4096', help='MiB: local,coordinator,worker')
    ap.add_argument('--env', action='append', default=[], help='K=V for every server')
    ap.add_argument('--session', action='append', default=[], help='K=V session default')
    ap.add_argument('--out', required=True)
    a = ap.parse_args()
    binaries = [b.split('=', 1) for b in a.binary]
    modes = a.mode or ['local', 'cluster']
    memory = tuple(map(int, a.memory.split(',')))
    env = dict(kv.split('=', 1) for kv in a.env)
    session = dict(kv.split('=', 1) for kv in a.session)
    keep = set(filter(None, a.queries.split(',')))
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'scratch').mkdir(exist_ok=True)
    rows = open(out / 'runs.jsonl', 'a')
    for spec in a.suite:
        name, queries, database = suites.load(spec)
        if keep:
            queries = [q for q in queries if q[0] in keep]
        config = out / f'{name.replace(":", "_").replace("/", "_")}.toml'
        config.write_text(suites.config_text(database, session))
        for mode in modes:
            for rnd in range(a.rounds):
                order = binaries if rnd % 2 == 0 else binaries[::-1]
                for label, path in order:
                    tag = f'{label}-{mode}-{name.replace(":", "_").replace("/", "_")}-r{rnd}'
                    with servers.start(path, mode, config, out / 'logs', tag, memory, env=env,
                                       scratch=out / 'scratch') as srv:
                        for qname, sql in queries:
                            c0, times, answer, error = srv.cpu(), [], None, None
                            host0, wall0 = busy_seconds(), time.monotonic()
                            # The clients this process ran and waited for, and this process.
                            mine0 = own_cpu()
                            for i in range(a.passes + 1):
                                t = time.monotonic()
                                ok, text = srv.client(sql, a.timeout)
                                dt = time.monotonic() - t
                                if not ok:
                                    error = text.strip()[-300:]
                                    break
                                answer = digest(text)
                                if i:
                                    times.append(round(dt, 4))
                            cpu = [round(b - a_, 2) for a_, b in zip(c0, srv.cpu())]
                            # CPU that other processes spent while the query ran: the clients'
                            # share is small, anything large is load beside the benchmark.
                            foreign = round(busy_seconds() - host0 - sum(cpu) - (own_cpu() - mine0), 2)
                            elapsed = round(time.monotonic() - wall0, 3)
                            rows.write(json.dumps(dict(label=label, mode=mode, suite=name, round=rnd,
                                                       query=qname, runs=times, cpu=cpu, answer=answer,
                                                       error=error, foreign_cpu=foreign,
                                                       elapsed=elapsed)) + '\n')
                            rows.flush()
                        print(tag, 'done', flush=True)


if __name__ == '__main__':
    # One benchmark at a time on a host: MODES_LOCK names a file that every benchmark locks.
    if os.environ.get('MODES_LOCK'):
        lock = open(os.environ['MODES_LOCK'], 'a')
        fcntl.flock(lock, fcntl.LOCK_EX)
    main()
