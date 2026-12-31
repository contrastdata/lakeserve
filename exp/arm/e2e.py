"""e2e.py SUITE: end-to-end suites over base, cand and base2. Run from the LakeServe root under the lock.
Raw rows go to .context/results/3c/SUITE.jsonl."""
import json, os, pathlib, re, subprocess, sys, threading, time, urllib.request
sys.path.insert(0, 'bench/scoreboard')
import run
C = pathlib.Path('.context').resolve(); S = pathlib.Path('/home/runner/share')
WH, SMALL, SCRATCH = S / 'warehouse', S / 'wh_small', S / 'tmp'
NAMES = json.loads(os.environ.get('E2E_BINS', '{"base": "base", "cand": "cand", "base2": "base2"}'))
BIN = {a: str(C / 'bin' / f'lakeserve-{b}') for a, b in NAMES.items()}
RES, N = os.environ.get('E2E_OUT', '3c'), json.loads(os.environ.get('E2E_ROUNDS', '{}'))
if RES != '3c': os.umask(0o022)  # spilling needs a directory that others cannot write
suite = sys.argv[1]
MIB = int(os.environ.get('E2E_MIB', 10240))
rows = open(C / 'results' / RES / f'{suite}.jsonl', 'w')
lock = threading.Lock()


def record(**r):
    with lock:
        rows.write(json.dumps(r) + '\n'); rows.flush()


def cpu_ns(pid):  # the process CPU clock of another process, exact where /proc has 10 ms ticks
    return time.clock_gettime_ns((~pid << 3) | 2)


def scrape(srv):
    a = pathlib.Path(f'/proc/{srv.procs[0].pid}/cmdline').read_bytes().decode().split('\0')
    text = urllib.request.urlopen('http://' + a[a.index('--metrics-address') + 1] + '/metrics', timeout=20).read().decode()
    return {l.rsplit(' ', 1)[0]: float(l.rsplit(' ', 1)[1]) for l in text.splitlines() if l and l[0] != '#'}


KEEP = re.compile(r'decompressed_pages|spill|refault|cancelled|outcome|reclaim')


def server(arm, tag, wh=WH, mib=MIB):
    cfg = SCRATCH / f'e2e-{wh.name}.toml'; cfg.write_text(run.config_text(wh, None))
    return run.start(BIN[arm], 'local', cfg, C / 'results' / RES / 'logs', f'{suite}-{arm}-{tag}', dict(local=mib), run.REUSE_OFF, SCRATCH)


def execute(srv, arm, rnd, p, name, sql, **extra):
    pid = srv.procs[0].pid
    h0, c0, t = run.busy_seconds(), cpu_ns(pid), time.monotonic_ns()
    ok, answer, count = srv.query(sql, 300)
    wall = (time.monotonic_ns() - t) / 1e9
    cpu = (cpu_ns(pid) - c0) / 1e9 if srv.alive() else 0
    record(arm=arm, round=rnd, query=name, wall=wall, cpu=cpu, foreign=run.busy_seconds() - h0 - cpu, rows=count,
           answer=answer if ok else None, error=None if ok else answer, **{'pass': p}, **extra)
    if not ok:
        print('ERROR', arm, rnd, name, answer[:300], flush=True)
        if not srv.alive():
            raise RuntimeError(f'server died: {arm} {name}')


def end(srv, arm, rnd):
    w = int(next(l for l in open(f'/proc/{srv.procs[0].pid}/io') if l.startswith('wchar')).split()[1])
    record(arm=arm, round=rnd, query='__end__', written=w, peak_mib=srv.peak_mib()[0], metrics={k: v for k, v in scrape(srv).items() if KEEP.search(k)})


def rounds(n, arms):
    for r in range(n):
        k = r % len(arms)
        for arm in arms[k:] + arms[:k]:
            yield r, arm


def fresh_caches(wh):
    # Cold once per suite, then the files are read into the OS page cache, so that no arm pays for the disk.
    subprocess.run('sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null', shell=True, check=True)
    subprocess.run(f'find {wh} -type f -print0 | xargs -0 cat > /dev/null', shell=True, check=True)


def passes(n, arms, queries, timed, **kw):
    for r, arm in rounds(n, arms):
        t = time.monotonic()
        try:
            with server(arm, f'r{r}', **kw) as srv:
                for p in range(timed + 1):  # pass 0 warms
                    for name, sql in queries:
                        execute(srv, arm, r, p, name, sql)
                end(srv, arm, r)
        except RuntimeError as e:
            record(arm=arm, round=r, query='__died__', error=str(e)); print('DIED', e, flush=True)
        print(f'{suite} r{r} {arm} {time.monotonic() - t:.1f}s', flush=True)


bench = pathlib.Path('bench').resolve()
cb = lambda *names: [q for q in run.queries_of('clickbench', bench, None)[0] if not names or q[0] in names]
th = lambda *names: [('h' + n[1:], s) for n, s in run.queries_of('tpch', bench, None)[0] if not names or n in names]
A3, A2 = ['base', 'cand', 'base2'], ['base', 'cand']


def tie_broken(queries, srv):
    """LIMIT queries with every output column added to their order."""
    import http.client
    out = []
    for name, sql in queries:
        m = re.search(r'\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?\s*$', sql, re.I)
        if m:
            head, tail = sql[:m.start()], m.group(0)
            conn = http.client.HTTPConnection('127.0.0.1', srv.port, timeout=300)
            conn.request('POST', '/v1/query', body=json.dumps({'sql': sql}), headers={'Content-Type': 'application/json'})
            n = len(json.loads(conn.getresponse().read())['columns']); conn.close()
            keys = ', '.join(map(str, range(1, n + 1)))
            # the last ORDER BY at the top level, after the last closing bracket or GROUP BY
            has = re.search(r'\bORDER\s+BY\b(?!.*\bGROUP\s+BY\b)', head, re.I | re.S)
            sql = head + (', ' if has else ' ORDER BY ') + keys + tail
        out.append((name, sql))
    return out


if suite in ('warm-cb', 'warm-tpch', 'first', 'fresh', 'pressure', 'concurrent', 'answers', 'pressure2-spill', 'pressure2-nospill'):
    fresh_caches(WH)
if suite == 'warm-cb':
    passes(N.get(suite, 4), A3, cb(), 3)
elif suite == 'warm-tpch':
    passes(N.get(suite, 3), A3, th(), 3)
elif suite == 'first':
    passes(6, A2, cb(), 0)
elif suite == 'fresh':
    for r in range(5):
        for name, sql in cb('q2', 'q5', 'q20', 'q22', 'q27', 'q33'):
            for arm in (A2 if r % 2 == 0 else A2[::-1]):
                with server(arm, f'r{r}-{name}') as srv:
                    execute(srv, arm, r, 0, name, sql); end(srv, arm, r)
elif suite == 'pressure':
    q = cb('q5', 'q13', 'q18', 'q20', 'q22', 'q27', 'q28', 'q32', 'q33', 'q34') + th('q9', 'q18', 'q21')
    passes(3, A3, q, 3, mib=4096)
elif suite == 'concurrent':
    q = cb('q2', 'q10', 'q20', 'q21', 'q27', 'q30')
    for r, arm in rounds(N.get(suite, 3), A2):
        with server(arm, f'r{r}') as srv:
            c0, t0 = cpu_ns(srv.procs[0].pid), time.monotonic()

            def client(i):
                k = i
                while time.monotonic() - t0 < 60:
                    name, sql = q[k % len(q)]; k += 1
                    t = time.monotonic(); ok, answer, _ = srv.query(sql, 120); d = time.monotonic()
                    record(arm=arm, round=r, query=name, client=i, wall=d - t, at=d - t0, answer=answer if ok else None, error=None if ok else answer)
            ts = [threading.Thread(target=client, args=(i,)) for i in range(8)]
            [x.start() for x in ts]; [x.join() for x in ts]
            record(arm=arm, round=r, query='__cpu__', cpu=(cpu_ns(srv.procs[0].pid) - c0) / 1e9, wall=time.monotonic() - t0)
            end(srv, arm, r)
        print('concurrent', r, arm, flush=True)
elif suite in ('pressure2-spill', 'pressure2-nospill'):  # the ClickBench queries up to q32, as in 'pressure'
    os.umask(0o022 if suite.endswith('-spill') else 0o002)
    passes(4 if suite.endswith('-spill') else 3, A2, cb('q5', 'q13', 'q18', 'q20', 'q22', 'q27', 'q28', 'q32'), 3, mib=4096)
elif suite == 'small':
    fresh_caches(SMALL)
    q = [('count', 'SELECT count(*) FROM many.t'), ('sum', 'SELECT sum(id) FROM many.t'), ('point', 'SELECT s FROM many.t WHERE id = 1234567')]
    for r, arm in rounds(5, A3):
        with server(arm, f'r{r}', wh=SMALL) as srv:
            for name, sql in q:
                for p in range(51):  # execution 0 warms
                    execute(srv, arm, r, p, name, sql)
            end(srv, arm, r)
        print('small', r, arm, flush=True)
elif suite == 'answers':  # untimed: tie-broken answers, twice, so that the second pass reads kept pages
    qs = None
    for arm in A2:
        with server(arm, 'answers') as srv:
            qs = qs or tie_broken(cb() + th(), srv)
            for p in range(2):
                for name, sql in qs:
                    execute(srv, arm, 0, p, name, sql)
            end(srv, arm, 0)
print('SUITE DONE', suite, flush=True)
