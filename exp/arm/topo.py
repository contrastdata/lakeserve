"""topo.py NAME MODE MIB ROUNDS SHAPE ARM[,ARM..]: MODE local (one process of MIB) or cluster (a coordinator of 3072 MiB and two pinned workers of MIB each).
A fresh set of servers per arm and round, 1 warm pass and TIMED (3) timed ones, arms rotating. Arms: BINARY or BINARY-vN[a|b], which sets LS_GOV=N (a and b tell repeats of one variant apart). SHAPE agg, f2, cyc (ClickBench), ds (TPC-DS SF10).
An execution spilled if the processes wrote more than 50 MB to storage (write_bytes: wchar counts the mesh's sockets too).
STORE=s3 reads the data from the object store of .context/minio (s3://bench) through the block cache: hits as parquet.`s3://bench/hits/`,
TPC-DS as external tables of an in-memory catalog. Only then does a worker hold decompressed pages. What the block cache writes is not counted as spilled,
and the CPU of the object store is its own column. WARM (1; 2 with STORE=s3, as a page is kept from its second read) passes come before the timed ones.
Rows: .context/results/tp/NAME.jsonl. Run from the LakeServe root, under the lock."""
import collections, http.client, json, os, pathlib, statistics as st, sys, time, urllib.request, uuid
name_, mode, mib, n_rounds, shape, specs = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6].split(',')
os.umask(0o022); sys.argv = ['e2e.py', '../tp/' + name_]
pathlib.Path('.context/results/tp/logs').mkdir(parents=True, exist_ok=True)
pathlib.Path('.context/results/3c').mkdir(exist_ok=True)  # e2e.py opens its rows as results/3c/../tp/NAME.jsonl
exec(open('exp/arm/e2e.py').read().split("if suite in ('warm-cb'")[0])
OUT, TIMED = C / 'results/tp', int(os.environ.get('TIMED', 3))
M = dict(pg='lakeserve_parquet_decompressed_pages_bytes', bt='lakeserve_parquet_decoded_batches_bytes', cancelled='lakeserve_memory_cancelled_queries_total',
         filled='lakeserve_block_cache_disk_write_bytes_total', hits='lakeserve_parquet_decompressed_pages_hits_total')
mem = dict(local=mib, coordinator=3072, worker=mib)
DB = 'tpcds_sf10' if shape in ('ds', 'sorts') else None
T0 = 'tpcds_sf10.store_sales'
SORTS = [
    ('w_ints', f'SELECT max(s), count(*) FROM (SELECT sum(ss_quantity) OVER (PARTITION BY ss_customer_sk ORDER BY ss_sold_date_sk, ss_ticket_number ROWS UNBOUNDED PRECEDING) s FROM {T0}) t'),
    ('w_item_date', f'SELECT max(d), count(d) FROM (SELECT ss_sold_date_sk - lag(ss_sold_date_sk) OVER (PARTITION BY ss_item_sk ORDER BY ss_sold_date_sk) d FROM {T0}) t'),
    ('w_decimal', f'SELECT sum(r) FROM (SELECT dense_rank() OVER (PARTITION BY ss_store_sk, ss_sold_date_sk ORDER BY ss_net_paid DESC) r FROM {T0}) t'),
    ('w_wide', f'SELECT max(a), max(b), max(c) FROM (SELECT lag(ss_net_profit) OVER w a, lead(ss_ext_sales_price) OVER w b, sum(ss_net_paid_inc_tax) OVER w c FROM {T0} WINDOW w AS (PARTITION BY ss_item_sk ORDER BY ss_ticket_number)) t'),
    ('w_two', f'SELECT max(a), max(b) FROM (SELECT sum(ss_quantity) OVER (PARTITION BY ss_item_sk ORDER BY ss_sold_date_sk, ss_ticket_number) a, sum(ss_quantity) OVER (PARTITION BY ss_store_sk ORDER BY ss_sold_date_sk, ss_ticket_number, ss_item_sk) b FROM {T0} WHERE ss_sold_date_sk < 2451500) t'),
    ('w_double', f'SELECT max(d) FROM (SELECT x - lag(x) OVER (PARTITION BY ss_store_sk ORDER BY x) d FROM (SELECT ss_store_sk, CAST(ss_net_profit AS DOUBLE) / 3 x FROM {T0}) u) t'),
    ('w_string', f"SELECT max(l) FROM (SELECT length(lag(c_email_address) OVER (PARTITION BY c_last_name ORDER BY c_first_name, c_email_address)) l FROM tpcds_sf10.customer) t"),
    ('w_unfit', f'SELECT max(s) FROM (SELECT sum(ss_quantity) OVER (PARTITION BY ss_customer_sk ORDER BY ss_ticket_number, ss_item_sk, ss_net_profit, ss_net_paid ROWS UNBOUNDED PRECEDING) s FROM {T0} WHERE ss_sold_date_sk < 2451500) t'),
    ('o_limit', f'SELECT ss_item_sk, ss_ticket_number FROM {T0} ORDER BY ss_sold_date_sk, ss_ticket_number, ss_item_sk LIMIT 1000 OFFSET 3000000'),
    ('w_dim', 'SELECT max(d) FROM (SELECT d_date_sk - lag(d_date_sk) OVER (PARTITION BY d_year ORDER BY d_moy, d_dom) d FROM tpcds_sf10.date_dim) t'),
]
qs = dict(sorts=lambda: SORTS, agg=lambda: cb('q13', 'q16', 'q18', 'q28', 'q32', 'q33'), f2=lambda: cb('q5', 'q13', 'q18', 'q20', 'q22', 'q27', 'q28', 'q32'), cyc=cb,
          ds=lambda: run.queries_of('tpcds', bench, os.environ['TPCDS_QUERIES'])[0])[shape]()
if os.environ.get('ONLY'): qs = [q for q in qs if q[0] in os.environ['ONLY'].split()]
if os.environ.get('ORDER'): qs = [dict((q[0], q) for q in qs)[n] for n in os.environ['ORDER'].split()]  # in this order; a query may come several times a pass
assert qs
S3, STORE_PID = os.environ.get('STORE') == 's3', None
WARM = int(os.environ.get('WARM', 2 if S3 else 1))
if S3:
    os.environ.update(l.strip().split('=', 1) for l in open(C / 'minio/env'))
    STORE_PID = int((C / 'minio/pid').read_text())
    qs = [(q, s.replace('clickbench.hits', 'parquet.`s3://bench/hits/`')) for q, s in qs]
    TABLES = sorted(p.name for p in (WH / 'tpcds_sf10').iterdir() if (p / 'data').is_dir())


def config():
    if not S3 or not DB: return run.config_text(WH, DB)
    return f'[catalog]\nlist = [{{ name = "mem", type = "memory", initial_database = ["{DB}"] }}]\ndefault_catalog = "mem"\ndefault_database = ["{DB}"]\n'


def ask(srv, sql, timeout):  # in-memory tables last as long as their session, so TPC-DS on the object store keeps one per server
    if not (S3 and DB): return srv.query(sql, timeout)
    conn = http.client.HTTPConnection('127.0.0.1', srv.port, timeout=timeout)
    try:
        conn.request('POST', '/v1/query', body=json.dumps({'sql': sql, 'session': SESSION}), headers={'Content-Type': 'application/json'})
        resp = conn.getresponse(); body = resp.read(); a = json.loads(body) if resp.status == 200 else {}
        return (True, run.digest(a['rows']), len(a['rows'])) if 'rows' in a else (False, body.decode(errors='replace')[-400:], 0)
    except Exception as e: return False, 'timeout' if isinstance(e, TimeoutError) or 'timed out' in str(e) else f'{type(e).__name__}: {e}', 0
    finally: conn.close()


def requests():  # GetObject requests the object store has served
    text = urllib.request.urlopen(os.environ['AWS_ENDPOINT'] + '/minio/v2/metrics/cluster', timeout=20).read().decode()
    return sum(float(l.rsplit(' ', 1)[1]) for l in text.splitlines() if l.startswith('minio_s3_requests_total') and 'api="getobject"' in l)


def metrics(pid):
    a = pathlib.Path(f'/proc/{pid}/cmdline').read_bytes().decode().split('\0')
    if '--metrics-address' not in a: sys.exit(f'a server is gone; exit codes {[p.poll() for p in srv.procs]}')
    text = urllib.request.urlopen('http://' + a[a.index('--metrics-address') + 1] + '/metrics', timeout=20).read().decode()
    m = {l.rsplit(' ', 1)[0]: float(l.rsplit(' ', 1)[1]) for l in text.splitlines() if l and l[0] != '#'}
    return {k: m.get(v, 0) for k, v in M.items()}


def written(pid):
    return int(next(l for l in open(f'/proc/{pid}/io') if l.startswith('write_bytes')).split()[1])


R = []
for r, arm in rounds(n_rounds, specs):
    SESSION = str(uuid.uuid4()); cfg = SCRATCH / f'topo-{shape}.toml'; cfg.write_text(config()); t0 = time.monotonic()
    with run.start(str(C / 'bin' / f'lakeserve-{arm.split("+")[0].split("-v")[0]}'), mode, cfg, OUT / 'logs', f'{name_}-{arm}-r{r}', mem, dict({} if os.environ.get('REUSE') == 'default' else run.REUSE_OFF, **{k: v for k, v in os.environ.items() if k in ('LS_EXP_MEM',)}, **dict(kv.split('=', 1) for kv in arm.split('+')[1:] if '=' in kv)), SCRATCH) as srv:
        pids = [p.pid for p in srv.procs]
        for log in (OUT / 'logs').glob(f'{name_}-{arm}-r{r}-*.log'):
            head = log.read_text(errors='replace'); assert 'cannot spill to' not in head and 'no spilling' not in head, f'spilling is off: {log}'
        if S3 and DB:
            for table in TABLES:
                ok, why, _ = ask(srv, f"CREATE TABLE {DB}.{table} USING parquet LOCATION 's3://bench/tpcds/{table}/'", 300); assert ok, why
        gets, held = [], []
        for p in range(1 - WARM, TIMED + 1):  # the passes up to 0 warm
            g0 = requests() if S3 else 0
            for q, sql in qs:
                f0 = [metrics(i)['filled'] for i in pids] if S3 else [0] * len(pids)
                s0 = cpu_ns(STORE_PID) if S3 else 0
                w0, h0, c0, t = [written(i) for i in pids], run.busy_seconds(), sum(map(cpu_ns, pids)), time.monotonic_ns(); at = time.time()
                (OUT / f'{name_}.now').write_text(json.dumps(dict(arm=arm, round=r, query=q, at=at, pids=pids, **{'pass': p})))  # for a profiler beside the run
                ok, ans, n = ask(srv, sql, 300)
                wall, cpu = (time.monotonic_ns() - t) / 1e9, (sum(map(cpu_ns, pids)) - c0) / 1e9
                store = (cpu_ns(STORE_PID) - s0) / 1e9 if S3 else 0
                foreign = run.busy_seconds() - h0 - cpu - store; w = [written(i) - b for i, b in zip(pids, w0)]
                filled = [metrics(i)['filled'] - b for i, b in zip(pids, f0)] if S3 else [0] * len(pids); w = [max(0, a - b) for a, b in zip(w, filled)]
                x = dict(arm=arm, round=r, query=q, at=at, wall=wall, cpu=cpu, foreign=foreign, wrote=w, filled=filled, store_cpu=store, spilled=sum(w) > 50e6, rows=n, error=None if ok else ans, answer=ans if ok else None, **{'pass': p})
                record(**x); R.append(x)
                if not ok: print(f'{arm} r{r} p{p} {q} ERROR', ans[:200], flush=True)
            if S3: gets.append(requests() - g0); held.append([round(metrics(i)['pg'] / 1e6) for i in pids])
        ms = [metrics(i) for i in pids]
        e = dict(arm=arm, round=r, query='__end__', peak_mib=srv.peak_mib(), minflt=[int(open(f'/proc/{i}/stat').read().rsplit(')', 1)[1].split()[7]) for i in pids], gets=gets, held_by_pass=held, **{k: [m[k] for m in ms] for k in M}); record(**e); R.append(e)
    print(time.strftime('%T'), name_, r, arm, f'{time.monotonic() - t0:.0f}s', {k: e[k] for k in ('peak_mib', 'cancelled')}, 'held MB', [round(v / 1e6) for v in e['pg']], [round(v / 1e6) for v in e['bt']], *(['GETs by pass', gets, 'held MB by pass', held] if S3 else []), flush=True)

T = [x for x in R if x['query'] != '__end__' and x['pass'] > 0 and not x['error']]; base = specs[0]
by = collections.defaultdict(list)
for x in T: by[x['arm'], x['query'], x['round']].append(x)
m = lambda a, q, r, k: st.median(x[k] for x in by[a, q, r])
names = [q for q, _ in dict.fromkeys(qs) if all(by.get((a, q, r)) for a in specs for r in range(n_rounds))]
print(f'\n## {name_}: {mode} {mib} MiB, ratios to {base}, median over rounds [min..max]; {len(names)} of {len(qs)} queries ran in every arm and round')
for a in specs[1:]:
    print('###', a)
    for k in ('wall', 'cpu'):
        s = [sum(m(a, q, r, k) for q in names) / sum(m(base, q, r, k) for q in names) for r in range(n_rounds)]
        g = [st.geometric_mean(m(a, q, r, k) / m(base, q, r, k) for q in names) for r in range(n_rounds)]
        print(f'SUM {k} {st.median(s):.3f} [{min(s):.3f}..{max(s):.3f}] GEOMEAN {st.median(g):.3f} [{min(g):.3f}..{max(g):.3f}]')
    for q in names:
        w, c = ([m(a, q, r, k) / m(base, q, r, k) for r in range(n_rounds)] for k in ('wall', 'cpu'))
        if abs(st.median(w) - 1) > .05 or abs(st.median(c) - 1) > .05:
            print(f"{q:<5} wall {st.median(w):.3f} [{min(w):.2f}..{max(w):.2f}] cpu {st.median(c):.3f} [{min(c):.2f}..{max(c):.2f}] ms {st.median(m(base,q,r,'wall') for r in range(n_rounds))*1e3:.0f}->{st.median(m(a,q,r,'wall') for r in range(n_rounds))*1e3:.0f}")
print('\narm: spilled of all executions (by query), GB written, errors, governor refusals, cancelled, disturbed, peak MiB')
for a in specs:
    x = [r for r in R if r['arm'] == a and r['query'] != '__end__']; e = [r for r in R if r['arm'] == a and r['query'] == '__end__']
    ref = sum('governor refused' in l for f in (OUT / 'logs').glob(f'{name_}-{a}-r*.log') for l in open(f, errors='replace'))
    again, cut = (sum(t in l for f in (OUT / 'logs').glob(f'{name_}-{a}-r*.log') for l in open(f, errors='replace')) for t in ('running a query again', 'cancelled the query that holds the most'))
    pan = sum('panicked' in l for f in (OUT / 'logs').glob(f'{name_}-{a}-r*.log') for l in open(f, errors='replace'))
    print(a, sum(r['spilled'] for r in x), 'of', len(x), dict(collections.Counter(r['query'] for r in x if r['spilled'])), round(sum(sum(r['wrote']) for r in x) / 1e9, 2), 'errors', sum(bool(r['error']) for r in x), 'RERUNS', again, 'cancelled by the governor', cut, 'refused', ref, 'panics', pan,
          'store cpu s', round(sum(r['store_cpu'] for r in x)), 'cancelled', sum(sum(r['cancelled']) for r in e), 'disturbed', sum(r['foreign'] > max(.5, 2 * r['wall']) for r in x), 'peak', [max(v) for v in zip(*(r['peak_mib'] for r in e))])
ans = {q: {r['answer'] for r in R if r['query'] == q and r.get('answer')} for q, _ in qs}
print('queries with more than one answer:', {q: len(v) for q, v in ans.items() if len(v) > 1})
print('DONE', name_, flush=True)
