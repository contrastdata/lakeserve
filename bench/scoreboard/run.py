"""Runs the scoreboard's suites against several Lakeserve binaries on one host.

run.py --arm LABEL=BINARY ... --plan nightly --warehouse DIR --tpcds-queries DIR --out DIR

For each suite and topology of the plan (config.json), and for each round, every binary runs in
turn on fresh servers, in an order that rotates by round. A pass runs the whole suite once; every
execution is recorded with its wall time, the CPU of each server process and a digest of its
answer, the first one on a fresh server included: what a query costs first, second and after that
differ, and each is something a user meets. With `drop_caches` the page cache is dropped before
each server starts.

Topologies, as bench/modes has them: `local` is one process with every core; `cluster` is a
coordinator and two workers, each worker pinned to half the cores.

Queries go over HTTP (`POST /v1/query`), so that no client process start is in the time. Result reuse
is off (`lakeserve.reuse.enabled = false`) in every binary that has it: a repeated query would
otherwise return its kept rows, and the time would say nothing of how it runs.
"""
import argparse, contextlib, hashlib, http.client, json, os, pathlib, re, socket, subprocess, sys
import tempfile, time

from diagnose import metrics, changes, explain, decisions, position

HERE = pathlib.Path(__file__).resolve().parent
SECRET = 'c2VjcmV0LXNlY3JldC1zZWNyZXQtc2VjcmV0LXNlY3JldA==\n'
FLOAT = re.compile(r'-?\d+\.\d+(?:[eE][-+]?\d+)?')
CLK = os.sysconf('SC_CLK_TCK')
# The HTTP endpoint returns at most this many rows, in no fixed order: such answers are not compared.
HTTP_ROWS = 10000
# The first release with result reuse, which the scoreboard turns off.
REUSE_SINCE = (0, 1, 7)
REUSE_OFF = {'LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED': 'false'}


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def cpu_seconds(pid):
    try:
        f = pathlib.Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
        return (int(f[11]) + int(f[12])) / CLK
    except (FileNotFoundError, IndexError):
        return 0.0


def status_mib(pid, key):
    try:
        for line in pathlib.Path(f'/proc/{pid}/status').read_text().splitlines():
            if line.startswith(key + ':'):
                return int(line.split()[1]) // 1024
    except FileNotFoundError:
        pass
    return 0


def busy_seconds():
    """CPU seconds the whole host has spent busy since boot."""
    f = [int(x) for x in open('/proc/stat').readline().split()[1:]]
    return (sum(f[:8]) - f[3] - f[4]) / CLK


def digest(rows):
    """An order-insensitive digest of the rows, floats rounded to 9 significant digits."""
    lines = sorted(FLOAT.sub(lambda m: f'{float(m.group()):.9g}', json.dumps(r)) for r in rows)
    return hashlib.sha1('\n'.join(lines).encode()).hexdigest()[:12]


def version(binary):
    """A binary's version as a tuple, such as (0, 1, 8), and as it prints it."""
    text = subprocess.run([binary, '--version'], capture_output=True, text=True).stdout.strip()
    found = re.search(r'(\d+)\.(\d+)\.(\d+)', text)
    return (tuple(map(int, found.groups())) if found else (0, 0, 0)), text


class Server:
    def __init__(self, procs, port):
        self.procs, self.port = procs, port

    def query(self, sql, timeout):
        """(ok, the answer's digest or the error, rows returned)."""
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=timeout)
        try:
            conn.request('POST', '/v1/query', body=json.dumps({'sql': sql}),
                         headers={'Content-Type': 'application/json'})
            resp = conn.getresponse()
            body = resp.read()
            if resp.status != 200:
                return False, body.decode(errors='replace')[-400:], 0
            answer = json.loads(body)
            if 'rows' not in answer:
                return False, body.decode(errors='replace')[-400:], 0
            return True, digest(answer['rows']), len(answer['rows'])
        except (socket.timeout, TimeoutError):
            return False, 'timeout', 0
        except Exception as e:  # a reset connection: the server died
            return False, f'{type(e).__name__}: {e}', 0
        finally:
            conn.close()

    def cpu(self):
        return [cpu_seconds(p.pid) for p in self.procs]

    def peak_mib(self):
        return [status_mib(p.pid, 'VmHWM') for p in self.procs]

    def alive(self):
        return all(p.poll() is None for p in self.procs)


@contextlib.contextmanager
def start(binary, mode, config, logdir, tag, memory, env, scratch, workers=2):
    """Yields a `Server` of `binary` in topology `mode`; `memory` is MiB by role."""
    logdir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        tmp = pathlib.Path(tmp)
        (tmp / 'secret').write_text(SECRET)
        procs, logs = [], []

        def spawn(args, node, mib, cpus=None):
            home = tmp / node
            home.mkdir()
            e = dict(os.environ, HOME=str(home), TMPDIR=str(home),
                     LAKESERVE_MEMORY__LIMIT=str(mib << 20))
            e.update(env)
            log = open(logdir / f'{tag}-{node}.log', 'w')
            logs.append(log)
            cmd = [binary, '--config', str(config)] + args
            if cpus:
                cmd = ['taskset', '-c', cpus] + cmd
            procs.append(subprocess.Popen(cmd, env=e, stdout=log, stderr=log))

        port, mesh = free_port(), free_port()
        coordinator = ['coordinator', '--http-address', f'127.0.0.1:{port}',
                       '--address', f'127.0.0.1:{free_port()}', '--mesh-address', f'127.0.0.1:{mesh}',
                       '--metrics-address', f'127.0.0.1:{free_port()}']
        try:
            if mode == 'local':
                spawn(coordinator, 'local', memory['local'])
            else:
                spawn(coordinator + ['--mesh-secret-file', str(tmp / 'secret')], 'coord',
                      memory['coordinator'])
                for _ in range(400):
                    try:
                        socket.create_connection(('127.0.0.1', mesh), timeout=.1).close()
                        break
                    except OSError:
                        time.sleep(.05)
                share = os.cpu_count() // workers
                for i in range(workers):
                    spawn(['worker', '--coordinator', f'127.0.0.1:{mesh}',
                           '--mesh-secret-file', str(tmp / 'secret'), '--id', f'w{i}',
                           '--mesh-address', f'127.0.0.1:{free_port()}',
                           '--metrics-address', f'127.0.0.1:{free_port()}'], f'w{i}',
                          memory['worker'], f'{i * share}-{(i + 1) * share - 1}')
                coord_log = logdir / f'{tag}-coord.log'
                for _ in range(600):
                    if coord_log.read_text().count('registered') >= workers:
                        break
                    time.sleep(.1)
                else:
                    raise RuntimeError('workers did not register')
            server = Server(procs, port)
            for _ in range(600):
                if server.query('SELECT 1', 10)[0]:
                    break
                if not server.alive():
                    raise RuntimeError('server exited at start')
                time.sleep(.05)
            else:
                raise RuntimeError('server did not answer')
            yield server
        finally:
            for p in procs:
                p.terminate()
            for p in procs:
                try:
                    p.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    p.kill()
            for log in logs:
                log.close()


def queries_of(suite, bench, tpcds_queries):
    """(queries as (name, sql), the default database) of one of the scoreboard's suites."""
    sys.path.insert(0, str(bench))
    from workloads import clickbench, tpcds, tpch
    if suite == 'tpch':
        return [(f'q{n}', sql) for n, sql in tpch('tpch_sf10.{}', 'tpch_sf10')], None
    if suite == 'tpcds':
        out = []
        for number in range(1, 100):
            for name, sql in tpcds(tpcds_queries, number):
                out.append((f'q{name}', sql.replace('{}', '').strip().rstrip(';')))
        return out, 'tpcds_sf10'
    if suite == 'clickbench':
        lines = clickbench()
        return [(f'q{i}', re.sub(r'\bFROM hits\b', 'FROM clickbench.hits', line).rstrip(';'))
                for i, line in enumerate(lines) if line.strip()], None
    if suite == 'small':
        return [tuple(x) for x in json.load(open(bench / 'modes' / 'small.json'))], None
    raise SystemExit(f'unknown suite {suite}')


def config_text(warehouse, database):
    lines = ['[catalog]',
             f'list = [{{ name = "local", type = "iceberg_local", warehouse = "file://{warehouse}" }}]',
             'default_catalog = "local"']
    if database:
        lines.append(f'default_database = ["{database}"]')
    return '\n'.join(lines) + '\n'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--arm', action='append', required=True, help='LABEL=BINARY')
    ap.add_argument('--plan', default='nightly')
    ap.add_argument('--bench', default=str(HERE.parent), help='the bench directory of a checkout')
    ap.add_argument('--tpcds-queries', required=True, help="DataFusion's TPC-DS queries")
    ap.add_argument('--warehouse', required=True)
    ap.add_argument('--timeout', type=float, default=600)
    ap.add_argument('--out', required=True)
    a = ap.parse_args()
    config = json.load(open(HERE / 'config.json'))
    bench = pathlib.Path(a.bench)
    out = pathlib.Path(a.out)
    (out / 'scratch').mkdir(parents=True, exist_ok=True)
    arms, versions = [], {}
    for spec in a.arm:
        label, _, binary = spec.partition('=')
        number, text = version(binary)
        versions[label] = text
        arms.append((label, binary, REUSE_OFF if number >= REUSE_SINCE else {}))
    (out / 'versions.json').write_text(json.dumps(versions, indent=1))
    rows = open(out / 'runs.jsonl', 'a')

    def record(**row):
        rows.write(json.dumps(row) + '\n')
        rows.flush()

    for step in config['plans'][a.plan]:
        suite = step['suite']
        queries, database = queries_of(suite, bench, a.tpcds_queries)
        # Restricted follow-up, kept separate from the eight-cell comparison.
        focus = {'tpcds': {'q29', 'q37', 'q38', 'q89', 'q91'},
                 'clickbench': {'q5', 'q21', 'q28', 'q33', 'q34'}}
        if suite in focus:
            queries = [(q, sql) for q, sql in queries if q in focus[suite]]
            assert len(queries) == len(focus[suite])
        server_config = out / f'{suite}.toml'
        server_config.write_text(config_text(a.warehouse, database))
        for mode in step['modes']:
            for rnd in range(step['rounds']):
                k = rnd % len(arms)
                for label, binary, env in arms[k:] + arms[:k]:
                    tag = f'{label}-{mode}-{suite}-r{rnd}'
                    if step['drop_caches']:
                        subprocess.run('sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null',
                                       shell=True)
                    began = time.monotonic()
                    try:
                        with start(binary, mode, server_config, out / 'logs', tag,
                                   config['memory_mib'], {**env, 'TRIAL_POLICY':label.split('_')[0]}, out / 'scratch') as server:
                            for p in range(step['passes']):
                                for name, sql in queries:
                                    observe = mode == 'cluster'
                                    if observe:
                                        before = metrics(server)
                                        offset = position(out,tag)
                                    c0, host0, t = server.cpu(), busy_seconds(), time.monotonic()
                                    ok, text, count = server.query(sql, a.timeout)
                                    wall = time.monotonic() - t
                                    cpu = [round(y - x, 3) for x, y in zip(c0, server.cpu())]
                                    record(arm=label, mode=mode, suite=suite, round=rnd,
                                           query=name, wall=round(wall, 6), cpu=cpu,
                                           answer=text if ok and count < HTTP_ROWS else None,
                                           error=None if ok else text,
                                           # CPU that other processes spent meanwhile.
                                           foreign_cpu=round(busy_seconds() - host0 - sum(cpu), 3),
                                           metrics=changes(server, before) if observe else None,
                                           decisions=decisions(out,tag,offset),
                                           **{'pass': p})
                                    if not ok and not server.alive():
                                        raise RuntimeError(f'server died on {name}')
                            record(arm=label, mode=mode, suite=suite, round=rnd, query='__peak__',
                                   peak_mib=server.peak_mib())
                            if rnd < 2:
                                for name, sql in queries:
                                    plan = explain(server, sql)
                                    (out / f'{tag}-{name}.plan').write_text(json.dumps(plan))
                        print(tag, 'done', round(time.monotonic() - began, 1), 's', flush=True)
                    except RuntimeError as e:
                        print(tag, 'FAILED', e, flush=True)
                        record(arm=label, mode=mode, suite=suite, round=rnd, query='__server__',
                               error=str(e))


if __name__ == '__main__':
    main()
