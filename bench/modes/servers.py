"""LakeServe servers for benchmarks: one process, or a coordinator with workers pinned to cores.

The topologies get the same compute: `local` uses every core in one process; `cluster` pins each
of `workers` workers to an equal share of the cores and leaves the coordinator unpinned.
"""
import contextlib, os, pathlib, socket, subprocess, tempfile, time

SECRET = 'c2VjcmV0LXNlY3JldC1zZWNyZXQtc2VjcmV0LXNlY3JldA==\n'


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def cpu_seconds(pid):
    try:
        fields = pathlib.Path(f'/proc/{pid}/stat').read_text().split()
        return (int(fields[13]) + int(fields[14])) / os.sysconf('SC_CLK_TCK')
    except FileNotFoundError:
        return 0.0


def peak_mib(pid):
    try:
        for line in pathlib.Path(f'/proc/{pid}/status').read_text().splitlines():
            if line.startswith('VmHWM:'):
                return int(line.split()[1]) // 1024
    except FileNotFoundError:
        pass
    return 0


class Server:
    def __init__(self, binary, procs, http, logs, spark_connect=None, metrics=None):
        self.binary, self.procs, self.http, self.logs = binary, procs, http, logs
        # The coordinator's Spark Connect endpoint, as `sc://host:port`.
        self.spark_connect = spark_connect
        self.metrics = metrics

    def client(self, sql, timeout):
        cmd = [self.binary, 'client', '--host', f'127.0.0.1:{self.http}', '--query', sql]
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            return r.returncode == 0, (r.stdout if r.returncode == 0 else (r.stderr or r.stdout))
        except subprocess.TimeoutExpired:
            return False, 'timeout'

    def cpu(self):
        return [cpu_seconds(p.pid) for p in self.procs]

    def peaks(self):
        return [peak_mib(p.pid) for p in self.procs]


@contextlib.contextmanager
def start(binary, mode, config, logdir, label, memory_mib=(6144, 3072, 4096), workers=2,
          env=None, scratch=None):
    """Yields a `Server`. `memory_mib` is (local, coordinator, worker)."""
    logdir = pathlib.Path(logdir)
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
            e.update(env or {})
            log = open(logdir / f'{label}-{node}.log', 'w')
            logs.append(log)
            cmd = [binary, '--config', str(config)] + args
            if cpus:
                cmd = ['taskset', '-c', cpus] + cmd
            procs.append(subprocess.Popen(cmd, env=e, stdout=log, stderr=log))

        http, mesh, spark_connect = free_port(), free_port(), free_port()
        metrics = free_port()
        coordinator = ['coordinator', '--http-address', f'127.0.0.1:{http}',
                       '--address', f'127.0.0.1:{spark_connect}', '--mesh-address', f'127.0.0.1:{mesh}',
                       '--metrics-address', f'127.0.0.1:{metrics}']
        try:
            if mode == 'local':
                spawn(coordinator, 'local', memory_mib[0])
            else:
                spawn(coordinator + ['--mesh-secret-file', str(tmp / 'secret')], 'coord', memory_mib[1])
                for _ in range(200):
                    try:
                        socket.create_connection(('127.0.0.1', mesh), timeout=.1).close()
                        break
                    except OSError:
                        time.sleep(.05)
                ncpu = os.cpu_count()
                share = ncpu // workers
                for i in range(workers):
                    cpus = f'{i * share}-{(i + 1) * share - 1}'
                    spawn(['worker', '--coordinator', f'127.0.0.1:{mesh}',
                           '--mesh-secret-file', str(tmp / 'secret'), '--id', f'w{i}',
                           '--mesh-address', f'127.0.0.1:{free_port()}',
                           '--metrics-address', f'127.0.0.1:{free_port()}'], f'w{i}', memory_mib[2], cpus)
                coord_log = logdir / f'{label}-coord.log'
                for _ in range(600):
                    if coord_log.read_text().count('registered') >= workers:
                        break
                    time.sleep(.1)
                else:
                    raise RuntimeError('workers did not register')
            server = Server(binary, procs, http, logs, f'sc://127.0.0.1:{spark_connect}', metrics)
            for _ in range(600):
                if server.client('SELECT 1', 10)[0]:
                    break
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
