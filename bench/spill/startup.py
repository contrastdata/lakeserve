"""Time from spawning a worker to its spill directory holding its lock, alternating two binaries,
on an empty spill base and on one with STALE directories that stopped servers left (old enough
for cleanup). Usage: startup.py A B RUNS STALE"""
import os, statistics, subprocess, sys, time, uuid, math, shutil
from pathlib import Path
a, b, runs, stale = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
root = Path.home() / 'ls/bench/spill/startup'
times = {a: {0: [], stale: []}, b: {0: [], stale: []}}
for r in range(runs):
    for n in (0, stale):
        for side in ((a, b) if r % 2 == 0 else (b, a)):
            shutil.rmtree(root, ignore_errors=True)
            spill = root / 'spill'
            spill.mkdir(parents=True)
            old = time.time() - 3600
            for i in range(n):
                d = spill / f'lakeserve-{900000 + i}-{i:x}'
                d.mkdir()
                (d / 'lock').write_bytes(b'')
                (d / 'spill-file').write_bytes(b'x' * 65536)
                os.utime(d / 'lock', (old, old)); os.utime(d, (old, old))
            (root / 'secret').write_text(str(uuid.uuid4()))
            env = dict(os.environ, RUST_LOG='warn', LAKESERVE_BLOCK_CACHE__DISK__PATH=str(root / 'cache'))
            t0 = time.perf_counter()
            p = subprocess.Popen([str(Path.home() / f'ls/bin/{side}-service'), 'worker', '--coordinator', '127.0.0.1:1',
                                  '--mesh-address', '127.0.0.1:17300', '--id', 'w', '--mesh-secret-file', str(root / 'secret'),
                                  '--metrics-address', '127.0.0.1:17301'], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            while not list(spill.glob(f'lakeserve-{p.pid}-*/lock')):
                if p.poll() is not None: raise RuntimeError(side)
                time.sleep(0.0005)
            times[side][n].append((time.perf_counter() - t0) * 1000)
            left = len(list(spill.glob('lakeserve-*')))
            assert left == 1, (side, n, left)
            p.terminate(); p.wait()
def p95(v): return sorted(v)[math.ceil(.95 * len(v)) - 1]
for n in (0, stale):
    print(f'{n:4d} stale dirs: ' + '  '.join(f'{s} p50 {statistics.median(times[s][n]):.1f} p95 {p95(times[s][n]):.1f} ms' for s in (a, b)))
