"""Starts SERVERS LakeServe workers at once on one spill base, ROUNDS times, alternating two
binaries; counts servers that failed to start and running servers whose spill directory is gone.
Usage: together.py A B ROUNDS SERVERS"""
import json, os, signal, subprocess, sys, time, uuid
from pathlib import Path
a, b, rounds, servers = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
BIN = Path.home() / 'ls/bin'
root = Path.home() / 'ls/bench/spill/runs'
results = {s: dict(started=0, failed=0, dir_gone=0, errors={}, left=[]) for s in (a, b)}
for r in range(rounds):
    for side in ((a, b) if r % 2 == 0 else (b, a)):
        base = root / side
        base.mkdir(parents=True, exist_ok=True)
        secret = base / 'secret'
        secret.write_text(str(uuid.uuid4()))
        env = dict(os.environ, RUST_LOG='warn', LAKESERVE_MEMORY__LIMIT=str(2**28))
        procs = []
        for i in range(servers):
            e = dict(env, LAKESERVE_BLOCK_CACHE__DISK__PATH=str(base / f'cache{i}'))
            log = (base / f'w{i}.log').open('wb')
            procs.append(subprocess.Popen(
                [str(BIN / f'{side}-service'), 'worker', '--coordinator', '127.0.0.1:1',
                 '--mesh-address', f'127.0.0.1:{17000 + i}', '--id', f'w{i}',
                 '--mesh-secret-file', str(secret), '--metrics-address', f'127.0.0.1:{17100 + i}'],
                env=e, stdout=log, stderr=subprocess.STDOUT))
        time.sleep(2.0)
        spill = base / 'spill'
        for i, p in enumerate(procs):
            if p.poll() is not None:
                results[side]['failed'] += 1
                err = (base / f'w{i}.log').read_text(errors='replace').strip().splitlines()[-1][:120]
                results[side]['errors'][err] = results[side]['errors'].get(err, 0) + 1
                continue
            results[side]['started'] += 1
            mine = [d for d in spill.glob(f'lakeserve-{p.pid}-*') if (d / 'lock').exists()]
            if not mine:
                results[side]['dir_gone'] += 1
        # Half crash and leave their directories behind; the rest stop.
        for i, p in enumerate(procs):
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if i % 2 else signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill(); p.wait()
        results[side]['left'].append(len(list(spill.glob('lakeserve-*'))))
    print(r, json.dumps({s: {k: v for k, v in x.items() if k != 'left'} for s, x in results.items()}), flush=True)
for s, x in results.items():
    x['left'] = f"{x['left'][0]}..{x['left'][-1]} (max {max(x['left'])})"
print(json.dumps(results, indent=1))
