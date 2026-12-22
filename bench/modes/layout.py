"""Build a second Linux executable with sampled functions together. See README.md.

Use only a local, trusted lld --reproduce directory. A response file is a linker command.
The usual build and the binaries used by the scoreboard are left alone.
"""
import argparse
import hashlib
import json
import os
import signal
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

import servers
import suites


def sha256(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def code(path):
    """Stripping can change the ELF metadata. The code must be the same at the same address."""
    sections = subprocess.check_output(['readelf', '-WS', path], text=True).splitlines()
    fields, = (line.split() for line in sections if ' .text ' in line)
    start = fields.index('.text') + 2
    addr, offset, size = (int(x, 16) for x in fields[start:start + 3])
    h = hashlib.sha256()
    with path.open('rb') as f:
        f.seek(offset)
        left = size
        while left:
            data = f.read(min(1 << 20, left))
            if not data:
                raise ValueError('incomplete .text section')
            h.update(data)
            left -= len(data)
    return addr, size, h.hexdigest()


def samples(recording, image):
    # Request the IP too. Some versions of perf omit the symbol without it.
    cmd = ['perf', 'script', '--no-demangle', '-i', recording, '-F', 'ip,sym,dso']
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
        counts = count_samples(proc.stdout, image)
    if proc.returncode:
        raise RuntimeError('perf script failed')
    return counts


def count_samples(lines, image):
    counts = Counter()
    suffix = f' ({image})'
    for line in lines:
        line = line.rstrip()
        if line.endswith(suffix):
            # Keep unresolved samples in the denominator when checking coverage.
            fields = line.removesuffix(suffix).split(maxsplit=1)
            counts[fields[1] if len(fields) == 2 else '[unknown]'] += 1
    return counts


def train(image, work, suite, passes, modes):
    _, queries, database = suites.load(suite)
    config = work / 'training.toml'
    config.write_text(suites.config_text(database, {'lakeserve.reuse.enabled': 'false'}))
    counts = Counter()
    for mode in modes:
        with servers.start(image, mode, config, work, mode, scratch=work) as server:
            recording = work / f'{mode}.perf'
            pids = ','.join(str(p.pid) for p in server.procs)
            cmd = ['perf', 'record', '-q', '--no-buildid', '-e', 'cpu-clock:u', '-F', '4999',
                   '-p', pids, '-o', recording]
            with subprocess.Popen(cmd) as perf:
                try:
                    for _ in range(passes):
                        for name, sql in queries:
                            ok, answer = server.client(sql, 300)
                            if not ok:
                                raise RuntimeError(f'{mode} training failed on {name}: {answer[-300:]}')
                            if perf.poll() is not None or any(p.poll() is not None for p in server.procs):
                                raise RuntimeError(f'{mode} training process exited early')
                finally:
                    perf.send_signal(signal.SIGINT)
            if perf.returncode not in (0, -signal.SIGINT):
                raise RuntimeError(f'perf record failed on {mode}')
        events = samples(recording, image)
        recording.unlink()
        if not events:
            raise ValueError(f'no server samples for {mode}')
        counts.update(events)
    return counts


def functions(image, counts):
    """Keep the original address order, counting every instance of a local name."""
    names = {}
    pages = set()
    page_size = os.sysconf('SC_PAGE_SIZE')
    with subprocess.Popen(['nm', '-nS', '--defined-only', image],
                          stdout=subprocess.PIPE, text=True) as proc:
        for line in proc.stdout:
            parts = line.split()
            if len(parts) != 4 or parts[2] not in ('T', 't') or parts[3] not in counts:
                continue
            addr, size = (int(x, 16) for x in parts[:2])
            pages.update(range(addr // page_size, (addr + max(size, 1) - 1) // page_size + 1))
            names[parts[3]] = None
    if proc.returncode:
        raise RuntimeError('nm failed')
    return list(names), len(pages)


def build(binary, repro, lld, out, profile):
    if out.exists():
        raise FileExistsError(out)
    response = (repro / 'response.txt').read_text().splitlines()
    if response.count('--strip-all') != 1:
        raise ValueError('expected a stripped fast-release link')
    with tempfile.TemporaryDirectory(dir=out.parent.resolve()) as tmp:
        work = Path(tmp)
        symbols = work / 'symbols.rsp'
        symbols.write_text('\n'.join(line for line in response if line != '--strip-all') + '\n')
        order = work / 'functions.order'

        def link(name, stripped, ordered=False):
            path = work / name
            args = [lld, '@response.txt' if stripped else f'@{symbols}', '-o', path]
            if ordered:
                # lld --reproduce emits --chroot . for absolute input paths.
                args.append('--symbol-ordering-file=' + os.path.relpath(order, repro))
            subprocess.run(args, cwd=repro, check=True)
            return path

        original = sha256(binary)
        if sha256(link('control', True)) != original:
            raise ValueError('link inputs do not reproduce the original executable')
        image = link('training', False)
        if code(image) != code(binary):
            raise ValueError('profiling would measure different code')
        counts = profile(image, work)
        names, before = functions(image, counts)
        total = sum(counts.values())
        covered = sum(counts[name] for name in names)
        if total < 10000 or covered < 0.95 * total:
            raise ValueError(f'insufficient samples or symbol coverage ({covered}/{total})')
        order.write_text(''.join(name + '\n' for name in names))
        debug = link('ordered', False, True)
        observed, after = functions(debug, counts)
        if set(observed) != set(names) or after >= before:
            raise ValueError('lost sampled functions or did not reduce their page count')
        result = link('candidate', True, True)
        if code(result) != code(debug):
            raise ValueError('stripped candidate code differs from the measured layout')
        version = subprocess.check_output([binary, '--version'])
        if subprocess.check_output([result, '--version']) != version:
            raise ValueError('candidate version mismatch')
        report = {
            'original': original, 'candidate': sha256(result), 'order': sha256(order),
            'symbols': len(names), 'samples': total, 'covered': covered,
            'page_size': os.sysconf('SC_PAGE_SIZE'), 'pages_before': before, 'pages_after': after,
        }
        # Publish only after the checks. Never overwrite an existing output.
        out.mkdir(mode=0o700)
        order.rename(out / order.name)
        (out / 'layout.json').write_text(json.dumps(report, indent=2) + '\n')
        result.rename(out / 'lakeserve')
        return report


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--binary', required=True, type=Path)
    ap.add_argument('--repro', required=True, type=Path, help='extracted directory with response.txt')
    ap.add_argument('--lld', required=True, type=Path, help='the ld.lld used by rustc')
    ap.add_argument('--suite', required=True, help='training suite, separate from evaluation')
    ap.add_argument('--mode', action='append', choices=['local', 'cluster'])
    ap.add_argument('--passes', type=int, default=100)
    ap.add_argument('--out', required=True, type=Path, help='new directory for the candidate')
    args = ap.parse_args()
    if args.passes < 1:
        ap.error('--passes must be positive')

    def profile(image, work):
        return train(image, work, args.suite, args.passes, args.mode or ['local', 'cluster'])

    # Keep the ld.lld invocation name. It can be a symlink to a multi-call binary.
    try:
        report = build(args.binary.resolve(), args.repro.resolve(), args.lld.absolute(),
                       args.out.absolute(), profile)
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        ap.exit(1, f'layout failed: {error}\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
