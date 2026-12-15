"""Dump normalized EXPLAIN text of every query of a suite for one binary and mode, or compare dumps.

plans.py dump BINARY MODE SUITE OUTDIR
plans.py diff DIR_A DIR_B
Normalization removes what differs between runs of one plan: query ids, metrics, file sizes.
"""
import pathlib, re, sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import servers, suites  # noqa: E402

RULES = [(re.compile(r'query=[0-9a-f]+-\d+'), 'query=Q'),
         (re.compile(r', metrics=\[[^\]]*\]'), ''),
         (re.compile(r'metrics=\[[^\]]*\]'), ''),
         (re.compile(r'(Stages of query|of query) [0-9a-f]+-\d+'), r'\1 Q')]


COLUMN = re.compile(r'#(\d+)')


def canonical_columns(text):
    """Column ids renumbered by first appearance: the same plan planned again may draw other ids
    from the session's counter."""
    ids = {}
    return COLUMN.sub(lambda m: '#c%d' % ids.setdefault(m.group(1), len(ids)), text)


def normalize(text):
    for rule, repl in RULES:
        text = rule.sub(repl, text)
    return canonical_columns(text)


OPERATOR = re.compile(r'^(\s*)([A-Z][A-Za-z]*Exec)\b(.*)$')
STRUCTURAL = re.compile(r'\b(mode=\w+|join_type=\w+|partitioning=\w+|TopK|fetch=\d+|gby=\[[^\]]*\])')


# Topologies: one process; a coordinator with two workers; the same with every plan fanned out.
TOPOLOGIES = {
    'local': ('local', {}),
    'cluster': ('cluster', {}),
    'fanout': ('cluster', {'lakeserve.distributed.single_worker_threshold': '0'}),
}


def dump(binary, topology, spec, outdir, analyze=False):
    mode, session = TOPOLOGIES[topology]
    name, queries, database = suites.load(spec)
    outdir = pathlib.Path(outdir) / topology / name.replace(':', '_')
    outdir.mkdir(parents=True, exist_ok=True)
    config = outdir / 'server.toml'
    config.write_text(suites.config_text(database, session))
    # Plans that history statistics change depend on when workers' reports arrive: the gate compares
    # plans, so it plans without them.
    env = {'LAKESERVE_MEMORY__REUSE_FRACTION': '0', 'LAKESERVE_OPTIMIZER__HISTORY_STATISTICS__ENABLED': 'false'}
    with servers.start(binary, mode, config, outdir / 'logs', 'plans', env=env) as srv:
        for q, sql in queries:
            ok, text = srv.client('EXPLAIN ' + sql, 300)
            (outdir / f'{q}.txt').write_text(normalize(text) if ok else 'ERROR ' + text)
            (outdir / f'{q}.raw').write_text(text)
            if analyze:
                ok, text = srv.client('EXPLAIN ANALYZE ' + sql, 600)
                (outdir / f'{q}.analyze.txt').write_text(tree(text) if ok else 'ERROR ' + text)
                (outdir / f'{q}.analyze.raw').write_text(text)


def tree(text):
    """The structure of EXPLAIN ANALYZE text: each operator's name, its mode, join type and
    partitioning, by depth, and the headers of the sections (jobs, tasks, exchanges). Values that
    a run observes, such as the contents of dynamic filters, are left out."""
    lines = []
    for line in normalize(text).splitlines():
        m = OPERATOR.match(line)
        if m:
            indent, name, rest = m.groups()
            keys = ' '.join(k for k in STRUCTURAL.findall(rest) if not k.startswith('gby'))
            lines.append(f'{indent}{name} {keys}'.rstrip())
        elif line.strip() and not line.startswith(' '):
            # Whether a task stopped early depends on when its consumer had enough rows, and how
            # long a step took (such as evaluating a build first) on the run.
            line = re.sub(r'\b\d+ ms\b', 'N ms', line.replace(', stopped before its end', ''))
            # Compare the units and bytes chosen, ignoring how long the check ran and
            # how far through the scan it got before reaching the cost cutoff.
            if line.startswith('scan '):
                line = re.sub(r', \d+ us(, cost cutoff \(.*\))?$', '', line)
            lines.append(re.sub(r'\s+$', '', line))
    # Sections (a job, a worker's task, an exchange's writer) are listed in the order they ran or
    # were placed, which scheduling decides: compare them as a set.
    sections, current = [], []
    for line in lines:
        if not line.startswith(' ') and current:
            sections.append(current)
            current = []
        current.append(line)
    if current:
        sections.append(current)
    head, rest = sections[:1], sorted(sections[1:])
    return '\n'.join(l for section in head + rest for l in section) + '\n'


def diff(a, b, ignore=()):
    """Compares two dumps, without the lines that start with a prefix in `ignore`."""
    a, b = pathlib.Path(a), pathlib.Path(b)

    def text(path):
        lines = path.read_text().splitlines()
        return [line for line in lines if not line.lstrip().startswith(tuple(ignore))]

    same = differ = 0
    for fa in sorted(a.rglob('*.txt')):
        fb = b / fa.relative_to(a)
        if fb.exists() and text(fb) == text(fa):
            same += 1
        else:
            differ += 1
            print('DIFFERS', fa.relative_to(a))
    print(f'{same} identical, {differ} differ')
    raise SystemExit(1 if differ else 0)


def renormalize(root):
    """Applies the current normalization to dumps taken before it changed: their files hold
    normalized text, which normalizes again to the same thing."""
    for f in pathlib.Path(root).rglob('*.txt'):
        text = f.read_text()
        if text.startswith('ERROR'):
            continue
        f.write_text(tree(text) if f.name.endswith('.analyze.txt') else canonical_columns(text))


if __name__ == '__main__':
    if sys.argv[1] == 'renormalize':
        renormalize(sys.argv[2])
    elif sys.argv[1] == 'dump':
        dump(*sys.argv[2:6], analyze='--analyze' in sys.argv)
    else:
        ignore = [sys.argv[i + 1] for i, arg in enumerate(sys.argv) if arg == '--ignore']
        diff(*sys.argv[2:4], ignore=ignore)
