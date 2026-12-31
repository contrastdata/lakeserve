"""Scores a scoreboard run: main against the last release and the last main that passed.

score.py DIR [--summary FILE] [--json FILE] [--ledger FILE]

DIR holds `runs.jsonl` of run.py and `meta.json`, which names each arm's role: `main` and
`main_b` are tonight's binary twice, `release` is the last release, `prev` the last main that
passed, and any other arm is an anchor: an older release, shown but not judged.

A cell is a suite in a topology. Times are steady-state: the executions after the second on a
server. One start of an arm's servers (a round) is one sample: a server's time for a suite moves
by a percent or two, and for very short queries by several, from one start to the next of the same
binary, and stays there while it runs, so the starts are what there is to compare. Main's samples
are those of its two arms together.

The checks, with the tolerances of config.json:

- cell: main's median time for the suite is no more than `cell_tolerance` above that of the
  faster of `release` and `prev`. A difference beyond the tolerance fails only when it is also
  `significance` standard errors of the samples; otherwise the cell is inconclusive.
- query: no query is slower than in `prev` by more than `query_tolerance`, `query_floor_ms` and
  `query_spread_factor` times its own spread between starts, with every start of main above every
  start of `prev`. Against `release` such queries are counted and the worst named, not judged: the
  cell check is what holds main to the release.
- second_run: no query's second execution on a server takes `second_run_factor` times its steady
  time, and `second_run_floor_ms` more: planning that learns from the first run must not make the
  second one slow.
- unsteady: no query steady in `release` (its warm executions within a quarter of each other)
  has `unsteady_share` of its warm executions in main take `unsteady_factor` times the fastest of
  the same phase. Fewer such executions are named, not judged. A second execution is compared with
  second ones only: one that is slower on every server depends on what the server has kept by
  then, not on the run, and is for `second_run` to judge.
- error: no query fails in main that runs in the reference.

`ledger.json` lists the checks known to fail, each with its reason: a listed failure is reported
as known and does not fail the run (a cell's or a query's entry may give a `limit`, beyond which
it fails again), and a listed one that no longer fails is reported, to be removed. Exit status: 0 passed, 1 failed, 3 inconclusive.
"""
import argparse, collections, json, math, pathlib, statistics as st, sys

HERE = pathlib.Path(__file__).resolve().parent


def phase_of(p):
    return 'first' if p == 0 else 'second' if p == 1 else 'steady'


def load(directory):
    """samples[(suite, mode)][arm][query][phase] = {round: mean wall of the phase in it}, and
    what went wrong."""
    walls = collections.defaultdict(list)
    errors = collections.defaultdict(lambda: collections.defaultdict(set))
    answers = collections.defaultdict(lambda: collections.defaultdict(set))
    crashed, noisy, peaks = collections.defaultdict(list), collections.Counter(), {}
    for line in open(pathlib.Path(directory) / 'runs.jsonl'):
        r = json.loads(line)
        cell = (r['suite'], r['mode'])
        if r['query'] == '__peak__':
            peaks.setdefault((cell, r['arm']), []).append(sum(r['peak_mib']))
        elif r['query'] == '__server__':
            crashed[cell].append((r['arm'], r['error']))
        elif r['error']:
            errors[cell][r['arm']].add(r['query'])
        else:
            walls[(cell, r['arm'], r['query'], phase_of(r['pass']), r['round'])].append(r['wall'])
            if r['answer']:
                answers[cell][(r['arm'], r['query'])].add(r['answer'])
            if r.get('foreign_cpu', 0) > max(0.25 * r['wall'], 0.5):
                noisy[cell] += 1
    samples = collections.defaultdict(lambda: collections.defaultdict(
        lambda: collections.defaultdict(lambda: collections.defaultdict(dict))))
    for (cell, arm, query, phase, rnd), values in walls.items():
        samples[cell][arm][query][phase][rnd] = st.mean(values)
    return samples, errors, answers, crashed, noisy, peaks


def spread(ours, theirs):
    """The standard deviation of two groups of samples about their own means, pooled."""
    freedom = len(ours) + len(theirs) - 2
    if freedom < 1:
        return 0.0
    squares = sum((x - st.mean(g)) ** 2 for g in (ours, theirs) for x in g)
    return math.sqrt(squares / freedom)


def percent(ratio):
    return '–' if ratio is None else f'{(ratio - 1) * 100:+.1f}%'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('dir')
    ap.add_argument('--summary')
    ap.add_argument('--json')
    ap.add_argument('--ledger', default=str(HERE / 'ledger.json'))
    a = ap.parse_args()
    gate = json.load(open(HERE / 'config.json'))['gate']
    meta = json.load(open(pathlib.Path(a.dir) / 'meta.json'))
    roles = {label: arm['role'] for label, arm in meta['arms'].items()}
    of_role = lambda role: next((l for l, r in roles.items() if r == role), None)
    main_arm, same, release, prev = map(of_role, ('main', 'main_b', 'release', 'prev'))
    anchors = [l for l, r in roles.items() if r == 'anchor']
    references = [x for x in (release, prev) if x]
    ledger = json.load(open(a.ledger))
    known = {(e['check'], e['suite'], e['mode'], e.get('query')): e for e in ledger}
    hit = set()
    samples, errors, answers, crashed, noisy, peaks = load(a.dir)

    failures, known_failures, warnings, notes, cells = [], [], [], [], {}
    # A query that gave one binary two answers anywhere in its suite has more than one right
    # answer, as when rows tie on the sort keys at a LIMIT (TPC-DS q65): which one a binary gives
    # can stay the same in one topology and change with the plan, so its answers are not compared.
    unstable = collections.defaultdict(set)
    for (suite, _), by_query in answers.items():
        unstable[suite] |= {q for (_, q), seen in by_query.items() if len(seen) > 1}

    for cell in sorted(samples):
        suite, mode = cell
        t = samples[cell]
        name = f'{suite}, {mode}'
        if not (main_arm in t and same in t):
            failures.append(f'**{name}**: tonight\'s binary did not run')
            continue
        row = {'verdict': 'pass'}

        def report(check, query, text, ratio=None):
            key = (check, suite, mode, query)
            if key in known and ratio is not None and ratio - 1 > known[key].get('limit', math.inf):
                # A known loss that grew past what its entry allows is a failure again.
                hit.add(key)
                row['verdict'] = 'fail'
                failures.append(text + f': beyond the {known[key]["limit"]:.0%} its ledger entry allows')
            elif key in known:
                hit.add(key)
                known_failures.append(f'{text} — known: {known[key]["reason"]}')
            else:
                row['verdict'] = 'fail'
                failures.append(text)

        for arm, why in crashed.get(cell, []):
            text = f'**{name}**: the servers of `{arm}` failed in a round: {why}'
            (failures if roles.get(arm) in ('main', 'main_b') else warnings).append(text)
        failed = set().union(*errors[cell].values()) if errors[cell] else set()
        arms = [arm for arm in roles if arm in t]
        common = [q for q in t[main_arm] if q not in failed
                  and all(t[arm].get(q, {}).get('steady') for arm in arms)]

        def per_round(arm, phase='steady', queries=None):
            """The time of the suite (or of `queries`) in each round of an arm that ran them all."""
            queries = queries or common
            rounds = set.intersection(*(set(t[arm][q].get(phase, {})) for q in queries))
            return [sum(t[arm][q][phase][r] for q in queries) for r in sorted(rounds)]

        def ours(phase='steady', queries=None):
            return per_round(main_arm, phase, queries) + per_round(same, phase, queries)

        mine = st.median(ours())
        row.update(queries=len(common), main=round(mine, 4), noisy_queries=noisy[cell], starts=len(ours()),
                   same_binary_spread=round(abs(st.median(per_round(same)) / st.median(per_round(main_arm)) - 1), 4),
                   ratios={arm: round(mine / st.median(per_round(arm)), 4) for arm in references + anchors if arm in t},
                   peak_mib={arm: max(v) for (c, arm), v in peaks.items() if c == cell})
        present = [arm for arm in references if arm in t]
        if present:
            best = min(present, key=lambda arm: st.median(per_round(arm)))
            theirs = per_round(best)
            ratio = mine / st.median(theirs)
            error = spread(ours(), theirs) * math.sqrt(1 / len(ours()) + 1 / len(theirs)) / st.median(theirs)
            tolerance = gate.get('cell_tolerance_by_suite', {}).get(suite, gate['cell_tolerance'])
            row.update(against=best, ratio=round(ratio, 4), standard_error=round(error, 4))
            if ratio > 1 + tolerance:
                text = (f'**{name}**: {mine:.3f} s, {percent(ratio)} against `{best}` '
                        f'({meta["arms"][best]["name"]}, {st.median(theirs):.3f} s)')
                entry = known.get(('cell', suite, mode, None))
                if entry and ratio - 1 > entry.get('limit', math.inf):
                    # A known gap that grew past what its entry allows is a failure again.
                    hit.add(('cell', suite, mode, None))
                    row['verdict'] = 'fail'
                    failures.append(text + f': beyond the {entry["limit"]:.0%} its ledger entry allows')
                elif ratio - 1 > gate['significance'] * error:
                    report('cell', None, text)
                elif not entry:
                    row['verdict'] = 'inconclusive'
                    warnings.append(text + f': within {gate["significance"]:.0f} standard errors '
                                    f'({error:.1%} each) of the starts, not judged')

        def slower(arm, q):
            """How much slower a query is in main than in `arm`, whether beyond its spread, and
            its time in `arm`."""
            mine_q, theirs_q = ours(queries=[q]), per_round(arm, queries=[q])
            ratio = st.median(mine_q) / st.median(theirs_q)
            apart = (ratio - 1) * st.median(theirs_q)
            beyond = (ratio > 1 + gate['query_tolerance'] and apart * 1000 > gate['query_floor_ms']
                      and apart > gate['query_spread_factor'] * spread(mine_q, theirs_q)
                      and min(mine_q) > max(theirs_q))
            return ratio, beyond, st.median(theirs_q)

        for q in common if prev in t else []:
            ratio, beyond, ref = slower(prev, q)
            if beyond:
                report('query', q, f'**{name}** `{q}`: {ref * 1000:.0f} → {ref * ratio * 1000:.0f} ms '
                                   f'({percent(ratio)}) against `prev`', ratio)
        if release in t:
            judged = {q: slower(release, q) for q in common}
            worse = sorted((q for q in common if judged[q][1]), key=lambda q: -judged[q][0])
            better = [q for q in common if judged[q][0] < 1 - gate['query_tolerance']]
            row['against_release'] = dict(slower=len(worse), faster=len(better))
            if worse:
                notes.append(f'**{name}**: {len(worse)} queries slower than `release` by more than '
                             f'{gate["query_tolerance"]:.0%}, {len(better)} faster; the most: '
                             + ', '.join(f'`{q}` {percent(judged[q][0])}' for q in worse[:5]))
        # A query whose time, once the page cache is warm, differs between executions of main as it
        # does not between those of the release: something in it depends on the run, as when a
        # server takes memory back from an operator that the query before left it short of. Often
        # enough it fails the run; a rare one is named.
        if release in t:
            rare = []
            for q in common:
                warm = lambda *arms: [[x for arm in arms for x in t[arm][q].get(phase, {}).values()]
                                      for phase in ('second', 'steady')]
                mine_q, theirs_q = sum(warm(main_arm, same), []), sum(warm(release), [])
                slow = [x for phase in warm(main_arm, same) for x in phase
                        if x > gate['unsteady_factor'] * min(phase)
                        and (x - min(phase)) * 1000 > gate['second_run_floor_ms']]
                if not slow or max(theirs_q) >= 1.25 * min(theirs_q):
                    continue
                text = (f'`{q}` {min(mine_q) * 1000:.0f} to {max(mine_q) * 1000:.0f} ms, {len(slow)} of '
                        f'{len(mine_q)} executions slow ({st.median(theirs_q) * 1000:.0f} ms in `release`)')
                if len(slow) >= gate['unsteady_share'] * len(mine_q):
                    report('unsteady', q, f'**{name}** {text}: unsteady from one execution to the next')
                else:
                    rare.append(text)
            if rare:
                notes.append(f'**{name}**: an execution now and then is slow in main, none in `release`: '
                             + ', '.join(rare[:6]))
        for q in common:
            if all(t[arm][q].get('second') for arm in (main_arm, same)):
                second, steady = st.median(ours('second', [q])), st.median(ours('steady', [q]))
                if second > steady * gate['second_run_factor'] \
                        and (second - steady) * 1000 > gate['second_run_floor_ms']:
                    report('second_run', q, f'**{name}** `{q}`: its second execution takes '
                                            f'{second * 1000:.0f} ms, {steady * 1000:.0f} ms after that')
        reference = prev if prev in t else release if release in t else None
        ours_failed = errors[cell].get(main_arm, set()) | errors[cell].get(same, set())
        theirs_failed = errors[cell].get(reference, set()) if reference else set()
        for q in sorted(ours_failed - theirs_failed):
            report('error', q, f'**{name}** `{q}`: fails in main'
                   + (f', runs in `{reference}`' if reference else ''))
        for q in sorted(theirs_failed - ours_failed):
            warnings.append(f'**{name}** `{q}`: fails in `{reference}`, runs in main')
        if reference:
            differ = sorted(q for q in common if q not in unstable[suite]
                            and len(answers[cell][(main_arm, q)]) == 1 == len(answers[cell][(reference, q)])
                            and answers[cell][(main_arm, q)] != answers[cell][(reference, q)])
            if differ:
                warnings.append(f'**{name}**: answers differ from `{reference}` on {", ".join(differ[:12])}'
                                + (' …' if len(differ) > 12 else ''))
        if noisy[cell]:
            warnings.append(f'**{name}**: {noisy[cell]} executions ran beside other load on the host')
        first = None
        if release in t and all(t[arm][q].get('first') for arm in (main_arm, same, release) for q in common):
            first = st.median(ours('first')) / st.median(per_round(release, 'first'))
        row['first_against_release'] = first and round(first, 4)
        cells[f'{suite}/{mode}'] = row
    for key, entry in known.items():
        if key not in hit and (key[1], key[2]) in samples:
            warnings.append(f'ledger: `{entry["check"]}` {entry["suite"]}, {entry["mode"]}'
                            + (f' `{entry["query"]}`' if entry.get('query') else '')
                            + ' did not fail tonight; remove its entry if it is fixed')

    verdict = 'fail' if failures else 'inconclusive' if any(
        c['verdict'] == 'inconclusive' for c in cells.values()) else 'pass'
    label = lambda arm: arm if arm == meta['arms'][arm]['name'] else f'{arm} ({meta["arms"][arm]["name"]})'
    out = [f'## Scoreboard: {verdict.upper()} — main `{meta["sha"][:9]}`', '',
           f'Plan `{meta["plan"]}` on {meta.get("host", "a dedicated host")}. Steady-state time of main '
           'against each reference (+ is slower), as medians over the starts of each arm\'s servers; '
           '"same binary" is how far main\'s two arms differ.', '']
    columns = references + anchors
    out.append('| Suite, topology | main, s | ' + ' | '.join(f'vs {label(c)}' for c in columns)
               + ' | same binary | first run vs release | verdict |')
    out.append('|---|---:|' + '---:|' * (len(columns) + 2) + '---|')
    for key, row in cells.items():
        out.append(f'| {key.replace("/", ", ")} | {row["main"]:.3f} | '
                   + ' | '.join(percent(row['ratios'].get(c)) for c in columns)
                   + f' | {row["same_binary_spread"]:.1%} | {percent(row["first_against_release"])} '
                     f'| {row["verdict"]} |')
    for title, items in (('Failures', failures), ('Known (in the ledger)', known_failures),
                         ('Warnings', warnings), ('Not judged', notes)):
        if items:
            out += ['', f'### {title}', ''] + [f'- {x}' for x in items]
    out += ['', 'Arms: ' + '; '.join(f'`{l}` = {arm["name"]}' + (f' ({arm["version"]})' if arm.get('version') else '')
                                     for l, arm in meta['arms'].items()) + '.']
    if meta.get('forks'):
        out.append('Built against ' + ', '.join(f'{k} `{v[:9]}`' for k, v in meta['forks'].items()) + '.')
    summary = '\n'.join(out) + '\n'
    if a.summary:
        pathlib.Path(a.summary).write_text(summary)
    else:
        print(summary)
    if a.json:
        pathlib.Path(a.json).write_text(json.dumps(dict(
            verdict=verdict, sha=meta['sha'], plan=meta['plan'], cells=cells, failures=failures,
            known=known_failures, warnings=warnings, arms=meta['arms']), indent=1))
    sys.exit({'pass': 0, 'fail': 1, 'inconclusive': 3}[verdict])


if __name__ == '__main__':
    main()
