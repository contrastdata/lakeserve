"""What runs around the scoreboard's dedicated host, on the machine that starts a run: README.md
has the order.

nightly.py prepare --run ID --plan PLAN --sha SHA [--main ARCHIVE [--name NAME]] [--anchors TAG,...] [--forks JSON]
    Gathers the arms (tonight's main twice, the last release, the last main that passed, any
    anchors), the bench directory, DataFusion's TPC-DS queries at the fork commit that --forks
    names, and meta.json, and puts them under s3://BUCKET/runs/ID/input. Without --main the last release stands in for main, so that the
    run tests the scoreboard and not the engine.
nightly.py launch --run ID
    Starts the host in the first subnet with capacity. Smoke runs and manual workflow runs
    use only Spot. Its user data starts host.sh.
nightly.py wait --run ID
    Waits for the host's DONE or FAILED, and fetches its output into work/output. When the run
    permits on-demand instances, a reclaimed Spot host is replaced once on demand.
nightly.py publish --run ID --score FILE
    After a nightly run of main: appends the cells to history/history.jsonl, and for a run that
    passed keeps tonight's binary and makes it the `prev` of later runs.
nightly.py terminate --run ID
    Terminates the run's hosts, whatever state they are in.

With --untrusted (prepare, launch, wait, terminate), the run measures a build of a pull request
from outside, which runs on its host but nowhere else: the run lives under
s3://BUCKET/untrusted-runs/ID, its host gets SCOREBOARD_AWS's untrusted_instance_profile, which
may read data/ and write only under untrusted-runs/, and it needs data written by an earlier run.
Such a run is never published.

Needs the `aws` and `gh` commands with credentials, GH_REPO naming Lakeserve's repository,
SCOREBOARD_AWS (the account's bucket, security_group, subnets, image and instance_profile, as JSON)
and runs from the repository root.
"""
import argparse, base64, hashlib, json, os, pathlib, shutil, subprocess, sys, tarfile, time

HERE = pathlib.Path(__file__).resolve().parent
CONFIG = json.load(open(HERE / 'config.json'))
AWS = {**CONFIG['aws'], **json.loads(os.environ['SCOREBOARD_AWS'])}
for key in ('bucket', 'security_group', 'subnets', 'image', 'instance_profile'):
    if not AWS.get(key):
        raise SystemExit(f'SCOREBOARD_AWS names no {key}: see bench/scoreboard/aws/README.md')
BUCKET = AWS['bucket']
WORK = pathlib.Path('work')
ARCHIVE = 'lakeserve-linux-aarch64.tar.gz'
TAGS = 'Application=lakeserve-scoreboard'


def sh(*cmd, check=True, capture=True):
    r = subprocess.run(cmd, capture_output=capture, text=True)
    if check and r.returncode:
        raise SystemExit(f'{" ".join(cmd)}\n{r.stdout or ""}{r.stderr or ""}')
    return r


def aws(*args, **kw):
    return sh('aws', '--region', AWS['region'], *args, **kw)


def s3_json(key):
    r = aws('s3', 'cp', f's3://{BUCKET}/{key}', '-', check=False)
    return json.loads(r.stdout) if r.returncode == 0 else None


def exists(key):
    return aws('s3api', 'head-object', '--bucket', BUCKET, '--key', key, check=False).returncode == 0


def release_archive(tag, into):
    """The Linux ARM64 archive of release TAG, from where packaging/install.sh downloads it."""
    into.mkdir(parents=True, exist_ok=True)
    url = f'{CONFIG["downloads"]}/{tag.removeprefix("v")}/{ARCHIVE}'
    sh('curl', '-fsSL', '--retry', '3', url, '-o', str(into / ARCHIVE))
    expected = sh('curl', '-fsSL', '--retry', '3', f'{url}.sha256').stdout.split()[0]
    if hashlib.sha256((into / ARCHIVE).read_bytes()).hexdigest() != expected:
        raise SystemExit(f'{url} does not match its checksum')


def latest_release():
    """The newest release of this repository, or config.json's latest_release while it has none."""
    r = sh('gh', 'release', 'view', '--json', 'tagName', check=False)
    return json.loads(r.stdout)['tagName'] if r.returncode == 0 else CONFIG['latest_release']


def prefix(a):
    """Where in the bucket the run lives."""
    return f'{"untrusted-runs" if a.untrusted else "runs"}/{a.run}'


def tpcds_queries(commit, inputs):
    """DataFusion's TPC-DS queries at the fork commit the build is pinned to."""
    fork = WORK / 'datafusion'
    queries = 'datafusion/core/tests/tpc-ds'
    sh('git', 'init', '-q', str(fork))
    sh('git', '-C', str(fork), 'sparse-checkout', 'set', queries)
    url = sh('ci/fork-pins.sh').stdout.split('\n')[0].split()[1]
    sh('git', '-C', str(fork), 'fetch', '-q', '--depth', '1', url, commit)
    sh('git', '-C', str(fork), 'checkout', '-q', 'FETCH_HEAD')
    shutil.copytree(fork / queries, inputs / 'tpc-ds', dirs_exist_ok=True)


def prepare(a):
    forks = json.loads(a.forks) if a.forks else {}
    if 'datafusion' not in forks:
        raise SystemExit('--forks must name the DataFusion fork commit, as Cargo.lock resolves it')
    seeded = exists(f'data/{CONFIG["data"]["version"]}/warehouse/MANIFEST.json')
    # Generating all the tables needs the memory of the full host.
    if not seeded and (a.untrusted or a.plan == 'smoke'):
        raise SystemExit(f'data version {CONFIG["data"]["version"]} has no tables yet. '
                         'Run the trusted nightly plan first to write them.')
    inputs = WORK / 'input'
    arms = inputs / 'arms'
    if a.plan == 'nightly' and os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch' and a.main:
        # Direct comparison for this temporary branch. Use two fresh starts per
        # binary per round. Both reference slots are the exact same unmodified parent.
        # All nightly suites and the scoring rules are unchanged.
        if a.untrusted or not a.main or a.anchors:
            raise SystemExit('This comparison requires the two local build artifacts')
        candidate = pathlib.Path(a.main)
        baseline = candidate.with_name('baseline-' + ARCHIVE)
        for label, source in [('candidate', candidate), ('baseline', baseline)]:
            data = source.read_bytes()
            checksum = source.with_name(source.name + '.sha256').read_text().strip()
            if hashlib.sha256(data).hexdigest() != checksum:
                raise SystemExit(f'bad {label} checksum')
            (arms / label).mkdir(parents=True, exist_ok=True)
            (arms / label / ARCHIVE).write_bytes(data)
            print(label, checksum)
        treatment = 'PR 84e84abc7 on 07e116c00'
        control = 'main 07e116c00'
        meta_arms = {
            'candidate': dict(role='main', name=treatment, binary='candidate'),
            'baseline': dict(role='prev', name=control, binary='baseline'),
            'candidate_b': dict(role='main_b', name=treatment, binary='candidate'),
            'baseline_b': dict(role='release', name=control, binary='baseline'),
        }
    else:
        latest = latest_release()
        release_archive(latest, arms / 'release')
        meta_arms = {}
        if a.main:
            (arms / 'main').mkdir(parents=True, exist_ok=True)
            (arms / 'main' / ARCHIVE).write_bytes(pathlib.Path(a.main).read_bytes())
            name = a.name or f'main {a.sha[:9]}'
        else:
            release_archive(latest, arms / 'main')
            name = f'{latest} standing in for main'
        meta_arms['main'] = dict(role='main', name=name, binary='main')
        meta_arms['main_b'] = dict(role='main_b', name=name, binary='main')
        meta_arms['release'] = dict(role='release', name=latest, binary='release')
        green = s3_json('state/last-green.json') if a.main else None
        if green and green['sha'] != a.sha:
            (arms / 'prev').mkdir(parents=True, exist_ok=True)
            aws('s3', 'cp', '--only-show-errors', f's3://{BUCKET}/{green["key"]}', str(arms / 'prev' / ARCHIVE))
            meta_arms['prev'] = dict(role='prev', name=f'main {green["sha"][:9]}, passed {green["date"]}',
                                     binary='prev')
        for tag in filter(None, a.anchors.split(',')):
            if tag != latest:
                release_archive(tag, arms / tag)
                meta_arms[tag] = dict(role='anchor', name=tag, binary=tag)
    if any(step['suite'] == 'tpcds' for step in CONFIG['plans'][a.plan]):
        tpcds_queries(forks['datafusion'], inputs)
    with tarfile.open(inputs / 'bundle.tar.gz', 'w:gz') as bundle:
        bundle.add('bench', filter=lambda m: None if m.name.endswith(('.tar.gz', '.tar.xz')) else m)
    if not seeded:
        release_archive(CONFIG['data']['writer'], inputs / 'writer')
    host = CONFIG['hosts'][a.plan]
    if a.plan == 'smoke' or os.environ.get('GITHUB_EVENT_NAME') == 'workflow_dispatch':
        markets = ['spot']
    else:
        markets = ['spot', 'on-demand'] if AWS['market'] == 'spot' else ['on-demand']
    meta = dict(run=a.run, plan=a.plan, sha=a.sha, arms=meta_arms, forks=forks, markets=markets,
                host=f'{host["instance_type"]} ({AWS["region"]})')
    (inputs / 'meta.json').write_text(json.dumps(meta, indent=1))
    (inputs / 'host.sh').write_text((HERE / 'host.sh').read_text())
    aws('s3', 'cp', '--only-show-errors', '--recursive', str(inputs), f's3://{BUCKET}/{prefix(a)}/input')
    print(json.dumps(meta, indent=1))


def host_settings(a):
    """Launch and wait run in fresh processes. Use the same plan as the host."""
    meta = json.loads((WORK / 'input' / 'meta.json').read_text())
    if meta['run'] != a.run:
        raise SystemExit(f'work/input was not prepared for run {a.run}')
    return CONFIG['hosts'][meta['plan']], meta['markets']


def user_data(run_prefix, watchdog_minutes):
    script = f'''#!/bin/bash
# Whatever happens, this host does not outlive the watchdog.
shutdown -h +{watchdog_minutes}
export PATH=$PATH:/snap/bin BUCKET={BUCKET} RUN={run_prefix} AWS_DEFAULT_REGION={AWS["region"]}
snap install aws-cli --classic
aws s3 cp s3://$BUCKET/$RUN/input/host.sh /root/host.sh && bash /root/host.sh
'''
    return base64.b64encode(script.encode()).decode()


def launch(a, retry=False):
    host, markets = host_settings(a)
    name = f'lakeserve-scoreboard-{a.run}'
    profile = AWS['instance_profile']
    if a.untrusted:
        # The build runs on this host, so the host gets only what an outside build may touch.
        profile = AWS.get('untrusted_instance_profile')
        if not profile:
            raise SystemExit('SCOREBOARD_AWS names no untrusted_instance_profile: see '
                             'bench/scoreboard/aws/README.md')
    for kind in markets:
        if retry and kind == 'spot':
            continue
        for subnet in AWS['subnets']:
            cmd = ['ec2', 'run-instances', '--image-id', AWS['image'], '--instance-type', host['instance_type'],
                   '--subnet-id', subnet, '--security-group-ids', AWS['security_group'],
                   '--associate-public-ip-address',
                   '--iam-instance-profile', f'Name={profile}',
                   '--instance-initiated-shutdown-behavior', 'terminate',
                   '--metadata-options', 'HttpTokens=required',
                   '--user-data', user_data(prefix(a), host['watchdog_minutes']),
                   '--tag-specifications',
                   f'ResourceType=instance,Tags=[{{Key=Application,Value=lakeserve-scoreboard}},'
                   f'{{Key=Name,Value={name}}},{{Key=Run,Value={a.run}}},'
                   f'{{Key=Trust,Value={"untrusted" if a.untrusted else "trusted"}}}]',
                   '--query', 'Instances[0].InstanceId', '--output', 'text']
            if kind == 'spot':
                cmd += ['--instance-market-options',
                        'MarketType=spot,SpotOptions={SpotInstanceType=one-time,InstanceInterruptionBehavior=terminate}']
            r = aws(*cmd, check=False)
            if r.returncode == 0:
                instance = r.stdout.strip()
                # The host's id stays out of the public log, as the account's values do.
                print(f'::add-mask::{instance}', flush=True)
                WORK.mkdir(exist_ok=True)
                (WORK / 'instance.json').write_text(json.dumps(dict(id=instance, market=kind, subnet=subnet)))
                print(f'started {instance} ({kind}) in {subnet}', flush=True)
                return
            print(f'{kind} in {subnet}: {r.stderr.strip().splitlines()[-1][:200]}', flush=True)
    raise SystemExit(f'no {host["instance_type"]} host could be started on {", ".join(markets)}')


def state(instance):
    r = aws('ec2', 'describe-instances', '--instance-ids', instance,
            '--query', 'Reservations[].Instances[].State.Name', '--output', 'text', check=False)
    return r.stdout.strip() or 'gone'


def wait(a):
    output = f'{prefix(a)}/output'
    settings, markets = host_settings(a)
    deadline = time.monotonic() + settings['watchdog_minutes'] * 60
    retried = False
    while time.monotonic() < deadline:
        for marker in ('DONE', 'FAILED'):
            if exists(f'{output}/{marker}'):
                aws('s3', 'cp', '--only-show-errors', '--recursive', f's3://{BUCKET}/{output}', str(WORK / 'output'))
                if marker == 'FAILED':
                    log = WORK / 'output' / 'host.log'
                    raise SystemExit('the host failed: ' + (WORK / 'output' / 'FAILED').read_text().strip()
                                     + '\n' + (log.read_text()[-3000:] if log.exists() else ''))
                print('the host is done', flush=True)
                return
        host = json.loads((WORK / 'instance.json').read_text())
        if state(host['id']) not in ('pending', 'running'):
            time.sleep(30)  # its last uploads may still be landing
            if exists(f'{output}/DONE') or exists(f'{output}/FAILED'):
                continue
            if host['market'] == 'spot' and 'on-demand' in markets and not retried:
                print('the spot host went away before it finished; starting one on demand', flush=True)
                retried = True
                launch(a, retry=True)
                continue
            # Diagnostic branch only. The full suite uploads before the extra
            # controls. Keep completed measurements even if Spot reclaims
            # the host during those controls. This still fails the job.
            if not a.untrusted and (WORK / 'input/arms/baseline').is_dir() and exists(f'{output}/runs.jsonl'):
                saved = WORK / 'output'
                saved.mkdir(exist_ok=True)
                shutil.copyfile(WORK / 'input/meta.json', saved / 'meta.json')
                for name in ('runs.jsonl', 'versions.json', 'probes.jsonl', 'ranked.jsonl'):
                    if exists(f'{output}/{name}'):
                        aws('s3', 'cp', '--only-show-errors', f's3://{BUCKET}/{output}/{name}', str(saved / name))
                print('retained timing records from the interrupted comparison', flush=True)
            raise SystemExit('the host stopped without a result')
        time.sleep(60)
    raise SystemExit('the host did not finish in time')


def publish(a):
    if a.untrusted:
        raise SystemExit('a run of an outside build is never published')
    score = json.loads(pathlib.Path(a.score).read_text())
    if score['plan'] != 'nightly':
        raise SystemExit('only the nightly plan can be published')
    today = time.strftime('%Y-%m-%d', time.gmtime())
    history = aws('s3', 'cp', f's3://{BUCKET}/history/history.jsonl', '-', check=False)
    lines = history.stdout if history.returncode == 0 else ''
    for cell, row in score['cells'].items():
        lines += json.dumps(dict(date=today, run=a.run, sha=score['sha'], cell=cell, verdict=row['verdict'],
                                 main=row['main'], ratios=row['ratios'], spread=row['same_binary_spread'],
                                 arms={k: v['name'] for k, v in score['arms'].items()})) + '\n'
    (WORK / 'history.jsonl').write_text(lines)
    aws('s3', 'cp', '--only-show-errors', str(WORK / 'history.jsonl'), f's3://{BUCKET}/history/history.jsonl')
    if score['verdict'] == 'pass':
        key = f'bin/main/{score["sha"]}/{ARCHIVE}'
        # From the runner's copy: a copy within the bucket also reads and writes the object's
        # tags, which the role that publishes may not.
        aws('s3', 'cp', '--only-show-errors', str(WORK / 'input' / 'arms' / 'main' / ARCHIVE), f's3://{BUCKET}/{key}')
        (WORK / 'last-green.json').write_text(json.dumps(dict(sha=score['sha'], key=key, date=today, run=a.run)))
        aws('s3', 'cp', '--only-show-errors', str(WORK / 'last-green.json'), f's3://{BUCKET}/state/last-green.json')
        print(f'{score["sha"][:9]} is the last main that passed', flush=True)


def terminate(a):
    r = aws('ec2', 'describe-instances', '--filters', 'Name=tag:Application,Values=lakeserve-scoreboard',
            f'Name=tag:Run,Values={a.run}', 'Name=instance-state-name,Values=pending,running,stopping,stopped',
            '--query', 'Reservations[].Instances[].InstanceId', '--output', 'text', check=False)
    ids = r.stdout.split()
    for instance in ids:
        print(f'::add-mask::{instance}', flush=True)
    if ids:
        aws('ec2', 'terminate-instances', '--instance-ids', *ids)
        print('terminated', *ids, flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('command', choices=['prepare', 'launch', 'wait', 'publish', 'terminate'])
    ap.add_argument('--run', required=True)
    ap.add_argument('--plan', choices=CONFIG['plans'], default='nightly')
    ap.add_argument('--sha', default='')
    ap.add_argument('--main', default='')
    ap.add_argument('--anchors', default='')
    ap.add_argument('--forks', default='')
    ap.add_argument('--score', default='')
    ap.add_argument('--untrusted', action='store_true')
    ap.add_argument('--name', default='', help='what the tables call the --main build')
    a = ap.parse_args()
    globals()[a.command](a)


if __name__ == '__main__':
    main()
