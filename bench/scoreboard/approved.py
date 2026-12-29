"""Whether a pull request's build may be measured: run by the Scoreboard PR workflow, from main,
before it has any AWS credentials.

approved.py PR_JSON
    PR_JSON is the pr.json of the Scoreboard PR build, which the pull request's own code wrote, so
    nothing in it is trusted but the number, which this checks against GitHub. The build may be
    measured only if the pull request is open; its head is the commit that was built (HEAD_SHA, of
    the build's workflow run) in the repository it was built from (HEAD_REPO); it carries the label
    LABEL; whoever added that label last can write to the repository; and they added it after that
    commit was pushed. So each commit needs a maintainer to add the label again.

    Commits carry whatever dates their author gave them, so the time of a push is that of the Check
    run it started, which GitHub sets. The latest one of the branch must be for the commit.

Prints `number=N` for GITHUB_OUTPUT, or exits non-zero saying why not. Needs `gh` with GH_REPO.
"""
import json, os, subprocess, sys
from urllib.parse import quote

LABEL = 'can be tested'
WRITERS = ('admin', 'maintain', 'write')


def gh_api(path, paginate=False):
    cmd = ['gh', 'api', *(['--paginate', '--slurp'] if paginate else []), path]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode:
        raise SystemExit(f'gh api {path}: {r.stderr.strip()}')
    data = json.loads(r.stdout)
    return [x for page in data for x in page] if paginate else data


def last_push(repo, head):
    """The commit and the time of the last push to a pull request's branch, `head`, by the newest
    run that the Check workflow has for it; None if it has none."""
    runs = gh_api(f'repos/{repo}/actions/workflows/check.yml/runs'
                  f'?event=pull_request&per_page=100&branch={quote(head["ref"], safe="")}')['workflow_runs']
    # Another fork can have a branch of the same name.
    runs = [r for r in runs if (r.get('head_repository') or {}).get('full_name') == head['repo']['full_name']]
    newest = max(runs, key=lambda r: r['created_at'], default=None)
    return newest and (newest['head_sha'], newest['created_at'])


def main():
    repo, head_sha, head_repo = os.environ['GH_REPO'], os.environ['HEAD_SHA'], os.environ['HEAD_REPO']
    with open(sys.argv[1]) as f:
        number = json.load(f)['number']
    if not isinstance(number, int) or number <= 0:
        raise SystemExit(f'pr.json names no pull request: {number!r}')
    pr = gh_api(f'repos/{repo}/pulls/{number}')
    if pr['state'] != 'open':
        raise SystemExit(f'#{number} is {pr["state"]}')
    if pr['head']['sha'] != head_sha or pr['head']['repo']['full_name'] != head_repo:
        raise SystemExit(f'#{number} is at {pr["head"]["repo"]["full_name"]}@{pr["head"]["sha"][:9]}, '
                         f'not the build\'s {head_repo}@{head_sha[:9]}: a newer commit needs the label again')
    if LABEL not in {label['name'] for label in pr['labels']}:
        raise SystemExit(f'#{number} does not carry the label "{LABEL}"')
    events = gh_api(f'repos/{repo}/issues/{number}/events', paginate=True)
    added = [e for e in events if e.get('event') == 'labeled' and e.get('label', {}).get('name') == LABEL]
    if not added:
        raise SystemExit(f'no one added "{LABEL}" to #{number}')
    login = added[-1]['actor']['login']
    permission = gh_api(f'repos/{repo}/collaborators/{login}/permission')['permission']
    if permission not in WRITERS:
        raise SystemExit(f'{login}, who added "{LABEL}" to #{number}, cannot write to {repo}')
    push = last_push(repo, pr['head'])
    if push is None or push[0] != head_sha:
        raise SystemExit(f'#{number} has no Check run for {head_sha[:9]}, its last push: nothing says when that was')
    # Both times are GitHub's, in whole seconds of UTC and one format, so they compare as text.
    if added[-1]['created_at'] <= push[1]:
        raise SystemExit(f'"{LABEL}" was added to #{number} before {head_sha[:9]} was pushed: '
                         'remove the label and add it again to measure this commit')
    print(f'number={number}')


if __name__ == '__main__':
    main()
