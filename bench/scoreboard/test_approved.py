"""Which pull request builds may be measured, with GitHub's answers made up."""
import contextlib, io, json, os, pathlib, sys, tempfile, unittest
from unittest.mock import patch

import approved

REPO, FORK = 'contrastdata/lakeserve', 'someone/lakeserve'


def check(sha, at, repo=FORK):
    return dict(head_sha=sha, created_at=f'2026-12-29T{at}Z', head_repository=dict(full_name=repo))


class ApprovedTest(unittest.TestCase):
    def setUp(self):
        self.pr = dict(state='open', labels=[dict(name=approved.LABEL)],
                       head=dict(sha='new', ref='fix/a b', repo=dict(full_name=FORK)))
        self.labelled = [('maintainer', '10:00:00')]
        self.runs = [check('new', '09:00:00'), check('old', '08:00:00')]
        self.permission = 'write'

    def gh_api(self, path, paginate=False):
        if path == f'repos/{REPO}/pulls/7':
            return self.pr
        if path == f'repos/{REPO}/issues/7/events':
            return [dict(event='labeled', label=dict(name=approved.LABEL), actor=dict(login=login),
                         created_at=f'2026-12-29T{at}Z') for login, at in self.labelled]
        if path.startswith(f'repos/{REPO}/collaborators/'):
            return dict(permission=self.permission)
        self.assertIn('/actions/workflows/check.yml/runs?', path)
        self.assertIn('event=pull_request', path)
        self.assertIn('branch=fix%2Fa%20b', path)
        return dict(workflow_runs=self.runs)

    def run_main(self, built='new'):
        with tempfile.TemporaryDirectory() as work:
            pr_json = pathlib.Path(work) / 'pr.json'
            pr_json.write_text(json.dumps(dict(number=7)))
            env = dict(GH_REPO=REPO, HEAD_SHA=built, HEAD_REPO=FORK)
            with (patch.dict(os.environ, env), patch.object(sys, 'argv', ['approved.py', str(pr_json)]),
                  patch.object(approved, 'gh_api', self.gh_api),
                  contextlib.redirect_stdout(io.StringIO()) as out):
                approved.main()
        return out.getvalue()

    def refused(self, why, **kwargs):
        with self.assertRaisesRegex(SystemExit, why):
            self.run_main(**kwargs)

    def test_a_label_added_after_the_push_approves_the_commit(self):
        self.assertEqual(self.run_main(), 'number=7\n')

    def test_a_label_does_not_approve_a_later_push(self):
        self.runs.insert(0, check('new', '10:00:01'))
        self.refused('before new was pushed')
        # Not in the same second either: which came first is not known.
        self.runs[0] = check('new', '10:00:00')
        self.refused('before new was pushed')
        # Added again, it does.
        self.labelled.append(('maintainer', '11:00:00'))
        self.assertEqual(self.run_main(), 'number=7\n')

    def test_a_push_without_a_check_run_is_refused(self):
        self.runs = [check('old', '08:00:00')]
        self.refused('no Check run for new')
        self.runs = []
        self.refused('no Check run for new')

    def test_a_branch_of_the_same_name_elsewhere_does_not_count(self):
        self.runs.insert(0, check('other', '12:00:00', 'else/lakeserve'))
        self.assertEqual(self.run_main(), 'number=7\n')
        self.runs = [check('new', '09:00:00', 'else/lakeserve'), dict(self.runs[0], head_repository=None)]
        self.refused('no Check run for new')

    def test_the_rest_still_holds(self):
        self.refused('not the build', built='old')
        self.permission = 'read'
        self.refused('cannot write')
        self.pr['labels'] = []
        self.refused('does not carry')
        self.pr['state'] = 'closed'
        self.refused('is closed')


if __name__ == '__main__':
    unittest.main()
