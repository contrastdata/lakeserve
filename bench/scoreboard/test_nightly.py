"""Exercise the separate Scoreboard commands without AWS credentials or a host."""
import base64, contextlib, io, json, os, pathlib, subprocess, sys, tempfile, unittest
from unittest.mock import patch

with patch.dict(os.environ, SCOREBOARD_AWS=json.dumps(dict(
        bucket='bucket', security_group='sg', subnets=['a', 'b'], image='image',
        instance_profile='trusted', untrusted_instance_profile='restricted'))):
    import nightly


class HostTest(unittest.TestCase):
    def setUp(self):
        contexts = contextlib.ExitStack()
        self.addCleanup(contexts.close)
        enter = contexts.enter_context
        self.work = pathlib.Path(enter(tempfile.TemporaryDirectory()))
        enter(patch.object(nightly, 'WORK', self.work))
        enter(contextlib.redirect_stdout(io.StringIO()))
        enter(patch.object(nightly, 'latest_release', return_value='v1'))
        enter(patch.object(nightly, 'release_archive'))
        enter(patch.object(nightly.tarfile, 'open'))
        self.queries = enter(patch.object(nightly, 'tpcds_queries'))
        self.exists = enter(patch.object(nightly, 'exists', return_value=True))
        self.aws = enter(patch.object(nightly, 'aws', return_value=subprocess.CompletedProcess(
            [], 0, 'i-test', 'no capacity')))
        enter(patch.object(nightly.time, 'sleep'))
        enter(patch.object(nightly, 'state', return_value='gone'))
        (self.work / 'input').mkdir()

    def command(self, command, *args):
        with patch.object(sys, 'argv', ['nightly.py', command, '--run', '42', *args]):
            nightly.main()

    def prepare(self, plan, event='workflow_dispatch', *args):
        with patch.dict(os.environ, GITHUB_EVENT_NAME=event):
            self.command('prepare', '--plan', plan, '--forks', '{"datafusion":"abc"}', *args)
        self.aws.reset_mock()
        self.exists.return_value = False  # no output markers yet

    def check_launch(self, kind, minutes, profile, prefix):
        args = self.aws.call_args.args
        self.assertEqual(args[args.index('--instance-type') + 1], kind)
        self.assertIn(f'Name={profile}', args)
        self.assertIn('--instance-market-options', args)
        self.assertEqual(args[args.index('--instance-initiated-shutdown-behavior') + 1], 'terminate')
        script = base64.b64decode(args[args.index('--user-data') + 1]).decode()
        self.assertIn(f'shutdown -h +{minutes}\n', script)
        self.assertIn(f'RUN={prefix}/42 ', script)

    def test_smoke_uses_small_host_and_short_deadline(self):
        self.prepare('smoke', 'pull_request')
        self.queries.assert_not_called()
        self.command('launch')  # no plan argument after prepare
        self.check_launch('m8gd.xlarge', 60, 'trusted', 'runs')
        meta = json.loads((self.work / 'input/meta.json').read_text())
        self.assertEqual(meta['markets'], ['spot'])
        memory = nightly.CONFIG['hosts']['smoke']['memory_mib']
        self.assertLessEqual(max(memory['local'], memory['coordinator'] + 2 * memory['worker']), 12 * 1024)
        with patch.object(nightly.time, 'monotonic', side_effect=[0, 3600]):
            with self.assertRaisesRegex(SystemExit, 'in time'):
                self.command('wait')

    def test_manual_runs_never_start_on_demand(self):
        for plan, kind, minutes in [('smoke', 'm8gd.xlarge', 60), ('nightly', 'm8gd.2xlarge', 240)]:
            with self.subTest(plan=plan):
                self.exists.return_value = True
                self.prepare(plan)
                self.aws.return_value.returncode = 1
                with self.assertRaisesRegex(SystemExit, 'spot'):
                    self.command('launch')
                self.assertEqual(self.aws.call_count, 2)  # both subnets
                for call in self.aws.call_args_list:
                    self.assertIn('--instance-market-options', call.args)
                self.aws.return_value.returncode = 0
                self.command('launch')
                self.check_launch(kind, minutes, 'trusted', 'runs')
                self.aws.reset_mock()
                with self.assertRaisesRegex(SystemExit, 'stopped without a result'):
                    self.command('wait')
                self.aws.assert_not_called()

    def test_scheduled_run_keeps_one_on_demand_retry(self):
        self.prepare('nightly', 'schedule')
        self.queries.assert_called_once()
        self.command('launch')
        self.check_launch('m8gd.2xlarge', 240, 'trusted', 'runs')
        with self.assertRaisesRegex(SystemExit, 'stopped without a result'):
            self.command('wait')
        self.assertEqual(self.aws.call_count, 2)
        self.assertNotIn('--instance-market-options', self.aws.call_args.args)

    def test_approved_build_keeps_restricted_profile(self):
        self.prepare('nightly', 'workflow_run', '--untrusted')
        self.command('launch', '--untrusted')
        self.check_launch('m8gd.2xlarge', 240, 'restricted', 'untrusted-runs')
        with self.assertRaisesRegex(SystemExit, 'stopped without a result'):
            self.command('wait', '--untrusted')
        self.assertIn('Name=restricted', self.aws.call_args.args)
        self.assertNotIn('--instance-market-options', self.aws.call_args.args)

    def test_wrong_run_fails_before_launch(self):
        self.prepare('smoke')
        with self.assertRaisesRegex(SystemExit, 'not prepared'):
            self.command('launch', '--run', 'different')
        self.aws.assert_not_called()

    def test_smoke_cannot_seed_or_publish(self):
        self.exists.return_value = False
        with self.assertRaisesRegex(SystemExit, 'no tables'):
            self.prepare('smoke', 'pull_request')
        score = self.work / 'score.json'
        score.write_text('{"plan":"smoke"}')
        with self.assertRaisesRegex(SystemExit, 'nightly'):
            self.command('publish', '--score', str(score))
        self.aws.assert_not_called()

    def test_termination_does_not_require_prepared_input(self):
        self.command('terminate')
        self.assertIn('Name=tag:Run,Values=42', self.aws.call_args_list[0].args)
        self.aws.assert_called_with('ec2', 'terminate-instances', '--instance-ids', 'i-test')


if __name__ == '__main__':
    unittest.main()
