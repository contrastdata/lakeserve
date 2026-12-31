"""Exercise the checks of a scoreboard run on made-up times."""
import contextlib, io, json, pathlib, sys, tempfile, unittest
from unittest.mock import patch

import score

ROLES = dict(main='main', main_b='main_b', release='release')


class UnsteadyTest(unittest.TestCase):
    def failures(self, *rounds, release=(0.3, 0.3, 0.3)):
        """The failures of a query that takes these seconds, in turn, on each server of main."""
        with tempfile.TemporaryDirectory() as directory:
            directory = pathlib.Path(directory)
            arms = {arm: dict(role=role, name=arm) for arm, role in ROLES.items()}
            (directory / 'meta.json').write_text(json.dumps(dict(arms=arms, plan='nightly', sha='0' * 40)))
            (directory / 'ledger.json').write_text('[]')
            with open(directory / 'runs.jsonl', 'w') as runs:
                for arm in ROLES:
                    for number, walls in enumerate(rounds):
                        for turn, wall in enumerate(release if arm == 'release' else walls):
                            runs.write(json.dumps(dict(
                                arm=arm, mode='local', suite='tpch', round=number, query='q13',
                                wall=wall, answer='a', error=None, foreign_cpu=0,
                                **{'pass': turn})) + '\n')
            argv = ['score.py', str(directory), '--json', str(directory / 'score.json'),
                    '--ledger', str(directory / 'ledger.json')]
            with patch.object(sys, 'argv', argv), contextlib.redirect_stdout(io.StringIO()):
                with contextlib.suppress(SystemExit):
                    score.main()
            return json.loads((directory / 'score.json').read_text())['failures']

    def test_a_query_that_settles_in_its_third_execution_is_steady(self):
        self.assertEqual(self.failures(*[(0.32, 0.25, 0.13)] * 3), [])

    def test_a_second_execution_of_twice_the_steady_time_fails(self):
        failures = self.failures(*[(0.32, 0.28, 0.13)] * 3)
        self.assertEqual(len(failures), 1)
        self.assertIn('its second execution takes 280 ms', failures[0])

    def test_executions_that_stall_on_some_servers_fail(self):
        for stalled in ((0.32, 0.13, 0.3), (0.32, 0.3, 0.13)):
            failures = self.failures((0.32, 0.13, 0.13), stalled, stalled)
            self.assertTrue(any('unsteady' in failure for failure in failures), failures)


if __name__ == '__main__':
    unittest.main()
