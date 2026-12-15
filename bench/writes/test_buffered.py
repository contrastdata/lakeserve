"""Checks for the paced benchmark, with no running server."""
import argparse
import pathlib
import tempfile
import unittest

import buffered


class ArrivalTests(unittest.TestCase):
    def test_trace_allows_bursts_and_rejects_invalid_timestamps(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / 'trace.json'
            path.write_text('[0, 0, 0.1, 1.5]')
            self.assertEqual(buffered.read_schedule(path), [0, 0, .1, 1.5])
            for bad in ('{}', '[]', '[true]', '[-1]', '[1,0]', '[0,"1"]', '[NaN]', '[Infinity]'):
                path.write_text(bad)
                with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                    buffered.read_schedule(path)

    def test_windows_follow_replies_and_count_the_wait_for_a_connection(self):
        # Each sample gives send-to-reply time, snapshot ID and reply time.
        # The first request shares a snapshot with the third. Both must land
        # in the second window even though one reply comes back sooner.
        samples = [(.3, 5, .4), (.4, 6, .5), (.3, 5, .9), (.5, 7, 2.1)]
        files = {5: 3, 6: 1, 7: 2}
        windows = buffered.commit_windows(samples, 20, 1, files, [0, 0, .1, 1.5])
        self.assertEqual([w['last_ack_s'] for w in windows], [.5, .9, 2.1])
        self.assertEqual([w['files'] for w in windows], [1, 3, 2])
        self.assertEqual([w['rows'] for w in windows], [20, 40, 20])
        self.assertEqual([w['scheduled']['p95_ms'] for w in windows], [500, 800, 600])
        self.assertEqual([w['inserts']['p95_ms'] for w in windows], [400, 300, 500])
        closed = buffered.commit_windows(samples, 20, 2, files, None)
        self.assertEqual([w['files'] for w in closed], [4, 2])
        self.assertTrue(all(w['scheduled'] is None for w in closed))
