"""Checks for the paced benchmark, with no running server."""
import argparse
import json
import pathlib
import tempfile
import unittest
from unittest import mock

import buffered


class ArrivalTests(unittest.TestCase):
    def test_adaptive_policy_is_only_set_on_request(self):
        for flag, value in [(None, None), ('--adaptive', 'true'), ('--no-adaptive', 'false')]:
            argv = ['buffered.py', 'lakeserve'] + ([flag] if flag else [])
            with self.subTest(flag=flag), mock.patch.object(buffered.sys, 'argv', argv), \
                    mock.patch.object(buffered.servers, 'start') as start, \
                    mock.patch.object(buffered, 'measure', return_value={}), mock.patch('builtins.print'):
                buffered.main()
                env = start.call_args.kwargs['env']
                self.assertEqual(env.get('LAKESERVE_INSERT__ADAPTIVE'), value)

    def test_cluster_writer_threshold_is_a_server_setting(self):
        argv = ['buffered.py', 'lakeserve', '--mode', 'cluster', '--workers', '3', '--worker-min-bytes', '0']
        with mock.patch.object(buffered.sys, 'argv', argv), mock.patch.object(buffered.servers, 'start') as start, \
                mock.patch.object(buffered, 'measure', return_value={}), mock.patch('builtins.print'):
            def enter():
                self.assertEqual(start.call_args.kwargs['workers'], 3)
                config = start.call_args.args[2].read_text()
                self.assertIn('[session.lakeserve.distributed]\nbuffered_write_min_size = 0', config)
            start.return_value.__enter__.side_effect = enter
            buffered.main()

    def test_snapshots_belong_to_a_table(self):
        samples = [(.1, (0, 17), .1), (.1, (1, 17), .2), (.1, (0, 17), .3)]
        windows = buffered.commit_windows(samples, 10, 1, {(0, 17): 1, (1, 17): 2}, None)
        self.assertEqual([(w['rows'], w['files']) for w in windows], [(10, 2), (20, 1)])

    def test_trace_allows_bursts_and_rejects_invalid_timestamps(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / 'trace.json'
            path.write_text('[0, 0, 0.1, 1.5]')
            self.assertEqual(buffered.read_schedule(path), [0, 0, .1, 1.5])
            for bad in ('{}', '[]', '[true]', '[-1]', '[1,0]', '[0,"1"]', '[NaN]', '[Infinity]'):
                path.write_text(bad)
                with self.subTest(bad=bad), self.assertRaises(argparse.ArgumentTypeError):
                    buffered.read_schedule(path)

    def test_long_pauses_replace_idle_connections_before_sending(self):
        conn = mock.Mock()
        with mock.patch.object(buffered.time, 'monotonic', return_value=100):
            self.assertFalse(buffered.refresh_idle_connection(conn, 99))
            self.assertEqual(conn.mock_calls, [])
            self.assertTrue(buffered.refresh_idle_connection(conn, 68))
            self.assertEqual(conn.mock_calls, [mock.call.close(), mock.call.connect()])

    def test_refusal_discards_the_socket_without_replaying_the_request(self):
        conn = mock.Mock()
        response = conn.getresponse.return_value
        response.status = 503
        response.read.return_value = b'{"retry_after_ms":1000}'
        response.getheader.return_value = '1'
        self.assertIsNone(buffered.request(0, '/v1/ingest', b'first', conn=conn, count_refusals=True))
        conn.request.assert_called_once_with('POST', '/v1/ingest', b'first', {})
        conn.close.assert_called_once()
        conn.connect.assert_not_called()

        conn.sock = None
        self.assertFalse(buffered.refresh_idle_connection(conn, buffered.time.monotonic()))
        conn.connect.assert_called_once()
        response.status = 200
        response.read.return_value = b'ok'
        self.assertEqual(buffered.request(0, '/v1/ingest', b'next', conn=conn, count_refusals=True), b'ok')
        self.assertEqual(conn.request.call_count, 2)
        conn.request.assert_called_with('POST', '/v1/ingest', b'next', {})
        conn.close.assert_called_once()

    def test_early_close_requires_an_explicit_refusal(self):
        conn = mock.Mock()
        conn.request.side_effect = BrokenPipeError
        response = conn.getresponse.return_value
        response.status = 503
        response.read.return_value = b'{"retry_after_ms":1000}'
        response.getheader.return_value = '1'
        self.assertIsNone(buffered.request(0, '/v1/ingest', b'rows', conn=conn, count_refusals=True))
        conn.request.assert_called_once()
        conn.close.assert_called_once()
        response.status = 200
        with self.assertRaises(BrokenPipeError):
            buffered.request(0, '/v1/ingest', b'rows', conn=conn, count_refusals=True)
        conn.getresponse.side_effect = buffered.http.client.RemoteDisconnected
        with self.assertRaises(buffered.http.client.RemoteDisconnected):
            buffered.request(0, '/v1/ingest', b'rows', conn=conn, count_refusals=True)

    def test_only_explicitly_retryable_refusals_can_be_counted(self):
        def send(status=503, header='1', enabled=True, **error):
            conn = mock.Mock()
            response = conn.getresponse.return_value
            response.status = status
            response.read.return_value = json.dumps(error).encode()
            response.getheader.return_value = header
            try:
                return buffered.request(0, '/v1/ingest', b'rows', conn=conn, count_refusals=enabled)
            finally:
                conn.request.assert_called_once()

        self.assertIsNone(send(retry_after_ms=1000))
        for options in [dict(header='0'), dict(enabled=False), dict(status=500), dict(commit_state_unknown=True)]:
            with self.subTest(options=options), self.assertRaises(RuntimeError):
                send(retry_after_ms=1000, **options)
        with self.assertRaises(RuntimeError):
            send()

    def test_refused_arrivals_leave_holes_in_the_schedule(self):
        samples = [(.1, None, .1), (.5, 1, 1.5), (.1, None, 2.1), (.5, 2, 4)]
        windows = buffered.commit_windows(samples, 20, 1, {1: 1, 2: 3}, [0, 1, 2, 3])
        self.assertEqual([w['rows'] for w in windows], [20, 20])
        self.assertEqual([w['scheduled']['p95_ms'] for w in windows], [500, 1000])
        self.assertEqual(buffered.commit_windows(samples[:1], 20, 1, {}, [0]), [])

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
