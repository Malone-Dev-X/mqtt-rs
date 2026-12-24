"""Long runs must fail on invalid evidence and reclaim owned processes."""

import json
import os
import signal
import sys
import tempfile
import time
import unittest
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from longrun_support.common import fuzz_result, process
from longrun_support.soak import audit_delivery, evaluate, traffic, window
from process_test_support import running


class ResourceGates(unittest.TestCase):
    def test_stale_start_snapshot_cannot_count_pre_measurement_traffic(self):
        from longrun_support.progress import Progress, measurement

        now = [1.1]
        child = SimpleNamespace(pid=1, poll=lambda: None)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'progress.json'

            def snapshot(second):
                # Traffic at 1.05s appears in the 2s snapshot, before measurement starts at 1.1s.
                count = int(second >= 2)
                path.write_text(
                    json.dumps({
                        'elapsed_ms': second * 1000,
                        'published': count,
                        'delivered': count,
                        'dropped': 0,
                        'publishers_ready': 1,
                        'subscribers_ready': 1,
                    })
                )

            def advance(seconds):
                now[0] += seconds
                snapshot(int(now[0]))

            snapshot(1)
            progress = Progress(path, 1, 1)
            clock = SimpleNamespace(monotonic=lambda: now[0], time=lambda: now[0], sleep=advance)
            metrics = patch('longrun_support.soak.sample', return_value={'rss_kib': 100, 'fd': 10, 'sockets': 5})
            with patch('longrun_support.soak.time', clock), patch('longrun_support.progress.time', clock), metrics:
                final = window(child, child, 1, 0.1, 5, StringIO(), 'measure', progress)
            with self.assertRaisesRegex(ValueError, 'no successful measurement-period traffic'):
                measurement(final['start_traffic'], final['traffic'])

    def test_warmup_deliveries_cannot_validate_zero_measurement_traffic(self):
        from longrun_support.progress import measurement

        start = {'published': 100, 'delivered': 100, 'dropped': 0}
        with self.assertRaises(ValueError):
            measurement(start, dict(start, published=200))
        self.assertEqual(
            measurement(start, dict(start, published=200, delivered=190)),
            {'published': 100, 'delivered': 90, 'dropped': 0},
        )

    def test_live_progress_rejects_stalled_delivery_despite_active_publications(self):
        from longrun_support.progress import Progress

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'progress.json'
            start = {
                'elapsed_ms': 1000,
                'published': 100,
                'delivered': 100,
                'dropped': 0,
                'publishers_ready': 2,
                'subscribers_ready': 1,
            }
            path.write_text(json.dumps(start))
            progress = Progress(path, 2, 1)
            with patch('longrun_support.progress.time', SimpleNamespace(monotonic=lambda: 0)):
                progress.begin()
            path.write_text(json.dumps(dict(start, elapsed_ms=32000, published=200)))
            with patch('longrun_support.progress.time', SimpleNamespace(monotonic=lambda: 31)), self.assertRaises(
                ValueError
            ):
                progress.read()

    def test_ready_requires_all_mqtt_acknowledgments(self):
        from longrun_support.progress import Progress

        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'progress.json'
            progress = Progress(path, 2, 1)
            self.assertFalse(progress.ready())
            current = {
                'elapsed_ms': 0,
                'published': 0,
                'delivered': 0,
                'dropped': 0,
                'publishers_ready': 1,
                'subscribers_ready': 0,
            }
            path.write_text(json.dumps(current))
            self.assertFalse(progress.ready())
            path.write_text(json.dumps(dict(current, publishers_ready=2, subscribers_ready=1)))
            self.assertTrue(progress.ready())

    def test_late_active_fd_change_is_not_hidden_by_rss_smoothing(self):
        metrics = []
        for fd in (10, 10, 10, 11, 11):
            metrics.extend([{'rss_kib': 100, 'fd': fd, 'sockets': 5}, {'rss_kib': 50}])
        child = SimpleNamespace(pid=1, poll=lambda: None)
        clock = SimpleNamespace(monotonic=iter(range(6)).__next__, time=time.time, sleep=lambda _: None)
        with patch('longrun_support.soak.sample', side_effect=metrics), patch('longrun_support.soak.time', clock):
            final = window(child, child, 5, 1, 5, StringIO(), 'measure')
        self.assertEqual(final['fd'], 11)
        with self.assertRaises(ValueError):
            evaluate({'rss_kib': 100, 'fd': 10}, final)

    def test_rss_threshold_is_not_truncated(self):
        baseline = {'rss_kib': 10000, 'fd': 30}
        self.assertAlmostEqual(evaluate(baseline, {'rss_kib': 10499, 'fd': 30})['rss_drift_pct'], 4.99)
        with self.assertRaises(ValueError):
            evaluate(baseline, {'rss_kib': 10500, 'fd': 30})

    def test_invalid_rss_and_changed_active_fd_do_not_pass(self):
        for start, finish in (
            ({'rss_kib': 0, 'fd': 30}, {'rss_kib': 1, 'fd': 30}),
            ({'rss_kib': 100, 'fd': 30}, {'rss_kib': 100, 'fd': 31}),
            ({'rss_kib': 100, 'fd': 30}, {'rss_kib': 100, 'fd': 29}),
        ):
            with self.subTest(start=start, finish=finish), self.assertRaises(ValueError):
                evaluate(start, finish)

    def test_memory_release_is_not_a_leak(self):
        self.assertEqual(evaluate({'rss_kib': 100, 'fd': 30}, {'rss_kib': 90, 'fd': 30})['rss_drift_pct'], -10)

    def test_empty_or_failed_workload_cannot_validate_soak(self):
        for report in (
            '',
            'published: 0\ndelivered: 0\ndropped: 0\nfanout: 1\n',
            'published: 10\ndelivered: 0\ndropped: 0\nfanout: 1\n',
            'published: 10\ndelivered: 10\ndropped: 1\nfanout: 1\n',
            'published: 10\ndelivered: 10\ndropped: 0\nfanout: 2\n',
        ):
            with self.subTest(report=report), self.assertRaises(ValueError):
                traffic(report, 1)

    def test_activity_counters_are_preserved(self):
        result = traffic('published: 20\ndelivered: 19 (95.0%)\ndropped: 0\nfanout: 1\n', 1)
        self.assertEqual(result, {'published': 20, 'delivered': 19, 'dropped': 0, 'fanout': 1})

    def test_delivery_audit_separates_fanout_gap_from_subscriber_reconnects(self):
        counts = {'published': 20, 'delivered': 40, 'dropped': 0, 'fanout': 2}
        log = [
            f'INFO Client {event}. remote=localhost client_id=bench-w0-sub-{index} clean_start=true\n'
            for event in ('connected', 'disconnected')
            for index in range(2)
        ]
        self.assertTrue(audit_delivery(counts, log, counts['fanout'])['uninterrupted'])
        for delivered in (39, 41):
            result = audit_delivery(dict(counts, delivered=delivered), log, counts['fanout'])
            self.assertEqual(result['delivery_gap'], 40 - delivered)
            self.assertEqual(result['subscriber_reconnects'], 0)
        self.assertEqual(audit_delivery(counts, log + [log[0], log[2]], counts['fanout'])['subscriber_reconnects'], 1)
        for invalid in (log[:-1], log + [log[0], log[2]], log[::-1], [log[0], log[0], log[2], log[2]]):
            self.assertFalse(audit_delivery(counts, invalid, counts['fanout'])['uninterrupted'])

    def test_queue_refusals_are_counted_separately_from_reconnects(self):
        counts = {'published': 10, 'delivered': 9, 'fanout': 1}
        log = [
            'INFO Client connected. remote=localhost client_id=bench-w0-sub-0',
            'DEBUG Slow consumer disconnect requested. client_id=bench-w0-sub-0 refusal=full reason_code=151 capacity=1024 depth=1012 unix_ms=123',
            'DEBUG Slow consumer disconnect requested. client_id=bench-w0-pub-0 refusal=full reason_code=151 capacity=1024 depth=1024 unix_ms=124',
            'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true',
        ]
        audit = audit_delivery(counts, log, counts['fanout'])
        self.assertEqual(audit['subscriber_slow_disconnect_requests'], 1)
        self.assertEqual(audit['subscriber_reconnects'], 0)

    def test_early_fuzz_exit_is_not_full_duration_evidence(self):
        with self.assertRaises(ValueError):
            fuzz_result('Done 100 runs in 1 second(s)', 2)
        self.assertEqual(fuzz_result('Done 100 runs in 3 second(s)', 2), {'runs': 100, 'seconds': 3})


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux process groups')
class ProcessCleanup(unittest.TestCase):
    def test_exception_terminates_parent_and_descendant(self):
        for descendant_code in (
            'import time; time.sleep(60)',
            'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)',
        ):
            code = (
                'import subprocess, sys, time; '
                f'child = subprocess.Popen([sys.executable, "-c", {descendant_code!r}]); '
                'print(child.pid, flush=True); time.sleep(60)'
            )
            with self.subTest(code=descendant_code), tempfile.TemporaryDirectory() as folder:
                log = Path(folder) / 'process.log'
                with self.assertRaisesRegex(RuntimeError, 'intentional'), process(
                    [sys.executable, '-c', code], Path(folder), log
                ) as child:
                    deadline = time.monotonic() + 5
                    while not log.read_text().strip():
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(0.01)
                    descendant = int(log.read_text().strip())
                    time.sleep(0.1)
                    raise RuntimeError('intentional')
                self.assertIsNotNone(child.poll())
                deadline = time.monotonic() + 1
                while running(descendant) and time.monotonic() < deadline:
                    time.sleep(0.01)
                try:
                    self.assertFalse(running(descendant), 'descendant is still running')
                finally:
                    if running(descendant):
                        os.kill(descendant, signal.SIGKILL)


if __name__ == '__main__':
    unittest.main()
