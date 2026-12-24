"""Resource rejection must preserve the completed workload evidence."""

import json
import sys
import tempfile
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from longrun_support import soak


class DeliveryEvidence(unittest.TestCase):
    def _run(self, directory, *, rss_final, broker_log, reported_delivered=19):
        drained = {'rss_kib': 90, 'fd': 10, 'sockets': 4}
        baseline = {'rss_kib': 100, 'fd': 12}
        final = {
            'rss_kib': rss_final,
            'fd': 12,
            'start_traffic': {'published': 2, 'delivered': 2, 'dropped': 0},
            'traffic': {'published': 11, 'delivered': 10, 'dropped': 0},
        }

        @contextmanager
        def workload(command, _root, stdout, *args, **kwargs):
            def finish(timeout):
                stdout.write_text(f'published: 20\ndelivered: {reported_delivered}\ndropped: 0\nfanout: 1\n')
                return 0

            if command[1] == 'broker':
                stdout.write_text(broker_log)
            yield SimpleNamespace(pid=1, wait=finish)

        args = SimpleNamespace(
            duration=5, warmup=5, startup_timeout=5, interval=1, connections=1, subscribers=1, rate=10
        )

        def run():
            with ExitStack() as stack:
                stack.enter_context(patch.object(soak, 'process', workload))
                stack.enter_context(patch.object(soak, 'sample', return_value=drained))
                stack.enter_context(patch.object(soak, 'wait_until'))
                stack.enter_context(patch.object(soak, 'window', side_effect=[baseline, final]))
                return soak.run_soak('mqtt', args, directory, directory)

        return drained, run

    def test_rss_rejection_keeps_drained_counts_and_subscriber_history(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            drained, run = self._run(directory, rss_final=105, broker_log=connected + disconnected)
            with self.assertRaisesRegex(ValueError, 'RSS drift=5.0000%'):
                run()
            evidence = json.loads((directory / 'delivery.json').read_text())
            self.assertEqual(evidence['total_traffic']['published'], 20)
            self.assertEqual(evidence['delivery_audit']['delivery_gap'], 1)
            self.assertTrue(evidence['delivery_audit']['uninterrupted'])
            self.assertEqual(evidence['drained'], drained)

    def test_rss_failure_does_not_hide_continuity_failure(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            _, run = self._run(directory, rss_final=105, broker_log=connected + disconnected + connected + disconnected)
            with self.assertRaisesRegex(ValueError, 'subscriber_reconnects=1'):
                run()

    def test_reconnect_fails_soak_and_preserves_delivery_audit(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            _, run = self._run(directory, rss_final=95, broker_log=connected + disconnected + connected + disconnected)
            with self.assertRaisesRegex(ValueError, 'subscriber_reconnects=1'):
                run()
            evidence = json.loads((directory / 'delivery.json').read_text())
            self.assertEqual(evidence['delivery_audit']['delivery_gap'], 1)
            self.assertEqual(evidence['delivery_audit']['subscriber_reconnects'], 1)
            self.assertFalse(evidence['delivery_audit']['uninterrupted'])

    def test_slow_consumer_disconnect_fails_soak_even_without_reconnect(self):
        log = (
            'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
            'DEBUG Slow consumer disconnect requested. client_id=bench-w0-sub-0 refusal=full reason_code=151 capacity=1024 depth=1024 unix_ms=123\n'
        )
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            _, run = self._run(directory, rss_final=95, broker_log=log)
            with self.assertRaisesRegex(ValueError, 'subscriber_slow_disconnect_requests=1'):
                run()
            evidence = json.loads((directory / 'delivery.json').read_text())
            self.assertEqual(evidence['delivery_audit']['subscriber_slow_disconnect_requests'], 1)
            self.assertFalse(evidence['delivery_audit']['uninterrupted'])

    def test_audit_marks_incomplete_lifecycle_or_slow_request_as_uninterrupted_false(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        counts = {'published': 20, 'delivered': 21, 'dropped': 0, 'fanout': 1}
        slow = 'DEBUG Slow consumer disconnect requested. client_id=bench-w0-sub-0 refusal=full reason_code=151\n'
        self.assertFalse(soak.audit_delivery(counts, [connected], 1)['uninterrupted'])
        self.assertFalse(soak.audit_delivery(counts, [connected, slow], 1)['uninterrupted'])
        self.assertTrue(soak.audit_delivery(counts, [connected, disconnected], 1)['uninterrupted'])

    def test_audit_without_report_keeps_the_state_machine_on_the_requested_topology(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        audit = soak.audit_delivery(None, [connected, disconnected], 1)
        # No report means unknown traffic: the continuity gate must fail, not pass.
        self.assertFalse(audit['uninterrupted'])
        self.assertEqual(audit['delivery_gap'], 0)

    def test_delivery_gap_is_preserved_without_failing_soak(self):
        connected = 'INFO Client connected. remote=localhost client_id=bench-w0-sub-0\n'
        disconnected = 'INFO Client disconnected. client_id=bench-w0-sub-0 clean_start=true\n'
        for reported_delivered in (20, 21):
            with self.subTest(reported_delivered=reported_delivered), tempfile.TemporaryDirectory() as folder:
                directory = Path(folder)
                drained, run = self._run(
                    directory, rss_final=95, broker_log=connected + disconnected, reported_delivered=reported_delivered
                )
                result = run()
                evidence = json.loads((directory / 'delivery.json').read_text())
                self.assertEqual(result['delivery_audit']['delivery_gap'], 20 - reported_delivered)
                self.assertTrue(evidence['delivery_audit']['uninterrupted'])
                self.assertEqual(result['drained'], drained)
