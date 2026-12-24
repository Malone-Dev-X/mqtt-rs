"""Exercise the release probe against scripted MQTT peers over real sockets."""

import json
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from longrun_support.persistent_ack import publish, publish_concurrent, replay


class PersistentAck(unittest.TestCase):
    def setUp(self):
        self.client, self.peer = socket.socketpair()
        self.addCleanup(self.client.close)
        self.addCleanup(self.peer.close)
        self.client.settimeout(1)

    def test_puback_must_match_the_publication(self):
        self.peer.sendall(b'\x40\x02\x00\x02')
        with self.assertRaisesRegex(ValueError, 'PUBACK'):
            publish(self.client, 1, 1)

    def test_pubrec_alone_cannot_complete_qos2(self):
        self.peer.sendall(b'\x50\x02\x00\x01\x70\x02\x00')
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaises(EOFError):
            publish(self.client, 2, 1)

    def test_replay_rejects_out_of_order_payload(self):
        self.peer.sendall(b'\x32\x94\x08\x00\x10bench/persistent\x00\x07\x00\x02' + b'\x01' * 1022)
        with self.assertRaisesRegex(ValueError, 'payload'):
            replay(self.client, 1, 2)

    def test_replay_rejects_unmatched_pubrel(self):
        self.peer.sendall(b'\x62\x02\x00\x01')
        with self.assertRaisesRegex(ValueError, 'PUBREL'):
            replay(self.client, 2, 1)

    def test_drained_session_rejects_extra_publish(self):
        self.peer.sendall(b'\x32\x02\x00\x01')
        with self.assertRaisesRegex(ValueError, 'PINGRESP'):
            replay(self.client, 1, 0)

    def test_qos2_accepts_interleaved_releases_with_broker_identifiers(self):
        for sequence, identifier in [(1, 7), (2, 5)]:
            self.peer.sendall(
                b'\x34\x94\x08\x00\x10bench/persistent' + bytes([0, identifier, 0, sequence]) + b'\x02' * 1022
            )
        self.peer.sendall(b'\x62\x02\x00\x07\x62\x02\x00\x05\xd0\x00')
        self.assertEqual(replay(self.client, 2, 2), 2)
        self.client.shutdown(socket.SHUT_WR)
        with self.peer.makefile('rb') as response:
            self.assertEqual(response.read(), b'P\x02\x00\x07P\x02\x00\x05p\x02\x00\x07p\x02\x00\x05\xc0\x00')


class ConcurrentProbe(unittest.TestCase):
    def setUp(self):
        self.client, self.peer = socket.socketpair()
        self.addCleanup(self.client.close)
        self.addCleanup(self.peer.close)
        self.client.settimeout(1)

    def puback(self, identifier):
        return b'\x40\x02' + identifier.to_bytes(2, 'big')

    def pubrec(self, identifier):
        return b'\x50\x02' + identifier.to_bytes(2, 'big')

    def pubcomp(self, identifier):
        return b'\x70\x02' + identifier.to_bytes(2, 'big')

    def received_bytes(self):
        self.client.shutdown(socket.SHUT_WR)
        with self.peer.makefile('rb') as stream:
            return stream.read()

    def test_qos1_window_completes_and_sends_every_publish(self):
        # A two-deep window over four messages: all four PUBACKs are available up front.
        self.peer.sendall(b''.join(self.puback(identifier) for identifier in range(1, 5)))
        elapsed = publish_concurrent(self.client, 1, 4, 2)
        self.assertGreater(elapsed, 0)
        # PUBLISH QoS 1 (0x32) and its byte-02 payload never collide with the 0x32 header.
        self.assertEqual(self.received_bytes().count(b'\x32'), 4)

    def test_qos2_window_completes_and_sends_every_publish_and_rel(self):
        acks = b''.join(self.pubrec(identifier) for identifier in range(1, 5))
        acks += b''.join(self.pubcomp(identifier) for identifier in range(1, 5))
        self.peer.sendall(acks)
        elapsed = publish_concurrent(self.client, 2, 4, 2)
        self.assertGreater(elapsed, 0)
        seen = self.received_bytes()
        self.assertEqual(seen.count(b'\x34'), 4)
        # PUBREL frames are 0x62 0x02; the topic "bench" also starts with 0x62, so count the pair.
        self.assertEqual(seen.count(b'\x62\x02'), 4)

    def test_qos1_window_rejects_out_of_order_puback(self):
        self.peer.sendall(self.puback(2) + self.puback(1))
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(ValueError, 'PUBACK'):
            publish_concurrent(self.client, 1, 4, 2)

    def test_qos2_window_rejects_out_of_order_pubrec(self):
        self.peer.sendall(self.pubrec(2) + self.pubrec(1))
        self.peer.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(ValueError, 'PUBREC'):
            publish_concurrent(self.client, 2, 4, 2)


@unittest.skipUnless(sys.platform.startswith('linux'), 'requires Linux process groups')
class ProbeEvidence(unittest.TestCase):
    def test_early_broker_exit_records_failure_and_rerun_cannot_replace_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder) / 'run'
            script = Path(__file__).resolve().parents[1] / 'persistent_ack.py'
            command = [sys.executable, '-O', script, '--cli', '/bin/false', '--output', directory]
            first = subprocess.run(command, capture_output=True, timeout=15, check=False)
            self.assertNotEqual(first.returncode, 0)
            report = directory / 'result.json'
            original = report.read_bytes()
            result = json.loads(original)
            self.assertEqual(result['status'], 'failed')
            self.assertIn('publish.log', result['error'])
            self.assertEqual(result['rounds'], [])
            second = subprocess.run(command, capture_output=True, timeout=15, check=False)
            self.assertNotEqual(second.returncode, 0)
            self.assertEqual(report.read_bytes(), original)
