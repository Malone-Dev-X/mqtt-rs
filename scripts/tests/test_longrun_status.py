"""A stale running record must never prove that its original process is alive."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from longrun_support.status import inspect_run, process_identity


class RunStatus(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.root = Path(self.folder.name)
        self.proc = self.root / 'proc'
        (self.proc / 'sys/kernel/random').mkdir(parents=True)
        (self.proc / 'sys/kernel/random/boot_id').write_text('boot-a\n')
        self.directory = self.root / 'run'
        self.directory.mkdir()
        self.identity = {'boot_id': 'boot-a', 'start_ticks': 123}
        self.result = {'status': 'running', 'pid': 42, 'process_identity': self.identity}

    def inspect(self):
        path = self.directory / 'result.json'
        path.write_text(json.dumps(self.result))
        original = path.read_bytes()
        status = inspect_run(self.directory, self.proc)
        self.assertEqual(path.read_bytes(), original)
        return status['observed_status']

    def process(self, ticks=123, state='S'):
        directory = self.proc / '42'
        directory.mkdir()
        # comm can contain spaces and parentheses; starttime is field 22.
        (directory / 'stat').write_text(f'42 (python (runner)) {state} ' + '0 ' * 18 + str(ticks))

    def test_missing_process_is_orphaned(self):
        self.assertEqual(self.inspect(), 'orphaned')

    def test_same_pid_with_different_start_time_is_orphaned(self):
        self.process(ticks=456)
        self.assertEqual(self.inspect(), 'orphaned')

    def test_zombie_is_orphaned(self):
        self.process(state='Z')
        self.assertEqual(self.inspect(), 'orphaned')

    def test_matching_process_is_running(self):
        self.process()
        self.assertEqual(self.inspect(), 'running')

    def test_different_boot_is_unknown(self):
        self.identity['boot_id'] = 'boot-b'
        self.assertEqual(self.inspect(), 'unknown')

    def test_legacy_pid_alone_cannot_establish_liveness(self):
        del self.result['process_identity']
        self.process()
        self.assertEqual(self.inspect(), 'unknown')

    def test_legacy_start_audit_can_identify_original_process(self):
        del self.result['process_identity']
        (self.directory / 'start-audit.json').write_text(
            json.dumps({'boot_id': 'boot-a', 'processes': [{'pid': 42, 'start_ticks': 123}]})
        )
        self.assertEqual(self.inspect(), 'orphaned')

    def test_terminal_record_is_not_reinterpreted_by_pid_reuse(self):
        for status in ('passed', 'failed', 'interrupted'):
            self.result['status'] = status
            self.assertEqual(self.inspect(), status)

    def test_unreadable_process_identity_is_unknown(self):
        self.process()
        (self.proc / '42/stat').write_text('truncated')
        self.assertEqual(self.inspect(), 'unknown')

    @unittest.skipUnless(sys.platform.startswith('linux'), 'requires Linux /proc')
    def test_killed_runner_is_detected_without_rewriting_its_record(self):
        with subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'], stdin=subprocess.PIPE) as child:
            result = {'status': 'running', 'pid': child.pid, 'process_identity': process_identity(child.pid)}
            path = self.directory / 'result.json'
            path.write_text(json.dumps(result))
            original = path.read_bytes()
            self.assertEqual(inspect_run(self.directory)['observed_status'], 'running')
            child.kill()
            child.wait(timeout=5)
            self.assertEqual(inspect_run(self.directory)['observed_status'], 'orphaned')
            self.assertEqual(path.read_bytes(), original)

    @unittest.skipUnless(sys.platform.startswith('linux'), 'requires Linux /proc')
    def test_current_process_start_time_can_be_captured(self):
        identity = process_identity(os.getpid())
        self.assertGreater(identity['start_ticks'], 0)
        self.assertTrue(identity['boot_id'])
