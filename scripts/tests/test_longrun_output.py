"""Metadata capture must reclaim descendants on success, timeout and interruption."""

import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from longrun_support.common import output
from process_test_support import running


def read_pid(path):
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        return None


@unittest.skipUnless(sys.platform.startswith('linux'), 'Linux process groups')
class MetadataCleanup(unittest.TestCase):
    def test_success_reclaims_metadata_descendants(self):
        self.check_cleanup('success')

    def test_timeout_reclaims_metadata_descendants(self):
        self.check_cleanup('timeout')

    def test_interruption_reclaims_metadata_descendants(self):
        self.check_cleanup('interrupted')

    def test_command_failure_preserves_exit_code_and_output(self):
        with self.assertRaises(subprocess.CalledProcessError) as raised:
            output([sys.executable, '-c', 'print("metadata"); raise SystemExit(7)'], Path.cwd())
        self.assertEqual(raised.exception.returncode, 7)
        self.assertEqual(raised.exception.output.strip(), 'metadata')

    def check_cleanup(self, mode):
        descendant = 'import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(60)'
        with tempfile.TemporaryDirectory() as folder:
            pidfile = Path(folder) / 'descendant.pid'
            code = (
                'import pathlib,subprocess,sys,time; '
                f'child=subprocess.Popen([sys.executable,"-c",{descendant!r}], '
                'stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); '
                f'pathlib.Path({str(pidfile)!r}).write_text(str(child.pid)); '
                'print("metadata",flush=True); ' + ('time.sleep(60)' if mode != 'success' else '')
            )
            communicate = subprocess.Popen.communicate

            def capture(child, *args, **kwargs):
                if mode == 'interrupted':
                    deadline = time.monotonic() + 5
                    while read_pid(pidfile) is None:
                        self.assertLess(time.monotonic(), deadline)
                        time.sleep(0.01)
                    raise KeyboardInterrupt
                return communicate(child, *args, **dict(kwargs, timeout=0.3))

            try:
                with patch('longrun_support.common.subprocess.Popen.communicate', capture):
                    command = [sys.executable, '-c', code]
                    if mode == 'success':
                        self.assertEqual(output(command, Path(folder)), 'metadata')
                    else:
                        error = KeyboardInterrupt if mode == 'interrupted' else subprocess.TimeoutExpired
                        with self.assertRaises(error):
                            output(command, Path(folder))
                pid = read_pid(pidfile)
                self.assertIsNotNone(pid)
                deadline = time.monotonic() + 1
                while running(pid) and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertFalse(running(pid), 'metadata descendant is still running')
            finally:
                if pidfile.exists():
                    pid = read_pid(pidfile)
                    if pid is not None and running(pid):
                        os.kill(pid, signal.SIGKILL)


if __name__ == '__main__':
    unittest.main()
