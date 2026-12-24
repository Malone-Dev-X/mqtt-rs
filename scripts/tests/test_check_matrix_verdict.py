import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from check_matrix_verdict import evaluate, main

SUCCESS_NEEDS = {
    'gate': {'result': 'success'},
    'msrv': {'result': 'success'},
    'windows-rust': {'result': 'success'},
    'python-localization': {'result': 'success'},
    'no-std-build': {'result': 'success'},
    'interop-regression': {'result': 'success'},
}


def job(name, conclusion='cancelled', runner_id=0, steps=None, wait_seconds=900, labels=None):
    created = datetime(2026, 12, 24, 8, 0, tzinfo=timezone.utc)
    completed = created + timedelta(seconds=wait_seconds)
    return {
        'name': name,
        'status': 'completed',
        'conclusion': conclusion,
        'created_at': created.isoformat().replace('+00:00', 'Z'),
        'started_at': created.isoformat().replace('+00:00', 'Z'),
        'completed_at': completed.isoformat().replace('+00:00', 'Z'),
        'runner_id': runner_id,
        'runner_name': '',
        'steps': steps or [],
        'labels': labels or ['macos-latest'],
    }


class MatrixVerdictTests(unittest.TestCase):
    def test_all_success_passes_without_job_evidence(self):
        needs = dict(SUCCESS_NEEDS)
        self.assertEqual(evaluate(needs), ([], []))
        self.assertEqual(main(['--needs-json', json.dumps(needs)]), 0)

    def test_failed_leg_fails(self):
        needs = {**SUCCESS_NEEDS, 'gate': {'result': 'failure'}}
        problems, exemptions = evaluate(needs)
        self.assertEqual(problems, ['gate: failure'])
        self.assertEqual(exemptions, [])
        self.assertEqual(main(['--needs-json', json.dumps(needs)]), 1)

    def test_abandoned_matrix_allows_only_unassigned_macos_queue_timeout(self):
        needs = {**SUCCESS_NEEDS, 'python-localization': {'result': 'abandoned'}}
        run_jobs = [
            job('Python 3.9 (ubuntu-latest)', conclusion='success', runner_id=1),
            job('Python 3.15t (macos-latest)', wait_seconds=900),
        ]
        problems, exemptions = evaluate(needs, run_jobs)
        self.assertEqual(problems, [])
        self.assertEqual(len(exemptions), 1)
        self.assertIn('Python 3.15t (macos-latest)', exemptions[0])

        with tempfile.TemporaryDirectory() as temporary:
            jobs_file = Path(temporary) / 'jobs.json'
            jobs_file.write_text(json.dumps(run_jobs), encoding='utf-8')
            self.assertEqual(main(['--needs-json', json.dumps(needs), '--jobs-file', str(jobs_file)]), 0)

    def test_macos_timeout_requires_empty_runner_assignment_and_queue_window(self):
        needs = {**SUCCESS_NEEDS, 'python-localization': {'result': 'abandoned'}}
        for altered in (
            job('Python 3.15t (macos-latest)', runner_id=1),
            job('Python 3.15t (macos-latest)', wait_seconds=60),
            job('Python 3.15t (macos-latest)', steps=[{'name': 'Set up job', 'conclusion': 'success'}]),
            job('Python 3.15t (ubuntu-latest)', labels=['ubuntu-latest']),
        ):
            with self.subTest(altered=altered):
                problems, exemptions = evaluate(needs, [altered])
                self.assertTrue(problems)
                self.assertEqual(exemptions, [])

    def test_abandoned_matrix_still_rejects_other_failures(self):
        needs = {**SUCCESS_NEEDS, 'python-localization': {'result': 'abandoned'}}
        run_jobs = [
            job('Python 3.15t (macos-latest)'),
            job('gate', conclusion='failure', runner_id=1, labels=['ubuntu-latest']),
        ]
        problems, exemptions = evaluate(needs, run_jobs)
        self.assertTrue(any('gate: failure' in problem for problem in problems))
        self.assertEqual(exemptions, [])

    def test_abandoned_matrix_fails_closed_without_job_evidence(self):
        needs = {**SUCCESS_NEEDS, 'python-localization': {'result': 'abandoned'}}
        problems, exemptions = evaluate(needs)
        self.assertTrue(any('run job evidence' in problem for problem in problems))
        self.assertEqual(exemptions, [])


if __name__ == '__main__':
    unittest.main()
