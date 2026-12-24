"""Gate CI on every leg, exempting only macOS jobs cancelled before runner assignment."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
from datetime import datetime

MIN_QUEUE_SECONDS = 840
MAX_QUEUE_SECONDS = 1560
DEGRADABLE = {'python-localization': 'Python '}
UNEXPLAINED = {'failure', 'timed_out', 'action_required', 'cancelled'}


def _parse_time(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None


def _queue_wait_seconds(job):
    created = _parse_time(job.get('created_at'))
    started = _parse_time(job.get('started_at'))
    completed = _parse_time(job.get('completed_at'))
    if created is None or started is None or completed is None or started != created:
        return None
    return (completed - created).total_seconds()


def _unassigned_macos_timeout(job):
    if job.get('conclusion') != 'cancelled' or job.get('status') != 'completed':
        return False
    if job.get('runner_name') != '':
        return False
    runner_id = job.get('runner_id')
    if isinstance(runner_id, bool) or not isinstance(runner_id, int) or runner_id != 0:
        return False
    steps = job.get('steps')
    if not isinstance(steps, list) or steps:
        return False
    wait = _queue_wait_seconds(job)
    if wait is None or not MIN_QUEUE_SECONDS <= wait <= MAX_QUEUE_SECONDS:
        return False
    name = job.get('name')
    if isinstance(name, str) and 'macos' in name.lower():
        return True
    labels = job.get('labels')
    return isinstance(labels, list) and any(isinstance(label, str) and 'macos' in label.lower() for label in labels)


def needs_problems(needs):
    if not isinstance(needs, dict) or not needs:
        return ['no jobs were reported']
    problems = []
    for name in sorted(needs):
        entry = needs[name]
        result = entry.get('result') if isinstance(entry, dict) else None
        if result != 'success':
            problems.append(f'{name}: {result}')
    return problems


def evaluate(needs, run_jobs=None):
    """Return remaining problems and exemption descriptions for audited queue timeouts."""
    problems = needs_problems(needs)
    if not problems:
        return [], []
    if not any(problem.endswith(': abandoned') for problem in problems):
        return problems, []
    if not run_jobs:
        return [*problems, 'abandoned legs require run job evidence (fail closed)'], []

    for job in run_jobs:
        conclusion = job.get('conclusion')
        if conclusion in UNEXPLAINED and not _unassigned_macos_timeout(job):
            name = job.get('name') if isinstance(job.get('name'), str) else '<unnamed job>'
            problems.append(f'{name}: {conclusion} (unexplained)')

    remaining = []
    exemptions = []
    for problem in problems:
        name, _, result = problem.partition(': ')
        prefix = DEGRADABLE.get(name)
        if result != 'abandoned' or prefix is None:
            remaining.append(problem)
            continue
        legs = [job for job in run_jobs if isinstance(job.get('name'), str) and job['name'].startswith(prefix)]
        timed_out = [job for job in legs if _unassigned_macos_timeout(job)]
        if (
            legs
            and timed_out
            and all(job.get('conclusion') == 'success' or _unassigned_macos_timeout(job) for job in legs)
        ):
            exemptions.extend(
                f'{job["name"]}: queued {round(_queue_wait_seconds(job) or 0)}s without a runner' for job in timed_out
            )
        else:
            remaining.append(problem)
    return (remaining, [] if remaining else exemptions)


def fetch_run_jobs(run_id, repo):
    proc = subprocess.run(
        ['gh', 'api', '--paginate', f'repos/{repo}/actions/runs/{run_id}/jobs?per_page=100', '--jq', '.jobs[]'],
        capture_output=True,
        text=True,
        check=True,
    )
    return [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]


def load_jobs_file(path):
    with open(path, encoding='utf-8') as handle:
        text = handle.read().strip()
    if not text:
        raise ValueError('jobs file is empty')
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict) and isinstance(parsed.get('jobs'), list):
        return parsed['jobs']
    raise ValueError('jobs file must contain a JSON array, an object with jobs, or NDJSON')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--needs-json', default=os.environ.get('NEEDS', ''))
    parser.add_argument('--jobs-file')
    parser.add_argument('--run-id', default=os.environ.get('GITHUB_RUN_ID', ''))
    parser.add_argument('--repo', default=os.environ.get('GITHUB_REPOSITORY', ''))
    args = parser.parse_args(argv)

    if not args.needs_json.strip():
        print('NEEDS is empty: pass toJSON(needs) in the environment')
        return 1
    try:
        needs = json.loads(args.needs_json)
    except json.JSONDecodeError as error:
        print(f'could not parse needs JSON: {error}')
        return 1
    problems = needs_problems(needs)
    if not problems:
        print(f'All {len(needs)} CI legs succeeded')
        return 0

    run_jobs = None
    if any(problem.endswith(': abandoned') for problem in problems):
        try:
            if args.jobs_file:
                run_jobs = load_jobs_file(args.jobs_file)
            elif args.run_id and args.repo:
                run_jobs = fetch_run_jobs(args.run_id, args.repo)
            else:
                raise RuntimeError('run id, repository, or jobs file is required')
        except (OSError, ValueError, subprocess.CalledProcessError, RuntimeError) as error:
            print(f'CI verdict failed: could not read run jobs: {error}')
            return 1

    problems, exemptions = evaluate(needs, run_jobs)
    if problems:
        print('CI legs not successful:')
        for problem in problems:
            print(f'  - {problem}')
        return 1
    print(f'CI verdict: DEGRADED ({len(exemptions)} macOS leg(s) exempted)')
    for exemption in exemptions:
        print(f'  - {exemption}')
    print('::warning title=CI DEGRADED::macOS job(s) cancelled before runner assignment')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
