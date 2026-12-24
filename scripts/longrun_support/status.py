"""Read-only reconciliation of recorded results with Linux process identity."""

import json
from pathlib import Path


def process_stat(pid, proc=Path('/proc')):
    # Linux comm is parenthesized and may itself contain spaces or parentheses.
    fields = (proc / str(pid) / 'stat').read_text().rsplit(')', 1)[1].split()
    return fields[0], int(fields[19])


def process_identity(pid, proc=Path('/proc')):
    return {
        'boot_id': (proc / 'sys/kernel/random/boot_id').read_text().strip(),
        'start_ticks': process_stat(pid, proc)[1],
    }


def inspect_run(directory, proc=Path('/proc')):
    result = json.loads((directory / 'result.json').read_text())
    recorded = result['status']
    observation = {'recorded_status': recorded, 'observed_status': recorded, 'pid': result['pid']}
    if recorded not in ('preparing', 'running'):
        return observation
    observation.update(observed_status='unknown', reason='process identity unavailable')
    try:
        identity = result.get('process_identity')
        if identity is None and (directory / 'start-audit.json').is_file():
            audit = json.loads((directory / 'start-audit.json').read_text())
            owner = next((p for p in audit['processes'] if p['pid'] == result['pid']), None)
            if owner is not None:
                identity = {'boot_id': audit['boot_id'], 'start_ticks': owner['start_ticks']}
        if identity is None:
            return observation
        if (proc / 'sys/kernel/random/boot_id').read_text().strip() != identity['boot_id']:
            observation['reason'] = 'different boot; inspect on the original host'
            return observation
        try:
            state, ticks = process_stat(result['pid'], proc)
        except FileNotFoundError:
            observation.update(observed_status='orphaned', reason='original process no longer exists')
            return observation
        if ticks != identity['start_ticks'] or state in ('Z', 'X', 'x'):
            observation.update(observed_status='orphaned', reason='PID reused or process exited')
        else:
            observation.update(observed_status=recorded, reason='boot and process start time match')
    except (OSError, ValueError, IndexError, KeyError, TypeError) as error:
        observation.update(observed_status='unknown', reason=f'cannot verify process identity: {error}')
    return observation
