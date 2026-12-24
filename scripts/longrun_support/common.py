"""Own subprocess groups and retain source and execution evidence."""

import hashlib
import json
import os
import re
import signal
import subprocess
from contextlib import contextmanager


def write_json(path, value):
    # Replace only after serialization completes so readers never observe a partial result file.
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2, default=str) + '\n', encoding='utf-8')
    temporary.replace(path)


def stop(child):
    # A wrapper can exit while descendants still belong to its process group.
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        child.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    child.wait(timeout=10)


@contextmanager
def process(command, root, stdout, stderr=None, *, rust_log=None):
    environment = dict(os.environ, MQTT_LANG='en', NO_COLOR='1')
    if rust_log is not None:
        environment['RUST_LOG'] = rust_log
    with stdout.open('wb') as out:
        error = stderr.open('wb') if stderr else None
        try:
            child = subprocess.Popen(
                [str(part) for part in command],
                cwd=root,
                stdout=out,
                stderr=error or subprocess.STDOUT,
                env=environment,
                start_new_session=True,
            )
            try:
                yield child
            finally:
                stop(child)
        finally:
            if error:
                error.close()


def run_logged(command, root, log, timeout):
    with process(command, root, log) as child:
        code = child.wait(timeout=timeout)
        if code:
            raise RuntimeError(f'{command[0]} exited {code}; see {log}')


def output(command, root):
    with subprocess.Popen(
        command, cwd=root, stdout=subprocess.PIPE, text=True, encoding='utf-8', start_new_session=True
    ) as child:
        try:
            captured, _ = child.communicate(timeout=30)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, command, output=captured)
            return captured.strip()
        finally:
            stop(child)


def source_info(root):
    # Include non-ignored untracked files so the manifest covers the actual candidate, not only HEAD.
    names = output(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], root)
    files = {}
    for name in names.split('\0'):
        path = root / name
        if path.is_file():
            files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        'commit': output(['git', 'rev-parse', 'HEAD'], root),
        'status': output(['git', 'status', '--porcelain'], root),
        'files': files,
    }


def file_hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fuzz_result(log, minimum):
    matches = re.findall(r'Done (\d+) runs in (\d+) second', log)
    if not matches:
        raise ValueError('fuzz completion summary missing')
    runs, seconds = map(int, matches[-1])
    if runs <= 0 or seconds < minimum:
        raise ValueError(f'fuzz ended early: {runs} runs in {seconds}s; required {minimum}s')
    return {'runs': runs, 'seconds': seconds}
