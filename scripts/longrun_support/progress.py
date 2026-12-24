"""Validate protocol readiness and counter progress without imposing an SLO."""

import json
import time


def measurement(start, finish):
    counts = {key: finish[key] - start[key] for key in ('published', 'delivered', 'dropped')}
    if counts['published'] <= 0 or counts['delivered'] <= 0 or counts['dropped'] != 0:
        raise ValueError(f'no successful measurement-period traffic: {counts}')
    return counts


class Progress:
    def __init__(self, path, publishers, subscribers):
        self.path = path
        self.publishers = publishers
        self.subscribers = subscribers
        self.previous = None
        self.changed = {}

    def ready(self):
        if not self.path.is_file():
            return False
        current = self.read(watch=False)
        return current['publishers_ready'] == self.publishers and current['subscribers_ready'] == self.subscribers

    def begin(self):
        self.previous = None
        self.changed = {}
        return self.read()

    def read(self, watch=True):
        current = json.loads(self.path.read_text(encoding='utf-8'))
        fields = ('elapsed_ms', 'published', 'delivered', 'dropped', 'publishers_ready', 'subscribers_ready')
        if any(type(current.get(key)) is not int or current[key] < 0 for key in fields):
            raise ValueError(f'invalid progress snapshot: {current}')
        if current['dropped']:
            raise ValueError(f'publication failures: {current}')
        now = time.monotonic()
        for key in ('elapsed_ms', 'published', 'delivered'):
            if self.previous is not None and current[key] < self.previous[key]:
                raise ValueError(f'progress counter regressed: {key}')
            if self.previous is None or current[key] > self.previous[key]:
                self.changed[key] = now
            elif watch and now - self.changed[key] >= 30:
                raise ValueError(f'workload stalled for at least 30s: {key}')
        self.previous = current
        return current
