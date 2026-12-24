"""Require explicit classifications for invariant presentation literals."""

from __future__ import annotations

import re
from pathlib import Path

from .rust import presentation_literals

KINDS = {
    'machine-output',
    'protocol-token',
    'binding-metadata',
    'source-example',
    'upstream-source',
    'canonical-log-fallback',
}


def _contains_text(value: str) -> bool:
    value = re.sub(r'(?<!\\)(?:\\\\)*\\[nrt0]', '', value)
    value = re.sub(r'\{[^}]*\}', '', value)
    return bool(re.search(r'[A-Za-z\u3400-\u9fff]', value))


def check_inventory(root: Path, paths: list[str], records: list[dict], message_ids: set[str]):
    """Report new hardcoded messages and invalid broad diagnostic exclusions."""
    errors, classified, observed = [], {}, set()
    for record in records:
        key = (record.get('path'), record.get('value'))
        if record.get('kind') not in KINDS or not record.get('reason', '').strip():
            errors.append(f'invalid invariant classification: {key}')
            continue
        if key in classified:
            errors.append(f'duplicate invariant classification: {key}')
        classified[key] = record
    for name in paths:
        path = root / name
        if not path.is_file():
            errors.append(f'missing runtime source {name}')
            continue
        source = path.read_text(encoding='utf-8')
        for line, value, finish in presentation_literals(source):
            key = (name, value)
            observed.add(key)
            if value in message_ids or not _contains_text(value):
                continue
            if re.match(r'\s*,\s*(?:Value|mqtt_i18n::Value)::', source[finish:]):
                continue  # A named Fluent argument, not a displayed message.
            if key not in classified:
                errors.append(f'{name}:{line}: unclassified presentation literal {value!r}')
    for key in classified.keys() - observed:
        errors.append(f'stale invariant classification: {key}')
    return errors
