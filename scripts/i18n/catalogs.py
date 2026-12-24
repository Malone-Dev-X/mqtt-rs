"""Check catalog inventory; the Rust Fluent parser validates full syntax."""

import re
from pathlib import Path

ENTRY = re.compile(r'^(-?[A-Za-z][\w-]*)\s*=\s*(.*)$')
ATTRIBUTE = re.compile(r'^\s+\.([A-Za-z][\w-]*)\s*=\s*(.*)$')
VARIABLE = re.compile(r'\$([A-Za-z][\w-]*)')


def read_catalog(directory: Path):
    """Return message/attribute patterns and structural inventory errors."""
    entries, errors = {}, []
    for path in sorted(directory.glob('*.ftl')):
        current = None
        for number, line in enumerate(path.read_text(encoding='utf-8').splitlines(), 1):
            if line.lstrip().startswith('#'):
                continue
            entry = ENTRY.match(line)
            attribute = ATTRIBUTE.match(line)
            if entry:
                current, value = entry.groups()
                if current in entries:
                    errors.append(f'{path}:{number}: duplicate identifier {current}')
                entries[current] = value
            elif attribute and current:
                base = current.split('.', 1)[0]
                name, value = attribute.groups()
                current = f'{base}.{name}'
                if current in entries:
                    errors.append(f'{path}:{number}: duplicate attribute {current}')
                entries[current] = value
            elif current and line.strip():
                entries[current] += '\n' + line
    return entries, errors


def check_catalogs(directory: Path):
    """Reject missing, empty, duplicate, or parameter-incompatible translations."""
    english, errors = read_catalog(directory / 'en')
    chinese, failures = read_catalog(directory / 'zh-CN')
    errors.extend(failures)
    if not english:
        errors.append(f'{directory}: English catalog is empty or missing')
    for language, entries, other in (('en', english, chinese), ('zh-CN', chinese, english)):
        for key in sorted(other.keys() - entries.keys()):
            errors.append(f'{language}: missing catalog entry {key}')
        for key, value in entries.items():
            attributes_only = any(name.startswith(key + '.') for name in entries)
            if not value.strip() and not attributes_only:
                errors.append(f'{language}: empty catalog entry {key}')
            if re.search(r'\b(?:TODO|FIXME|TRANSLATE_ME)\b', value):
                errors.append(f'{language}: unfinished catalog entry {key}')
    for key in sorted(english.keys() & chinese.keys()):
        if set(VARIABLE.findall(english[key])) != set(VARIABLE.findall(chinese[key])):
            errors.append(f'{key}: named arguments differ between languages')
    return errors
