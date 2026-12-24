"""Validate paired current documentation and reviewed content fingerprints."""

from __future__ import annotations

from pathlib import Path

from docs.manifest import digest

SPECIAL_PAGE_PATHS = {
    'readme': {'en': 'README.md', 'zh-CN': 'README.zh-CN.md'},
    'python-readme': {'en': 'crates/mqtt-py/README.md', 'zh-CN': 'crates/mqtt-py/README.zh-CN.md'},
}


def check_pages(root: Path, records: list[dict]):
    """Require unique paired sources and reject stale translation fingerprints."""
    errors, ids, listed = [], set(), set()
    if not records:
        return ['Documentation page inventory is empty']
    for record in records:
        identifier = record.get('id', '<missing>')
        if identifier in ids:
            errors.append(f'duplicate page identifier {identifier}')
        ids.add(identifier)
        for language, field in (('en', 'source_sha256'), ('zh-CN', 'translation_sha256')):
            name = record.get(language, '')
            path = root / name
            allowed_path = SPECIAL_PAGE_PATHS.get(identifier, {}).get(language)
            valid_prefix = (
                name == allowed_path if identifier in SPECIAL_PAGE_PATHS else name.startswith(f'docs/{language}/')
            )
            if not valid_prefix or not path.resolve().is_relative_to(root.resolve()):
                errors.append(f'{identifier}: invalid {language} language path {name!r}')
                continue
            if name in listed:
                errors.append(f'{identifier}: repeated language path {name}')
            listed.add(name)
            if not path.is_file():
                errors.append(f'{identifier}: missing {language} page {name}')
                continue
            if not path.read_text(encoding='utf-8').strip():
                errors.append(f'{identifier}: empty {language} page {name}')
            expected = record.get(field)
            if digest(path) != expected:
                kind = 'source' if language == 'en' else 'translation'
                errors.append(f'{identifier}: stale {kind} fingerprint; review the paired translation')
    for language in ('en', 'zh-CN'):
        for path in sorted((root / 'docs' / language).rglob('*.md')):
            name = path.relative_to(root).as_posix()
            if name not in listed:
                errors.append(f'unlisted page {name}')
    return errors
