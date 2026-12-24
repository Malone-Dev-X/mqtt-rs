"""Shared page inventory, navigation, and translation fingerprints."""

import hashlib
import tomllib
from pathlib import Path

SECTIONS = {
    'guides': ('How-to guides', '操作指南'),
    'explanation': ('Explanation', '设计说明'),
    'reference': ('Reference', '参考文档'),
    'history': ('Historical records', '历史记录'),
}


def digest(path):
    """Hash current-content bytes with CRLF normalized to LF for Git checkouts."""
    return hashlib.sha256(Path(path).read_bytes().replace(b'\r\n', b'\n')).hexdigest()


def load(root):
    with (root / 'docs/i18n/pages.toml').open('rb') as stream:
        return tomllib.load(stream)['pages']


def validate_pages(root, pages):
    errors, ids, paths = [], set(), set()
    for page in pages:
        if page['id'] in ids:
            errors.append(f'duplicate page id: {page["id"]}')
        ids.add(page['id'])
        for language, key in (('en', 'source_sha256'), ('zh-CN', 'translation_sha256')):
            path = root / page[language]
            if not path.is_file():
                errors.append(f'missing counterpart: {path}')
            elif digest(path) != page[key]:
                errors.append(f'stale {key}: {path}')
            if page[language] in paths:
                errors.append(f'duplicate source: {path}')
            paths.add(page[language])
        if page['en'].startswith('docs/en/'):
            if page['en'].removeprefix('docs/en/') != page['zh-CN'].removeprefix('docs/zh-CN/'):
                errors.append(f'mismatched page paths: {page["id"]}')
    for language in ('en', 'zh-CN'):
        for path in (root / 'docs' / language).rglob('*.md'):
            if path.relative_to(root).as_posix() not in paths:
                errors.append(f'unclassified current page: {path}')
    return errors


def navigation(pages, language):
    nav, sections = [], {}
    for page in pages:
        if not page[language].startswith(f'docs/{language}/'):
            continue
        item = {page['title_en' if language == 'en' else 'title_zh']: page[language].removeprefix(f'docs/{language}/')}
        section = page['section']
        if section == 'root':
            nav.append(item)
        else:
            if section not in sections:
                sections[section] = []
                title = SECTIONS[section][0 if language == 'en' else 1]
                nav.append({title: sections[section]})
            sections[section].append(item)
    return nav
