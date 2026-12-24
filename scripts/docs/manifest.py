"""Shared page inventory, navigation, metadata validation, and translation fingerprints."""

import hashlib
import tomllib
from pathlib import Path

SECTIONS = {
    'getting-started': ('Getting Started', '入门指南'),
    'guides': ('User Guide', '用户指南'),
    'api': ('API Reference', 'API 参考'),
    'performance': ('Performance', '性能'),
    'explanation': ('Explanation', '设计说明'),
    'history': ('Historical Records', '历史记录'),
}

GROUPS = {'core': ('Core', '核心'), 'operations': ('Operations', '操作')}


def digest(path):
    """Hash current-content bytes with CRLF normalized to LF for Git checkouts."""
    return hashlib.sha256(Path(path).read_bytes().replace(b'\r\n', b'\n')).hexdigest()


def load(root):
    with (root / 'docs/i18n/pages.toml').open('rb') as stream:
        return tomllib.load(stream)['pages']


def metadata_errors(path, language):
    """Check the front matter contract shared by both documentation locales."""
    lines = path.read_text(encoding='utf-8').splitlines()
    if not lines or lines[0].strip() != '---':
        return [f'{path}: missing YAML front matter']
    try:
        end = next(index for index, line in enumerate(lines[1:], 1) if line.strip() == '---')
    except StopIteration:
        return [f'{path}: unclosed YAML front matter']
    keys, tags = {}, []
    current = None
    for line in lines[1:end]:
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        if line[:1] in (' ', '\t'):
            if current == 'tags' and line.strip().startswith('- '):
                tags.append(line.strip()[2:].strip())
            continue
        key, separator, value = line.partition(':')
        if not separator:
            return [f'{path}: malformed front matter line: {line.strip()}']
        current = key.strip()
        if current in keys:
            return [f'{path}: duplicate front matter key {current!r}']
        keys[current] = value.strip()
    errors = []
    for field in ('title', 'description'):
        if not keys.get(field):
            errors.append(f'{path}: front matter requires non-empty {field!r}')
    if not tags or not any(tags):
        errors.append(f'{path}: front matter requires at least one tag')
    if language == 'zh-CN':
        if keys.get('lang') != 'zh-CN':
            errors.append(f'{path}: translated page must declare lang: zh-CN')
    elif 'lang' in keys:
        errors.append(f'{path}: English canonical page must not declare lang')
    return errors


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
            else:
                if page[language].startswith(f'docs/{language}/'):
                    errors.extend(metadata_errors(path, language))
                if digest(path) != page[key]:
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
    title_key = 'title_en' if language == 'en' else 'title_zh'
    offset = 0 if language == 'en' else 1
    nav, sections, groups = [], {}, {}
    for page in pages:
        if not page[language].startswith(f'docs/{language}/'):
            continue
        item = {page[title_key]: page[language].removeprefix(f'docs/{language}/')}
        section = page.get('section', 'root')
        if section == 'root':
            nav.append(item)
            continue
        if section not in sections:
            sections[section] = []
            nav.append({SECTIONS[section][offset]: sections[section]})
            groups[section] = {}
        group = page.get('group')
        if group:
            if group not in groups[section]:
                groups[section][group] = []
                sections[section].append({GROUPS[group][offset]: groups[section][group]})
            groups[section][group].append(item)
        else:
            sections[section].append(item)
    return nav
