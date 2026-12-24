"""Prepare isolated Zensical input without changing current or historical sources."""

import copy
import json
import posixpath
import re
import shutil

import api_check
import manifest


def value(item):
    if isinstance(item, dict):
        return '{ ' + ', '.join(f'{json.dumps(k)} = {value(v)}' for k, v in item.items()) + ' }'
    if isinstance(item, list):
        return '[' + ', '.join(value(v) for v in item) + ']'
    return json.dumps(item, ensure_ascii=False)


def toml(data, prefix=''):
    lines = []
    for key, item in data.items():
        if not isinstance(item, dict):
            lines.append(f'{json.dumps(key)} = {value(item)}')
    for key, item in data.items():
        if isinstance(item, dict):
            path = f'{prefix}.{key}' if prefix else key
            lines.extend([f'\n[{path}]', toml(item, path)])
    return '\n'.join(lines) + '\n'


def prepare(root, stage, common, pages, language, base):
    docs = stage / 'docs'
    shutil.copytree(root / 'docs' / language, docs)
    shutil.copytree(root / 'docs/javascripts', docs / 'javascripts')
    if (root / 'docs' / 'assets').is_dir():
        shutil.copytree(root / 'docs' / 'assets', docs / 'assets')
    for folder in ('adr', 'releases'):
        for original in (root / 'docs' / folder).rglob('*'):
            if original.is_file():
                relative = original.relative_to(root / 'docs').as_posix() + '.txt'
                target = docs / 'records' / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(original, target)
    historical_pages(root, docs, language)
    generated = api_check.generated(language, root)
    for path in docs.rglob('*.md'):
        text = path.read_text(encoding='utf-8')
        for kind, content in generated.items():
            text = text.replace(f'<!-- API:{kind} -->', content)
        path.write_text(text, encoding='utf-8')
    config = copy.deepcopy(common)
    project = config['project']
    project.update(
        docs_dir='docs', site_dir='site', site_url=base + language + '/', nav=manifest.navigation(pages, language)
    )
    project['site_description'] = (
        'A single-node MQTT engine: broker, client, CLI, and Python bindings.'
        if language == 'en'
        else '单机 MQTT 引擎：Broker、Client、CLI 与 Python 绑定。'
    )
    project.setdefault('theme', {})['language'] = 'en' if language == 'en' else 'zh'
    project['edit_uri'] = f'edit/main/docs/{language}/'
    project.setdefault('plugins', {})['search'] = {'lang': ['en' if language == 'en' else 'zh']}
    return config


def historical_pages(root, docs, language):
    redirects = json.loads((root / 'docs/i18n/legacy.json').read_text(encoding='utf-8'))
    for old, record in redirects.items():
        if not record['route'].startswith('records/'):
            continue
        target = docs / (record['route'].rstrip('/') + '.md')
        target.parent.mkdir(parents=True, exist_ok=True)
        text = (root / 'docs' / (old + '.md')).read_text(encoding='utf-8')

        def historical_link(match):
            relative = posixpath.normpath(posixpath.join(posixpath.dirname(old), match[1].removesuffix('.md')))
            if relative not in redirects:
                for prefix in ('en/', 'zh-CN/'):
                    if relative.startswith(prefix):
                        relative = relative.removeprefix(prefix)
                        break
            if relative in redirects:
                route = redirects[relative]['route'].rstrip('/') + '.md'
                return '](' + posixpath.relpath(route, target.relative_to(docs).parent.as_posix()) + ')'
            return match[0]

        text = re.sub(r'\]\(([^)#]+\.md)\)', historical_link, text)
        label = (
            'Original Chinese historical record; source bytes are preserved separately.'
            if language == 'en'
            else '中文历史原文；原始字节另行保留。'
        )
        target.write_text(f'<aside>{label}</aside>\n\n' + text, encoding='utf-8')
