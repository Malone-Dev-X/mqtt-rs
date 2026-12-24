"""Small, tested HTML adaptation for exact bilingual links and legacy URLs."""

import html
import json
import posixpath
import re
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


def route(source):
    return source.removesuffix('index.md') if source.endswith('index.md') else source.removesuffix('.md') + '/'


def localize(text, language, source, base):
    path = route(source)
    current = f'{language}/{path}'
    links = {lang: base.rstrip('/') + f'/{lang}/{path}' for lang in ('en', 'zh-CN')}
    text = re.sub(r'<html\b[^>]*\blang="[^"]*"', f'<html lang="{language}"', text, count=1)
    text = re.sub(r'<link[^>]+rel="(?:canonical|alternate)"[^>]*>', '', text)
    metadata = f'<link rel="canonical" href="{html.escape(links[language])}">'
    for lang, url in links.items():
        metadata += f'<link rel="alternate" hreflang="{lang}" href="{html.escape(url)}">'
    metadata += f'<meta name="mqtt-search-language" content="{language}">'
    text = text.replace('</head>', metadata + '</head>')
    names = {'en': 'English', 'zh-CN': '简体中文'}
    switch = f'<nav class="md-typeset" data-search-language="{language}" aria-label="{names[language]}">'
    for lang in links:
        relative = posixpath.relpath(f'{lang}/{path or "."}', current or '.').rstrip('/') + '/'
        switch += f'<a hreflang="{lang}" lang="{lang}" href="{relative}">{names[lang]}</a> · '
    switch = switch.removesuffix(' · ') + '</nav>'
    return re.sub(r'(<article\b[^>]*>)', r'\1' + switch, text, count=1)


def redirect(target, anchors=None, fragment_target=None):
    mapping = json.dumps(anchors or {}, ensure_ascii=False)
    safe = html.escape(target, quote=True)
    anchor_base = html.escape(fragment_target or target, quote=True)
    destination = (
        f'(location.hash?{json.dumps(fragment_target)}:{json.dumps(target)})' if fragment_target else json.dumps(target)
    )
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8">'
        f'<meta name="robots" content="noindex"><title>mqtt-rs</title>'
        f'<noscript><meta http-equiv="refresh" content="0; url={safe}"></noscript>'
        f'<link rel="canonical" href="{safe}"><a href="{safe}">English / 简体中文</a>'
        + ''.join(
            f'<a hidden href="{anchor_base}#{html.escape(value, quote=True)}"></a>'
            for value in (anchors or {}).values()
        )
        + '<script>const aliases='
        + mapping
        + ';const key=decodeURIComponent(location.hash.slice(1));'
        'const hash=aliases[key]||key;location.replace('
        + destination
        + '+(hash?"#"+encodeURIComponent(hash):""));</script></html>'
    )


class Links(HTMLParser):
    def __init__(self, text):
        super().__init__()
        self.ids, self.links = set(), []
        self.feed(text)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if 'id' in attrs:
            self.ids.add(attrs['id'])
        if tag == 'a' and 'href' in attrs:
            self.links.append(attrs['href'])


def preserve_anchors(text, anchors):
    existing = Links(text).ids
    for old, target in anchors.items():
        if target not in existing:
            raise ValueError(f'missing legacy destination anchor: {target}')
        if old not in existing:
            pattern = rf'(<[a-zA-Z][^>]*\bid="{re.escape(html.escape(target, quote=True))}"[^>]*>)'
            alias = f'<span id="{html.escape(old, quote=True)}"></span>'
            text = re.sub(pattern, lambda match: alias + match[1], text, count=1)
            existing.add(old)
    return text


def check_links(root, base):
    root = Path(root).resolve()
    parsed = {path.resolve(): Links(path.read_text(encoding='utf-8')) for path in root.rglob('*.html')}
    errors, origin = [], urlsplit(base)
    for source, page in parsed.items():
        for href in page.links:
            url = urlsplit(href)
            if url.scheme or url.netloc:
                if url.netloc != origin.netloc:
                    continue
                relative = url.path.removeprefix(origin.path)
                target = root / unquote(relative)
            elif url.path.startswith('/'):
                target = root / unquote(url.path.removeprefix(origin.path).lstrip('/'))
            else:
                target = source.parent / unquote(url.path) if url.path else source
            if target.is_dir() or href.split('#')[0].endswith('/'):
                target /= 'index.html'
            target = target.resolve()
            if not target.exists():
                errors.append(f'{source.relative_to(root)}: missing {href}')
            elif url.fragment and target in parsed and unquote(url.fragment) not in parsed[target].ids:
                errors.append(f'{source.relative_to(root)}: missing anchor {href}')
    return sorted(set(errors))
