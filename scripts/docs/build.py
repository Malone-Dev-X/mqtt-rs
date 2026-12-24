# /// script
# requires-python = ">=3.11"
# dependencies = ["zensical==0.1.6", "tzdata>=2026.6"]
# ///
"""Build both Zensical languages, then verify links and metadata.

Run from the repository root: uv run scripts/docs/build.py --strict
uv supplies the generator and timezone data; orchestration uses Python's stdlib.
"""

import argparse
import json
import posixpath
import shutil
import subprocess
import tempfile
import tomllib
from pathlib import Path

import api_check
import manifest
import site_html
from stage import prepare, toml

ROOT = Path(__file__).resolve().parents[2]


def finish(output, pages, base):
    redirects = json.loads((ROOT / 'docs/i18n/legacy.json').read_text(encoding='utf-8'))
    for language in ('en', 'zh-CN'):
        for page in pages:
            if not page[language].startswith(f'docs/{language}/'):
                continue
            source = page[language].removeprefix(f'docs/{language}/')
            target = output / language / site_html.route(source) / 'index.html'
            text = target.read_text(encoding='utf-8')
            text = site_html.localize(text, language, source, base)
            if language == 'zh-CN':
                anchors = redirects.get(site_html.route(source).rstrip('/'), {}).get('anchors', {})
                text = site_html.preserve_anchors(text, anchors)
            target.write_text(text, encoding='utf-8')
        for record in redirects.values():
            if record['route'].startswith('records/'):
                target = output / language / record['route'] / 'index.html'
                source = record['route'].rstrip('/') + '.md'
                text = site_html.localize(target.read_text(encoding='utf-8'), language, source, base)
                text = site_html.preserve_anchors(text, record['anchors'])
                target.write_text(text, encoding='utf-8')
    for old, target in redirects.items():
        path = output / old / 'index.html'
        path.parent.mkdir(parents=True, exist_ok=True)
        relative = posixpath.relpath('zh-CN/' + target['route'], old or '.') + '/'
        path.write_text(site_html.redirect(relative, target['anchors']), encoding='utf-8')
    for language in ('en', 'zh-CN'):
        for old, target in redirects.items():
            old_route = old.strip('/') + '/' if old else ''
            if not old_route or old_route == target['route']:
                continue
            directory = output / language / old_route.strip('/')
            directory.mkdir(parents=True, exist_ok=True)
            relative = posixpath.relpath(language + '/' + target['route'], f'{language}/{old_route.strip("/")}') + '/'
            anchors = target.get('anchors') if language == 'zh-CN' else None
            (directory / 'index.html').write_text(site_html.redirect(relative, anchors), encoding='utf-8')
    (output / 'index.html').write_text(
        site_html.redirect('en/', redirects.get('', {}).get('anchors'), fragment_target='zh-CN/'), encoding='utf-8'
    )
    for folder in ('adr', 'releases'):
        shutil.copytree(ROOT / 'docs' / folder, output / 'records' / folder, dirs_exist_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--strict', action='store_true')
    parser.add_argument('--site-url', help='Deployment URL including an optional subpath')
    parser.add_argument('--output', type=Path, default=ROOT / 'site')
    parser.add_argument('--check', action='store_true', help='Validate sources/APIs without building')
    args = parser.parse_args()
    pages = manifest.load(ROOT)
    errors = manifest.validate_pages(ROOT, pages) + api_check.validate(ROOT)
    if errors:
        raise SystemExit('\n'.join(errors))
    if args.check:
        print(f'Paired pages: {len(pages)}; API descriptions/signatures: PASS')
        return
    config = tomllib.loads((ROOT / 'zensical.toml').read_text(encoding='utf-8'))
    base = (args.site_url or config['project']['site_url']).rstrip('/') + '/'
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    for language in ('en', 'zh-CN'):
        with tempfile.TemporaryDirectory(prefix=f'mqtt-docs-{language}-') as tmp:
            stage = Path(tmp)
            settings = prepare(ROOT, stage, config, pages, language, base)
            file = stage / 'zensical.toml'
            file.write_text(toml(settings), encoding='utf-8')
            command = ['zensical', 'build', '-f', str(file)]
            if args.strict:
                command.append('--strict')
            subprocess.run(command, check=True, cwd=stage)
            shutil.copytree(stage / 'site', output / language, dirs_exist_ok=True)
    finish(output, pages, base)
    errors = site_html.check_links(output, base)
    if errors:
        raise SystemExit('\n'.join(errors))
    print(f'Both strict builds and internal links: PASS ({output})')


if __name__ == '__main__':
    main()
