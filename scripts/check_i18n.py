"""Validate owned translation catalogs, paired documentation, and runtime text."""

import argparse
import sys
from pathlib import Path

import tomllib
from i18n.catalogs import check_catalogs, read_catalog
from i18n.comments import check_english_comments
from i18n.inventory import check_inventory
from i18n.pages import check_pages


def check(root: Path):
    """Return all completeness failures without modifying reviewed manifests."""
    catalogs = root / 'crates/mqtt-i18n/locales'
    errors = check_catalogs(catalogs)
    pages = root / 'docs/i18n/pages.toml'
    coverage = root / 'docs/i18n/coverage.toml'
    if pages.is_file():
        manifest = tomllib.loads(pages.read_text(encoding='utf-8'))
        errors.extend(check_pages(root, manifest.get('pages', [])))
    else:
        errors.append('missing documentation page manifest docs/i18n/pages.toml')
    if coverage.is_file():
        manifest = tomllib.loads(coverage.read_text(encoding='utf-8'))
        messages, _ = read_catalog(catalogs / 'en')
        patterns = manifest.get('runtime_sources', [])
        paths = sorted({
            p.relative_to(root).as_posix() for pattern in patterns for p in root.glob(pattern) if p.is_file()
        })
        if not paths:
            errors.append('runtime source inventory is empty')
        excluded = manifest.get('runtime_exclude', [])
        paths = [name for name in paths if not any(Path(name).match(pattern) for pattern in excluded)]
        errors.extend(check_inventory(root, paths, manifest.get('invariants', []), set(messages)))
        comments = sorted({
            p.relative_to(root).as_posix()
            for pattern in manifest.get('canonical_sources', [])
            for p in root.glob(pattern)
            if p.is_file()
        })
        errors.extend(check_english_comments(root, comments))
    else:
        errors.append('missing runtime inventory docs/i18n/coverage.toml')
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    try:
        errors = check(args.root.resolve())
    except (OSError, ValueError, TypeError) as error:
        print(f'Translation check failed: {error}', file=sys.stderr)
        return 1
    if errors:
        print('Translation completeness check failed:', file=sys.stderr)
        for error in errors:
            print(f'  {error}', file=sys.stderr)
        return 1
    print('Translation catalogs, current page pairs, fingerprints, and runtime inventory verified.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
