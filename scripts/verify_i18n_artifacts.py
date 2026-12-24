"""Verify catalog completeness in Cargo packages, sdists, and wheel binaries."""

import argparse
import sys
import tarfile
import zipfile
from pathlib import Path

from i18n.artifacts import load_resources, verify_archive, verify_wheel


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--crate', type=Path)
    parser.add_argument('--sdist', type=Path)
    parser.add_argument('--wheel', type=Path, action='append', default=[])
    args = parser.parse_args()
    if not (args.crate or args.sdist or args.wheel):
        parser.error('provide --crate, --sdist, and/or --wheel')
    try:
        resources = load_resources(args.root.resolve())
        if args.crate:
            verify_archive(args.crate, resources)
        if args.sdist:
            verify_archive(args.sdist, resources, sdist=True)
        for wheel in args.wheel:
            verify_wheel(wheel, resources)
    except (OSError, ValueError, tarfile.TarError, zipfile.BadZipFile) as error:
        print(error, file=sys.stderr)
        return 1
    print('All six catalogs match the sources in the supplied localization artifacts.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
