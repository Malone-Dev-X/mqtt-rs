"""Build, assemble, or validate mqtt-rs release artifacts without uploading them."""
from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

from release_build import assemble, build_platform, build_shared, verify_directory
from release_packaging import PackageError, ensure_empty_output
from release_sign import default_trust_set_path, load_trust_set, sign_release, verify_release

DEFAULT_OUTPUT = 'target/release-dist'


def build_release(root, output, python_paths):
    root, output = Path(root).resolve(), Path(output).absolute()
    if output.exists() or output.is_symlink():
        ensure_empty_output(output)
    else:
        output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.mqtt-release-', dir=output.parent) as temporary:
        staging = Path(temporary)
        shared = staging / 'shared'
        platform = staging / 'platform'
        build_shared(root, shared)
        sdist = next(shared.glob('pyrs_mqtt-*.tar.gz'))
        build_platform(root, platform, sdist, python_paths)
        assemble(root, [shared, platform], output)
    return output


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest='action', required=True)

    build = subparsers.add_parser('build', help='build all local release artifacts')
    build.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    build.add_argument('--output', type=Path, default=Path(DEFAULT_OUTPUT))
    build.add_argument('--python', type=Path, action='append', required=True)

    shared = subparsers.add_parser('build-shared', help='build workspace crates and Python sdist')
    shared.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    shared.add_argument('--output', type=Path, required=True)

    platform = subparsers.add_parser('build-platform', help='build host CLI archive and Python wheels')
    platform.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    platform.add_argument('--output', type=Path, required=True)
    platform.add_argument('--sdist', type=Path, required=True)
    platform.add_argument('--python', type=Path, action='append', required=True)

    assemble_parser = subparsers.add_parser('assemble', help='merge CI artifact directories and verify them')
    assemble_parser.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    assemble_parser.add_argument('--output', type=Path, default=Path(DEFAULT_OUTPUT))
    assemble_parser.add_argument('--input', type=Path, action='append', required=True)
    assemble_parser.add_argument('--expected-target', action='append', help='require this Rust target (repeatable)')

    verify = subparsers.add_parser('verify', help='verify a previously built release directory')
    verify.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    verify.add_argument('--output', type=Path, default=Path(DEFAULT_OUTPUT))
    verify.add_argument('--expected-target', action='append', help='require this Rust target (repeatable)')
    verify.add_argument(
        '--trust-set', type=Path, default=None, help='release trust-set JSON (default: scripts/release-trust-set.json)'
    )

    sign = subparsers.add_parser('sign', help='sign SHA256SUMS and release-manifest.json (ed25519)')
    sign.add_argument('--root', type=Path, default=Path(__file__).resolve().parents[1])
    sign.add_argument('--output', type=Path, default=Path(DEFAULT_OUTPUT))
    sign.add_argument('--private-key', type=Path, required=True, help='file holding the base64 private ed25519 key')
    return parser


def _private_key(private_key_path: Path) -> str:
    try:
        return private_key_path.read_text(encoding='utf-8').strip()
    except OSError as error:
        raise PackageError(f'cannot read private key {private_key_path}: {error}') from error


def verify_signatures(root: Path, directory: Path, trust_set_path: Path | None) -> list[Path]:
    """Verify the release signatures; fail-secure when a trust set is configured."""
    trust_set = trust_set_path or default_trust_set_path(root)
    if not trust_set.is_file():
        print(
            f'WARNING: no signature trust set at {trust_set}; '
            'signature verification skipped (configure a trust set to enforce it)',
            file=sys.stderr,
        )
        return []
    trusted = load_trust_set(trust_set)
    return verify_release(directory, trusted)


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        if args.action == 'build':
            output = build_release(args.root, args.output, args.python)
        elif args.action == 'build-shared':
            build_shared(args.root, args.output)
            output = args.output
        elif args.action == 'build-platform':
            build_platform(args.root, args.output, args.sdist, args.python)
            output = args.output
        elif args.action == 'assemble':
            assemble(args.root, args.input, args.output, expected_targets=args.expected_target)
            output = args.output
        elif args.action == 'sign':
            sign_release(args.output, _private_key(args.private_key))
            output = args.output
        else:
            verify_directory(args.root, args.output, expected_targets=args.expected_target)
            verify_signatures(args.root, args.output, args.trust_set)
            output = args.output
    except (PackageError, OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    print(f'{args.action} complete: {Path(output)}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
