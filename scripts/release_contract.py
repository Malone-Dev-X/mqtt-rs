"""Filename and target contracts shared by release builders and manifest readers."""

import re
from pathlib import Path


class PackageError(Exception):
    """An input, command, or artifact violates the packaging contract."""


def artifact_target(path, kind, version):
    name = Path(path).name
    version = re.escape(version)
    patterns = {
        'crate': rf'rs-mqtt-[a-z0-9]+(?:-[a-z0-9]+)*-{version}\.crate',
        'sdist': rf'pyrs_mqtt-{version}\.tar\.gz',
        'wheel': rf'pyrs_mqtt-{version}-(cp39-abi3|cp315-abi3\.abi3t)-([a-z0-9_.]+)\.whl',
        'cli-archive': rf'mqtt-{version}-([a-z0-9_]+-(?:pc-windows-(?:msvc|gnu)|unknown-linux-(?:gnu|musl)|apple-darwin))\.(zip|tar\.gz)',
    }
    match = re.fullmatch(patterns.get(kind, r'(?!)'), name)
    if match is None:
        raise PackageError(f'{name}: filename does not match {kind} version/ABI contract')
    if kind in {'crate', 'sdist'}:
        return 'source'
    if kind == 'cli-archive':
        target, extension = match.groups()
        if (extension == 'zip') != ('windows' in target):
            raise PackageError(f'{name}: filename extension does not match target {target}')
        return target
    platform = match[2]
    platform_pattern = (
        r'win_(?:amd64|arm64)|win32|macosx_\d+_\d+_(?:x86_64|arm64|universal2)|'
        r'(?:linux|manylinux(?:1|2010|2014)|manylinux_\d+_\d+|musllinux_\d+_\d+)_[a-z0-9_]+'
    )
    if any(re.fullmatch(platform_pattern, tag) is None for tag in platform.split('.')):
        raise PackageError(f'{name}: filename contains an invalid wheel target')
    return platform


def validate_artifact_filename(path, kind, version):
    artifact_target(path, kind, version)
