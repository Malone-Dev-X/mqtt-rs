"""Check that every declared CLI target has both supported Python wheel ABIs."""

import re

from release_packaging import PackageError


def _matches_platform(platform, target):
    arch = target.split('-', 1)[0]
    if 'windows' in target:
        return platform == {'x86_64': 'win_amd64', 'aarch64': 'win_arm64', 'i686': 'win32'}.get(arch)
    if 'apple-darwin' in target:
        arch = 'arm64' if arch == 'aarch64' else arch
        pattern = rf'macosx_\d+_\d+_(?:{re.escape(arch)}|universal2)'
    else:
        family = r'musllinux_\d+_\d+' if target.endswith('-musl') else r'manylinux(?:1|2010|2014)|manylinux_\d+_\d+'
        pattern = rf'(?:linux|{family})_{re.escape(arch)}'
    return all(re.fullmatch(pattern, tag) for tag in platform.split('.'))


def validate_release_matrix(artifacts, expected_targets=None):
    clis = [item for item in artifacts if item.kind == 'cli-archive']
    wheels = [item for item in artifacts if item.kind == 'wheel']
    if not clis:
        raise PackageError('release artifacts are missing the CLI archive')
    targets = {item.target for item in clis}
    expected = targets if expected_targets is None else set(expected_targets)
    if targets != expected or len(clis) != len(expected):
        raise PackageError(
            f'CLI target matrix mismatch: missing={sorted(expected - targets)}, unexpected={sorted(targets - expected)}'
        )
    for target in sorted(expected):
        for abi in ('cp39-abi3', 'cp315-abi3.abi3t'):
            matching = [
                item for item in wheels if _matches_platform(item.target, target) and f'-{abi}-' in item.filename
            ]
            if len(matching) != 1:
                raise PackageError(f'{target}: expected one {abi} wheel, found {len(matching)}')
    for wheel in wheels:
        if not any(_matches_platform(wheel.target, target) for target in expected):
            raise PackageError(f'{wheel.filename}: wheel target has no matching CLI archive')
