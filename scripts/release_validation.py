"""Validate package filenames, contents, and release metadata."""

from __future__ import annotations

import email
import gzip
import subprocess
import sys
import tarfile
import zipfile
from email import policy
from pathlib import Path

from release_archives import sdist_members
from release_contract import validate_artifact_filename
from release_packaging import PackageError


def create_cli_archive(stage: Path, output: Path, version: str, target: str) -> Path:
    stage, output = Path(stage), Path(output)
    binary = 'mqtt.exe' if 'windows' in target else 'mqtt'
    expected = {binary, 'README.md', 'LICENSE', 'CHANGELOG.md'}
    entries = list(stage.iterdir())
    actual = {entry.name for entry in entries}
    if actual != expected:
        unexpected = sorted(actual - expected)
        missing = sorted(expected - actual)
        raise PackageError(f'CLI archive contents mismatch: unexpected={unexpected}, missing={missing}')
    if any(not entry.is_file() or entry.is_symlink() for entry in entries):
        raise PackageError('CLI archive contents contain a non-file entry')
    for filename in (binary,):
        executable = stage / filename
        for argument in ('--version', '--help'):
            result = subprocess.run(
                [str(executable), argument], check=False, capture_output=True, text=True, encoding='utf-8'
            )
            if result.returncode != 0 or not result.stdout:
                raise PackageError(f'{filename} {argument} probe failed: {result.stderr}')

    output.mkdir(parents=True, exist_ok=True)
    base = f'mqtt-{version}-{target}'
    if 'windows' in target:
        archive = output / f'{base}.zip'
        with zipfile.ZipFile(archive, 'w', compression=zipfile.ZIP_DEFLATED) as bundle:
            for filename in sorted(expected):
                info = zipfile.ZipInfo(f'{base}/{filename}', date_time=(1980, 1, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                info.create_system = 3
                info.external_attr = 0o100644 << 16
                bundle.writestr(info, (stage / filename).read_bytes())
    else:
        archive = output / f'{base}.tar.gz'
        with archive.open('wb') as raw, gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as compressed, tarfile.open(
            fileobj=compressed, mode='w'
        ) as bundle:
            for filename in sorted(expected):
                source = stage / filename
                info = bundle.gettarinfo(source, f'{base}/{filename}')
                info.mtime = 0
                info.uid = 0
                info.gid = 0
                info.uname = ''
                info.gname = ''
                info.mode = 0o755 if filename == binary else 0o644
                with source.open('rb') as content:
                    bundle.addfile(info, content)
    return archive


def _wheel_metadata(archive: zipfile.ZipFile) -> email.message.Message:
    metadata_paths = [name for name in archive.namelist() if name.endswith('.dist-info/METADATA')]
    if len(metadata_paths) != 1:
        raise PackageError('wheel must contain exactly one .dist-info/METADATA')
    return email.message_from_bytes(archive.read(metadata_paths[0]), policy=policy.default)


def verify_wheel_metadata(path: Path, version: str) -> None:
    try:
        with zipfile.ZipFile(path) as wheel:
            metadata = _wheel_metadata(wheel)
            if metadata['Name'] != 'pyrs-mqtt':
                raise PackageError(f'{path.name}: expected Name pyrs-mqtt')
            if metadata['Version'] != version:
                raise PackageError(f'{path.name}: wheel metadata version mismatch')
            if metadata['Requires-Python'] != '>=3.9':
                raise PackageError(f'{path.name}: Requires-Python must be >=3.9')
            if metadata.get('License-Expression') != 'MIT' and metadata.get('License') != 'MIT':
                raise PackageError(f'{path.name}: MIT license metadata is missing')
            if not metadata.get_payload().strip():
                raise PackageError(f'{path.name}: long description is missing')
            if 'test' not in metadata.get_all('Provides-Extra', []):
                raise PackageError(f'{path.name}: test extra is missing')
            if not any(name.endswith('.dist-info/licenses/LICENSE') for name in wheel.namelist()):
                raise PackageError(f'{path.name}: LICENSE file is missing')
    except (OSError, zipfile.BadZipFile) as error:
        raise PackageError(f'{path}: cannot read wheel metadata: {error}') from error


def validate_wheel_abi_matrix(wheels: list[Path]) -> None:
    if not wheels:
        raise PackageError('Python wheel set is missing the CPython 3.9 stable-ABI wheel')
    platforms = {}
    for wheel in wheels:
        name = Path(wheel).name
        platform = '.'.join(sorted(name[:-4].rsplit('-', 1)[1].split('.')))
        platforms.setdefault(platform, []).append(name)
    for platform, filenames in platforms.items():
        if not any('-cp39-abi3-' in name for name in filenames):
            raise PackageError(f'{platform}: Python wheel set is missing the CPython 3.9 stable-ABI wheel')
        if not any('-cp315-abi3.abi3t-' in name for name in filenames):
            raise PackageError(
                f'{platform}: Python wheel set is missing the CPython 3.15 free-threaded stable-ABI wheel'
            )


def verify_python_artifacts(
    root: Path, version: str, sdist: Path | None, wheels: list[Path], crates: list[Path]
) -> None:
    verifier = Path(root) / 'scripts/verify_i18n_artifacts.py'
    command = [sys.executable, str(verifier), '--root', str(root)]
    for crate in crates:
        validate_artifact_filename(crate, 'crate', version)
        if Path(crate).name.startswith('rs-mqtt-i18n-'):
            command.extend(('--crate', str(crate)))
    if sdist is not None:
        validate_artifact_filename(sdist, 'sdist', version)
        command.extend(('--sdist', str(sdist)))
        try:
            with tarfile.open(sdist, 'r:gz') as archive:
                names = {str(path) for member, path in sdist_members(archive, sdist) if member.isfile()}
            prefix = f'pyrs_mqtt-{version}/'
            required = {
                f'{prefix}Cargo.lock',
                f'{prefix}Cargo.toml',
                f'{prefix}crates/mqtt-py/Cargo.toml',
                f'{prefix}crates/mqtt-py/src/lib.rs',
            }
            if not required <= names:
                raise PackageError(f'{sdist.name}: missing source files {sorted(required - names)}')
        except (OSError, tarfile.TarError) as error:
            raise PackageError(f'{sdist}: cannot read sdist: {error}') from error
    for wheel in wheels:
        validate_artifact_filename(wheel, 'wheel', version)
        verify_wheel_metadata(wheel, version)
        command.extend(('--wheel', str(wheel)))
    if wheels:
        validate_wheel_abi_matrix(wheels)
    if len(command) > 4:
        result = subprocess.run(command, check=False, cwd=root, capture_output=True, text=True, encoding='utf-8')
        if result.returncode:
            raise PackageError(f'i18n artifact validation failed: {result.stderr.strip()}')
