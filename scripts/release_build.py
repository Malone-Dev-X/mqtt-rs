"""Build, collect, and verify release artifacts."""

import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from contextlib import contextmanager
from pathlib import Path

from release_archives import sdist_members
from release_contract import artifact_target
from release_matrix import validate_release_matrix
from release_packaging import (
    CHECKSUMS_NAME,
    MANIFEST_NAME,
    Artifact,
    PackageError,
    build_manifest,
    ensure_empty_output,
    sha256_file,
    verify_manifest,
    verify_sha256sums,
    write_manifest,
    write_sha256sums,
)
from release_validation import create_cli_archive, validate_artifact_filename, verify_python_artifacts


def run_command(argv, cwd, runner=None, environment=None):
    runner = runner or subprocess.run
    result = runner(argv, cwd=cwd, env=environment, capture_output=True, text=True, encoding='utf-8', shell=False)
    if result.returncode:
        command = ' '.join(str(part) for part in argv)
        raise PackageError(f'command failed ({result.returncode}): {command}\n{result.stderr.strip()}')
    return result.stdout


def workspace_version(root, runner=None):
    output = run_command(['cargo', 'metadata', '--format-version', '1', '--no-deps'], Path(root), runner=runner)
    try:
        packages = json.loads(output)['packages']
        versions = {package['version'] for package in packages}
    except (ValueError, KeyError, TypeError) as error:
        raise PackageError(f'cargo metadata did not return package versions: {error}') from error
    if len(versions) != 1:
        raise PackageError(f'workspace has multiple package versions: {sorted(versions)}')
    return versions.pop()


@contextmanager
def _stage_for(output):
    output = Path(output).absolute()
    output_was_missing = not output.exists()
    ensure_empty_output(output)
    with tempfile.TemporaryDirectory(prefix='.release-stage-', dir=output.parent) as folder:
        stage = Path(folder) / 'artifacts'
        stage.mkdir()
        completed = False
        try:
            yield stage
            completed = True
        finally:
            if (
                not completed
                and output_was_missing
                and output.is_dir()
                and not output.is_symlink()
                and not any(output.iterdir())
            ):
                output.rmdir()
        if any(output.iterdir()):
            raise PackageError(f'output directory is non-empty: {output}')
        output.rmdir()
        os.replace(stage, output)


def _cargo_target(root, destination):
    target = Path(destination)
    run_command(['cargo', 'build', '--release', '--locked', '-p', 'rs-mqtt-cli', '--target-dir', str(target)], root)
    return target


def _rust_target(root):
    output = run_command(['rustc', '-vV'], root)
    match = re.search(r'^host:\s*(\S+)$', output, re.MULTILINE)
    if match is None:
        raise PackageError('rustc -vV did not report a host target')
    return match.group(1)


def _copy_cli_inputs(root, target_dir, destination, version, target):
    binary_name = 'mqtt.exe' if 'windows' in target else 'mqtt'
    binary = Path(target_dir) / 'release' / binary_name
    if not binary.is_file():
        raise PackageError(f'CLI build output is missing: {binary}')
    cli_stage = Path(destination).parent / 'cli-inputs'
    cli_stage.mkdir()
    for path in (binary, Path(root) / 'README.md', Path(root) / 'LICENSE', Path(root) / 'CHANGELOG.md'):
        if not path.is_file():
            raise PackageError(f'CLI archive input is missing: {path}')
        shutil.copy2(path, cli_stage / path.name)
    return create_cli_archive(cli_stage, destination, version, target)


def _copy_python_sources(sdist, destination):
    destination = Path(destination).resolve()
    with tarfile.open(sdist, 'r:gz') as archive:
        for member, archive_path in sdist_members(archive, sdist):
            relative_parts = archive_path.parts[1:]
            if not relative_parts:
                continue
            target = destination.joinpath(*relative_parts).resolve()
            if not target.is_relative_to(destination):
                raise PackageError(f'{sdist.name}: unsafe archive member {member.name!r}')
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as source, target.open('wb') as output:
                    shutil.copyfileobj(source, output)


def _build_sdists(root, version, output, runner=None):
    raw = output / 'maturin-sdist'
    raw.mkdir()
    run_command(
        [
            'uv',
            'run',
            '--no-project',
            '--with',
            'maturin>=1.9.4,<2',
            '--python',
            sys.executable,
            'maturin',
            'sdist',
            '-m',
            str(Path(root) / 'crates/mqtt-py/Cargo.toml'),
            '--out',
            str(raw),
        ],
        root,
        runner=runner,
    )
    sdists = list(raw.glob('pyrs_mqtt-*.tar.gz'))
    if len(sdists) != 1:
        raise PackageError(f'maturin produced {len(sdists)} sdists, expected one')
    validate_artifact_filename(sdists[0], 'sdist', version)
    return sdists[0]


def _build_crates(root, output, runner=None):
    target = output / 'cargo-target'
    run_command(['cargo', 'package', '--workspace', '--locked', '--target-dir', str(target)], root, runner=runner)
    package_dir = target / 'package'
    crates = sorted(package_dir.glob('rs-mqtt-*.crate'))
    if not crates:
        raise PackageError('cargo package produced no workspace .crate files')
    return crates


def _copy_artifacts(paths, output):
    copied = []
    for path in paths:
        destination = output / Path(path).name
        if destination.exists():
            raise PackageError(f'duplicate artifact filename: {destination.name}')
        shutil.copy2(path, destination)
        copied.append(destination)
    return copied


def build_shared(root, output, runner=None):
    root, output = Path(root).resolve(), Path(output).absolute()
    version = workspace_version(root, runner=runner)
    with _stage_for(output) as stage:
        work = stage.parent / 'build-work'
        work.mkdir()
        crates = _build_crates(root, work, runner=runner)
        sdist = _build_sdists(root, version, work, runner=runner)
        copied = _copy_artifacts(crates + [sdist], stage)
        verify_python_artifacts(
            root,
            version,
            next(path for path in copied if path.name.startswith('pyrs_mqtt-')),
            [],
            [path for path in copied if path.suffix == '.crate'],
        )
    return version


def build_platform(root, output, sdist, python_paths, runner=None):
    root, output, sdist = Path(root).resolve(), Path(output).absolute(), Path(sdist).resolve()
    python_paths = [Path(path).resolve() for path in python_paths]
    if not python_paths:
        raise PackageError('build-platform requires at least one --python interpreter')
    version = workspace_version(root, runner=runner)
    validate_artifact_filename(sdist, 'sdist', version)
    with _stage_for(output) as stage, tempfile.TemporaryDirectory(prefix='mqtt-sdist-') as extracted:
        extracted_root = Path(extracted)
        _copy_python_sources(sdist, extracted_root)
        if not (extracted_root / 'Cargo.toml').is_file():
            raise PackageError(f'{sdist.name}: sdist has no root Cargo.toml')
        # Prune workspace-only lock entries offline before enforcing --locked on wheel builds.
        run_command(['cargo', 'metadata', '--offline', '--format-version', '1'], extracted_root, runner=runner)
        run_command(
            [sys.executable, str(root / 'scripts/prepare_sdist_wheel.py'), str(extracted_root)], root, runner=runner
        )

        target = _rust_target(root)
        cargo_target = Path(extracted) / 'cargo-cli'
        built_target = _cargo_target(root, cargo_target)
        cli = _copy_cli_inputs(root, built_target, stage, version, target)
        produced = [cli]

        for index, interpreter in enumerate(python_paths):
            if not interpreter.is_file():
                raise PackageError(f'Python interpreter does not exist: {interpreter}')
            wheels_output = Path(extracted) / f'wheels-{index}'
            wheels_output.mkdir()
            environment = dict(os.environ)
            environment['CARGO_TARGET_DIR'] = str(Path(extracted) / f'cargo-python-{index}')
            run_command(
                [
                    'uv',
                    'run',
                    '--no-project',
                    '--with',
                    'maturin>=1.9.4,<2',
                    '--python',
                    str(interpreter),
                    'maturin',
                    'build',
                    '--release',
                    '--locked',
                    '-m',
                    str(extracted_root / 'crates/mqtt-py/Cargo.toml'),
                    '-i',
                    str(interpreter),
                    '--out',
                    str(wheels_output),
                ],
                extracted_root,
                runner=runner,
                environment=environment,
            )
            wheels = sorted(wheels_output.glob('pyrs_mqtt-*.whl'))
            if len(wheels) != 1:
                raise PackageError(f'{interpreter}: expected one wheel, found {len(wheels)}')
            validate_artifact_filename(wheels[0], 'wheel', version)
            produced.extend(_copy_artifacts(wheels, stage))
        verify_python_artifacts(root, version, None, [path for path in produced if path.suffix == '.whl'], [])
    return version


def _artifact_from(path, version):
    path = Path(path)
    name = path.name
    if name.endswith('.crate'):
        kind = 'crate'
    elif name.startswith('pyrs_mqtt-') and name.endswith('.tar.gz'):
        kind = 'sdist'
    elif name.endswith('.whl'):
        kind = 'wheel'
    elif name.startswith(f'mqtt-{version}-') and name.endswith(('.zip', '.tar.gz')):
        kind = 'cli-archive'
    else:
        raise PackageError(f'{name}: unrecognized release artifact')
    target = artifact_target(path, kind, version)
    return Artifact(name, kind, target, version, path.stat().st_size, sha256_file(path))


def _verify_cli_archive(path, version):
    validate_artifact_filename(path, 'cli-archive', version)
    if path.suffix == '.zip':
        with zipfile.ZipFile(path) as archive:
            if any(
                member.is_dir() or stat.S_IFMT(member.external_attr >> 16) not in {0, stat.S_IFREG}
                for member in archive.infolist()
            ):
                raise PackageError(f'{path.name}: CLI archive contains non-file entries')
            names = archive.namelist()
    else:
        with tarfile.open(path, 'r:gz') as archive:
            members = archive.getmembers()
            if any(not member.isfile() for member in members):
                raise PackageError(f'{path.name}: CLI archive contains non-file entries')
            if any(member.name.endswith('/mqtt') and member.mode & 0o111 != 0o111 for member in members):
                raise PackageError(f'{path.name}: CLI binary is not executable')
            names = [member.name for member in members]
    target = path.name[len(f'mqtt-{version}-') :].removesuffix('.tar.gz').removesuffix('.zip')
    binary = 'mqtt.exe' if 'windows' in target else 'mqtt'
    prefix = f'mqtt-{version}-{target}/'
    expected = {prefix + name for name in (binary, 'README.md', 'LICENSE', 'CHANGELOG.md')}
    if len(names) != len(set(names)) or set(names) != expected:
        raise PackageError(f'{path.name}: CLI archive contents do not match the package contract')


def assemble(root, inputs, output, runner=None, expected_targets=None):
    root, output = Path(root).resolve(), Path(output).absolute()
    input_dirs = [Path(path).resolve() for path in inputs]
    if not input_dirs:
        raise PackageError('assemble requires at least one --input directory')
    version = workspace_version(root, runner=runner)
    with _stage_for(output) as stage:
        for directory in input_dirs:
            if not directory.is_dir():
                raise PackageError(f'artifact input directory does not exist: {directory}')
            entries = list(directory.iterdir())
            files = [entry for entry in entries if entry.is_file() and not entry.is_symlink()]
            if len(files) != len(entries):
                raise PackageError(f'{directory}: nested folders are not allowed')
            _copy_artifacts(files, stage)
        artifact_paths = sorted(stage.iterdir())
        artifacts = [_artifact_from(path, version) for path in artifact_paths]
        if not any(item.kind == 'sdist' for item in artifacts):
            raise PackageError('assembled artifacts are missing the Python sdist')
        if not any(item.kind == 'crate' for item in artifacts):
            raise PackageError('assembled artifacts are missing Rust crates')
        if not any(item.kind == 'cli-archive' for item in artifacts):
            raise PackageError('assembled artifacts are missing the CLI archive')
        if not any(item.kind == 'wheel' for item in artifacts):
            raise PackageError('assembled artifacts are missing Python wheels')
        _write_indexes(stage, artifacts, version)
        _verify_directory_contents(root, stage, expected_targets)
    return version


def _write_indexes(directory, artifacts, version):
    manifest = build_manifest(artifacts, version)
    write_manifest(directory / MANIFEST_NAME, manifest)
    write_sha256sums(directory, [item.filename for item in artifacts] + [MANIFEST_NAME])


def _verify_directory_contents(root, directory, expected_targets=None):
    manifest_valid = verify_manifest(directory)
    checksums_valid = verify_sha256sums(directory)
    version = json.loads((directory / MANIFEST_NAME).read_text(encoding='utf-8'))['version']
    files = [
        directory / name
        for name in sorted(entry.name for entry in directory.iterdir())
        if name not in {MANIFEST_NAME, CHECKSUMS_NAME}
    ]
    crates = [path for path in files if path.name.endswith('.crate')]
    sdists = [path for path in files if path.name.startswith('pyrs_mqtt-') and path.name.endswith('.tar.gz')]
    wheels = [path for path in files if path.name.endswith('.whl')]
    cli_archives = [path for path in files if path.name.startswith(f'mqtt-{version}-')]
    validate_release_matrix([_artifact_from(path, version) for path in files], expected_targets)
    if not crates:
        raise PackageError('release artifacts are missing Rust crates')
    if len(sdists) != 1:
        raise PackageError(f'expected one sdist, found {len(sdists)}')
    for archive in cli_archives:
        _verify_cli_archive(archive, version)
    verify_python_artifacts(root, version, sdists[0], wheels, crates)
    if not (manifest_valid and checksums_valid):
        raise PackageError('artifact verification did not complete')
    return True


def verify_directory(root, directory, expected_targets=None):
    return _verify_directory_contents(Path(root).resolve(), Path(directory).resolve(), expected_targets)
