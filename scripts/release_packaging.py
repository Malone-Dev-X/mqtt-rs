"""Shared artifact records and validation for local release packaging."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path

from release_contract import PackageError, artifact_target

MANIFEST_NAME = 'release-manifest.json'
CHECKSUMS_NAME = 'SHA256SUMS'
ARTIFACT_KINDS = frozenset({'crate', 'sdist', 'wheel', 'cli-archive'})
ARTIFACT_FIELDS = frozenset({'filename', 'kind', 'target', 'version', 'size', 'sha256'})
SHA256_RE = re.compile(r'^[0-9a-f]{64}$')


@dataclass(frozen=True)
class Artifact:
    filename: str
    kind: str
    target: str
    version: str
    size: int
    sha256: str


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _safe_filename(filename: str) -> bool:
    return (
        isinstance(filename, str)
        and bool(filename)
        and filename not in {'.', '..', MANIFEST_NAME, CHECKSUMS_NAME}
        and '/' not in filename
        and '\\' not in filename
        and ':' not in filename
        and '\r' not in filename
        and '\n' not in filename
    )


def _validate_artifact(artifact: Artifact, version: str) -> None:
    if not _safe_filename(artifact.filename):
        raise PackageError(f'invalid artifact filename: {artifact.filename!r}')
    if not isinstance(artifact.kind, str) or artifact.kind not in ARTIFACT_KINDS:
        raise PackageError(f'{artifact.filename}: unknown artifact kind {artifact.kind!r}')
    if not isinstance(artifact.target, str) or not artifact.target or artifact.version != version:
        raise PackageError(f'{artifact.filename}: artifact version/target does not match manifest')
    if artifact.target != artifact_target(artifact.filename, artifact.kind, version):
        raise PackageError(f'{artifact.filename}: artifact target does not match filename')
    if not isinstance(artifact.size, int) or isinstance(artifact.size, bool) or artifact.size < 0:
        raise PackageError(f'{artifact.filename}: invalid artifact size')
    if not isinstance(artifact.sha256, str) or not SHA256_RE.fullmatch(artifact.sha256):
        raise PackageError(f'{artifact.filename}: invalid SHA-256')


def build_manifest(artifacts: list[Artifact], version: str) -> dict:
    if not version:
        raise PackageError('manifest version must not be empty')
    ordered = sorted(artifacts, key=lambda artifact: artifact.filename)
    filenames = [artifact.filename for artifact in ordered]
    if len(filenames) != len(set(filenames)):
        raise PackageError('duplicate artifact filename')
    for artifact in ordered:
        _validate_artifact(artifact, version)
    return {'schema_version': 1, 'version': version, 'artifacts': [asdict(artifact) for artifact in ordered]}


def write_manifest(path: Path, manifest: dict) -> None:
    path = Path(path)
    with path.open('w', encoding='utf-8', newline='\n') as output:
        json.dump(manifest, output, ensure_ascii=False, sort_keys=True, indent=2)
        output.write('\n')


def write_sha256sums(directory: Path, filenames: list[str]) -> None:
    directory = Path(directory)
    if len(filenames) != len(set(filenames)):
        raise PackageError('duplicate filename in checksum input')
    if any(not _safe_checksum_filename(filename) for filename in filenames):
        raise PackageError('invalid filename in checksum input')
    lines = [f'{sha256_file(directory / filename)}  {filename}' for filename in sorted(filenames)]
    with (directory / CHECKSUMS_NAME).open('w', encoding='ascii', newline='\n') as output:
        output.writelines(f'{line}\n' for line in lines)


def _safe_checksum_filename(filename: str) -> bool:
    return (
        isinstance(filename, str)
        and bool(filename)
        and '/' not in filename
        and '\\' not in filename
        and ':' not in filename
        and '\r' not in filename
        and '\n' not in filename
        and filename != CHECKSUMS_NAME
    )


def _load_manifest(directory: Path) -> tuple[dict, list[Artifact]]:
    path = directory / MANIFEST_NAME
    try:
        manifest = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PackageError(f'{MANIFEST_NAME}: cannot read manifest: {error}') from error
    if not isinstance(manifest, dict) or set(manifest) != {'schema_version', 'version', 'artifacts'}:
        raise PackageError(f'{MANIFEST_NAME}: invalid manifest fields')
    if (
        type(manifest['schema_version']) is not int
        or manifest['schema_version'] != 1
        or not isinstance(manifest['version'], str)
        or not manifest['version']
    ):
        raise PackageError(f'{MANIFEST_NAME}: unsupported schema or invalid version')
    if not isinstance(manifest['artifacts'], list):
        raise PackageError(f'{MANIFEST_NAME}: artifacts must be a list')

    artifacts = []
    for record in manifest['artifacts']:
        if not isinstance(record, dict) or set(record) != ARTIFACT_FIELDS:
            raise PackageError(f'{MANIFEST_NAME}: invalid artifact record')
        try:
            artifact = Artifact(**record)
        except TypeError as error:
            raise PackageError(f'{MANIFEST_NAME}: invalid artifact record: {error}') from error
        _validate_artifact(artifact, manifest['version'])
        artifacts.append(artifact)

    filenames = [artifact.filename for artifact in artifacts]
    if filenames != sorted(filenames) or len(filenames) != len(set(filenames)):
        raise PackageError(f'{MANIFEST_NAME}: artifact names must be unique and sorted')
    return manifest, artifacts


def verify_manifest(directory: Path) -> bool:
    directory = Path(directory)
    manifest, artifacts = _load_manifest(directory)
    expected = {artifact.filename for artifact in artifacts} | {MANIFEST_NAME, CHECKSUMS_NAME}
    actual = set()
    for entry in directory.iterdir():
        if entry.is_symlink() or not entry.is_file():
            raise PackageError(f'{entry.name}: unexpected non-file in artifact directory')
        # Signature adjuncts (``<file>.sig``) may sit beside the signed files; the
        # manifest file set otherwise stays strict and is verified by signature separately.
        if entry.name.endswith('.sig'):
            continue
        actual.add(entry.name)
    if actual != expected:
        unexpected = sorted(actual - expected)
        missing = sorted(expected - actual)
        name = (unexpected or missing or [MANIFEST_NAME])[0]
        raise PackageError(f'{name}: artifact directory does not match {MANIFEST_NAME}')

    for artifact in artifacts:
        path = directory / artifact.filename
        if path.stat().st_size != artifact.size:
            raise PackageError(f'{artifact.filename}: size does not match {MANIFEST_NAME}')
        if sha256_file(path) != artifact.sha256:
            raise PackageError(f'{artifact.filename}: SHA-256 does not match {MANIFEST_NAME}')
    return bool(manifest)


def verify_sha256sums(directory: Path) -> bool:
    directory = Path(directory)
    _, artifacts = _load_manifest(directory)
    sums_path = directory / CHECKSUMS_NAME
    try:
        lines = sums_path.read_text(encoding='ascii').splitlines()
    except (OSError, UnicodeError) as error:
        raise PackageError(f'{CHECKSUMS_NAME}: cannot read checksum file: {error}') from error

    expected_names = sorted([artifact.filename for artifact in artifacts] + [MANIFEST_NAME])
    actual_names = []
    expected_hashes = {}
    for line in lines:
        match = re.fullmatch(r'([0-9a-f]{64})  (.+)', line)
        if match is None:
            raise PackageError(f'{CHECKSUMS_NAME}: malformed checksum line')
        digest, filename = match.groups()
        if not _safe_checksum_filename(filename):
            raise PackageError(f'{CHECKSUMS_NAME}: invalid filename {filename!r}')
        actual_names.append(filename)
        expected_hashes[filename] = digest
    if actual_names != expected_names:
        raise PackageError(f'{CHECKSUMS_NAME}: filenames must be unique and sorted')

    for filename in expected_names:
        if sha256_file(directory / filename) != expected_hashes[filename]:
            raise PackageError(f'{filename}: SHA-256 does not match {CHECKSUMS_NAME}')
    return True


def ensure_empty_output(path: Path) -> Path:
    path = Path(path)
    if path.is_symlink():
        raise PackageError(f'output path is a symlink: {path}')
    if path.exists():
        if not path.is_dir() or path.is_symlink():
            raise PackageError(f'output path is not a directory: {path}')
        if any(path.iterdir()):
            raise PackageError(f'output directory is non-empty: {path}')
    else:
        path.mkdir(parents=True)
    return path
