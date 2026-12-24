"""Ed25519 signing and verification for release trust roots.

Signs ``SHA256SUMS`` and ``release-manifest.json`` (the release's aggregated trust root;
every artifact is transitively covered by ``SHA256SUMS``). Signature files are self-describing
(``<file>.sig`` JSON embeds the signing public key) and live *alongside* the signed file so the
release directory's strict manifest/checksum file set is unchanged.

Verification consults a trust set (a JSON list of ``{public_key, label}`` entries): a signature is
accepted iff its embedded public key is in the trust set and the bytes verify — any trusted key
passes (multiple maintainers / key rotation). Missing signature, altered file, or an untrusted
key all fail (fail-secure).
"""

from __future__ import annotations

import base64
import json
from pathlib import Path

from release_packaging import CHECKSUMS_NAME, MANIFEST_NAME, PackageError

# Files signed by a release signature: the SHA256SUMS checksum manifest plus the release manifest.
# Every other artifact is covered transitively by its hash inside SHA256SUMS.
SIGNED_FILES = (CHECKSUMS_NAME, MANIFEST_NAME)
TRUST_SET_NAME = 'release-trust-set.json'


def _signing_key(private_key_b64: str):
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    except ImportError as error:  # pragma: no cover
        raise PackageError(
            'cryptography is required for release signing (install it: uv --with cryptography)'
        ) from error

    try:
        key = Ed25519PrivateKey.from_private_bytes(base64.b64decode(private_key_b64))
    except Exception as error:
        raise PackageError(f'invalid ed25519 private key: {error}') from error
    return key


def _public_key(public_key_b64: str):
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError as error:  # pragma: no cover
        raise PackageError(
            'cryptography is required for release signing (install it: uv --with cryptography)'
        ) from error

    try:
        key = Ed25519PublicKey.from_public_bytes(base64.b64decode(public_key_b64))
    except Exception as error:
        raise PackageError(f'invalid ed25519 public key: {error}') from error
    return key


def _serialization():
    """Import cryptography's serialization module, converting a missing dep into PackageError."""
    try:
        from cryptography.hazmat.primitives import serialization
    except ImportError as error:  # pragma: no cover
        raise PackageError(
            'cryptography is required for release signing (install it: uv --with cryptography)'
        ) from error
    return serialization


def public_key_of(private_key_b64: str) -> str:
    """Return the base64 raw public key for a base64 private key."""
    serialization = _serialization()
    key = _signing_key(private_key_b64)
    raw = key.public_key().public_bytes(encoding=serialization.Encoding.Raw, format=serialization.PublicFormat.Raw)
    return base64.b64encode(raw).decode('ascii')


def keygen() -> dict[str, str]:
    """Generate a new ed25519 keypair (base64 raw private + public bytes)."""
    serialization = _serialization()
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    except ImportError as error:  # pragma: no cover
        raise PackageError(
            'cryptography is required for release signing (install it: uv --with cryptography)'
        ) from error

    key = Ed25519PrivateKey.generate()
    private = key.private_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PrivateFormat.Raw,
        encryption_algorithm=serialization.NoEncryption(),
    )
    public = key.public_key().public_bytes(encoding=serialization.Encoding.Raw, format=serialization.PublicFormat.Raw)
    return {
        'private_key': base64.b64encode(private).decode('ascii'),
        'public_key': base64.b64encode(public).decode('ascii'),
    }


def signature_path(path: Path) -> Path:
    """Return the ``<file>.sig`` path beside a signed file."""
    return Path(f'{path}.sig')


def sign_file(path: Path, private_key_b64: str, public_key_b64: str) -> Path:
    """Write ``<path>.sig`` over the bytes of ``path`` using the ed25519 key."""
    data = Path(path).read_bytes()
    signature = _signing_key(private_key_b64).sign(data)
    record = {
        'file': Path(path).name,
        'algorithm': 'ed25519',
        'public_key': public_key_b64,
        'signature': base64.b64encode(signature).decode('ascii'),
    }
    target = signature_path(path)
    target.write_text(json.dumps(record, indent=2) + '\n', encoding='utf-8')
    return target


def sign_release(directory: Path, private_key_b64: str) -> list[Path]:
    """Sign every file in :data:`SIGNED_FILES` under ``directory``; return the ``.sig`` paths."""
    directory = Path(directory)
    public_key_b64 = public_key_of(private_key_b64)
    written = []
    for name in SIGNED_FILES:
        path = directory / name
        if not path.is_file():
            raise PackageError(f'{name}: signed file does not exist in {directory}')
        written.append(sign_file(path, private_key_b64, public_key_b64))
    return written


def load_trust_set(path: Path) -> list[str]:
    """Read a trust-set JSON file and return the trusted public keys (base64)."""
    try:
        record = json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError) as error:
        raise PackageError(f'{path}: cannot read trust set: {error}') from error
    entries = record.get('keys') if isinstance(record, dict) else None
    if not isinstance(entries, list):
        raise PackageError(f'{path}: trust set must contain a "keys" list')
    keys = []
    for entry in entries:
        key = entry.get('public_key') if isinstance(entry, dict) else None
        if not isinstance(key, str) or not key:
            raise PackageError(f'{path}: each trust-set entry needs a public_key')
        try:
            _public_key(key)
        except PackageError as error:
            raise PackageError(f'{path}: trusted {error}') from error
        keys.append(key)
    return keys


def default_trust_set_path(root: Path) -> Path:
    """Trust set location: ``scripts/release-trust-set.json`` at the repo root."""
    return Path(root) / 'scripts' / TRUST_SET_NAME


def verify_file(path: Path, trusted_public_keys: list[str]) -> None:
    """Verify ``<path>.sig`` against the trust set; raise on any missing/invalid signature."""
    try:
        from cryptography.exceptions import InvalidSignature
    except ImportError as error:  # pragma: no cover
        raise PackageError(
            'cryptography is required for release signing (install it: uv --with cryptography)'
        ) from error

    path = Path(path)
    sig_path = signature_path(path)
    if not sig_path.is_file():
        raise PackageError(f'{sig_path.name}: missing signature file')
    try:
        record = json.loads(sig_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as error:
        raise PackageError(f'{sig_path.name}: cannot read signature: {error}') from error
    if record.get('file') != path.name:
        raise PackageError(f'{sig_path.name}: signature is over {record.get("file")!r}, not {path.name!r}')
    public_key_b64 = record.get('public_key')
    signature_b64 = record.get('signature')
    if not isinstance(public_key_b64, str) or not isinstance(signature_b64, str):
        raise PackageError(f'{sig_path.name}: signature record is missing public_key/signature')
    if public_key_b64 not in trusted_public_keys:
        raise PackageError(f'{sig_path.name}: signing key is not in the trusted set')
    data = path.read_bytes()
    try:
        _public_key(public_key_b64).verify(base64.b64decode(signature_b64), data)
    except InvalidSignature as error:
        raise PackageError(f'{path.name}: signature does not match the file contents') from error


def verify_release(directory: Path, trusted_public_keys: list[str]) -> list[Path]:
    """Verify every signature in :data:`SIGNED_FILES` under ``directory``; return the ``.sig`` paths."""
    directory = Path(directory)
    verified = []
    for name in SIGNED_FILES:
        path = directory / name
        if not path.is_file():
            raise PackageError(f'{name}: signed file does not exist in {directory}')
        verify_file(path, trusted_public_keys)
        verified.append(signature_path(path))
    return verified
