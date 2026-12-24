"""Ed25519 release signing/verification and trust-set tests."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from package_release import verify_signatures
from release_packaging import CHECKSUMS_NAME, MANIFEST_NAME, PackageError
from release_sign import (
    SIGNED_FILES,
    keygen,
    load_trust_set,
    public_key_of,
    sign_release,
    signature_path,
    verify_release,
)

CRYPTOGRAPHY_AVAILABLE = True
try:
    import cryptography  # ruff: ignore[unused-import] — the signing tests need the release-tool dependency
except ImportError:  # pragma: no cover
    CRYPTOGRAPHY_AVAILABLE = False


def _release_dir(directory: Path) -> Path:
    """Write the two signed release trust-root files (SHA256SUMS + release-manifest.json)."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory / CHECKSUMS_NAME).write_text('0' * 64 + '  release-manifest.json\n', encoding='ascii')
    (directory / MANIFEST_NAME).write_text(json.dumps({'version': '0.1.0'}), encoding='utf-8')
    return directory


@unittest.skipUnless(CRYPTOGRAPHY_AVAILABLE, 'cryptography is required for signing tests')
class ReleaseSignTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = _release_dir(Path(self.temp.name) / 'dist')
        self.key = keygen()

    def test_signed_files_cover_checksums_and_manifest(self):
        self.assertEqual(SIGNED_FILES, (CHECKSUMS_NAME, MANIFEST_NAME))

    def test_round_trip_verify_passes(self):
        written = sign_release(self.dir, self.key['private_key'])
        self.assertEqual(len(written), len(SIGNED_FILES))
        for path in written:
            self.assertTrue(path.is_file())
            self.assertEqual(path.name, f'{path.stem}.sig')
            record = json.loads(path.read_text(encoding='utf-8'))
            self.assertEqual(record['algorithm'], 'ed25519')
            self.assertEqual(record['public_key'], self.key['public_key'])
        verified = verify_release(self.dir, [self.key['public_key']])
        self.assertEqual(len(verified), len(SIGNED_FILES))

    def test_trust_set_multiple_keys_accepts_any_signer(self):
        other = keygen()
        sign_release(self.dir, self.key['private_key'])
        # Any trusted key verifies a signature made by a *different* member of the set.
        verify_release(self.dir, [other['public_key'], self.key['public_key']])

    def test_untrusted_signing_key_is_rejected(self):
        sign_release(self.dir, self.key['private_key'])
        with self.assertRaises(PackageError):
            verify_release(self.dir, [keygen()['public_key']])

    def test_tampered_signed_file_fails(self):
        sign_release(self.dir, self.key['private_key'])
        (self.dir / MANIFEST_NAME).write_text(json.dumps({'version': '9.9.9'}), encoding='utf-8')
        with self.assertRaises(PackageError):
            verify_release(self.dir, [self.key['public_key']])

    def test_missing_signature_fails(self):
        sign_release(self.dir, self.key['private_key'])
        signature_path(self.dir / CHECKSUMS_NAME).unlink()
        with self.assertRaises(PackageError):
            verify_release(self.dir, [self.key['public_key']])

    def test_trust_set_file_loads_and_rejects_bad_keys(self):
        path = self.dir / 'release-trust-set.json'
        path.write_text(json.dumps({'keys': [{'label': 'm1', 'public_key': self.key['public_key']}]}), encoding='utf-8')
        self.assertEqual(load_trust_set(path), [self.key['public_key']])
        path.write_text(json.dumps({'keys': [{'label': 'm1', 'public_key': 'not-a-key'}]}), encoding='utf-8')
        with self.assertRaises(PackageError):
            load_trust_set(path)

    def test_public_key_of_matches_keygen(self):
        self.assertEqual(public_key_of(self.key['private_key']), self.key['public_key'])

    def test_verify_signatures_skips_without_trust_set_and_enforces_with_one(self):
        sign_release(self.dir, self.key['private_key'])
        trust_set = self.dir / 'release-trust-set.json'
        # No trust set configured -> warning + skip (local runnable); returns [].
        with patch('builtins.print') as printed:
            self.assertEqual(verify_signatures(self.dir.parent, self.dir, None), [])
        self.assertIn('WARNING', printed.call_args[0][0])
        # Trust set configured -> verification is enforced (and fails on a bad signature).
        trust_set.write_text(
            json.dumps({'keys': [{'label': 'm1', 'public_key': self.key['public_key']}]}), encoding='utf-8'
        )
        trusted = verify_signatures(self.dir.parent, self.dir, trust_set)
        self.assertEqual(len(trusted), len(SIGNED_FILES))
        (self.dir / CHECKSUMS_NAME).write_text('f' * 64 + '  release-manifest.json\n', encoding='ascii')
        with self.assertRaises(PackageError):
            verify_signatures(self.dir.parent, self.dir, trust_set)


if __name__ == '__main__':
    unittest.main()
