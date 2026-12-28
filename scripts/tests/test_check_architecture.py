"""Architecture guard behavioral tests."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import check_architecture

EXPECTED_MODULES = {
    'mqtt-proto': ['error', 'packet', 'properties', 'reason', 'topic', 'validate'],
    'mqtt-broker': ['ops', 'otlp', 'store', 'store_redb'],
}
DEPENDENCIES = {
    'mqtt-proto': [],
    'mqtt-i18n': [],
    'mqtt-codec': ['mqtt-proto'],
    'mqtt-session': ['mqtt-proto'],
    'mqtt-router': ['mqtt-proto'],
    'mqtt-transport': [],
    'mqtt-client': ['mqtt-proto', 'mqtt-codec', 'mqtt-session', 'mqtt-transport'],
    'mqtt-broker': ['mqtt-proto', 'mqtt-codec', 'mqtt-session', 'mqtt-router', 'mqtt-transport'],
    'mqtt-cli': ['mqtt-broker', 'mqtt-client'],
    'mqtt-py': ['mqtt-client', 'mqtt-i18n'],
    'mqtt-py-core': ['mqtt-proto'],
}
ALL_CRATES = tuple(DEPENDENCIES)


class ArchitectureGuardTests(unittest.TestCase):
    def setUp(self):
        self._temp = tempfile.TemporaryDirectory()
        self.addCleanup(self._temp.cleanup)
        self.root = Path(self._temp.name)
        self._build_fixture()

    def write(self, relative: str, text: str) -> Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8', newline='\n')
        return path

    def manifest_text(self, crate: str, *, dependencies=None, **overrides) -> str:
        deps = DEPENDENCIES[crate] if dependencies is None else dependencies
        fields = {
            'name': f'"rs-{crate}"',
            'version.workspace': 'true',
            'edition.workspace': 'true',
            'rust-version.workspace': 'true',
            'license.workspace': 'true',
            'repository.workspace': 'true',
            'documentation.workspace': 'true',
            'readme.workspace': 'true',
            'description': f'"Fixture crate {crate}"',
            'categories': '["network-programming"]',
            'keywords': '["mqtt", "fixture"]',
        }
        fields.update(overrides)
        package_lines = [f'{key} = {value}' for key, value in fields.items() if value is not None]
        dep_lines = [f'{dep} = {{ workspace = true }}' for dep in deps]
        return (
            '\n'.join([
                '[package]',
                *package_lines,
                '',
                '[lib]',
                f'name = "{crate.replace("-", "_")}"',
                '',
                '[dependencies]',
                *dep_lines,
            ])
            + '\n'
        )

    def _build_fixture(self):
        members = '\n'.join(f'    "crates/{crate}",' for crate in ALL_CRATES)
        aliases = '\n'.join(f'{crate} = {{ package = "rs-{crate}", path = "crates/{crate}" }}' for crate in ALL_CRATES)
        self.write(
            'Cargo.toml',
            f"""[workspace]
resolver = "3"
members = [
{members}
]

[workspace.package]
version = "0.1.0"
edition = "2024"
rust-version = "1.100"
license = "MIT"
repository = "https://example.invalid/repo"
documentation = "https://example.invalid/docs"
readme = "README.md"

[workspace.dependencies]
{aliases}
""",
        )
        for crate in ALL_CRATES:
            self.write(f'crates/{crate}/Cargo.toml', self.manifest_text(crate))
            if crate in check_architecture.LIBRARY_CRATES:
                modules = ''.join(f'pub mod {module};\n' for module in EXPECTED_MODULES.get(crate, []))
                lib = '#![forbid(unsafe_code)]\n#![warn(missing_docs)]\n\n//! Fixture library.\n\n' + modules
            else:
                lib = '//! Fixture adapter.\n'
            self.write(f'crates/{crate}/src/lib.rs', lib)

    def validate(self) -> list[str]:
        return check_architecture.validate(self.root)

    def test_fixture_and_repository_are_clean(self):
        self.assertEqual(self.validate(), [])
        self.assertEqual(check_architecture.validate(check_architecture.ROOT), [])

    def test_unexpected_public_module_is_rejected(self):
        lib = self.root / 'crates/mqtt-codec/src/lib.rs'
        lib.write_text(lib.read_text(encoding='utf-8') + '\npub mod leak;\n', encoding='utf-8')
        errors = self.validate()
        self.assertTrue(any('unexpected public module `leak`' in e for e in errors), errors)

    def test_missing_expected_public_module_is_rejected(self):
        lib = self.root / 'crates/mqtt-proto/src/lib.rs'
        lib.write_text(lib.read_text(encoding='utf-8').replace('pub mod error;\n', ''), encoding='utf-8')
        errors = self.validate()
        self.assertTrue(any('missing public module `error`' in e for e in errors), errors)

    def test_reverse_library_dependency_is_rejected(self):
        path = self.root / 'crates/mqtt-proto/Cargo.toml'
        path.write_text(
            path.read_text(encoding='utf-8').replace(
                '[dependencies]\n', '[dependencies]\nmqtt-broker = { workspace = true }\n'
            ),
            encoding='utf-8',
        )
        errors = self.validate()
        self.assertTrue(any('dependency direction violation' in e for e in errors), errors)

    def test_dependency_cycle_is_rejected(self):
        path = self.root / 'crates/mqtt-proto/Cargo.toml'
        path.write_text(
            path.read_text(encoding='utf-8').replace(
                '[dependencies]\n', '[dependencies]\nmqtt-codec = { workspace = true }\n'
            ),
            encoding='utf-8',
        )
        errors = self.validate()
        self.assertTrue(any('dependency cycle' in e for e in errors), errors)

    def test_forbidden_library_dependency_is_rejected(self):
        path = self.root / 'crates/mqtt-client/Cargo.toml'
        path.write_text(
            path.read_text(encoding='utf-8').replace('[dependencies]\n', '[dependencies]\nanyhow = "1"\n'),
            encoding='utf-8',
        )
        errors = self.validate()
        self.assertTrue(any('forbidden library dependency `anyhow`' in e for e in errors), errors)

    def test_missing_unsafe_and_missing_docs_attributes_are_rejected(self):
        proto = self.root / 'crates/mqtt-proto/src/lib.rs'
        proto.write_text(proto.read_text(encoding='utf-8').replace('#![forbid(unsafe_code)]\n', ''), encoding='utf-8')
        i18n = self.root / 'crates/mqtt-i18n/src/lib.rs'
        i18n.write_text(i18n.read_text(encoding='utf-8').replace('#![warn(missing_docs)]\n', ''), encoding='utf-8')
        errors = self.validate()
        self.assertTrue(any('missing #![forbid(unsafe_code)]' in e for e in errors), errors)
        self.assertTrue(any('missing #![warn(missing_docs)]' in e for e in errors), errors)

    def test_readme_inheritance_requirement_is_enforced(self):
        path = self.root / 'crates/mqtt-i18n/Cargo.toml'
        path.write_text(
            path.read_text(encoding='utf-8').replace('readme.workspace = true', 'readme = "README.md"'),
            encoding='utf-8',
        )
        errors = self.validate()
        self.assertTrue(any('readme.workspace = true' in e for e in errors), errors)

    def test_missing_manifest_metadata_is_rejected(self):
        path = self.root / 'crates/mqtt-broker/Cargo.toml'
        text = path.read_text(encoding='utf-8')
        text = text.replace('categories = ["network-programming"]\n', '')
        text = text.replace('keywords = ["mqtt", "fixture"]\n', '')
        path.write_text(text, encoding='utf-8')
        errors = self.validate()
        self.assertTrue(any('package.categories' in e for e in errors), errors)
        self.assertTrue(any('package.keywords' in e for e in errors), errors)


if __name__ == '__main__':
    unittest.main()
