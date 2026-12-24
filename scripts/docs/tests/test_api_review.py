"""API translation review fingerprints must detect source/description drift."""

import hashlib
import importlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class ReviewContracts(unittest.TestCase):
    def assert_omitted_export_is_rejected(self, crate, source, modules=None, symbol=None):
        api = importlib.import_module('api_check')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'docs/i18n').mkdir(parents=True)
            (root / 'crates/mqtt-py').mkdir(parents=True)
            (root / 'crates/mqtt-py/pyrs_mqtt.pyi').write_text('', encoding='utf-8')
            (root / 'docs/i18n/api.json').write_text('{"python": {}, "rust": []}', encoding='utf-8')
            library = root / 'crates' / crate
            (library / 'src').mkdir(parents=True)
            (library / 'Cargo.toml').write_text(f'[package]\nname = "{crate}"\n', encoding='utf-8')
            (library / 'src/lib.rs').write_text(source, encoding='utf-8')
            for name, text in (modules or {}).items():
                path = library / 'src' / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text, encoding='utf-8')
            expected = f'missing paired Rust description: {symbol}' if symbol else 'missing paired Rust'
            self.assertTrue(any(expected in message for message in api.validate(root)))

    def test_new_public_broker_error_requires_manifest_entry(self):
        self.assert_omitted_export_is_rejected('mqtt-broker', 'pub enum BrokerError {\n    Closed,\n}\n')

    def test_new_public_localizer_export_requires_manifest_entry(self):
        self.assert_omitted_export_is_rejected('mqtt-i18n', 'pub struct Localizer;\n')

    def test_split_module_reexport_requires_manifest_entry(self):
        self.assert_omitted_export_is_rejected(
            'mqtt-session',
            'mod session;\npub use session::SessionConfig;\n',
            {
                'session.rs': 'mod config;\npub use config::{SessionConfig, SessionRole};\n',
                'session/config.rs': 'pub struct SessionConfig;\npub enum SessionRole { Client }\n',
            },
            'mqtt_session::SessionConfig',
        )

    def test_split_module_alias_requires_manifest_entry(self):
        self.assert_omitted_export_is_rejected(
            'mqtt-broker',
            'mod actor;\npub use actor::PublicConfig;\n',
            {
                'actor.rs': 'mod config;\npub use config::SessionConfig as PublicConfig;\n',
                'actor/config.rs': 'pub struct SessionConfig;\n',
            },
            'mqtt_broker::PublicConfig',
        )

    def test_english_api_description_change_requires_reviewed_chinese(self):
        api = importlib.import_module('api_check')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'docs/i18n').mkdir(parents=True)
            (root / 'crates/mqtt-py').mkdir(parents=True)
            (root / 'crates/mqtt-py/pyrs_mqtt.pyi').write_text('class Client: ...\n', encoding='utf-8')
            record = {
                'en': 'A client.',
                'zh-CN': '客户端。',
                'signature_sha256': hashlib.sha256(b'class Client').hexdigest(),
                'source_sha256': hashlib.sha256(b'Previous description.').hexdigest(),
                'translation_sha256': hashlib.sha256('客户端。'.encode()).hexdigest(),
            }
            (root / 'docs/i18n/api.json').write_text(
                json.dumps({'python': {'pyrs_mqtt.Client': record}, 'rust': []}), encoding='utf-8'
            )
            self.assertTrue(any('description' in message for message in api.validate(root)))

    def test_properties_render_as_properties_not_callable_methods(self):
        api = importlib.import_module('api_python')
        inventory = api.inventory('class Client:\n    @property\n    def language(self) -> str: ...\n')
        self.assertTrue(inventory['pyrs_mqtt.Client.language'].startswith('@property\n'))

    def test_optional_typed_dict_keys_remain_optional_in_generated_signature(self):
        api = importlib.import_module('api_python')
        inventory = api.inventory('class SubscribeOptions(TypedDict, total=False):\n    qos: int\n')
        self.assertEqual(inventory['pyrs_mqtt.SubscribeOptions'], 'class SubscribeOptions(TypedDict, total=False)')

    def test_stub_docstrings_required_for_classes_properties_methods_and_specials(self):
        api = importlib.import_module('api_python')
        text = '''\
class Client:
    """Client."""

    @property
    def language(self) -> str: ...
    def __init__(self) -> None: ...
    def publish(self) -> None: ...
    def _private(self) -> None: ...
'''
        self.assertEqual(
            api.missing_docstrings(text),
            ['pyrs_mqtt.Client.language', 'pyrs_mqtt.Client.__init__', 'pyrs_mqtt.Client.publish'],
        )
        documented = (
            text
            .replace(
                '    def language(self) -> str: ...\n',
                '    def language(self) -> str:\n        """Language."""\n        ...\n',
            )
            .replace(
                '    def __init__(self) -> None: ...\n',
                '    def __init__(self) -> None:\n        """Init."""\n        ...\n',
            )
            .replace(
                '    def publish(self) -> None: ...\n',
                '    def publish(self) -> None:\n        """Publish."""\n        ...\n',
            )
        )
        self.assertEqual(api.missing_docstrings(documented), [])

    def test_missing_stub_docstring_is_reported_by_api_check(self):
        api = importlib.import_module('api_check')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'docs/i18n').mkdir(parents=True)
            (root / 'crates/mqtt-py').mkdir(parents=True)
            (root / 'crates/mqtt-py/pyrs_mqtt.pyi').write_text('class Client: ...\n', encoding='utf-8')
            record = {
                'en': 'A client.',
                'zh-CN': '客户端。',
                'signature_sha256': hashlib.sha256(b'class Client').hexdigest(),
                'source_sha256': hashlib.sha256(b'A client.').hexdigest(),
                'translation_sha256': hashlib.sha256('客户端。'.encode()).hexdigest(),
            }
            (root / 'docs/i18n/api.json').write_text(
                json.dumps({'python': {'pyrs_mqtt.Client': record}, 'rust': []}), encoding='utf-8'
            )
            errors = api.validate(root)
            self.assertIn('missing Python stub docstring: pyrs_mqtt.Client', errors)
            (root / 'crates/mqtt-py/pyrs_mqtt.pyi').write_text('class Client:\n    """A client."""\n', encoding='utf-8')
            self.assertEqual(api.validate(root), [])


if __name__ == '__main__':
    unittest.main()
