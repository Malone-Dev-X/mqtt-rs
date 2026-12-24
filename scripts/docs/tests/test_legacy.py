"""Legacy anchors are retained on their actual Chinese counterpart pages."""

import importlib
import inspect
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


class LegacyContracts(unittest.TestCase):
    def test_known_anchors_get_missing_aliases_without_duplicate_ids(self):
        site = importlib.import_module('site_html')
        function = getattr(site, 'preserve_anchors', None)
        self.assertIsNotNone(function, 'legacy anchor preservation is missing')
        text = '<article><h1 id="existing">Title</h1><p>Introduction</p><h2 id="section">Details</h2></article>'
        result = function(text, {'existing': 'existing', 'legacy': 'section'})
        self.assertEqual(result.count('id="existing"'), 1)
        self.assertIn('<span id="legacy"></span><h2 id="section">', result)

    def test_unknown_legacy_destination_cannot_be_hidden_at_the_page_top(self):
        site = importlib.import_module('site_html')
        with self.assertRaisesRegex(ValueError, 'missing'):
            site.preserve_anchors('<article><h1 id="top">Title</h1></article>', {'old': 'missing'})

    def test_redirect_destination_fragments_are_checked(self):
        site = importlib.import_module('site_html')
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'target').mkdir()
            (root / 'target/index.html').write_text('<h2 id="actual">Section</h2>', encoding='utf-8')
            (root / 'index.html').write_text(site.redirect('target/', {'old': 'missing'}), encoding='utf-8')
            self.assertTrue(site.check_links(root, 'https://example.org/'))

    def test_redirect_has_no_javascript_fallback(self):
        site = importlib.import_module('site_html')
        result = site.redirect('../../zh-CN/guides/auth-tls/')
        self.assertIn('http-equiv="refresh"', result)

    def test_root_defaults_to_english_but_old_hash_links_stay_chinese(self):
        site = importlib.import_module('site_html')
        self.assertIn('fragment_target', inspect.signature(site.redirect).parameters)
        result = site.redirect('en/', fragment_target='zh-CN/')
        self.assertIn('location.hash?', result)
        self.assertIn('"zh-CN/"', result)
        self.assertIn('href="en/"', result)

    def test_root_alias_destinations_are_checked_in_chinese(self):
        site = importlib.import_module('site_html')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for language, anchor in [('en', 'english'), ('zh-CN', 'chinese')]:
                (root / language).mkdir()
                (root / language / 'index.html').write_text(f'<h2 id="{anchor}">Section</h2>', encoding='utf-8')
            (root / 'index.html').write_text(
                site.redirect('en/', {'old': 'chinese'}, fragment_target='zh-CN/'), encoding='utf-8'
            )
            self.assertEqual(site.check_links(root, 'https://example.org/'), [])

    def test_historical_staging_labels_original_language_and_preserves_raw_bytes(self):
        stage = importlib.import_module('stage')
        with tempfile.TemporaryDirectory() as tmp:
            root, output = Path(tmp) / 'source', Path(tmp) / 'stage'
            for folder in ('en', 'javascripts', 'adr', 'releases', 'i18n'):
                (root / 'docs' / folder).mkdir(parents=True)
            (root / 'crates/mqtt-py').mkdir(parents=True)
            (root / 'crates/mqtt-py/pyrs_mqtt.pyi').write_text('', encoding='utf-8')
            (root / 'docs/i18n/api.json').write_text('{"python": {}, "rust": []}', encoding='utf-8')
            redirects = {
                'adr/ADR-0017': {'route': 'records/adr/ADR-0017/', 'anchors': {}},
                'guides/releasing': {'route': 'guides/releasing/', 'anchors': {}},
            }
            (root / 'docs/i18n/legacy.json').write_text(json.dumps(redirects), encoding='utf-8')
            original = b'# Historical record\r\n\r\n[Guide](../guides/releasing.md)\r\n'
            (root / 'docs/adr/ADR-0017.md').write_bytes(original)
            stage.prepare(root, output, {'project': {}}, [], 'en', 'https://example.org/')
            self.assertTrue((output / 'docs/records/adr/ADR-0017.md').is_file(), 'historical render source is missing')
            rendered = (output / 'docs/records/adr/ADR-0017.md').read_text(encoding='utf-8')
            self.assertIn('Original Chinese historical record', rendered)
            self.assertIn('[Guide](../../guides/releasing.md)', rendered)
            self.assertEqual((output / 'docs/records/adr/ADR-0017.md.txt').read_bytes(), original)


if __name__ == '__main__':
    unittest.main()
