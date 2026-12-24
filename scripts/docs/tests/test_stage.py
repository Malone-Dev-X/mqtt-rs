"""Build staging preserves original evidence as static text, not translated pages."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import stage

ROOT = Path(__file__).resolve().parents[3]


class StageContracts(unittest.TestCase):
    def test_historical_asset_bytes_are_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            stage.prepare(ROOT, target, {'project': {}}, [], 'en', 'https://example.org/mqtt/')
            copied = target / 'docs/records/adr/README.md.txt'
            self.assertTrue(copied.is_file(), 'original-language evidence must be a known static asset')
            self.assertEqual(copied.read_bytes(), (ROOT / 'docs/adr/README.md').read_bytes())
            self.assertTrue((target / 'docs/assets/stylesheets/extra.css').is_file())

    def test_historical_links_to_current_language_pages_are_rewritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'docs/i18n').mkdir(parents=True)
            (root / 'docs/releases').mkdir(parents=True)
            redirects = {
                'guides/releasing': {'route': 'guides/releasing/', 'anchors': {}},
                'releases/0.1.0-validation': {'route': 'records/releases/0.1.0-validation/', 'anchors': {}},
            }
            (root / 'docs/i18n/legacy.json').write_text(json.dumps(redirects), encoding='utf-8')
            (root / 'docs/releases/0.1.0-validation.md').write_text(
                '[release guide](../zh-CN/guides/releasing.md)\n', encoding='utf-8'
            )
            docs = root / 'staged-docs'
            docs.mkdir()
            stage.historical_pages(root, docs, 'zh-CN')
            text = (docs / 'records/releases/0.1.0-validation.md').read_text(encoding='utf-8')
            self.assertIn('../../guides/releasing.md', text)


if __name__ == '__main__':
    unittest.main()
