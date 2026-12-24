"""Contracts for the bilingual documentation pipeline (stdlib unittest)."""

import importlib
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def module(name):
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError:
        return None


class BuildContracts(unittest.TestCase):
    def implementation(self, name):
        result = module(name)
        self.assertIsNotNone(result, f'{name}: bilingual build implementation missing')
        return result

    def test_page_pairs_fail_on_missing_counterpart_and_stale_hash(self):
        manifest = self.implementation('manifest')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'en.md').write_text('# English\n', encoding='utf-8')
            pages = [
                {'id': 'home', 'en': 'en.md', 'zh-CN': 'zh.md', 'source_sha256': 'stale', 'translation_sha256': 'stale'}
            ]
            errors = manifest.validate_pages(root, pages)
            self.assertTrue(any('zh.md' in error for error in errors))
            self.assertTrue(any('source_sha256' in error for error in errors))

    def test_nav_uses_same_paths_and_translated_titles(self):
        manifest = self.implementation('manifest')
        pages = [
            {
                'id': 'home',
                'en': 'docs/en/index.md',
                'zh-CN': 'docs/zh-CN/index.md',
                'title_en': 'Home',
                'title_zh': '首页',
                'section': 'root',
            }
        ]
        self.assertEqual(manifest.navigation(pages, 'en'), [{'Home': 'index.md'}])
        self.assertEqual(manifest.navigation(pages, 'zh-CN'), [{'首页': 'index.md'}])

    def test_page_fingerprint_survives_git_line_ending_conversion(self):
        manifest = self.implementation('manifest')
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'page.md'
            path.write_bytes(b'# A page\n\nContent.\n')
            reviewed = manifest.digest(path)
            path.write_bytes(b'# A page\r\n\r\nContent.\r\n')
            self.assertEqual(manifest.digest(path), reviewed)

    def test_subpath_counterpart_is_exact_and_relative_for_offline(self):
        site = self.implementation('site_html')
        source = '<html lang="zh"><head></head><body><article>正文</article></body></html>'
        result = site.localize(source, 'zh-CN', 'guides/auth-tls.md', 'https://example.org/mqtt/')
        self.assertIn('<html lang="zh-CN">', result)
        self.assertIn('href="https://example.org/mqtt/zh-CN/guides/auth-tls/"', result)
        self.assertIn('hreflang="en" href="https://example.org/mqtt/en/guides/auth-tls/"', result)
        self.assertIn('href="../../../en/guides/auth-tls/"', result)
        self.assertIn('data-search-language="zh-CN"', result)
        self.assertIn('English', result)
        self.assertIn('简体中文', result)

    def test_legacy_redirect_preserves_arbitrary_hash_and_known_alias(self):
        site = self.implementation('site_html')
        result = site.redirect('../../zh-CN/explanation/architecture/', {'old': 'known'})
        self.assertIn('location.hash', result)
        self.assertIn('"old": "known"', result)
        self.assertIn('zh-CN/explanation/architecture/', result)

    def test_python_api_reads_signatures_and_requires_each_description(self):
        api = self.implementation('api_python')
        text = 'class Client:\n    def __init__(self, *, language: str = "en") -> None: ...\n'
        inventory = api.inventory(text)
        self.assertIn('pyrs_mqtt.Client.__init__', inventory)
        self.assertIn('language', inventory['pyrs_mqtt.Client.__init__'])
        self.assertTrue(api.missing_descriptions(inventory, {}))
        changed = api.inventory(text.replace('"en"', '"auto"'))
        self.assertNotEqual(inventory, changed)

    def test_rust_api_extracts_definitions_and_error_variants(self):
        api = self.implementation('api_rust')
        text = 'pub enum Error {\n    Broken { max: u32 },\n    Closed,\n}\n'
        declaration = api.declaration(text, 'Error')
        self.assertIn('max: u32', declaration)
        self.assertEqual(api.variants(declaration), ['Broken', 'Closed'])

    def test_internal_links_validate_fragments_and_subpaths(self):
        site = self.implementation('site_html')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'index.html').write_text('<a href="en/#known">ok</a>', encoding='utf-8')
            (root / 'en').mkdir()
            page = root / 'en/index.html'
            page.write_text('<h1 id="known">Hello</h1>', encoding='utf-8')
            self.assertEqual(site.check_links(root, 'https://example.org/mqtt/'), [])
            page.write_text('<h1 id="other">Hello</h1>', encoding='utf-8')
            self.assertTrue(site.check_links(root, 'https://example.org/mqtt/'))


if __name__ == '__main__':
    unittest.main()
