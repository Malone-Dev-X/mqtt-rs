"""Behavioral checks for the translation completeness gate."""

import hashlib
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from i18n.catalogs import check_catalogs
from i18n.comments import check_english_comments
from i18n.inventory import check_inventory
from i18n.pages import check_pages


class TranslationGateTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def write(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value, encoding='utf-8', newline='\n')
        return path

    def page_pair(self):
        first = self.write('docs/en/index.md', '# Welcome\n')
        second = self.write('docs/zh-CN/index.md', '# 欢迎\n')
        return {
            'id': 'home',
            'en': first.relative_to(self.root).as_posix(),
            'zh-CN': second.relative_to(self.root).as_posix(),
            'source_sha256': hashlib.sha256(first.read_bytes()).hexdigest(),
            'translation_sha256': hashlib.sha256(second.read_bytes()).hexdigest(),
        }

    def test_complete_page_pair_is_accepted(self):
        self.assertEqual(check_pages(self.root, [self.page_pair()]), [])

    def test_deleted_translation_blocks_delivery(self):
        record = self.page_pair()
        (self.root / record['zh-CN']).unlink()
        self.assertTrue(any('missing zh-CN' in error for error in check_pages(self.root, [record])))

    def test_source_change_requires_translation_review(self):
        record = self.page_pair()
        self.write(record['en'], '# A changed API\n')
        self.assertTrue(any('stale source' in error for error in check_pages(self.root, [record])))

    def test_checkout_line_endings_do_not_invalidate_reviewed_pages(self):
        record = self.page_pair()
        for key in ('en', 'zh-CN'):
            path = self.root / record[key]
            path.write_bytes(path.read_bytes().replace(b'\n', b'\r\n'))
        self.assertEqual(check_pages(self.root, [record]), [])

    def test_same_file_cannot_impersonate_both_languages(self):
        record = self.page_pair()
        record['zh-CN'] = record['en']
        self.assertTrue(any('language path' in error for error in check_pages(self.root, [record])))

    def test_readme_pairs_outside_docs_tree_are_accepted(self):
        records = []
        for identifier, english, chinese in [
            ('readme', 'README.md', 'README.zh-CN.md'),
            ('python-readme', 'crates/mqtt-py/README.md', 'crates/mqtt-py/README.zh-CN.md'),
        ]:
            en = self.write(english, '# English\n')
            zh = self.write(chinese, '# 中文\n')
            records.append({
                'id': identifier,
                'en': english,
                'zh-CN': chinese,
                'source_sha256': hashlib.sha256(en.read_bytes()).hexdigest(),
                'translation_sha256': hashlib.sha256(zh.read_bytes()).hexdigest(),
            })
        self.assertEqual(check_pages(self.root, records), [])

    def test_readme_identifier_cannot_bypass_its_paired_paths(self):
        record = self.page_pair()
        record['id'] = 'readme'
        self.assertTrue(any('invalid en language path' in error for error in check_pages(self.root, [record])))

    def test_new_page_requires_inventory_entry(self):
        record = self.page_pair()
        self.write('docs/en/guide.md', '# New guide\n')
        self.assertTrue(any('unlisted page' in error for error in check_pages(self.root, [record])))

    def test_missing_message_and_empty_translation_are_rejected(self):
        self.write('locales/en/common.ftl', 'hello = Hello\nbye = Goodbye\n')
        self.write('locales/zh-CN/common.ftl', 'hello =\n')
        errors = check_catalogs(self.root / 'locales')
        self.assertTrue(any('missing' in error and 'bye' in error for error in errors))
        self.assertTrue(any('empty' in error and 'hello' in error for error in errors))

    def test_lost_named_argument_is_rejected(self):
        self.write('locales/en/common.ftl', 'hello = Hello { $name }\n')
        self.write('locales/zh-CN/common.ftl', 'hello = 欢迎\n')
        self.assertTrue(any('arguments' in error for error in check_catalogs(self.root / 'locales')))

    def test_plural_categories_can_differ_by_language(self):
        self.write('locales/en/common.ftl', 'count = { $n ->\n [one] One\n *[other] { $n } items\n}\n')
        self.write('locales/zh-CN/common.ftl', 'count = { $n } 项\n')
        self.assertEqual(check_catalogs(self.root / 'locales'), [])

    def test_duplicate_catalog_identifier_is_rejected(self):
        self.write('locales/en/a.ftl', 'hello = Hello\n')
        self.write('locales/en/b.ftl', 'hello = Duplicate\n')
        self.write('locales/zh-CN/a.ftl', 'hello = 欢迎\n')
        self.assertTrue(any('duplicate' in error for error in check_catalogs(self.root / 'locales')))

    def test_unclassified_human_output_is_rejected(self):
        self.write('src/main.rs', 'fn main() { eprintln!("Please retry"); }\n')
        errors = check_inventory(self.root, ['src/main.rs'], [], {'cli-hint'})
        self.assertTrue(any('unclassified' in error and 'Please retry' in error for error in errors))

    def test_catalog_message_is_accepted_without_classification(self):
        self.write('src/main.rs', 'fn main() { eprintln!("{}", text("cli-hint")); }\n')
        self.assertEqual(check_inventory(self.root, ['src/main.rs'], [], {'cli-hint'}), [])

    def test_format_only_rust_escapes_are_not_unclassified_messages(self):
        self.write('src/main.rs', 'fn main() { eprintln!("\\n{} {usage}\\n", usage); }\n')
        self.assertEqual(check_inventory(self.root, ['src/main.rs'], [], set()), [])

    def test_machine_output_requires_explicit_reason(self):
        self.write('src/main.rs', 'fn main() { println!("published: {count}"); }\n')
        record = {
            'path': 'src/main.rs',
            'value': 'published: {count}',
            'kind': 'machine-output',
            'reason': 'Stable benchmark worker interchange field.',
        }
        self.assertEqual(check_inventory(self.root, ['src/main.rs'], [record], set()), [])
        record['kind'] = 'diagnostic'
        self.assertTrue(
            any('classification' in error for error in check_inventory(self.root, ['src/main.rs'], [record], set()))
        )

    def test_comments_cannot_create_false_runtime_messages(self):
        self.write('src/main.rs', '// eprintln!("Untranslated comment");\nfn main() {}\n')
        self.assertEqual(check_inventory(self.root, ['src/main.rs'], [], set()), [])

    def test_chinese_data_is_not_a_source_comment_violation(self):
        self.write('src/main.rs', 'let topic = r#"中文数据 // payload"#; // Preserve user data.\n')
        self.assertEqual(check_english_comments(self.root, ['src/main.rs']), [])

    def test_untranslated_source_comment_is_reported(self):
        self.write('src/main.rs', '// 尚未翻译的说明\nfn main() {}\n')
        self.assertTrue(any('source comment' in error for error in check_english_comments(self.root, ['src/main.rs'])))

    def test_python_data_is_preserved_but_docstrings_require_english(self):
        self.write('src/api.py', 'DATA = "中文载荷"\ndef api():\n    """未翻译的接口说明。"""\n')
        errors = check_english_comments(self.root, ['src/api.py'])
        self.assertEqual(len(errors), 1)
        self.assertIn('docstring', errors[0])


if __name__ == '__main__':
    unittest.main()
