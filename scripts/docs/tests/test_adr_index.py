"""Every ADR in the authoritative compilation must appear in each index."""

import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
INDEXES = ('docs/adr/index.md', 'docs/en/adr/index.md', 'docs/zh-CN/adr/index.md')


class AdrIndex(unittest.TestCase):
    def test_every_compiled_adr_is_indexed(self):
        compiled = set(re.findall(r'^#{1,3} ADR-(\d{4})', (ROOT / 'docs/adr/README.md').read_text(), re.MULTILINE))
        self.assertGreaterEqual(len(compiled), 18)
        for name in INDEXES:
            with self.subTest(index=name):
                indexed = set(re.findall(r'^\| ADR-(\d{4}) \|', (ROOT / name).read_text(), re.MULTILINE))
                self.assertEqual(compiled - indexed, set(), f'{name} is missing ADRs')
                self.assertEqual(indexed - compiled, set(), f'{name} lists ADRs absent from the compilation')
