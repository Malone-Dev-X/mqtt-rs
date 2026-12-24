"""Prepare the extracted sdist for its workspace-root maturin config."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from prepare_sdist_wheel import prepare


class SdistPreparationTests(unittest.TestCase):
    def test_maps_generated_typing_marker_into_package_for_wheel_build(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'pyproject.toml').write_text(
                '[tool.maturin]\n'
                'include = [\n'
                '    { path = "__init__.pyi", from = "out-dir", to = "pyrs_mqtt/" },\n'
                ']\n'
                'manifest-path = "crates/mqtt-py/Cargo.toml"\n',
                encoding='utf-8',
            )

            prepare(root)
            prepare(root)

            config = (root / 'pyproject.toml').read_text(encoding='utf-8')
            self.assertEqual(config.count('{ path = "py.typed", from = "out-dir", to = "pyrs_mqtt/" }'), 1)
            self.assertFalse((root / 'pyrs_mqtt').exists())


if __name__ == '__main__':
    unittest.main()
