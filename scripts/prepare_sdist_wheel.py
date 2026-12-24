"""Stage typing files for building a wheel from an extracted workspace sdist."""

import argparse
from pathlib import Path

STUB_INCLUDE = '    { path = "__init__.pyi", from = "out-dir", to = "pyrs_mqtt/" },\n'
MARKER_INCLUDE = '    { path = "py.typed", from = "out-dir", to = "pyrs_mqtt/" },\n'


def prepare(root):
    root = Path(root)
    pyproject = root / 'pyproject.toml'
    config = pyproject.read_text(encoding='utf-8')
    if MARKER_INCLUDE not in config:
        if STUB_INCLUDE not in config:
            raise ValueError(f'{pyproject}: expected maturin OUT_DIR stub include')
        config = config.replace(STUB_INCLUDE, STUB_INCLUDE + MARKER_INCLUDE, 1)
        pyproject.write_text(config, encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sdist_root', type=Path)
    args = parser.parse_args()
    prepare(args.sdist_root)


if __name__ == '__main__':
    main()
