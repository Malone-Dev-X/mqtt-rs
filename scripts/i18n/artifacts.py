"""Validate localization catalogs in packaged and installed artifacts."""

import tarfile
import zipfile
from pathlib import Path

LANGUAGES = ('en', 'zh-CN')
CATALOG_NAMES = ('common', 'cli', 'python')
TYPING_FILES = ('pyrs_mqtt/__init__.pyi', 'pyrs_mqtt/py.typed')


def load_resources(root: Path) -> dict[str, bytes]:
    """Load the six canonical localization catalogs from a source tree."""
    catalog_root = root / 'crates/mqtt-i18n'
    resources = {
        f'locales/{language}/{name}.ftl': (catalog_root / f'locales/{language}/{name}.ftl').read_bytes()
        for language in LANGUAGES
        for name in CATALOG_NAMES
    }
    if any(not content.strip() for content in resources.values()):
        raise ValueError('source catalogs must not be empty')
    return resources


def verify_archive(path: Path, resources: dict[str, bytes], sdist: bool = False) -> None:
    """Verify catalogs and required build files in a Cargo archive."""
    prefix = 'crates/mqtt-i18n/' if sdist else ''
    with tarfile.open(path) as archive:
        files = {entry.name.partition('/')[2]: entry for entry in archive.getmembers() if entry.isfile()}
        for relative, expected in resources.items():
            name = prefix + relative
            if name not in files:
                raise ValueError(f'{path}: missing {name}')
            with archive.extractfile(files[name]) as source:
                if source.read() != expected:
                    raise ValueError(f'{path}: stale catalog {name}')
        if sdist:
            for name in ('Cargo.toml', 'build.rs'):
                if prefix + name not in files:
                    raise ValueError(f'{path}: missing {prefix}{name}')


def verify_wheel(path: Path, resources: dict[str, bytes]) -> None:
    """Verify embedded catalogs and package-local typing files in a wheel."""
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        native = [name for name in names if name.endswith(('.so', '.pyd'))]
        if len(native) != 1:
            raise ValueError(f'{path}: expected one native extension, found {len(native)}')
        binary = wheel.read(native[0])
        for name, content in resources.items():
            if content not in binary:
                raise ValueError(f'{path}: missing embedded catalog {name}')
        for name in TYPING_FILES:
            count = names.count(name)
            if count != 1:
                raise ValueError(f'{path}: expected one {name}, found {count}')
