#!/usr/bin/env python3
"""Architecture guard: public module facade, dependency layering, and library standards."""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

LIBRARY_CRATES = (
    'mqtt-proto',
    'mqtt-codec',
    'mqtt-session',
    'mqtt-router',
    'mqtt-transport',
    'mqtt-client',
    'mqtt-broker',
    'mqtt-i18n',
)

EXPECTED_PUBLIC_MODULES = {
    'mqtt-proto': frozenset({'error', 'packet', 'properties', 'reason', 'topic', 'validate'}),
    'mqtt-codec': frozenset(),
    'mqtt-session': frozenset(),
    'mqtt-router': frozenset(),
    'mqtt-transport': frozenset(),
    'mqtt-client': frozenset(),
    'mqtt-broker': frozenset({'ops', 'otlp', 'store', 'store_redb'}),
    'mqtt-i18n': frozenset(),
}

ALLOWED_LIBRARY_DEPENDENCIES = {
    'mqtt-proto': frozenset(),
    'mqtt-i18n': frozenset(),
    'mqtt-codec': frozenset({'mqtt-proto'}),
    'mqtt-session': frozenset({'mqtt-proto'}),
    'mqtt-router': frozenset({'mqtt-proto'}),
    'mqtt-transport': frozenset(),
    'mqtt-client': frozenset({'mqtt-proto', 'mqtt-codec', 'mqtt-session', 'mqtt-transport'}),
    'mqtt-broker': frozenset({'mqtt-proto', 'mqtt-codec', 'mqtt-session', 'mqtt-router', 'mqtt-transport'}),
}

FORBIDDEN_LIBRARY_DEPENDENCIES = frozenset({'anyhow', 'eyre'})
REQUIRED_MANIFEST_FIELDS = (
    'description',
    'license',
    'repository',
    'documentation',
    'readme',
    'rust-version',
    'categories',
    'keywords',
)
PUBLIC_MODULE_RE = re.compile(r'(?m)^\s*pub\s+mod\s+(\w+)\s*;')
FORBID_UNSAFE_RE = re.compile(r'(?m)^#!\[forbid\(unsafe_code\)\]\s*$')
WARN_MISSING_DOCS_RE = re.compile(r'(?m)^#!\[warn\(missing_docs\)\]\s*$')


def _read_manifest(path: Path) -> dict:
    return tomllib.loads(path.read_text(encoding='utf-8'))


def workspace_members(root: Path) -> list[Path]:
    manifest = _read_manifest(root / 'Cargo.toml')
    members = manifest.get('workspace', {}).get('members', [])
    return [root / member for member in members]


def _member_identity(manifest: dict) -> tuple[str, str | None]:
    package = manifest.get('package', {})
    name = package.get('name', '')
    lib_name = manifest.get('lib', {}).get('name')
    return name, lib_name


def _workspace_aliases(root: Path) -> dict[str, str]:
    manifest = _read_manifest(root / 'Cargo.toml')
    aliases: dict[str, str] = {}
    for alias, spec in manifest.get('workspace', {}).get('dependencies', {}).items():
        if isinstance(spec, dict):
            aliases[alias] = spec.get('package', alias)
        else:
            aliases[alias] = alias
    return aliases


def _identities(root: Path, member_dirs: list[Path]) -> tuple[dict[str, str], dict[str, dict]]:
    """Map package/lib names and workspace aliases to crate directory ids."""
    aliases = _workspace_aliases(root)
    names: dict[str, str] = {}
    manifests: dict[str, dict] = {}
    package_to_id: dict[str, str] = {}
    for member in member_dirs:
        manifest = _read_manifest(member / 'Cargo.toml')
        crate_id = member.name
        manifests[crate_id] = manifest
        package, lib_name = _member_identity(manifest)
        names[crate_id] = crate_id
        if package:
            names[package] = crate_id
            package_to_id[package] = crate_id
        if lib_name:
            names[lib_name] = crate_id
    for alias, package in aliases.items():
        target = package_to_id.get(package)
        if target:
            names[alias] = target
    return names, manifests


def dependency_graph(root: Path) -> tuple[dict[str, set[str]], list[str]]:
    """Return internal dependency edges and any non-workspace forbidden dependency errors."""
    members = workspace_members(root)
    names, manifests = _identities(root, members)
    graph: dict[str, set[str]] = {}
    errors: list[str] = []
    for member in members:
        crate_id = member.name
        manifest = manifests[crate_id]
        edges: set[str] = set()
        for key, spec in manifest.get('dependencies', {}).items():
            spec = spec if isinstance(spec, dict) else {}
            package = spec.get('package')
            candidates = [key]
            if isinstance(package, str):
                candidates.append(package)
            target = next((names[candidate] for candidate in candidates if candidate in names), None)
            if target is not None:
                edges.add(target)
                continue
            if crate_id in LIBRARY_CRATES and any(
                candidate in FORBIDDEN_LIBRARY_DEPENDENCIES for candidate in candidates
            ):
                errors.append(f'{crate_id}: forbidden library dependency `{key}` (anyhow/eyre are application-only)')
        graph[crate_id] = edges
    return graph, errors


def check_public_modules(root: Path) -> list[str]:
    errors: list[str] = []
    for crate_id, expected in EXPECTED_PUBLIC_MODULES.items():
        lib = root / 'crates' / crate_id / 'src' / 'lib.rs'
        if not lib.is_file():
            errors.append(f'{crate_id}: missing src/lib.rs')
            continue
        found = set(PUBLIC_MODULE_RE.findall(lib.read_text(encoding='utf-8')))
        for module in sorted(found - expected):
            errors.append(f'{crate_id}: unexpected public module `{module}`')
        for module in sorted(expected - found):
            errors.append(f'{crate_id}: missing public module `{module}`')
    return errors


def check_dependencies(root: Path) -> list[str]:
    graph, errors = dependency_graph(root)
    for crate_id, allowed in ALLOWED_LIBRARY_DEPENDENCIES.items():
        for target in sorted(graph.get(crate_id, set())):
            if target not in allowed:
                errors.append(
                    f'{crate_id}: dependency direction violation on `{target}` '
                    f'(allowed: {", ".join(sorted(allowed)) or "none"})'
                )
    # Detect cycles across all workspace members (adapters included).
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(node: str, stack: list[str]) -> None:
        if node in visited:
            return
        if node in visiting:
            cycle = ' -> '.join(stack[stack.index(node) :] + [node])
            errors.append(f'dependency cycle: {cycle}')
            return
        visiting.add(node)
        for child in sorted(graph.get(node, set())):
            visit(child, stack + [node])
        visiting.remove(node)
        visited.add(node)

    for crate_id in sorted(graph):
        visit(crate_id, [])
    return errors


def check_library_standards(root: Path) -> list[str]:
    errors: list[str] = []
    members = workspace_members(root)
    by_package = {}
    for member in members:
        manifest = _read_manifest(member / 'Cargo.toml')
        package = manifest.get('package', {}).get('name', member.name)
        by_package[member.name] = manifest
        if member.name not in LIBRARY_CRATES:
            continue
        lib = member / 'src' / 'lib.rs'
        if not lib.is_file():
            errors.append(f'{member.name}: missing src/lib.rs')
        else:
            text = lib.read_text(encoding='utf-8')
            if not FORBID_UNSAFE_RE.search(text):
                errors.append(f'{member.name}: missing #![forbid(unsafe_code)]')
            if not WARN_MISSING_DOCS_RE.search(text):
                errors.append(f'{member.name}: missing #![warn(missing_docs)]')
        readme = manifest.get('package', {}).get('readme')
        if readme != {'workspace': True}:
            errors.append(f'{member.name}: manifest must declare readme.workspace = true')
        if not package:
            errors.append(f'{member.name}: missing package name')
    return errors


def _resolved_field(package: dict, workspace_package: dict, field: str):
    value = package.get(field)
    if isinstance(value, dict) and value.get('workspace') is True:
        return workspace_package.get(field)
    return value


def check_manifest_metadata(root: Path) -> list[str]:
    errors: list[str] = []
    workspace_package = _read_manifest(root / 'Cargo.toml').get('workspace', {}).get('package', {})
    for member in workspace_members(root):
        manifest = _read_manifest(member / 'Cargo.toml')
        package = manifest.get('package', {})
        crate_id = member.name
        for field in REQUIRED_MANIFEST_FIELDS:
            value = _resolved_field(package, workspace_package, field)
            if isinstance(value, str):
                value = value.strip()
            if not value:
                errors.append(f'{crate_id}: missing manifest metadata `package.{field}`')
                continue
            if field in ('categories', 'keywords'):
                if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
                    errors.append(f'{crate_id}: manifest `package.{field}` must list non-empty strings')
    return errors


def validate(root: Path = ROOT) -> list[str]:
    root = Path(root)
    errors: list[str] = []
    errors.extend(check_public_modules(root))
    errors.extend(check_dependencies(root))
    errors.extend(check_library_standards(root))
    errors.extend(check_manifest_metadata(root))
    return errors


def main(root: Path = ROOT) -> int:
    errors = validate(root)
    if errors:
        for error in errors:
            print(error)
        print('Architecture guard failed.', file=sys.stderr)
        return 1
    print('Architecture guard: PASS (facade, layering, standards, manifest metadata)')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
