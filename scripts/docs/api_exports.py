"""Discover crate-root Rust declarations independently of translated descriptions."""

import re
import tomllib

DECLARATION = re.compile(r'(?m)^pub\s+(?:(?:async|unsafe|const)\s+)*(?:struct|enum|trait|type|fn|const)\s+(\w+)\b')


def imports(expression, prefix=''):
    """Expand Rust's grouped use syntax while retaining exported aliases."""
    parts, start, depth = [], 0, 0
    for index, char in enumerate(expression + ','):
        depth += (char == '{') - (char == '}')
        if char == ',' and depth == 0:
            parts.append(expression[start:index].strip())
            start = index + 1
    for part in parts:
        if '{' in part:
            parent, children = part.split('{', 1)
            yield from imports(children.rsplit('}', 1)[0], prefix + parent)
        elif part:
            path, _, alias = (prefix + part).partition(' as ')
            yield path, alias or path.rsplit('::', 1)[-1]


def resolve(source, components, crate_source, visited=frozenset()):
    """Follow local re-exports through module facades to their declaration."""
    key = (source, tuple(components))
    if key in visited:
        return None
    visited = visited | {key}
    base = source.parent if source.name in ('lib.rs', 'mod.rs') else source.with_suffix('')
    while components[0] in ('crate', 'self'):
        qualifier, *components = components
        if qualifier == 'crate':
            base = crate_source.parent
    if len(components) > 1:
        module = base.joinpath(*components[:-1])
        owner = module.with_suffix('.rs')
        if not owner.is_file():
            owner = module / 'mod.rs'
        return resolve(owner, components[-1:], crate_source, visited) if owner.is_file() else None
    symbol = components[0]
    text = source.read_text(encoding='utf-8')
    if symbol in DECLARATION.findall(text):
        return symbol, source
    for expression in re.findall(r'(?m)^pub use\s+([^;]+);', text):
        for path, alias in imports(expression):
            if alias == symbol:
                declaration = resolve(source, path.split('::'), crate_source, visited)
                if declaration:
                    return declaration
    return None


def inventory(root):
    """Cover project-owned root exports; Python binding internals use the stub inventory."""
    required = {}
    for manifest in sorted((root / 'crates').glob('*/Cargo.toml')):
        config = tomllib.loads(manifest.read_text(encoding='utf-8'))
        name = config.get('lib', {}).get('name', config['package']['name'].replace('-', '_'))
        if name in ('pyrs_mqtt', 'mqtt_py_core'):
            continue
        source = manifest.parent / 'src/lib.rs'
        if not source.is_file():
            continue
        text = source.read_text(encoding='utf-8')
        for symbol in DECLARATION.findall(text):
            required[f'{name}::{symbol}'] = {'name': symbol, 'source': source.relative_to(root).as_posix()}
        for expression in re.findall(r'(?m)^pub use\s+([^;]+);', text):
            for path, alias in imports(expression):
                declaration = resolve(source, path.split('::'), source)
                if declaration:
                    symbol, owner = declaration
                    required[f'{name}::{alias}'] = {'name': symbol, 'source': owner.relative_to(root).as_posix()}
    return required
