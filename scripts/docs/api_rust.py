"""Read documented Rust declarations directly from their owning source files."""

import re


def declaration(text, name):
    # Rust items begin at a line boundary; no parser dependency is required.
    pattern = rf'(?m)^pub\s+(?:(?:async|unsafe|const)\s+)*(?:struct|enum|trait|type|fn|const)\s+{re.escape(name)}\b'
    match = re.search(pattern, text)
    if not match:
        raise ValueError(f'Rust declaration not found: {name}')
    tail = text[match.start() :]
    lines = tail.splitlines()
    output, depth, opened = [], 0, False
    for line in lines:
        if line.lstrip().startswith(('///', '//!', '//', '#[')):
            continue
        output.append(line)
        depth += line.count('{') - line.count('}')
        opened |= '{' in line
        if (opened and depth == 0) or (not opened and ';' in line):
            break
    result = '\n'.join(output)
    if re.match(r'pub\s+(?:async\s+)?fn\b', result):
        result = result.split('{', 1)[0].rstrip() + ';'
    return result


def variants(decl):
    return re.findall(r'(?m)^    ([A-Z][A-Za-z0-9_]*)\b', decl)


def inventory(root, records):
    result = {}
    for record in records:
        text = (root / record['source']).read_text(encoding='utf-8')
        result[record['id']] = declaration(text, record['name'])
    return result


def render(symbols, records, language):
    output = []
    for record in records:
        name = record['id']
        output.extend([
            f'<a id="{name}"></a>',
            f'### `{name}`',
            '',
            '```rust',
            symbols[name],
            '```',
            '',
            record[language],
            '',
        ])
        for variant, descriptions in record.get('variants', {}).items():
            output.extend([f'- `{variant}`: {descriptions[language]}'])
        output.append('')
    return '\n'.join(output)
