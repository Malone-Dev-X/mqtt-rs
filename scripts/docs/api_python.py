"""Extract Python signatures from the authoritative stub without executing it."""

import ast
import hashlib


def inventory(text):
    result = {}

    def visit(nodes, prefix):
        for node in nodes:
            if isinstance(node, ast.ClassDef):
                name = f'{prefix}.{node.name}'
                bases = ', '.join(ast.unparse(base) for base in [*node.bases, *node.keywords])
                result[name] = f'class {node.name}' + (f'({bases})' if bases else '')
                visit(node.body, name)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name.startswith('_') and node.name not in {
                    '__init__',
                    '__repr__',
                    '__bytes__',
                    '__enter__',
                    '__exit__',
                    '__aiter__',
                    '__anext__',
                }:
                    continue
                keyword = 'async def' if isinstance(node, ast.AsyncFunctionDef) else 'def'
                signature = f'{keyword} {node.name}({ast.unparse(node.args)})'
                if node.returns:
                    signature += f' -> {ast.unparse(node.returns)}'
                if any(isinstance(d, ast.Name) and d.id == 'property' for d in node.decorator_list):
                    signature = '@property\n' + signature
                result[f'{prefix}.{node.name}'] = signature
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                result[f'{prefix}.{node.target.id}'] = ast.unparse(node)

    visit(ast.parse(text).body, 'pyrs_mqtt')
    return result


def missing_docstrings(text):
    missing = []

    def visit(nodes, prefix):
        for node in nodes:
            if isinstance(node, ast.ClassDef):
                name = f'{prefix}.{node.name}'
                if not ast.get_docstring(node):
                    missing.append(name)
                visit(node.body, name)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name.startswith('_') and node.name not in {
                    '__init__',
                    '__repr__',
                    '__bytes__',
                    '__enter__',
                    '__exit__',
                    '__aiter__',
                    '__anext__',
                }:
                    continue
                name = f'{prefix}.{node.name}'
                if not ast.get_docstring(node):
                    missing.append(name)

    visit(ast.parse(text).body, 'pyrs_mqtt')
    return missing


def missing_descriptions(symbols, descriptions):
    return [
        name
        for name in symbols
        if name not in descriptions
        or any(not descriptions[name].get(language, '').strip() for language in ('en', 'zh-CN'))
    ]


def signature_hash(signature):
    return hashlib.sha256(signature.encode()).hexdigest()


def render(symbols, descriptions, language):
    output = []
    for name, signature in symbols.items():
        output.extend([
            f'<a id="{name}"></a>',
            f'### `{name}`',
            '',
            '```python',
            signature,
            '```',
            '',
            descriptions[name][language],
            '',
        ])
    return '\n'.join(output)
