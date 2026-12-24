"""Check canonical English comments while preserving multilingual test data."""
from __future__ import annotations

import ast
import io
import re
import tokenize
from pathlib import Path

from .rust import literals

CHINESE = re.compile(r'[\u3400-\u9fff]')


def check_english_comments(root: Path, paths: list[str]):
    """Reject Chinese prose in current source comments and Python docstrings."""
    errors = []
    for name in paths:
        source = (root / name).read_text(encoding='utf-8')
        if name.endswith('.rs'):
            mask, strings = literals(source)
            lines = set()
            for match in CHINESE.finditer(source):
                position = match.start()
                if mask[position] == ' ' and not any(start <= position < end for start, end, _ in strings):
                    lines.add(source.count('\n', 0, position) + 1)
            errors.extend(f'{name}:{line}: untranslated canonical source comment' for line in sorted(lines))
        elif name.endswith(('.py', '.pyi')):
            for token in tokenize.generate_tokens(io.StringIO(source).readline):
                if token.type == tokenize.COMMENT and CHINESE.search(token.string):
                    errors.append(f'{name}:{token.start[0]}: untranslated canonical source comment')
            for node in ast.walk(ast.parse(source, filename=name)):
                if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    value = ast.get_docstring(node, clean=False)
                    if value and CHINESE.search(value):
                        errors.append(f'{name}:{node.body[0].lineno}: untranslated canonical docstring')
    return errors
