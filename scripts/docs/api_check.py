"""Validate paired API descriptions and their source-signature fingerprints."""

import json
from pathlib import Path

import api_python
import api_rust
import api_exports

ROOT = Path(__file__).resolve().parents[2]


def inventories(root=ROOT):
    records = json.loads((root / 'docs/i18n/api.json').read_text(encoding='utf-8'))
    python = api_python.inventory((root / 'crates/mqtt-py/pyrs_mqtt.pyi').read_text(encoding='utf-8'))
    rust = api_rust.inventory(root, records['rust'])
    return records, python, rust


def validate(root=ROOT):
    records, python, rust = inventories(root)
    errors = []
    stub = (root / 'crates/mqtt-py/pyrs_mqtt.pyi').read_text(encoding='utf-8')
    for name in api_python.missing_docstrings(stub):
        errors.append(f'missing Python stub docstring: {name}')
    required = api_exports.inventory(root)
    documented = {record['id'] for record in records['rust']}
    for name in sorted(required.keys() - documented):
        errors.append(f'missing paired Rust description: {name}')
    descriptions = records['python']
    reviewed = list(descriptions.items()) + [(r['id'], r) for r in records['rust']]
    for name, entry in reviewed:
        for language, key in [('en', 'source_sha256'), ('zh-CN', 'translation_sha256')]:
            if entry.get(key) != api_python.signature_hash(entry.get(language, '')):
                errors.append(f'changed API description needs translation review: {name} ({language})')
    for name in api_python.missing_descriptions(python, descriptions):
        errors.append(f'missing paired Python description: {name}')
    for name in descriptions.keys() - python.keys():
        errors.append(f'removed Python symbol: {name}')
    for name in python.keys() & descriptions.keys():
        if descriptions[name]['signature_sha256'] != api_python.signature_hash(python[name]):
            errors.append(f'changed Python signature needs translation review: {name}')
    for record in records['rust']:
        name, signature = record['id'], rust[record['id']]
        for language in ('en', 'zh-CN'):
            if not record.get(language, '').strip():
                errors.append(f'missing Rust {language} description: {name}')
        if record['signature_sha256'] != api_python.signature_hash(signature):
            errors.append(f'changed Rust signature needs translation review: {name}')
        if record.get('error') or (record['name'].endswith('Error') and signature.startswith('pub enum ')):
            expected = set(api_rust.variants(signature))
            if expected != set(record.get('variants', {})):
                errors.append(f'Rust error variant description mismatch: {name}')
            for variant, entry in record.get('variants', {}).items():
                if any(not entry.get(lang, '').strip() for lang in ('en', 'zh-CN')):
                    errors.append(f'missing error variant description: {name}::{variant}')
    return errors


def generated(language, root=ROOT):
    records, python, rust = inventories(root)
    return {
        'PYTHON': api_python.render(python, records['python'], language),
        'RUST': api_rust.render(rust, records['rust'], language),
    }


if __name__ == '__main__':
    errors = validate()
    print('\n'.join(errors) if errors else 'API source/signature/description parity: PASS')
    raise SystemExit(bool(errors))
