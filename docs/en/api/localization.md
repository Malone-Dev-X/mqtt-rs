---
title: "Localization"
description: "Language selection, localized diagnostics, stable machine interfaces, and translation maintenance for mqtt-rs."
tags:
  - docs
status: new
---

## Localization

English (`en`) is the canonical source language; Simplified Chinese (`zh-CN`) is
a complete supported translation. A bare `zh` means Simplified Chinese. Traditional
Chinese (`zh-TW`, `zh-HK`, `zh-Hant`) is not advertised as a supported translation.

### CLI selection

The precedence is explicit `--lang` → `MQTT_LANG` → standard locale environment →
platform UI language → English. `--lang auto` delegates to discovery. Empty values
are absent. Standard locale discovery uses `LC_ALL`, then `LC_MESSAGES`, then
`LANG`; a `LANGUAGE` preference list is honored within a selected non-C message
locale. C/POSIX/C.UTF-8 select English. Unsupported automatic candidates fall
back to English; unsupported explicit `--lang`/`MQTT_LANG` values are usage errors.

```bash
mqtt --lang en --help
mqtt --lang zh-CN broker --help
mqtt sub --lang en 'sensors/#'
MQTT_LANG=zh-CN mqtt --help
```

Aliases include `en-US`, `en_GB.UTF-8`, `zh_CN.UTF-8`, `zh-Hans`, and `zh-Hans-CN`.
Language resolves once before help/parser errors. Values and payloads resembling
`--lang` remain data; `--` terminates option interpretation.

### Python selection

`Client`, `AsyncClient`, `publish.single`, and `publish.multiple` accept keyword-only
`language="en"`. Defaults are independent of the embedding environment.
`language="auto"` opts into standard environment/platform selection, excluding
CLI-only `MQTT_LANG`. `client.language` is the resolved read-only tag. Existing
positional arguments remain valid; no global locale setter is introduced.

```python
import pyrs_mqtt

english = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", language="en")
chinese = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", language="zh-CN")
assert english.language == "en"
assert chinese.language == "zh-CN"
```

Each client snapshots its language for background commands, callbacks, and logs.
Exception categories, causes, callback signatures, and MQTT values remain stable.
Python/PyO3 conversion errors, arbitrary user exceptions, system/dependency details,
and historical evidence are not translated. Rust domain `Display` stays English.

### Diagnostic presentation boundary

CLI and Python adapters select messages by typed error variant, including nested
codec/session/transport and TLS configuration reasons. Opaque wording never
selects a translation. Original Rust sources remain available for inspection;
dynamic diagnostic values and displayed causes are sanitized separately.
The shared sanitizer redacts URI userinfo, authorization values, and values
associated with password/token/secret/API-key labels, preserving benign context.
This affects diagnostic text only: MQTT topics, payloads, properties, and actual
credentials are unchanged. Authentication/ACL details and enhanced-authentication
callback internals remain generic. Arbitrary user exceptions are not rewritten.

### Stable machine interfaces

Command/flag/configuration names, enum values, topics, payload bytes, IDs, properties,
JSON keys, TOML, benchmark labels/numbers, stdout data, and exit codes 0/1/2/3/4
are invariant. Catalogs are embedded in binaries/wheels; loose files, downloads,
and a system gettext installation are unnecessary.

### Documentation maintenance

`docs/i18n/pages.toml` is the shared navigation/page-pair manifest with content hashes.
Page fingerprints normalize CRLF to LF before hashing so Git checkout conventions
do not invalidate reviewed translations. Historical records retain raw-byte checks.
English lives in `docs/en`, Chinese in `docs/zh-CN`. Review a changed page and its
complete counterpart before updating fingerprints; changing hashes alone is not
translation review. `docs/i18n/api.json` tracks qualified symbols, source-signature
fingerprints, and paired descriptions. Python signatures always come from the
stub; Rust declarations come from their owning definitions. An independent scan
requires paired descriptions for project-owned crate-root declarations and re-exports. See the
[glossary](glossary.md) for consistent terminology.

```bash
uv run --no-project python -m unittest discover -s scripts/docs/tests -v
uv run scripts/docs/api_check.py
uv run scripts/docs/build.py --check
uv run scripts/docs/build.py --strict
uv run scripts/docs/build.py --strict --site-url https://example.org/mqtt/ --output site-subpath
```

Outputs are `site/en` and `site/zh-CN`, with English at the root by default,
page-specific language links, canonical/hreflang metadata, and separate search.
Old unprefixed Chinese URLs/known anchors redirect to Chinese pages. Original
ADRs, archive records, and release evidence are copied unchanged under `records/`
and linked through bilingual wrappers. Search needs an HTTP server; static
counterpart links work without JavaScript or persisted preferences. CDN math
resources retain the site's prior network requirement when uncached.
