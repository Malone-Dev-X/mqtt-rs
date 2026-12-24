# English and Simplified Chinese localization: local verification

Date: 2026-12-01. Platform: Windows x86_64, MSVC. Source: the uncommitted
`i18n-l10n-followup` working tree based on the pre-public baseline. These artifacts
are local validation outputs, not a clean release candidate. The existing
pre-public candidate and its original checksums remain unchanged.

## Environment and artifacts

- Rust 1.100.0; minimum-version checks use Rust 1.85.0.
- uv 0.13.9; maturin 1.16.0; Zensical 0.1.3.
- Ordinary wheel: CPython 3.9.25, `cp39-abi3-win_amd64`.
- Free-threaded wheel: CPython 3.15.2, `cp315-abi3.abi3t-win_amd64`.
- Separate environments and outputs: `target/i18n-validation/`.
- Cargo catalog package: `target/i18n-validation/cargo/package/rs-mqtt-i18n-0.1.0.crate`.
- Workspace package inventory: 11 crates, including the new `rs-mqtt-i18n`;
  the Python sdist contains its eight required Rust crates.
- Python artifacts: `target/i18n-validation/dist/`; only the two stable-ABI
  wheels named above and the sdist are acceptance artifacts.

Build each ABI with a separate `maturin build` invocation and a single interpreter.
Passing ordinary and free-threaded interpreters together caused maturin to produce
a version-specific `cp39-cp39` wheel; that exploratory output is not accepted as
the ordinary stable-ABI artifact.

## Executed checks

| Check | Local result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings` | Passed, no warnings |
| `cargo test --workspace --all-features --locked` | 277 passed, 0 failed after review fixes |
| `RUSTDOCFLAGS=-D warnings cargo doc --workspace --no-deps --document-private-items --locked` | Passed |
| `cargo +1.85.0 check --workspace --all-features --locked` | Passed |
| `cargo +1.85.0 check -p rs-mqtt-proto -p rs-mqtt-session --no-default-features --locked` | Passed |
| `cargo test --release --locked -p rs-mqtt-cli --tests` | 39 passed, including all three benchmark gates |
| `uv run --no-project --python .venv-uv python scripts/check_i18n.py` | Passed: catalogs, page pairs, fingerprints, and runtime inventory |
| `uv run --no-project --python .venv-uv python -m unittest discover -s scripts/tests` | 25 passed |
| `uv run --no-project --python .venv-uv python -m unittest discover -s scripts/docs/tests` | 20 passed |
| API inventory/signature/description gate | Passed: 128 Rust declarations and 84 Python symbols; independent root-export scan |
| `rumdl check README.md README.zh-CN.md crates/mqtt-py/README.md crates/mqtt-py/README.zh-CN.md docs/en docs/zh-CN docs/i18n` | Passed, 49 files |
| Strict EN/ZH site build at the configured root | Passed, including generated internal links |
| Strict EN/ZH site build at `https://example.invalid/mqtt-rs/` | Passed, including counterpart links and legacy redirects |
| `cargo package -p rs-mqtt-i18n --allow-dirty --locked --target-dir target/i18n-validation/cargo` | Packaged and independently compiled; six catalog resources present |
| Cargo package, sdist, and both wheel catalog-byte checks | Passed; all six embedded or packaged catalogs match source bytes |
| `uvx twine check --strict` on the two accepted wheels and sdist | Passed |
| `cargo deny check licenses advisories` | Passed; existing unmatched `Zlib` allowance warning remains |
| Installed CLI/Python diagnostics outside the checkout | Passed in both languages, with invariant version/configuration/data output |
| Free-threaded extension import | Passed; `sys._is_gil_enabled()` remains `False` |
| Ordinary CPython 3.9.25 installed-wheel full pytest | 180 passed, 13 skipped, 0 failures/errors |
| Free-threaded CPython 3.15.2 installed-wheel full pytest | 180 passed, 13 skipped, 0 failures/errors |
| `uvx --from actionlint-py actionlint .github/workflows/ci.yml` | Passed |
| `git -c core.whitespace=cr-at-eol diff --check` | Passed; retained CRLF endings are treated as line endings |
| Historical files compared with the original checkout | 62 files byte-identical |
| Original candidate checksum manifests | All 15 entries verified; no original artifact replaced |

On Windows, the Rust test command sets `PYO3_PYTHON` to the absolute `.venv-uv`
interpreter path and includes the interpreter's base DLL directory in `PATH`.
Cargo packaging still reports the pre-existing absence of repository/homepage
metadata; no unverified remote URL was added.

A clean Windows documentation environment initially lacked the UTC timezone
database required by the RSS plugin. The build script now declares Zensical
0.1.3 and `tzdata` as uv script dependencies, so `uv run scripts/docs/build.py`
provisions the same prerequisites as CI.

The five new artifact-check tests were observed failing before the checker was
implemented and passing afterward. They cover complete artifacts, a missing
Chinese catalog, a missing sdist build script, a stale packaged catalog, and a
wheel with an omitted embedded catalog.

## Reproduction

Build the CLI and two wheels into the separate validation directory, installing
each wheel only into its matching fresh environment. The release guide documents
the separate interpreter invocations. Verify artifact contents and isolated
diagnostics with:

```bash
uv run scripts/verify_i18n_artifacts.py \
  --crate target/i18n-validation/cargo/package/rs-mqtt-i18n-0.1.0.crate \
  --sdist target/i18n-validation/dist/pyrs_mqtt-0.1.0.tar.gz \
  --wheel target/i18n-validation/dist/pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl \
  --wheel target/i18n-validation/dist/pyrs_mqtt-0.1.0-cp315-abi3.abi3t-win_amd64.whl
uv run scripts/verify_installed_i18n.py \
  --cli target/release/mqtt.exe \
  --python target/i18n-validation/py39/Scripts/python.exe
```

The installed CLI probe copies the executable into a temporary directory; Python
runs with `-I`. Neither probe depends on current-directory imports or loose
catalog files. Repeat the Python probe with `py315t` and `sdist39`.

The sdist rebuild uses an already provisioned Rust toolchain, cached Rust
dependencies, and a fresh Python environment with maturin installed. Both uv and
Cargo network access are disabled during rebuilding:

```bash
CARGO_NET_OFFLINE=true uv pip install \
  --python target/i18n-validation/sdist39 \
  --no-build-isolation --no-cache --offline --no-deps --reinstall \
  target/i18n-validation/dist/pyrs_mqtt-0.1.0.tar.gz
```

This establishes source-package completeness using cached build dependencies;
the sdist does not vendor the Rust dependency registry or the build toolchain.

## CI and remaining verification

The existing CI gate now runs translation validation, both script suites, and
strict bilingual site builds at the root and a URL subpath. A separate matrix
builds and tests ordinary Python 3.9 and free-threaded Python 3.15t on Ubuntu,
macOS, and Windows. Each matrix entry reconstructs its wheel from an sdist and
runs the installed-artifact probes. These are configured checks, not observed
remote CI results.

Linux/macOS execution, real remote CI, coverage/fuzz, long-running soak tests,
and optional public-broker interoperability were not executed locally. No
packages were published, artifacts uploaded, tags created, or commits pushed.
All source changes remain uncommitted in the isolated worktree.

The 13 skips in each Python run comprise 12 optional public-broker tests
(`MQTT_PUBLIC_TESTS=1` is required) and one default-endpoint test because no broker
was running on `127.0.0.1:1883`. Local broker fixtures ran against the rebuilt
release executable on their dedicated ports.

## Independent review and fixes

One independent complete-diff review reported no Critical findings, five Important
findings, and one Minor documentation finding. The Important findings were fixed
in one pass, with reproductions observed failing before the fixes and passing
afterward; no second review was requested.

- CLI language discovery now respects deeper subcommand choices while clap still
  rejects same-scope repetition. Help and runtime regression cases cover both languages.
- Localized tracing preserves the underlying `error` field and retains the original
  message for upstream events without `i18n_id`. Both subprocess and sibling unit
  regressions pass.
- Both page gates share a CRLF-to-LF-normalized content digest. Checkout-conversion
  regressions pass; historical checks still compare raw bytes. Migration changed
  only fingerprints for unchanged pages and explicitly reviewed page updates.
- An independent crate-root export scan detects omitted paired Rust descriptions.
  Missing `BrokerError` and `Localizer` entries were reproduced; 58 missing declarations
  now have paired descriptions and source signatures, including every `BrokerError`
  variant and the localization exports.
- Legacy aliases now precede their real destination headings. Missing destinations
  fail, redirect fragments are checked, and old ADR-0017/release links render their
  original Chinese records with explicit language labels and preserved raw downloads.
  Strict root/subpath link checks and focused browser inspection passed.

The Minor finding was corrected in both API overviews: the helpers are
`pyrs_mqtt.publish.single/multiple`; nonexistent module-level helper exports are
no longer claimed. No review findings remain deferred.

The earlier intermittent retained-clear failure remains unexplained. Inspection
confirmed the Rust empty-payload path removes the stored retained message; isolated
reruns and both full Python suites passed. Retained-message production behavior was
not changed, and these results do not establish the cause of that earlier failure.

## Final local evidence

`target/i18n-validation/` contains the final `final-*.log` command logs and
`final-pytest-py39.xml` / `final-pytest-py315t.xml` reports. `SOURCE-SHA256.json`
records raw bytes for the final nonignored source tree; `SHA256SUMS` identifies
the accepted local CLI, Cargo catalog package, two ABI wheels, and rebuilt sdist.
The exploratory `cp39-cp39` wheel is excluded from that acceptance manifest.

The finalized bilingual sites are `final-site-root/` and `final-site-subpath/`.
The original checkout and its candidate artifacts were read only. All implementation,
test, CI, documentation, and plan updates remain uncommitted on
`i18n-l10n-followup`; the isolated worktree and its local ledger are preserved.
