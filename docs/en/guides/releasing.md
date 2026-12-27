---
title: "Release Preparation"
description: "Prepare versions, packaging, isolated installs, checksums, signatures, and pre-upload checks for mqtt-rs releases."
tags:
  - docs
status: new
---

## Release Preparation

`0.1.0` is the first local release candidate. This guide covers Python wheels,
sdists, and CLI artifacts; Rust crates are not being published yet. Confirm the
remote repository and account permissions before creating a public tag or uploading
to PyPI/crates.io. See the [historical validation wrapper](../history/releases.md)
for the unchanged 0.1.0 evidence.

The Rust library crates are consumed as workspace path dependencies or Git
dependencies (`git = "https://github.com/Malone-Dev-X/mqtt-rs"`), not from crates.io.
This flow does not publish crates, bump Rust versions, or create tags/Releases. The
supported crate-root facade, retained advanced modules, `#[non_exhaustive]` enum
policy, and pre-1.0 migration rules are documented under
[Rust API library facades and compatibility](../api/rust.md#library-facades).

### Versions and license

- The root `Cargo.toml` `workspace.package.version` is the Rust version source.
- Python `project.dynamic = ["version"]` derives its version from Cargo.
- Internal workspace dependencies specify both `version` and `path`; update version requirements together.
- `LICENSE` is MIT. Each crate includes an identical distributable copy.
- Update root `CHANGELOG.md` with behavior, compatibility, and unverified conditions.

The public repository is
[Malone-Dev-X/mqtt-rs](https://github.com/Malone-Dev-X/mqtt-rs); Rust crates and
the Python package use that repository URL and the documentation site at
[malone-dev-x.github.io/mqtt-rs](https://malone-dev-x.github.io/mqtt-rs/).

### Repeatable local packaging

The packager builds and validates locally only: it does not upload to PyPI or
crates.io, create tags, or create GitHub Releases. The output directory must be
missing or empty. Before delivery it validates the manifest, SHA-256 hashes,
crate/sdist/wheel metadata, and CLI archive contents. CLI output is a host ZIP/TAR;
system installers are not produced by this pipeline.

On Windows PowerShell, build the Rust crates, Python sdist, host CLI archive, and
ordinary plus free-threaded ABI wheels:

```powershell
uv python install 3.9 3.15t
python scripts/package_release.py build `
    --output target/release-dist `
    --python (uv python find 3.9) `
    --python (uv python find 3.15t)
python scripts/package_release.py verify --output target/release-dist
```

CI splits the same work into shared artifacts, platform artifacts, and final
assembly/verification. The final directory contains `release-manifest.json` and
`SHA256SUMS`; failed builds do not deliver partial output, and non-empty output
directories are never overwritten.

“Repeatable” describes the entry point, artifact contract, and validation flow.
Artifacts built at different times or with different tools, interpreters, or
runners are not guaranteed to be byte-identical. `rust-toolchain.toml` pins Rust;
other tools and interpreters are selected within their declared version ranges.

Every CLI target requires ordinary and free-threaded ABI wheels with matching
platform tags. CI assembly currently requires Linux x86_64 and Windows x86_64;
macOS arm64 is temporarily excluded while GitHub-hosted macOS runners are
unavailable. Repeat `--expected-target` on `assemble` and `verify` to require
the complete intended matrix. Without it, validation covers the CLI targets
already present and cannot infer an omitted platform. For a Windows-only check:

```powershell
python scripts/package_release.py verify --output target/release-dist `
    --expected-target x86_64-pc-windows-msvc
```

### Rust and CLI

Run at the workspace root:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo +1.100.0 check --workspace --all-features --locked
cargo +1.100.0 check -p rs-mqtt-proto -p rs-mqtt-session --no-default-features --locked
cargo build --release --locked -p rs-mqtt-cli
cargo package --workspace --locked
```

`cargo package` unpacks/builds each `.crate` to check independent buildability;
outputs are in `target/package/`. Use `--allow-dirty` only for local uncommitted
candidates. Commit release files and rebuild before upload; a dirty candidate is
not a final artifact. Packaging does not establish crates.io name availability or permissions.

On Windows, mqtt-py Rust tests need an explicit interpreter and its DLL directory:

```powershell
$env:PYO3_PYTHON = (Resolve-Path '.venv-uv/Scripts/python.exe').Path
$basePythonDir = ((Get-Content '.venv-uv/pyvenv.cfg' |
    Select-String '^home\s*=').Line -replace '^home\s*=\s*', '')
$env:PATH = $basePythonDir + ';' + $env:PATH
cargo test --workspace --all-features --locked
```

The CLI is `target/release/mqtt.exe` (Windows) or `target/release/mqtt` (Unix).
The repeatable packager probes `--version` and `--help`, then archives the binary,
README, license, and changelog using the version and Rust target.
Unix archives store `mqtt` with mode `0755` and documentation with mode `0644`.
Validation rejects nonexecutable Unix binaries and links, directories, or other
nonregular CLI archive entries.

### Python wheels and sdist

Ordinary stable-ABI wheels start at Python 3.9; free-threaded stable-ABI wheels are
built separately with Python 3.15t. One platform's two ABI builds do not establish
a complete cross-platform release matrix.

The `build` command above uses the two interpreters found by `uv python find` to
build each ABI wheel and creates the sdist using the Cargo-derived version.
Before a wheel build, workspace-only lock entries are pruned offline in a
temporary sdist copy, then `maturin build --locked` enforces that lockfile.
The original sdist and repository lockfile are unchanged. Shared sdist validation
and extraction checks reject absolute paths, Windows drive paths, links, and
duplicate archive members.

Windows wheel tags should contain `cp39-abi3-win_amd64` and
`cp315-abi3.abi3t-win_amd64`; the sdist is `pyrs_mqtt-0.1.0.tar.gz`.

Inspect metadata and contents:

- `Name: pyrs-mqtt`, `Version: 0.1.0`, `Requires-Python: >=3.9`.
- `License-Expression: MIT`, license text, Markdown long description, and `test` extra.
- Wheels include `__init__.pyi` and `py.typed`; sdist includes local dependencies and `Cargo.lock`.
- No local environments, build products, or uncommitted `scripts/` in distributions.
- Run `uvx twine check --strict` on wheels and sdist.
- Check embedded English/Chinese catalogs from an isolated install, without relying on the checkout.

Install each wheel into a fresh matching environment and install test dependencies:

```powershell
uv pip install --python .venv-release39 `
    target/release-dist/pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl
uv pip install --python .venv-release39 `
    -r crates/mqtt-py/pyproject.toml --extra test
uv run --no-project --python .venv-release39 python -m pytest crates/mqtt-py/tests/
```

Repeat for `.venv-release315t` and its wheel. Run the two local suites sequentially
to avoid contention on test broker `127.0.0.1:18830`. After extension import, verify
`sys._is_gil_enabled()` remains `False` in the free-threaded environment.

Use another isolated environment to install only the sdist and verify it does not
depend on external workspace source. Public network tests default off; opt in with
`MQTT_PUBLIC_TESTS=1` and select URIs with `MQTT_PUBLIC_BROKERS`. Public TCP results
do not verify TLS or WebSocket interoperability.

### Checksums and pre-upload checks

`target/release-dist/` holds local preparation artifacts. The `verify` command
rechecks the manifest and checksums; `SHA256SUMS` covers every release artifact
and `release-manifest.json`, but not itself.

#### Release signing (ed25519)

`package_release.py sign` signs `SHA256SUMS` and `release-manifest.json` with an
ed25519 key and writes a self-describing `<file>.sig` beside each (the JSON embeds the
signing public key). The signed checksum file transitively covers every other artifact.
The signature files live next to the signed file, not inside the strict manifest file set.

- **Trust set** (`scripts/release-trust-set.json`): the trusted public keys (base64), with a
  label per entry. Verification accepts a signature made by **any** trusted key, which is
  how multiple maintainers and key rotation are supported — append a new key before
  retiring an old one. Never commit a private key (`release-signing*.key` is gitignored).
- **Private key** (out-of-band): a base64 ed25519 private key, held by maintainers and passed
  to CI as the `RELEASE_SIGNING_KEY` GitHub Actions secret. Generate a keypair locally with
  `uv run --no-project --with cryptography python -c "from release_sign import keygen; ..."`
  and keep the private half out of the repository.
- **Verify** (`package_release.py verify`) is fail-secure: when a trust set is configured
  (it is committed), it verifies both signatures and fails on a missing or invalid signature.
  With no trust set present, `verify` prints a warning and skips signature checking so a
  local build without a key still runs.

```bash
uv run --no-project --with cryptography python scripts/package_release.py sign \
  --output target/release-dist --private-key /path/to/release-signing.key
uv run --no-project --with cryptography python scripts/package_release.py verify \
  --output target/release-dist
```

Before upload, confirm:

1. Package names, account permissions, remote repository address, and final tag.
2. Release files committed; final artifacts rebuilt and checksums verified.
3. Real remote CI has passed. Local results do not establish coverage/fuzz or Linux/macOS wheel success.
4. Rerun workspace and `no_std` checks on Rust 1.100 and retain the CI MSRV gate.
5. Release notes preserve WebSocket, long-soak, and reference-hardware SLO limitations.
6. `uv run scripts/docs/build.py --strict` builds both documentation languages with current API fingerprints.
