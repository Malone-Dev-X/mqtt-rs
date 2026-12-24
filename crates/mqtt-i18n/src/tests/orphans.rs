//! Regression lint: no orphan ftl keys.
//!
//! An ftl key is *orphaned* when it is defined in `locales/{en,zh-CN}` but never
//! referenced by code. A key counts as referenced when its identifier appears in
//! any crate source under `crates/*/src` (as a bare literal like `t("cli-usage-label")`
//! or `i18n_id = "cli-log-backoff"`), or when it belongs to a *constructed* family
//! (`cli-arg-{id}`, `cli-command-{name}`, `cli-color-{v}`) built from clap
//! identifiers and therefore never appearing as a bare literal. This test
//! re-derives the orphan set and asserts it is empty, guarding against re-adding
//! dead localization strings.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Workspace root as seen from this crate's manifest directory.
fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates/mqtt-i18n")
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

/// Directory entries as paths, empty on unreadable/missing directory.
fn list_entries(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .collect()
}

/// Keys defined per language (en is the reference set; zh must match it).
fn defined_keys(root: &Path) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut en = BTreeSet::new();
    let mut zh = BTreeSet::new();
    for (language, keys) in [("en", &mut en), ("zh-CN", &mut zh)] {
        let dir = root.join("crates/mqtt-i18n/locales").join(language);
        for path in list_entries(&dir) {
            if !path.extension().is_some_and(|e| e == "ftl") {
                continue;
            }
            for line in fs::read_to_string(path).unwrap_or_default().lines() {
                let Some((name, _)) = line.split_once(" = ") else {
                    continue;
                };
                let name = name.trim();
                if name
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                {
                    keys.insert(name.to_string());
                }
            }
        }
    }
    (en, zh)
}

/// Which of the given keys appear (as a substring) in any crate source under
/// `crates/*/src`. Conservative: a key that is a substring of longer used text
/// counts as referenced, which only avoids false orphans.
fn keys_referenced_in_sources(root: &Path, keys: &BTreeSet<String>) -> BTreeSet<String> {
    let mut remaining: BTreeSet<String> = keys.clone();
    for crate_path in list_entries(&root.join("crates")) {
        let src = crate_path.join("src");
        if src.is_dir() {
            for file in collect_rs_files(&src) {
                let text = fs::read_to_string(&file).unwrap_or_default();
                remaining.retain(|key| !text.contains(key.as_str()));
            }
        }
    }
    keys.difference(&remaining).cloned().collect()
}

fn collect_rs_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for path in list_entries(dir) {
        if path.is_dir() {
            out.extend(collect_rs_files(&path));
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
    out
}

/// Key families built by string construction from clap identifiers — these never
/// appear as bare literals, so their families are treated as referenced.
const CONSTRUCTED_FAMILIES: &[&str] = &["cli-arg-", "cli-command-", "cli-color-"];
/// Intentionally reserved fallback key (not wired to a call site today).
const RESERVED: &[&str] = &["common-internal-error"];

#[test]
fn no_orphan_ftl_keys_and_locale_parity_holds() {
    let root = workspace_root();
    let (en, zh) = defined_keys(&root);
    assert!(!en.is_empty(), "expected ftl keys under locales/en");
    assert_eq!(
        en, zh,
        "en/zh-CN ftl key sets must have identical identifier parity"
    );

    let defined: BTreeSet<String> = en.union(&zh).cloned().collect();
    let referenced = keys_referenced_in_sources(&root, &defined);
    let orphans: Vec<String> = defined
        .iter()
        .filter(|key| {
            let key = *key;
            let s = key.as_str();
            let constructed = CONSTRUCTED_FAMILIES
                .iter()
                .any(|family| s.starts_with(*family));
            let reserved = RESERVED.contains(&s);
            !referenced.contains(key) && !constructed && !reserved
        })
        .cloned()
        .collect();
    assert!(
        orphans.is_empty(),
        "orphan ftl keys (defined but unreferenced): {orphans:?}"
    );
}
