//! Reverse contract: every public name in the hand-written stub must exist at
//! runtime, and both `__all__` lists must agree.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeSet;

use pyo3::prelude::*;
use pyo3::types::PyModule;

/// Single authoritative stub, copied to `__init__.pyi` at build time.
const STUB: &str = include_str!("../../pyrs_mqtt.pyi");

/// Top-level public names declared by the stub (`class`, `def`, or annotation).
fn stub_public_names() -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for line in STUB.lines() {
        let line = line.trim_end();
        if let Some(rest) = line
            .strip_prefix("class ")
            .or_else(|| line.strip_prefix("def "))
        {
            let name: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            if !name.is_empty() && !name.starts_with('_') {
                names.insert(name);
            }
            continue;
        }
        if line.starts_with(' ') || line.starts_with('#') {
            continue;
        }
        if let Some((name, _)) = line.split_once(": ")
            && !name.is_empty()
            && name.chars().all(|c| c.is_alphanumeric() || c == '_')
            && !name.starts_with('_')
        {
            names.insert(name.to_owned());
        }
    }
    names
}

fn stub_all() -> Vec<String> {
    STUB.lines()
        .find_map(|line| line.strip_prefix("__all__ = "))
        .map(|list| {
            list.split('\'')
                .skip(1)
                .step_by(2)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn runtime_module(py: Python<'_>) -> Bound<'_, PyModule> {
    let module = PyModule::new(py, "pyrs_mqtt").unwrap();
    crate::pyrs_mqtt(&module).unwrap();
    module
}

#[test]
fn stub_public_names_exist_at_runtime() {
    Python::attach(|py| {
        let module = runtime_module(py);
        let runtime: BTreeSet<String> = module
            .dict()
            .keys()
            .into_iter()
            .map(|key| key.extract::<String>().unwrap())
            .collect();
        let missing: Vec<String> = stub_public_names().difference(&runtime).cloned().collect();

        assert!(
            missing.is_empty(),
            "stub declares names missing at runtime: {missing:?}"
        );
    });
}

#[test]
fn stub_all_matches_runtime_all() {
    Python::attach(|py| {
        let module = runtime_module(py);
        let runtime: Vec<String> = module.getattr("__all__").unwrap().extract().unwrap();

        assert_eq!(runtime, stub_all());
    });
}
