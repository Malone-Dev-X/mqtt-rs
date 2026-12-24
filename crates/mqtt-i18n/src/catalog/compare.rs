use std::collections::{BTreeMap, BTreeSet};

use super::{
    CatalogError,
    schema::Schema,
    shape::{Selection, Shape},
};
use crate::Language;

pub(super) fn compare(
    reference: &Schema,
    translated: &Schema,
    language: Language,
    errors: &mut Vec<CatalogError>,
) {
    for key in reference.entries.symmetric_difference(&translated.entries) {
        errors.push(CatalogError::new(
            language,
            translated.source(key),
            format!("Identifier parity mismatch: {key}"),
        ));
    }
    let reference_keys: BTreeSet<_> = reference.shapes.keys().collect();
    let translated_keys: BTreeSet<_> = translated.shapes.keys().collect();
    for key in reference_keys.symmetric_difference(&translated_keys) {
        errors.push(CatalogError::new(
            language,
            translated.source(key),
            format!("Value/attribute parity mismatch: {key}"),
        ));
    }
    for key in reference_keys.intersection(&translated_keys) {
        if let (Ok(left), Ok(right)) = (
            reference.effective(key, &mut BTreeSet::new()),
            translated.effective(key, &mut BTreeSet::new()),
        ) {
            if left.variables != right.variables {
                errors.push(CatalogError::new(
                    language,
                    translated.source(key),
                    format!(
                        "{key}: argument mismatch: {:?} versus {:?}",
                        left.variables, right.variables
                    ),
                ));
            }
            if selectors(&left) != selectors(&right) {
                errors.push(CatalogError::new(
                    language,
                    translated.source(key),
                    format!("{key}: incompatible selector branches"),
                ));
            }
        }
    }
}

fn selectors(shape: &Shape) -> BTreeMap<&str, Selection> {
    shape
        .selectors
        .iter()
        .map(|(key, selection)| {
            let mut selection = selection.clone();
            if selection.plural {
                selection.keys.retain(|key| key.starts_with('='));
            }
            (key.as_str(), selection)
        })
        .collect()
}
