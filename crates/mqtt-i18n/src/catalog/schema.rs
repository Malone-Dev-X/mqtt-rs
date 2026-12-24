use std::collections::{BTreeMap, BTreeSet};

use fluent_bundle::FluentResource;
use fluent_syntax::ast::{Attribute, Entry, Pattern};

use super::{CatalogError, shape::Shape};
use crate::{CatalogResource, Language};

#[derive(Default)]
pub(super) struct Schema {
    pub entries: BTreeSet<String>,
    pub shapes: BTreeMap<String, Shape>,
    pub sources: BTreeMap<String, String>,
}

impl Schema {
    pub fn inspect(
        language: Language,
        inputs: &[CatalogResource<'_>],
        resources: &[FluentResource],
        errors: &mut Vec<CatalogError>,
    ) -> Self {
        let mut schema = Self::default();
        for (input, resource) in inputs.iter().zip(resources) {
            let mut count = 0;
            for entry in resource.entries() {
                match entry {
                    Entry::Message(message) => {
                        schema.entry(
                            message.id.name,
                            message.value.as_ref(),
                            &message.attributes,
                            input.name,
                            language,
                            errors,
                        );
                        count += 1;
                    }
                    Entry::Term(term) => {
                        schema.entry(
                            &format!("-{}", term.id.name),
                            Some(&term.value),
                            &term.attributes,
                            input.name,
                            language,
                            errors,
                        );
                        count += 1;
                    }
                    _ => {}
                }
            }
            if count == 0 {
                errors.push(CatalogError::new(
                    language,
                    input.name,
                    "Resource contains no messages or terms",
                ));
            }
        }
        schema
    }

    fn entry(
        &mut self,
        id: &str,
        value: Option<&Pattern<&str>>,
        attributes: &[Attribute<&str>],
        source: &str,
        language: Language,
        errors: &mut Vec<CatalogError>,
    ) {
        if !self.entries.insert(id.to_owned()) {
            errors.push(CatalogError::new(
                language,
                source,
                format!("Duplicate identifier {id}"),
            ));
        }
        self.sources.insert(id.to_owned(), source.to_owned());
        if let Some(value) = value {
            self.shapes.insert(id.to_owned(), Shape::inspect(value));
        }
        for attribute in attributes {
            let key = format!("{id}.{}", attribute.id.name);
            if self
                .shapes
                .insert(key.clone(), Shape::inspect(&attribute.value))
                .is_some()
            {
                errors.push(CatalogError::new(
                    language,
                    source,
                    format!("Duplicate attribute {key}"),
                ));
            }
            self.sources.insert(key, source.to_owned());
        }
    }

    pub fn effective(&self, id: &str, path: &mut BTreeSet<String>) -> Result<Shape, String> {
        if !path.insert(id.to_owned()) {
            return Err(format!("Cyclic reference involving {id}"));
        }
        if path.len() > 100 {
            return Err(format!("Reference depth exceeds Fluent's limit at {id}"));
        }
        let direct = self
            .shapes
            .get(id)
            .ok_or_else(|| format!("Unknown reference {id}"))?;
        if !direct.functions.is_empty() {
            return Err(format!(
                "{id}: unregistered functions {:?}",
                direct.functions
            ));
        }
        let mut effective = direct.clone();
        for reference in &direct.references {
            let target = self.effective(&reference.target, path)?;
            if reference.target.starts_with('-') {
                let unknown: Vec<_> = reference.bound.difference(&target.variables).collect();
                if !unknown.is_empty() {
                    return Err(format!(
                        "{}: unknown term arguments {unknown:?}",
                        reference.target
                    ));
                }
                let missing: Vec<_> = target.required.difference(&reference.bound).collect();
                if !missing.is_empty() {
                    return Err(format!(
                        "{}: missing required term arguments {missing:?}",
                        reference.target
                    ));
                }
                // Term parameters are local, never supplied through the caller's external arguments.
                effective.merge(&target, &target.variables);
            } else {
                effective.merge(&target, &reference.bound);
            }
        }
        path.remove(id);
        Ok(effective)
    }

    pub fn source(&self, id: &str) -> &str {
        self.sources.get(id).map_or("catalog", String::as_str)
    }
}
