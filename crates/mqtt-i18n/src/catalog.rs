use crate::Language;
use std::collections::BTreeSet;
use std::fmt;

use fluent_bundle::FluentResource;
use fluent_syntax::ast::Entry;

mod compare;
mod render;
mod schema;
mod shape;

/// A named in-memory Fluent resource, suitable for embedding or checking.
#[derive(Clone, Copy, Debug)]
pub struct CatalogResource<'a> {
    /// Embedded resource file name.
    pub name: &'a str,
    /// Fluent source text.
    pub source: &'a str,
}

include!(concat!(env!("OUT_DIR"), "/catalogs.rs"));

/// Return resources embedded at build time, including optional CLI/Python files.
pub fn embedded_catalogs(language: Language) -> &'static [CatalogResource<'static>] {
    match language {
        Language::English => EN,
        Language::SimplifiedChinese => ZH_CN,
    }
}

/// A catalog failure with language, resource, and actionable details.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogError {
    /// Language being validated.
    pub language: Language,
    /// Resource file name or `catalog`.
    pub resource: String,
    /// Human-readable validation failure.
    pub message: String,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} / {}: {}",
            self.language.tag(),
            self.resource,
            self.message
        )
    }
}

impl std::error::Error for CatalogError {}

impl CatalogError {
    fn new(language: Language, resource: &str, message: impl Into<String>) -> Self {
        Self {
            language,
            resource: resource.into(),
            message: message.into(),
        }
    }
}

/// Validate resources against canonical English, including syntax and rendering.
pub fn validate_catalogs(
    english: &[CatalogResource<'_>],
    translated: &[CatalogResource<'_>],
    language: Language,
) -> Result<(), Vec<CatalogError>> {
    let mut errors = Vec::new();
    let reference = validate_one(Language::English, english, &mut errors);
    let translated = validate_one(language, translated, &mut errors);
    if let (Some(reference), Some(translated)) = (reference, translated) {
        compare::compare(&reference, &translated, language, &mut errors);
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Validate all resources embedded into this build.
pub fn validate_embedded_catalogs() -> Result<(), Vec<CatalogError>> {
    validate_catalogs(EN, ZH_CN, Language::SimplifiedChinese)
}

fn validate_one(
    language: Language,
    inputs: &[CatalogResource<'_>],
    errors: &mut Vec<CatalogError>,
) -> Option<schema::Schema> {
    let mut resources = Vec::new();
    for input in inputs {
        match FluentResource::try_new(input.source.to_owned()) {
            Ok(resource) => resources.push(resource),
            Err((_, details)) => errors.push(CatalogError::new(
                language,
                input.name,
                format!("Syntax errors: {details:?}"),
            )),
        }
    }
    if resources.len() != inputs.len() {
        return None;
    }
    if inputs.is_empty() {
        errors.push(CatalogError::new(
            language,
            "catalog",
            "No resources supplied",
        ));
        return None;
    }
    let schema = schema::Schema::inspect(language, inputs, &resources, errors);
    let bundle = match crate::bundle::build(language, inputs) {
        Ok(bundle) => bundle,
        Err(message) => {
            errors.push(CatalogError::new(language, "catalog", message));
            return Some(schema);
        }
    };
    for resource in &resources {
        for entry in resource.entries() {
            let (id, value, attributes) = match entry {
                Entry::Message(message) => (
                    message.id.name.to_owned(),
                    message.value.as_ref(),
                    &message.attributes,
                ),
                Entry::Term(term) => (
                    format!("-{}", term.id.name),
                    Some(&term.value),
                    &term.attributes,
                ),
                _ => continue,
            };
            let patterns =
                value
                    .into_iter()
                    .map(|pattern| (id.clone(), pattern))
                    .chain(attributes.iter().map(|attribute| {
                        (format!("{id}.{}", attribute.id.name), &attribute.value)
                    }));
            for (id, pattern) in patterns {
                let result = schema
                    .effective(&id, &mut BTreeSet::new())
                    .and_then(|shape| render::check(&bundle, pattern, &shape));
                if let Err(message) = result {
                    errors.push(CatalogError::new(
                        language,
                        schema.source(&id),
                        format!("{id}: {message}"),
                    ));
                }
            }
        }
    }
    Some(schema)
}
