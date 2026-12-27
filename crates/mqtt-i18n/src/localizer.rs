use std::sync::{Arc, OnceLock};

use fluent_bundle::{FluentArgs, FluentValue};

use crate::{
    Language,
    bundle::{self, Bundle},
    embedded_catalogs,
};

const DIAGNOSTIC: &str = "An internal localization error occurred.";
static ENGLISH: OnceLock<Option<Arc<Bundle>>> = OnceLock::new();
static CHINESE: OnceLock<Option<Arc<Bundle>>> = OnceLock::new();

/// A named Fluent argument; numbers retain numeric plural-selection behavior.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Value<'a> {
    /// Text argument.
    Text(&'a str),
    /// Integer argument for plural selection.
    Number(i64),
    /// Floating-point argument.
    Decimal(f64),
}

/// An immutable context with no dependence on ambient configuration.
#[derive(Clone)]
pub struct Localizer {
    language: Language,
    selected: Option<Arc<Bundle>>,
    english: Option<Arc<Bundle>>,
}

impl Localizer {
    /// Create a reusable context for the selected language.
    pub fn new(language: Language) -> Self {
        Self {
            language,
            selected: cached(language),
            english: cached(Language::English),
        }
    }

    /// Return this context's snapshotted language.
    pub fn language(&self) -> Language {
        self.language
    }

    /// Format a message without arguments.
    pub fn text(&self, id: &str) -> String {
        self.format(id, &[])
    }

    /// Whether the selected or English catalog defines this message.
    ///
    /// Unlike [`Localizer::text`], this distinguishes a defined message from
    /// the internal-fallback diagnostic.
    pub fn has_message(&self, id: &str) -> bool {
        let args = FluentArgs::new();
        self.selected
            .as_ref()
            .and_then(|bundle| bundle::render(bundle, id, &args))
            .or_else(|| {
                self.english
                    .as_ref()
                    .and_then(|bundle| bundle::render(bundle, id, &args))
            })
            .is_some()
    }

    /// Format a message or attribute, with safe English fallback on failure.
    pub fn format(&self, id: &str, args: &[(&str, Value<'_>)]) -> String {
        let mut fluent_args = FluentArgs::new();
        for (name, value) in args {
            let value = match value {
                Value::Text(value) => FluentValue::from(*value),
                Value::Number(value) => FluentValue::from(*value),
                Value::Decimal(value) if value.is_finite() => FluentValue::from(*value),
                Value::Decimal(_) => return DIAGNOSTIC.into(),
            };
            fluent_args.set(*name, value);
        }
        match self
            .selected
            .as_ref()
            .and_then(|bundle| bundle::render(bundle, id, &fluent_args))
            .or_else(|| {
                self.english
                    .as_ref()
                    .and_then(|bundle| bundle::render(bundle, id, &fluent_args))
            }) {
            Some(value) => value,
            None => DIAGNOSTIC.into(),
        }
    }
}

fn cached(language: Language) -> Option<Arc<Bundle>> {
    let cache = match language {
        Language::English => &ENGLISH,
        Language::SimplifiedChinese => &CHINESE,
    };
    cache
        .get_or_init(|| load(language, embedded_catalogs(language)))
        .clone()
}

fn load(language: Language, resources: &[crate::CatalogResource<'_>]) -> Option<Arc<Bundle>> {
    // Fluent suppresses missing term-parameter errors; check once before caching a bundle.
    crate::validate_catalogs(resources, resources, language).ok()?;
    bundle::build(language, resources).ok().map(Arc::new)
}

#[cfg(test)]
mod tests;
