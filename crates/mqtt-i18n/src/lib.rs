//! Shared immutable localization contexts and pure locale resolution.

#![warn(missing_docs)]

mod bundle;
mod catalog;
mod locale;
mod localizer;
mod sanitize;

pub use catalog::{
    CatalogError, CatalogResource, embedded_catalogs, validate_catalogs, validate_embedded_catalogs,
};
pub use locale::{Language, LocaleError, LocaleInputs, resolve, system_inputs};
pub use localizer::{Localizer, Value};
pub use sanitize::sanitize_diagnostic;

#[cfg(test)]
mod tests;
