//! mqtt-i18n: embedded English and Simplified Chinese localization with pure locale resolution.
//!
//! Catalogs are compiled into the binary and loaded lazily into thread-safe Fluent bundles.
//! [`Language`] parses supported locale aliases, [`resolve`] applies documented precedence from
//! [`LocaleInputs`] without mutating the environment, and [`Localizer`] formats messages with safe
//! English fallback and no dependence on ambient global state.
//!
//! # Entry points
//!
//! - [`Language`], [`LocaleError`], [`LocaleInputs`], [`resolve`], and [`system_inputs`] select a
//!   supported language.
//! - [`Localizer`] formats messages and attributes with [`Localizer::text`],
//!   [`Localizer::has_message`], and [`Localizer::format`] using [`Value`] arguments.
//! - [`CatalogResource`], [`CatalogError`], [`embedded_catalogs`], [`validate_catalogs`], and
//!   [`validate_embedded_catalogs`] inspect or validate catalog resources.
//! - [`sanitize_diagnostic`] strips unsafe control content from diagnostic text before display.
//!
//! All supported items are available from the crate root; no submodules are public. The crate
//! requires the Rust standard library and defines no Cargo feature flags.
//!
//! # Errors and compatibility
//!
//! Missing or malformed messages fall back to English or a fixed diagnostic instead of returning
//! partially formatted placeholders. Public enums are `#[non_exhaustive]`; downstream matches need
//! wildcard arms.
//!
//! # Examples
//!
//! ```
//! use mqtt_i18n::{Language, Localizer, Value};
//!
//! let localizer = Localizer::new(Language::English);
//! assert_eq!(
//!     localizer.format("common-example-named", &[("name", Value::Text("MQTT"))]),
//!     "Hello, MQTT!"
//! );
//! assert_eq!(Language::parse("zh_CN.UTF-8").unwrap().tag(), "zh-CN");
//! ```

#![forbid(unsafe_code)]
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
