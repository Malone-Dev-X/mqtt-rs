//! Translate structured clap context, never an already rendered English diagnostic.
use super::{f, t};
use clap::error::{ContextKind as C, ErrorKind as K};
use mqtt_i18n::Value;

pub fn emit(e: &clap::Error, usage: &str) -> u8 {
    if matches!(e.kind(), K::DisplayHelp | K::DisplayVersion) {
        let _ = e.print();
        return 0;
    }
    let key = match e.kind() {
        K::UnknownArgument => "cli-parser-unknown-argument",
        K::InvalidSubcommand => "cli-parser-unknown-command",
        K::InvalidValue
            if e.get(C::InvalidValue)
                .is_some_and(|v| v.to_string().is_empty()) =>
        {
            "cli-parser-missing-value"
        }
        K::InvalidValue => "cli-parser-invalid-value",
        K::ValueValidation => "cli-parser-validation",
        K::ArgumentConflict => "cli-parser-conflict",
        K::MissingRequiredArgument => "cli-parser-required",
        K::MissingSubcommand => "cli-parser-command-required",
        K::NoEquals => "cli-parser-equals",
        K::TooManyValues => "cli-parser-too-many",
        K::TooFewValues | K::WrongNumberOfValues => "cli-parser-value-count",
        K::InvalidUtf8 => "cli-parser-utf8",
        K::Io | K::Format => "cli-parser-io",
        K::DisplayHelpOnMissingArgumentOrSubcommand => {
            eprintln!(
                "{} {}",
                t("cli-error-label"),
                t("cli-parser-command-required")
            );
            let _ = e.print();
            return 2;
        }
        _ => "cli-parser-generic",
    };
    let get = |kind| e.get(kind).map(ToString::to_string).unwrap_or_default();
    let arg = get(C::InvalidArg);
    let value = get(C::InvalidValue);
    let command = get(C::InvalidSubcommand);
    let prior = get(C::PriorArg);
    let expected = e
        .get(C::ExpectedNumValues)
        .or_else(|| e.get(C::MinValues))
        .map(ToString::to_string)
        .unwrap_or_default();
    let actual = get(C::ActualNumValues);
    let message = f(
        key,
        &[
            ("arg", Value::Text(&arg)),
            ("value", Value::Text(&value)),
            ("command", Value::Text(&command)),
            ("prior", Value::Text(&prior)),
            ("expected", Value::Text(&expected)),
            ("actual", Value::Text(&actual)),
        ],
    );
    eprintln!("{} {message}", t("cli-error-label"));
    for kind in [C::ValidValue, C::ValidSubcommand] {
        if let Some(values) = e.get(kind) {
            eprintln!("{} {values}", t("cli-valid-values-label"));
        }
    }
    for kind in [C::SuggestedArg, C::SuggestedSubcommand, C::SuggestedValue] {
        if let Some(value) = e.get(kind) {
            eprintln!("{} {value}", t("cli-suggestion-label"));
        }
    }
    eprintln!("\n{} {usage}\n", t("cli-usage-label"));
    eprintln!("{}", t("cli-parser-help-hint"));
    2
}
