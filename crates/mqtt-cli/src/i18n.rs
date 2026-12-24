//! Immutable process presentation context; domain libraries remain locale independent.
mod diagnostic;
pub(crate) mod domain;
mod metadata;
mod selection;
pub(crate) mod tracing;

use clap::{CommandFactory, FromArgMatches};
use mqtt_i18n::{Language, Localizer, Value};
use std::sync::OnceLock;

static LOCALIZER: OnceLock<Localizer> = OnceLock::new();
static QUIET: OnceLock<bool> = OnceLock::new();

pub fn localizer() -> &'static Localizer {
    LOCALIZER.get_or_init(|| Localizer::new(Language::English))
}

pub fn t(id: &str) -> String {
    localizer().text(id)
}
pub fn f(id: &str, args: &[(&str, Value<'_>)]) -> String {
    localizer().format(id, args)
}
pub fn detail(id: &str, value: &str) -> String {
    let sanitized = mqtt_i18n::sanitize_diagnostic(value);
    f(id, &[("detail", Value::Text(&sanitized))])
}
pub fn status(message: &str) {
    if !quiet() {
        eprintln!("{message}");
    }
}

pub(crate) fn quiet() -> bool {
    QUIET.get().copied().unwrap_or(false)
}

pub fn command() -> clap::Command {
    let mut cmd = crate::Cli::command();
    cmd.build();
    metadata::localize(cmd, localizer(), "mqtt")
}

pub fn parse() -> Result<crate::Cli, u8> {
    let args: Vec<_> = std::env::args_os().collect();
    let mut grammar = crate::Cli::command();
    grammar.build();
    let (explicit, path) = selection::discover(&grammar, &args);
    let mut inputs = mqtt_i18n::system_inputs();
    inputs.application = std::env::var("MQTT_LANG").ok();
    inputs.explicit = explicit;
    let resolved = if inputs.explicit.as_deref() == Some("") {
        mqtt_i18n::Language::parse("")
    } else {
        mqtt_i18n::resolve(&inputs)
    };
    let language = match resolved {
        Ok(language) => language,
        Err(_) => {
            let invalid = inputs
                .explicit
                .as_deref()
                .filter(|s| *s != "auto")
                .or(inputs.application.as_deref())
                .unwrap_or("");
            let mut automatic = inputs.clone();
            automatic.explicit = None;
            automatic.application = None;
            let language = mqtt_i18n::resolve(&automatic).unwrap_or(Language::English);
            let l = Localizer::new(language);
            eprintln!(
                "{} {}",
                l.text("cli-error-label"),
                l.format("cli-invalid-language", &[("detail", Value::Text(invalid))])
            );
            return Err(2);
        }
    };
    let _ = LOCALIZER.set(Localizer::new(language));
    let mut cmd = command();
    let mut current = &cmd;
    for name in &path {
        if let Some(next) = current.find_subcommand(name) {
            current = next;
        }
    }
    let display_path = std::iter::once("mqtt")
        .chain(path.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ");
    let usage = metadata::usage(current, localizer(), &display_path);
    match cmd.try_get_matches_from_mut(args) {
        Ok(matches) => {
            let cli =
                crate::Cli::from_arg_matches(&matches).map_err(|e| diagnostic::emit(&e, &usage))?;
            let _ = QUIET.set(cli.quiet);
            Ok(cli)
        }
        Err(e) => Err(diagnostic::emit(&e, &usage)),
    }
}
