//! Safe display objects keep raw domain sources out of the terminal renderer.
use std::error::Error;
use std::io::Write;

use super::CliError;
use crate::i18n::domain;

#[derive(Debug, thiserror::Error, miette::Diagnostic)]
#[error("{message}")]
#[diagnostic(code(mqtt::cli))]
pub(crate) struct CliDiagnostic {
    message: String,
    #[source]
    source: Option<DiagnosticCause>,
    #[help]
    help: Option<String>,
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct DiagnosticCause {
    message: String,
    #[source]
    source: Option<Box<DiagnosticCause>>,
}

impl CliError {
    pub(crate) fn diagnostic(&self) -> CliDiagnostic {
        let message = self.to_string();
        let mut messages = Vec::new();
        let mut previous = message.as_str();
        let mut source = self.source();
        while let Some(error) = source {
            let rendered = domain::cause(error);
            if rendered != previous {
                messages.push(rendered);
                previous = messages.last().map_or(message.as_str(), String::as_str);
            }
            if domain::hide_sources(error) {
                break;
            }
            source = error.source();
        }
        let mut source = None;
        for message in messages.into_iter().rev() {
            source = Some(Box::new(DiagnosticCause { message, source }));
        }
        CliDiagnostic {
            message,
            source: source.map(|source| *source),
            help: (self.exit_code() == crate::exit::CONNECT && !crate::i18n::quiet())
                .then(|| crate::i18n::t("cli-connect-hint")),
        }
    }

    /// Render one terminal diagnostic independently of runtime log filtering.
    pub(crate) fn report(&self) -> u8 {
        let _ = writeln!(
            std::io::stderr().lock(),
            "{:?}",
            miette::Report::new(self.diagnostic())
        );
        self.exit_code()
    }
}
