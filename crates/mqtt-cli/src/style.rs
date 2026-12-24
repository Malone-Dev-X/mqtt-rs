//! Terminal capability and color handling using console.
//!
//! Stream and color contracts:
//! - stdout contains data; automatic styling is disabled for pipes/redirection.
//! - Progress, banners, and status use stderr; NO_COLOR or TERM=dumb overrides always.
//! - Styling never changes exit codes or data fields.

use std::cell::Cell;
use std::io::IsTerminal;

use console::Style;

/// Color mode; NO_COLOR and TERM=dumb override explicit settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ColorMode {
    /// Use color only on terminals when permitted by the environment.
    Auto,
    /// Use color unless NO_COLOR or TERM=dumb disables it.
    Always,
    /// Emit plain text.
    Never,
}

thread_local! {
    /// Process color preference; tests and library-like use default to plain text.
    static COLOR_MODE: Cell<ColorMode> = const { Cell::new(ColorMode::Never) };
}

/// Set the color preference once during startup.
pub fn set_mode(m: ColorMode) {
    COLOR_MODE.set(m);
}

/// Determine color use with injectable environment signals for tests.
///
/// NO_COLOR presence or TERM=dumb overrides always; auto also requires a terminal.
pub(crate) fn enabled_with(stream_is_tty: bool, env_disabled: bool) -> bool {
    if env_disabled {
        return false;
    }
    match COLOR_MODE.get() {
        ColorMode::Always => true,
        ColorMode::Never => false,
        ColorMode::Auto => stream_is_tty,
    }
}

/// Check NO_COLOR presence and TERM=dumb.
pub fn auto_disabled_by_env() -> bool {
    let no_color = std::env::var_os("NO_COLOR").is_some();
    let dumb_term = std::env::var("TERM").is_ok_and(|t| t == "dumb");
    no_color || dumb_term
}

/// Check whether stdout is a terminal.
pub fn stdout_is_tty() -> bool {
    std::io::stdout().is_terminal()
}

/// Check whether stderr is a terminal.
pub fn stderr_is_tty() -> bool {
    std::io::stderr().is_terminal()
}

/// Apply console styling when the stream and preference permit it.
/// force_styling bypasses console's separate global switch after our checks.
fn wrap(style: Style, text: &str, stream_is_tty: bool) -> String {
    wrap_with(style, text, stream_is_tty, auto_disabled_by_env())
}

/// Apply styling with an injected environment restriction for tests.
fn wrap_with(style: Style, text: &str, stream_is_tty: bool, env_disabled: bool) -> String {
    if enabled_with(stream_is_tty, env_disabled) {
        style.force_styling(true).apply_to(text).to_string()
    } else {
        text.to_string()
    }
}

/// Style invariant QoS labels on stdout: dim QoS 0, green QoS 1, yellow QoS 2.
pub fn color_qos_label(text: &str) -> String {
    let style = match text {
        "qos:0" => Style::new().dim(),
        "qos:1" => Style::new().green(),
        _ => Style::new().yellow(),
    };
    wrap(style, text, stdout_is_tty())
}

/// Style the retained-message marker in yellow on stdout.
pub fn color_retain(text: &str) -> String {
    wrap(Style::new().yellow(), text, stdout_is_tty())
}

/// Bold a received topic on stdout.
pub fn color_topic(text: &str) -> String {
    wrap(Style::new().bold(), text, stdout_is_tty())
}

/// Yellow warning text for stderr.
pub fn warning_style(text: &str) -> String {
    wrap(Style::new().yellow(), text, stderr_is_tty())
}

/// Cyan information text for stderr.
pub fn info_style(text: &str) -> String {
    wrap(Style::new().cyan(), text, stderr_is_tty())
}

/// Green success text for stderr.
pub fn success_style(text: &str) -> String {
    wrap(Style::new().green(), text, stderr_is_tty())
}

/// Green successful benchmark values on stdout when color is enabled.
pub fn success_stdout(text: &str) -> String {
    wrap(Style::new().green(), text, stdout_is_tty())
}

/// Bold red out-of-target benchmark values on stdout when color is enabled.
pub fn error_stdout(text: &str) -> String {
    wrap(Style::new().bold().red(), text, stdout_is_tty())
}

/// Broker startup banner with a bold title and styled listener markers.
pub fn broker_banner(listeners: &[String]) -> String {
    let mut s = wrap(
        Style::new().bold().cyan(),
        &crate::i18n::t("cli-broker-banner"),
        stderr_is_tty(),
    );
    s.push('\n');
    for l in listeners {
        s.push_str(&format!("  {} {l}\n", info_style("●")));
    }
    s
}

#[cfg(test)]
mod tests;
