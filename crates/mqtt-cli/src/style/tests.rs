use super::*;

#[test]
fn never_mode_returns_plain_text() {
    set_mode(ColorMode::Never);
    assert_eq!(color_qos_label("qos:1"), "qos:1");
    assert_eq!(warning_style("warning"), "warning");
}

#[test]
fn always_mode_wraps_ansi() {
    set_mode(ColorMode::Always);
    assert!(wrap_with(Style::new().green(), "qos:1", false, false).contains('\u{001b}'));
    assert!(wrap_with(Style::new().yellow(), "x", true, false).contains('\u{001b}'));
    // NO_COLOR or TERM=dumb overrides an explicit always preference.
    assert_eq!(
        wrap_with(Style::new().green(), "qos:1", false, true),
        "qos:1"
    );
    set_mode(ColorMode::Never);
}

#[test]
fn color_mode_default_never_in_lib() {
    // Plain text is safe by default outside the binary entry point.
    set_mode(ColorMode::Never);
    assert!(!banner_is_colored());
}

fn banner_is_colored() -> bool {
    let s = broker_banner(&["mqtt://0.0.0.0:1883".to_string()]);
    s.contains('\u{001b}')
}

/// Inject environment signals without mutating the process environment.

#[test]
fn auto_mode_disabled_by_env_signal() {
    set_mode(ColorMode::Auto);
    // Environment restrictions override terminal detection.
    assert!(!enabled_with(true, true));
    // An unrestricted terminal enables automatic color.
    assert!(enabled_with(true, false));
    // A nonterminal never enables automatic color.
    assert!(!enabled_with(false, false));
    set_mode(ColorMode::Never);
}

#[test]
fn env_signal_wins_over_always() {
    // NO_COLOR/TERM=dumb overrides an explicit always preference.
    set_mode(ColorMode::Always);
    assert!(!enabled_with(true, true));
    // Otherwise always does not require a terminal.
    assert!(enabled_with(false, false));
    set_mode(ColorMode::Never);
}
