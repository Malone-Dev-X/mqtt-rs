//! Localized clap metadata, including defaults and value descriptions.
use clap::{
    Command,
    builder::{PossibleValue, PossibleValuesParser, TypedValueParser},
};
use mqtt_i18n::{Localizer, Value};

pub fn localize(mut cmd: Command, l: &Localizer, path: &str) -> Command {
    let name = cmd.get_name().to_owned();
    let about = l.text(&format!("cli-command-{name}"));
    let template = format!(
        "{{about-with-newline}}\n{} {{usage}}\n\n{{all-args}}{{after-help}}",
        l.text("cli-usage-label")
    );
    cmd = cmd
        .about(about)
        .long_about(None)
        .help_template(template)
        .subcommand_help_heading(l.text("cli-commands-heading"))
        .subcommand_value_name(l.text("cli-command-value"));
    if name == "mqtt" {
        cmd = cmd.after_help(l.text("cli-examples"));
    }
    let usage = usage(&cmd, l, path);
    cmd = cmd.override_usage(usage);
    let ids: Vec<_> = cmd
        .get_arguments()
        .map(|a| a.get_id().as_str().to_owned())
        .collect();
    for id in ids {
        cmd = cmd.mut_arg(&id, |a| {
            let mut help = l.text(&format!("cli-arg-{}", id.replace('_', "-")));
            let defaults: Vec<_> = a
                .get_default_values()
                .iter()
                .map(|v| v.to_string_lossy())
                .collect();
            if !defaults.is_empty() && a.get_action().takes_values() {
                help.push_str(&format!(
                    " {}",
                    l.format(
                        "cli-default-annotation",
                        &[("detail", Value::Text(&defaults.join(", ")))]
                    )
                ));
            }
            let heading = if a.get_long().is_some() || a.get_short().is_some() {
                "cli-options-heading"
            } else {
                "cli-arguments-heading"
            };
            let mut a = a
                .help(help)
                .long_help(None)
                .help_heading(l.text(heading))
                .hide_default_value(true)
                .hide_possible_values(true);
            if let Some(index) = a.get_index() {
                a = a.display_order(index);
            }
            if id == "color" {
                let values = ["auto", "always", "never"]
                    .map(|v| PossibleValue::new(v).help(l.text(&format!("cli-color-{v}"))));
                a = a.value_parser(PossibleValuesParser::new(values).map(|s| match s.as_str() {
                    "always" => crate::style::ColorMode::Always,
                    "never" => crate::style::ColorMode::Never,
                    _ => crate::style::ColorMode::Auto,
                }));
            }
            a
        });
    }
    cmd.mut_subcommands(|sub| {
        let child_path = format!("{path} {}", sub.get_name());
        localize(sub, l, &child_path)
    })
}

pub fn usage(cmd: &Command, l: &Localizer, path: &str) -> String {
    let mut usage = format!("{path} [{}]", l.text("cli-options-value"));
    for arg in cmd
        .get_arguments()
        .filter(|a| a.is_required_set() && a.get_long().is_some())
    {
        if let Some(long) = arg.get_long() {
            usage.push_str(&format!(" --{long}"));
            if arg.get_action().takes_values() {
                usage.push_str(&format!(" <{}>", arg.get_id().as_str().to_uppercase()));
            }
        }
    }
    for arg in cmd.get_positionals() {
        let id = arg.get_id().as_str().to_uppercase();
        let suffix = if arg.get_num_args().is_some_and(|n| n.max_values() > 1) {
            "..."
        } else {
            ""
        };
        if arg.is_required_set() {
            usage.push_str(&format!(" <{id}>{suffix}"));
        } else {
            usage.push_str(&format!(" [{id}]{suffix}"));
        }
    }
    if cmd.has_subcommands() {
        usage.push_str(&format!(" <{}>", l.text("cli-command-value")));
    }
    usage
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn collect_missing(cmd: &Command, l: &Localizer, missing: &mut Vec<String>) {
        for arg in cmd.get_arguments() {
            let id = arg.get_id().as_str().replace('_', "-");
            let key = format!("cli-arg-{id}");
            if !l.has_message(&key) {
                missing.push(key);
            }
        }
        for sub in cmd.get_subcommands() {
            collect_missing(sub, l, missing);
        }
    }

    #[test]
    fn every_clap_argument_has_a_localized_help_entry() {
        let localizer = Localizer::new(mqtt_i18n::Language::English);
        let command = crate::Cli::command();
        let mut missing = Vec::new();

        collect_missing(&command, &localizer, &mut missing);

        assert!(
            missing.is_empty(),
            "clap arguments without cli-arg-* catalog entries: {missing:?}"
        );
    }
}
