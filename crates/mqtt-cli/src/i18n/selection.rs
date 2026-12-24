//! Early discovery follows clap's command grammar without validating or modifying argv.
use std::ffi::OsString;

pub fn discover(root: &clap::Command, args: &[OsString]) -> (Option<String>, Vec<String>) {
    let mut command = root;
    let mut selected = None;
    let mut scope_selected = false;
    let mut pending: Option<&clap::Arg> = None;
    let mut positional = false;
    let mut path = Vec::new();
    for token in args.iter().skip(1) {
        let text = token.to_string_lossy();
        if let Some(arg) = pending.take() {
            if arg.get_id() == "lang" && !scope_selected {
                selected = Some(text.into_owned());
                scope_selected = true;
            }
            continue;
        }
        if text == "--" {
            break;
        }
        if let Some(long) = text.strip_prefix("--") {
            let (name, value) = long
                .split_once('=')
                .map_or((long, None), |(n, v)| (n, Some(v)));
            if let Some(arg) = command.get_arguments().find(|a| a.get_long() == Some(name))
                && arg.get_action().takes_values()
            {
                if let Some(value) = value {
                    if arg.get_id() == "lang" && !scope_selected {
                        selected = Some(value.into());
                        scope_selected = true;
                    }
                } else {
                    pending = Some(arg);
                }
            }
        } else if text.starts_with('-') && text.len() > 1 {
            let mut shorts = text[1..].chars().peekable();
            while let Some(short) = shorts.next() {
                if let Some(arg) = command
                    .get_arguments()
                    .find(|a| a.get_short() == Some(short))
                    && arg.get_action().takes_values()
                {
                    if shorts.peek().is_none() {
                        pending = Some(arg);
                    }
                    // Remaining characters are this option's attached value.
                    break;
                }
            }
        } else if !positional {
            if let Some(next) = command.find_subcommand(text.as_ref()) {
                path.push(next.get_name().to_owned());
                command = next;
                scope_selected = false;
            } else if text != "help" {
                positional = true;
            }
        }
    }
    (selected, path)
}
