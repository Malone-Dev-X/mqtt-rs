//! Payload sources and property validation precede transport connection.

use std::io::IsTerminal;

use mqtt_proto::properties::{Properties, Property, UserProperty};

use super::PubArgs;
use crate::error::CliError;
use crate::format::{Format, decode_payload};

/// Read raw bytes from stdin/files or decode inline/interactive input.
pub(super) fn read_payload(args: &PubArgs, fmt: &Format, quiet: bool) -> Result<Vec<u8>, CliError> {
    if args.stdin {
        let mut s = Vec::new();
        std::io::Read::read_to_end(&mut std::io::stdin(), &mut s)
            .map_err(|e| CliError::General(e.to_string()))?;
        return Ok(s);
    }
    if let Some(f) = &args.file {
        return std::fs::read(f).map_err(|e| CliError::General(e.to_string()));
    }
    if let Some(text) = &args.payload {
        return decode_payload(text, fmt);
    }
    // Prompt only on an interactive terminal outside quiet mode.
    // Missing noninteractive input is a usage error, never a blocking read.
    if !quiet && std::io::stdin().is_terminal() {
        let text = dialoguer::Input::<String>::new()
            .with_prompt(crate::i18n::t("cli-payload-prompt"))
            .interact_text()
            .map_err(|e| CliError::General(e.to_string()))?;
        return decode_payload(&text, fmt);
    }
    Err(CliError::Usage(crate::i18n::t("cli-no-payload")))
}

/// Parse repeated --prop K=V values into MQTT user properties.
pub(super) fn build_properties(props: &[String]) -> Result<Properties, CliError> {
    let mut p = Properties::new();
    for kv in props {
        let (k, v) = kv
            .split_once('=')
            .ok_or_else(|| CliError::Usage(crate::i18n::detail("cli-invalid-prop", kv)))?;
        let up = UserProperty::new(k.to_string(), v.to_string()).map_err(CliError::Property)?;
        p.insert(Property::UserProp(up))
            .map_err(CliError::Property)?;
    }
    Ok(p)
}
