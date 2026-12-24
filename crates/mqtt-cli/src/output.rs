//! Data-only stdout output with explicit BrokenPipe handling.

use std::io::Write;

/// A downstream reader may stop early. Other write failures must reach the caller.
pub(crate) fn emit_line(line: &str) -> Result<bool, crate::error::CliError> {
    let mut out = std::io::stdout().lock();
    match writeln!(out, "{line}") {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(false),
        Err(e) => Err(crate::error::CliError::Output(e)),
    }
}
