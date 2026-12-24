//! Generate shell completion scripts on stdout.

use clap::{Args, ValueEnum};

/// Supported completion shells.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Shell {
    /// Bash
    Bash,
    /// Zsh
    Zsh,
    /// Fish
    Fish,
    /// PowerShell
    Powershell,
}

impl Shell {
    fn as_clap(&self) -> clap_complete::Shell {
        match self {
            Shell::Bash => clap_complete::Shell::Bash,
            Shell::Zsh => clap_complete::Shell::Zsh,
            Shell::Fish => clap_complete::Shell::Fish,
            Shell::Powershell => clap_complete::Shell::PowerShell,
        }
    }
}

/// Completion generation arguments.
#[derive(Debug, Args)]
pub struct CompletionsArgs {
    /// Target shell.
    pub shell: Shell,
}

/// Write a completion script to stdout without stderr metadata.
pub fn run(args: &CompletionsArgs) {
    let mut cmd = crate::i18n::command();
    // clap_complete panics on writer errors; buffer before writing a fallible pipe.
    let mut script = Vec::new();
    clap_complete::generate(args.shell.as_clap(), &mut cmd, "mqtt", &mut script);
    let _ = std::io::Write::write_all(&mut std::io::stdout().lock(), &script);
}
