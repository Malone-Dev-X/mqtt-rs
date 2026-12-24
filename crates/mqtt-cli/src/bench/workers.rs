use super::BenchArgs;
use crate::error::CliError;
use std::process::{Command, Stdio};

#[derive(Default)]
struct Workers(std::collections::VecDeque<(usize, std::process::Child)>);

impl Drop for Workers {
    fn drop(&mut self) {
        for (_, child) in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Spawn workers and merge their published, delivered, and dropped counters.
pub(super) fn run_multi(args: &BenchArgs, global_uri: &Option<String>) -> Result<(), CliError> {
    let uri = global_uri
        .clone()
        .unwrap_or_else(|| "mqtt://127.0.0.1:1883".to_string());
    let mut children = Workers::default();
    for i in 0..args.processes.max(1) {
        let exe = std::env::current_exe().map_err(|e| {
            CliError::General(crate::i18n::detail("cli-executable-error", &e.to_string()))
        })?;
        let mut c = Command::new(exe);
        c.arg("bench")
            .args(["--lang", crate::i18n::localizer().language().tag()])
            .arg("--processes")
            .arg("1")
            .arg("--worker")
            .arg(i.to_string())
            .args(["--connections", &args.connections.to_string()])
            .args(["--subscribers", &args.subscribers.to_string()])
            .args(["--fanout", &args.fanout.to_string()])
            .args(["--rate", &args.rate.to_string()])
            .args(["--duration", &args.duration.to_string()])
            .args(["--qos", &args.qos.to_string()])
            .args(["--payload-size", &args.payload_size.to_string()])
            .args(["-u", &uri])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .arg("-q");
        // Workers inherit the parent's random-stream setting.
        if args.generate {
            c.arg("--generate");
        }
        children.0.push_back((
            i,
            c.spawn().map_err(|e| {
                CliError::General(crate::i18n::detail("cli-spawn-error", &e.to_string()))
            })?,
        ));
    }

    let mut total_published: u64 = 0;
    let mut total_delivered: u64 = 0;
    let mut total_dropped: u64 = 0;
    while let Some((i, child)) = children.0.pop_front() {
        let out = child.wait_with_output().map_err(|e| {
            CliError::General(crate::i18n::detail("cli-wait-error", &e.to_string()))
        })?;
        let text = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() {
            return Err(CliError::Worker {
                index: i,
                status: out.status,
            });
        }
        // Parse invariant report labels from child stdout.
        let p = parse_u64_line(&text, "published:")?;
        let d = parse_u64_line(&text, "delivered:")?;
        let dr = parse_u64_line(&text, "dropped:")?;
        total_published += p;
        total_delivered += d;
        total_dropped += dr;
        let line = format!("process {i}: published={p} delivered={d} dropped={dr}");
        if !crate::output::emit_line(&line)? {
            return Ok(());
        }
    }
    let lines: Vec<String> = vec![
        "== bench merged (multi-process) ==".into(),
        format!("processes:     {}", args.processes),
        format!("published_total: {total_published}"),
        format!("delivered_total: {total_delivered}"),
        format!("dropped_total:   {total_dropped}"),
    ];
    for l in &lines {
        if !crate::output::emit_line(l)? {
            break;
        }
    }
    Ok(())
}

/// Parse an integer from a report line beginning with the supplied label.
pub(super) fn parse_u64_line(text: &str, key: &str) -> Result<u64, CliError> {
    text.lines()
        .find_map(|l| l.trim_start().strip_prefix(key))
        .and_then(|l| l.split_whitespace().next())
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| CliError::General(crate::i18n::detail("cli-process-error", key)))
}
