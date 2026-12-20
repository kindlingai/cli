//! `kindling --cli-json`: commands and flags, for review.

use clap::{Arg, Command};
use serde_json::{Value, json};

pub(crate) fn render(cmd: &Command) -> String {
    let mut out = serde_json::to_string_pretty(&command(cmd)).unwrap_or_default();
    out.push('\n');
    out
}

fn command(cmd: &Command) -> Value {
    let args: Vec<String> = cmd.get_arguments().map(arg).collect();
    let commands: Vec<Value> = cmd.get_subcommands().map(command).collect();
    json!({ "name": cmd.get_name(), "args": args, "commands": commands })
}

/// One usage-style line, such as `-p, --port (required)`.
fn arg(a: &Arg) -> String {
    let mut out = match (a.get_short(), a.get_long()) {
        (Some(s), Some(l)) => format!("-{s}, --{l}"),
        (Some(s), None) => format!("-{s}"),
        (None, Some(l)) => format!("--{l}"),
        (None, None) => format!("<{}>", a.get_id()),
    };
    if a.is_required_set() {
        out.push_str(" (required)");
    }
    if a.is_hide_set() {
        out.push_str(" (hidden)");
    }
    out
}
