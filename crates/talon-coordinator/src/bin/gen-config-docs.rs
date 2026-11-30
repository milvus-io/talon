//! Generate the configuration reference Markdown from the config schemas.
//!
//! The `TALON_*` environment variables, their config-file keys, defaults, and
//! descriptions are declared once as `ConfigVar` schema tables in the code that
//! parses them; this binary renders those tables to Markdown so the reference
//! cannot drift. CI regenerates and diffs the committed output (see the
//! `config-docs` job); run `just gen-config-docs` (or this binary) to refresh.
//!
//! Usage:
//!
//! ```text
//! talon-gen-config-docs           # print to stdout
//! talon-gen-config-docs <path>    # write to a file
//! ```

use std::io::Write;

use talon_coordinator::COORDINATOR_ENV_SCHEMA;
use talon_core::{ConfigVar, WorkerConfig, FUSE_ENV_SCHEMA, WORKER_ENV_SCHEMA};

fn main() -> std::io::Result<()> {
    let mut out = String::new();
    out.push_str(&render());
    match std::env::args().nth(1) {
        Some(path) => {
            let mut f = std::fs::File::create(&path)?;
            f.write_all(out.as_bytes())?;
            eprintln!("wrote {path}");
        }
        None => print!("{out}"),
    }
    Ok(())
}

fn render() -> String {
    let mut s = String::new();
    s.push_str("# Configuration reference\n\n");
    s.push_str(
        "> **Generated file — do not edit by hand.** Produced from the `ConfigVar` \
schema tables in the code by `talon-gen-config-docs`; CI fails if it drifts. To \
change it, edit the schema next to the parser and regenerate.\n\n",
    );
    s.push_str(
        "Every setting is resolved from four layers, highest precedence first: \
**CLI flag** > **environment variable** > **config file (TOML)** > **default**. \
Each setting below lists its environment variable, default, and CLI flag (when \
it has one); environment variables always apply. Secrets are read only from the \
environment and are never written to a config file or logged.\n\n",
    );

    section(&mut s, "Coordinator", COORDINATOR_ENV_SCHEMA, None);
    let worker =
        serde_json::to_value(WorkerConfig::default()).expect("worker default configuration");
    section(&mut s, "Worker", WORKER_ENV_SCHEMA, Some(&worker));
    section(&mut s, "FUSE client", FUSE_ENV_SCHEMA, None);
    s
}

fn section(
    s: &mut String,
    title: &str,
    schema: &[ConfigVar],
    defaults: Option<&serde_json::Value>,
) {
    s.push_str(&format!("## {title}\n\n"));
    for v in schema {
        let secret = if v.secret { " 🔒" } else { "" };
        s.push_str(&format!("### `{}`{}\n\n", v.key, secret));
        s.push_str(&format!("{}\n\n", v.help));
        s.push_str(&format!("- **Environment variable:** `{}`\n", v.env));
        let typed_default = defaults
            .and_then(|defaults| defaults.get(v.key))
            .and_then(format_default);
        match v.default.or(typed_default.as_deref()) {
            Some(d) => s.push_str(&format!("- **Default:** `{d}`\n")),
            None => s.push_str("- **Default:** none\n"),
        }
        s.push_str(&format!(
            "- **CLI flag:** {}\n",
            if v.cli {
                format!("`--{}`", v.key.replace('_', "-"))
            } else {
                "not settable via CLI (config file or environment only)".to_string()
            }
        ));
        if v.secret {
            s.push_str("- **Secret:** read only from the environment; never written to a config file or logged\n");
        }
        s.push('\n');
    }
}

fn format_default(value: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    match value {
        Value::Bool(value) => Some(value.to_string()),
        Value::Number(value) => Some(value.to_string()),
        Value::String(value) => Some(value.clone()),
        Value::Array(values) => Some(
            values
                .iter()
                .map(Value::as_str)
                .collect::<Option<Vec<_>>>()?
                .join(":"),
        ),
        _ => None,
    }
}
