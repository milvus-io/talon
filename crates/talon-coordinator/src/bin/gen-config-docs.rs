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
use talon_core::{ConfigVar, FUSE_ENV_SCHEMA, WORKER_ENV_SCHEMA};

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
        "Configuration layers in descending precedence: \
**CLI flag** > **environment variable** > **config file (TOML)** > **default**. \
Each entry lists the available inputs and its default. The lock icon marks \
inputs that may carry sensitive values.\n\n",
    );

    section(&mut s, "Coordinator", COORDINATOR_ENV_SCHEMA);
    section(&mut s, "Worker", WORKER_ENV_SCHEMA);
    section(&mut s, "FUSE client", FUSE_ENV_SCHEMA);
    s
}

fn section(s: &mut String, title: &str, schema: &[ConfigVar]) {
    s.push_str(&format!("## {title}\n\n"));
    for v in schema {
        let secret = if v.secret { " 🔒" } else { "" };
        let env_only = v.key == "(env only)";
        let heading = if env_only { v.env } else { v.key };
        s.push_str(&format!("### `{heading}`{secret}\n\n"));
        s.push_str(&format!("{}\n\n", v.help));
        s.push_str(&format!("- **Environment variable:** `{}`\n", v.env));
        match v.default {
            Some(d) => s.push_str(&format!("- **Default:** `{d}`\n")),
            None => s.push_str("- **Default:** none\n"),
        }
        s.push_str(&format!(
            "- **CLI flag:** {}\n",
            if v.cli {
                format!("`--{}`", v.key.replace('_', "-"))
            } else if env_only {
                "not settable via CLI (environment only)".to_string()
            } else {
                "not settable via CLI (config file or environment only)".to_string()
            }
        ));
        s.push('\n');
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn worker_credentials_document_actual_input_sources() {
        let doc = super::render();
        let entry = |key: &str| {
            doc.split_once(&format!("### `{key}`"))
                .unwrap()
                .1
                .split("\n### ")
                .next()
                .unwrap()
        };
        let buckets = entry("buckets");
        assert!(buckets.contains("🔒"));
        assert!(
            buckets.contains("`[[buckets]]` in ordinary TOML or a JSON array in the environment")
        );
        assert!(buckets.contains("Watched TOML accepts `[[buckets]]` entries without credentials"));
        for key in [
            "s3_secret_access_key",
            "gcs_secret_access_key",
            "azure_shared_key",
        ] {
            let secret = entry(key);
            assert!(secret.contains("🔒"));
            assert!(secret.contains("Accepted in ordinary TOML and via the environment"));
            assert!(secret.contains("For watched configuration, supply it through a Secret"));
        }
        for key in ["TALON_WORKER_AZURE_SAS", "TALON_WORKER_GCS_BEARER_TOKEN"] {
            assert!(entry(key).contains("(environment only)"));
        }
        let broker = entry("broker.broker_endpoint");
        assert!(broker.starts_with(" 🔒\n"));
        assert!(broker.contains("`TALON_WORKER_CREDENTIAL_ENDPOINT`"));
        assert!(broker.contains("A watched Worker config can replace an existing URL."));
        assert!(broker.contains("(config file or environment only)"));
    }
}
