//! The `options` command: the session configuration options an agent
//! exposes, beyond the model.
//!
//! Each option is listed with its current value and the values it
//! offers — the exact shape the `--option key=value` and
//! `--option-<workflow>` flags of `kid-agentic-coding` expect. Whether
//! the agent honors a value on a session is its answer to
//! `session/set_config_option`.

use std::path::PathBuf;

use kid_agentic_coding_acp::session::{Active, Session};
use kid_agentic_coding_acp::{Client, ConfigOption, Connected, McpServers};

/// The `options` command's flags.
///
/// Empty for now; flags join here as the command grows.
#[derive(Clone, clap::Args)]
pub struct Flags {}

/// Runs the `options` command: opens a probe session on the agent and
/// lists its configuration options.
pub async fn run(client: &Client<Connected>, cwd: PathBuf, _flags: &Flags) -> Result<(), String> {
    let session = client
        .new_session(cwd, McpServers::default(), None)
        .await
        .map_err(|error| format!("the probe session failed: {error}"))?;
    let result = print_options(&session);
    let _ = session.close().await;
    result
}

/// Prints the session's configuration options as a markdown list.
fn print_options(session: &Session<Active>) -> Result<(), String> {
    let options = session.config_options();
    if options.is_empty() {
        return Err(
            "the agent reports no session configuration options: its sessions run without tunable knobs"
                .to_owned(),
        );
    }
    for line in options_list(&options) {
        println!("{line}");
    }
    Ok(())
}

/// Renders the configuration options as markdown list entries: the
/// current value, and the selectable values behind.
fn options_list(options: &[ConfigOption]) -> Vec<String> {
    options
        .iter()
        .map(|option| {
            let values = if option.values.is_empty() {
                String::new()
            } else {
                let names = option
                    .values
                    .iter()
                    .map(|(value, name)| {
                        if value == name {
                            format!("`{value}`")
                        } else {
                            format!("`{value}` ({name})")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(" — one of {names}")
            };
            format!("- `{}`: `{}`{values}", option.name, option.current)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{ConfigOption, options_list};

    #[test]
    fn every_option_is_an_entry_with_its_values() {
        let options = vec![
            ConfigOption {
                id: "reasoning_effort".to_owned(),
                name: "reasoning_effort".to_owned(),
                current: "high".to_owned(),
                values: vec![
                    ("low".to_owned(), "Low".to_owned()),
                    ("high".to_owned(), "High".to_owned()),
                ],
            },
            ConfigOption {
                id: "fast".to_owned(),
                name: "fast".to_owned(),
                current: "false".to_owned(),
                values: vec![
                    ("true".to_owned(), "true".to_owned()),
                    ("false".to_owned(), "false".to_owned()),
                ],
            },
        ];

        assert_eq!(
            options_list(&options),
            vec![
                "- `reasoning_effort`: `high` — one of `low` (Low), `high` (High)",
                "- `fast`: `false` — one of `true`, `false`",
            ]
        );
    }

    #[test]
    fn an_option_without_values_prints_no_values_list() {
        let options = vec![ConfigOption {
            id: "mode".to_owned(),
            name: "mode".to_owned(),
            current: "auto".to_owned(),
            values: Vec::new(),
        }];

        assert_eq!(options_list(&options), vec!["- `mode`: `auto`"]);
    }
}
