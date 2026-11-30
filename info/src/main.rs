//! `kid-agentic-coding-info` — inspects an ACP agent from the command
//! line.
//!
//! The main `kid-agentic-coding` binary drives workflows; this one only
//! answers questions about an agent: which models it offers, under
//! which value ids they are selectable. The answers feed the
//! `--model-<workflow>` flags of `kid-agentic-coding`, whose failures
//! would otherwise be the only way to learn an agent's model menu.
//!
//! Every info question lives in its own module — its options and its
//! run — and joins the command line as a subcommand with its own help
//! text. The agent command travels as a global option, so it can be
//! given before or after the subcommand.
//!
//! # Usage
//!
//! ```bash
//! kid-agentic-coding-info --command "opencode acp" models
//! kid-agentic-coding-info models --command "opencode acp"
//! ```

use std::env;
use std::error::Error;
use std::path::PathBuf;

use acp::{AgentCommand, Client};
use clap::Parser;
use tokio::sync::mpsc;

mod models;

mod options;

/// Inspects an ACP agent from the command line.
///
/// The main `kid-agentic-coding` binary drives workflows; this one only
/// answers questions about an agent, one subcommand per question. Every
/// subcommand opens a throwaway session on the agent — the same
/// connection the workflows would use — prints its answer, and leaves
/// nothing behind. The `--command` is global: it may be given before or
/// after the subcommand, and without a subcommand the models are
/// listed.
#[derive(Parser)]
#[command(name = "kid-agentic-coding-info")]
struct Cli {
    /// The command used to start the agent (e.g., "opencode acp").
    ///
    /// Global, so it may be given before or after the subcommand.
    /// Required in practice: the run fails when it is missing — clap
    /// does not allow a global argument to be required.
    #[arg(short, long, global = true)]
    command: Option<String>,

    /// The info to ask the agent for; the models, when omitted.
    #[command(subcommand)]
    topic: Option<Topic>,
}

/// The information an agent can be asked about.
///
/// Every variant forwards to its module: the options the module
/// declares, the run the module implements. A new info command is a
/// new module plus a variant here.
#[derive(Clone, clap::Subcommand)]
enum Topic {
    /// The models the agent offers.
    ///
    /// Each value is listed as the value id the `--model` and
    /// `--model-<workflow>` flags of `kid-agentic-coding` expect, with
    /// its human-readable name beside it; the agent's current model is
    /// marked. The listing is the agent's session menu: what is
    /// selectable here is what a configured model must match.
    Models {
        /// The command's own flags.
        #[command(flatten)]
        flags: models::Flags,
    },
    /// The session configuration options the agent exposes.
    ///
    /// Each option is listed with its current value and the values it
    /// offers — the exact shape the `--option key=value` and
    /// `--option-<workflow>` flags of `kid-agentic-coding` expect. The
    /// key matches the option's id or its name.
    Options {
        /// The command's own flags.
        #[command(flatten)]
        flags: options::Flags,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let raw = cli
        .command
        .as_deref()
        .ok_or("the agent command is required: pass --command, e.g. --command \"opencode acp\"")?;
    let command = AgentCommand::new(raw)?;
    let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));

    let (events_tx, events_rx) = mpsc::channel(32);
    // The events are drained by dropping the receiver: the info run
    // never presents anything.
    drop(events_rx);
    let client = Client::new(command.as_str())
        .connect(events_tx)
        .await
        .map_err(|error| format!("the agent could not be started: {error}"))?;
    let result = match cli.topic.unwrap_or(Topic::Models {
        flags: models::Flags {},
    }) {
        Topic::Models { flags } => models::run(&client, cwd, &flags).await,
        Topic::Options { flags } => options::run(&client, cwd, &flags).await,
    };
    let _ = client.disconnect().await;
    result.map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::{Cli, Topic};

    #[test]
    fn the_command_may_precede_or_follow_the_subcommand() {
        let before = Cli::try_parse_from(["info", "--command", "opencode acp", "models"])
            .expect("the command parses before the subcommand");
        let after = Cli::try_parse_from(["info", "models", "--command", "opencode acp"])
            .expect("the command parses after the subcommand");

        assert_eq!(before.command.as_deref(), Some("opencode acp"));
        assert_eq!(after.command.as_deref(), Some("opencode acp"));
        assert!(matches!(before.topic, Some(Topic::Models { .. })));
        assert!(matches!(after.topic, Some(Topic::Models { .. })));
    }

    #[test]
    fn a_missing_subcommand_defaults_to_the_models() {
        let args =
            Cli::try_parse_from(["info", "--command", "opencode acp"]).expect("the command parses");

        assert!(args.topic.is_none());
    }

    #[test]
    fn a_missing_command_parses_and_fails_later() {
        // The global `--command` cannot be required: the missing flag
        // parses, and the run fails with its own message instead.
        let args = Cli::try_parse_from(["info", "models"]).expect("the missing command parses");

        assert_eq!(args.command, None);
        assert!(matches!(args.topic, Some(Topic::Models { .. })));
    }

    /// Flattens the rendered help: wrapped lines become one space, so
    /// assertions match across line breaks.
    fn flattened(text: &str) -> String {
        text.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn the_short_help_stays_brief_and_the_long_help_elaborates() {
        // `-h` shows the one-liner, `--help` adds the details.
        let short = flattened(&Cli::command().render_help().to_string());
        let long = flattened(&Cli::command().render_long_help().to_string());

        assert!(short.contains("Inspects an ACP agent from the command line"));
        assert!(!short.contains("throwaway session"));
        assert!(long.contains("throwaway session"));
        assert!(long.contains("throwaway session"));
    }

    #[test]
    fn the_models_command_splits_its_help_the_same_way() {
        let mut subcommand = Cli::command()
            .find_subcommand("models")
            .expect("the models subcommand exists")
            .clone();

        let short = flattened(&subcommand.render_help().to_string());
        let long = flattened(&subcommand.render_long_help().to_string());

        assert!(short.contains("The models the agent offers"));
        assert!(!short.contains("session menu"));
        assert!(long.contains("session menu"));
        assert!(long.contains("session menu"));
    }
}
