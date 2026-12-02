//! One-shot usage of the state machine.
//!
//! [`run_one_shot`] is a convenience composition of the transitions
//! `connect` → `new_session` → `configured` → `prompt` → `close` for callers that send
//! exactly one prompt and then disconnect. It hides the state machine;
//! callers that want to observe or control the transitions use
//! [`crate::Client`] and [`crate::session::Session`] directly.

use agent_client_protocol::Error;
use paths::Directory;
use tokio::sync::mpsc;

use super::{AgentCommand, AgentEvent, Client, McpServers, TurnOutcome};

/// The inputs of a one-shot run.
pub struct OneShot {
    /// The command used to start the agent (e.g. "opencode acp"),
    /// validated on construction to be trimmed and non-empty.
    pub command: AgentCommand,
    /// The prompt to send to the agent.
    pub prompt: String,
    /// The working directory for the session, validated on
    /// construction to exist and to be a directory.
    pub cwd: Directory,
}

/// Spawns the agent, creates a session and runs exactly one prompt turn.
pub async fn run_one_shot(
    shot: OneShot,
    events: mpsc::Sender<AgentEvent>,
) -> Result<TurnOutcome, Error> {
    let OneShot {
        command,
        prompt,
        cwd,
    } = shot;
    let session = Client::new(command.as_str())
        .connect(events)
        .await?
        .new_session(cwd.into_path_buf(), McpServers::default(), None)
        .await?
        .configured(None, &[])
        .await
        .map_err(|error| {
            Error::internal_error().data(format!(
                "the one-shot session could not be configured: {error}"
            ))
        })?;
    let outcome = session.prompt(prompt).await?;
    session.close().await?;
    Ok(outcome)
}
