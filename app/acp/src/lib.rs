//! kid-agentic-coding-acp — ACP adapter over a type-state protocol machine.
//!
//! The protocol lifecycle is a type state machine. Each transition consumes
//! the previous state and yields the next one:
//!
//! ```text
//! Client<Disconnected> --connect--> Client<Connected> --new_session--> Session<Active> --prompt*--> TurnOutcome
//! Session<Active> --close--> Session<Closed> --delete--> Session<Deleted>
//! Client<Connected> --disconnect--> Client<Disconnected>
//! ```
//!
//! Out-of-order protocol use is a compile-time error: a session cannot be
//! created before the connection is initialized, a prompt cannot be sent
//! before the session exists. A prompted session stays active: further
//! prompts continue the same session, so the machine is the foundation for
//! a chat-style client. `close` and `delete` are wire requests the agent
//! must acknowledge — deletion only when the agent advertised support —
//! and `disconnect` ends the connection gracefully, leaving the client
//! reconnectable.
//!
//! The crate root is the front door: the state machine handle [`Client`]
//! with its connection states ([`Connected`], [`Disconnected`]), the
//! one-shot convenience ([`run_one_shot`] with its [`OneShot`] input),
//! the boundary types [`AgentEvent`], [`TurnOutcome`] and
//! [`McpServers`], the [`yolo_permission`] policy, and the neutral
//! observation vocabulary ([`Observation`], [`ToolStatus`], [`StopKind`]).
//! The session and its states live in [`session`].
//!
//! Runtime observations that no type can carry — streamed observations
//! (protocol-neutral distillations of session updates), permission requests
//! that need a caller decision, questions the agent asks the user
//! (elicitations), and invocations of the confetti MCP tool the
//! adapter attaches to each session — cross the boundary as [`AgentEvent`]s
//! over a channel supplied to [`Client::connect`]. The adapter takes no
//! policy decisions: permission requests and questions are forwarded as
//! events, and the caller's reply determines the protocol response.

mod client;
mod observation;
mod one_shot;
mod policy;
pub mod session;

pub use client::{Client, Connected, Disconnected};
pub use observation::{
    ConfigOption, ModelSelection, Observation, StopKind, ToolKind, ToolOutcome, ToolStatus,
};
pub use one_shot::{OneShot, run_one_shot};
pub use policy::yolo_permission;

pub use agent_client_protocol::v1::schema::SessionId;

/// The elicitation vocabulary a question event and its answer carry,
/// re-exported for the presentation: the request the agent sent, the
/// response the caller fills in, the answer's action, and the content
/// values an accepted answer holds.
pub use agent_client_protocol::v1::schema::{
    BooleanPropertySchema, CreateElicitationRequest, CreateElicitationResponse,
    ElicitationAcceptAction, ElicitationAction, ElicitationContentValue, ElicitationFormMode,
    ElicitationMode, ElicitationPropertySchema, ElicitationSchema, ElicitationScope,
    ElicitationSessionScope, ElicitationUrlMode, EnumOption, IntegerPropertySchema,
    MultiSelectItems, MultiSelectPropertySchema, OtherElicitationPropertySchema,
    StringMultiSelectItems, StringPropertySchema, TitledMultiSelectItems, ToolCallId,
};
use agent_client_protocol::v1::schema::{RequestPermissionOutcome, RequestPermissionRequest};
use tokio::sync::oneshot;

/// The MCP servers a new session is attached to.
///
/// The confetti server is attached by default, over the transport the
/// agent supports.
#[derive(Clone, Debug)]
pub struct McpServers {
    /// Attach the confetti server to the session.
    pub confetti: bool,
    /// Additional Streamable HTTP MCP servers to attach to the session.
    pub http: Vec<HttpServer>,
}

impl Default for McpServers {
    fn default() -> Self {
        Self {
            confetti: true,
            http: Vec::new(),
        }
    }
}

/// A Streamable HTTP MCP server the caller has already started.
#[derive(Clone, Debug)]
pub struct HttpServer {
    /// The server name as declared to the agent.
    pub name: String,
    /// The URL the agent connects to.
    pub url: ServerUrl,
}

/// The URL of a running Streamable HTTP MCP server.
///
/// Validated on construction: a non-empty `http://` URL. The three
/// in-process MCP servers bind on an ephemeral loopback port, so their
/// URLs are valid by construction; the validation guards against a
/// caller confusing the URL with the server name or another string.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ServerUrl(String);

impl ServerUrl {
    /// Wraps `url` after checking that it is a usable `http://` URL.
    pub fn new(url: impl Into<String>) -> Result<Self, ServerUrlError> {
        let url = url.into();
        if url.is_empty() || !url.starts_with("http://") {
            return Err(ServerUrlError(url));
        }
        Ok(Self(url))
    }

    /// The URL.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ServerUrl {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Why a string is not a [`ServerUrl`].
#[derive(Debug)]
pub struct ServerUrlError(String);

impl std::fmt::Display for ServerUrlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "`{}` is not a usable `http://` URL", self.0)
    }
}

impl std::error::Error for ServerUrlError {}

/// A system prompt a session is opened with.
///
/// Sent as the session's `systemPrompt` in append mode: the agent adds
/// it to its own instructions rather than replacing them. Validated on
/// construction to be trimmed and non-empty — the protocol rejects an
/// empty content array, so an empty prompt is rejected before the
/// session opens.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SystemPrompt(String);

impl SystemPrompt {
    /// Wraps `value` after trimming and checking that it is non-empty.
    pub fn new(value: &str) -> Result<Self, SystemPromptError> {
        let value = value.trim();
        if value.is_empty() {
            return Err(SystemPromptError);
        }
        Ok(Self(value.to_owned()))
    }

    /// The prompt text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for SystemPrompt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Why a string is not a [`SystemPrompt`].
#[derive(Debug)]
pub struct SystemPromptError;

impl std::fmt::Display for SystemPromptError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "the system prompt must be a non-empty string")
    }
}

impl std::error::Error for SystemPromptError {}

/// The command that starts the agent process, e.g. `opencode acp`.
///
/// Validated on construction: trimmed and non-empty, so an empty or
/// blank command is rejected before any spawn attempt.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct AgentCommand(String);

impl AgentCommand {
    /// Wraps `value` after trimming and checking that it is non-empty.
    pub fn new(value: &str) -> Result<Self, AgentCommandError> {
        let value = value.trim();
        if value.is_empty() {
            return Err(AgentCommandError);
        }
        Ok(Self(value.to_owned()))
    }

    /// The command.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for AgentCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Why a string is not an [`AgentCommand`].
#[derive(Debug)]
pub struct AgentCommandError;

impl std::fmt::Display for AgentCommandError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "the agent command must be a non-empty string")
    }
}

impl std::error::Error for AgentCommandError {}

/// A runtime observation from the agent during a session.
///
/// Protocol lifecycle transitions are not events here; they are the type
/// states [`Client`] and [`session::Session`] move through.
#[allow(
    clippy::large_enum_variant,
    reason = "the permission and question requests are large but stay inline: the enum crosses a channel that boxes each message anyway"
)]
#[derive(Debug)]
pub enum AgentEvent {
    /// The agent streamed a runtime observation during a turn.
    Observation {
        /// The session the observation belongs to.
        session: SessionId,
        /// The distilled observation.
        observation: Observation,
    },
    /// The agent asked for permission to execute a tool call.
    ///
    /// The caller decides the outcome and sends it back over `reply`. If
    /// the reply is dropped without a decision, the request is cancelled.
    PermissionRequested {
        /// The session the tool call belongs to.
        session: SessionId,
        request: RequestPermissionRequest,
        reply: oneshot::Sender<RequestPermissionOutcome>,
    },
    /// The agent asked the user a question (an ACP elicitation).
    ///
    /// The caller decides the answer and sends it back over `reply`. If
    /// the reply is dropped without a decision, the request is cancelled.
    QuestionRequested {
        /// The session the question belongs to.
        session: SessionId,
        request: CreateElicitationRequest,
        reply: oneshot::Sender<CreateElicitationResponse>,
    },
    /// The confetti MCP tool was invoked by the agent.
    Confetti,
}

/// The outcome of a completed prompt turn.
#[derive(Debug)]
pub struct TurnOutcome {
    /// Why the agent stopped processing the turn.
    pub stop_reason: StopKind,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[test]
    fn a_system_prompt_must_be_non_empty() {
        assert!(SystemPrompt::new("commit the changes").is_ok());
        assert!(SystemPrompt::new("  commit the changes  ").is_ok());
        assert!(SystemPrompt::new("").is_err());
        assert!(SystemPrompt::new("   ").is_err());
    }

    #[test]
    fn an_agent_command_must_be_non_empty() {
        assert!(AgentCommand::new("opencode acp").is_ok());
        assert!(AgentCommand::new("  opencode acp ").is_ok());
        assert!(AgentCommand::new("").is_err());
        assert!(AgentCommand::new("   ").is_err());
    }

    #[test]
    fn a_server_url_requires_a_loopback_http_url() {
        assert!(ServerUrl::new("http://127.0.0.1:4321").is_ok());
        assert!(ServerUrl::new("").is_err());
        assert!(ServerUrl::new("https://example.com").is_err());
        assert!(ServerUrl::new("git-commit-fix-open-tools").is_err());

        let url = ServerUrl::new("http://127.0.0.1:4321").expect("a valid server url");
        assert_eq!(url.as_str(), "http://127.0.0.1:4321");
        assert_eq!(url.to_string(), "http://127.0.0.1:4321");
    }

    #[tokio::test]
    async fn connect_fails_when_the_agent_command_is_unknown() {
        let (events_tx, _events_rx) = mpsc::channel::<AgentEvent>(8);

        let client = Client::new("definitely-not-a-real-command-42");

        assert!(client.connect(events_tx).await.is_err());
    }
}
