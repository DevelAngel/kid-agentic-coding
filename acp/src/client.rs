//! The client half of the state machine: [`Client`], its states, and the
//! connection task the transitions are driven through.
//!
//! Each transition has its own channel: [`NewSessionCommand`] travels over
//! the channel held by [`Connected`], and the session's transitions —
//! prompt, close, delete — travel as [`SessionCommand`]s over the channel
//! held by [`Session`](crate::session::Session). The channel a state holds
//! is the transition it can perform.
//!
//! A connection serves any number of sessions: every
//! [`NewSessionCommand`] starts one more session, and each session is
//! served by its own task that owns the protocol session and its prompt
//! channel. A failing turn ends only that session, not the connection.

use std::path::PathBuf;
use std::str::FromStr;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::util::MatchDispatch;
use agent_client_protocol::v1::schema::{
    CancelNotification, ClientCapabilities, CloseSessionRequest, ContentBlock,
    CreateElicitationRequest, CreateElicitationResponse, DeleteSessionRequest, ElicitationAction,
    ElicitationCapabilities, ElicitationFormCapabilities, ElicitationUrlCapabilities,
    Implementation, InitializeRequest, McpCapabilities, McpServer as McpServerConfig,
    McpServerHttp, NewSessionRequest, NewSessionResponse, PromptResponse, RequestPermissionOutcome,
    RequestPermissionRequest, RequestPermissionResponse, SessionConfigId, SessionConfigKind,
    SessionConfigOptionValue, SessionId, SessionNotification, SetSessionConfigOptionRequest,
    SystemPrompt as WireSystemPrompt, TextContent,
};
use agent_client_protocol::v1::{ActiveSession, ConnectionTo, SessionMessage, SessionSetup};
use agent_client_protocol::{AcpAgent, Agent, Client as AcpClient, Error};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use super::AgentEvent;
use super::McpServers;
use super::observation::{
    ConfigOption, ModelSelection, Observator, config_options_from, model_from_config_options,
    model_selection_from_config_options,
};
use kid_agentic_coding_confetti_mcp as confetti_mcp;

/// The command that creates a session. Valid while the client is
/// [`Connected`]; every request adds one more session to the connection.
pub(crate) struct NewSessionCommand {
    pub(crate) cwd: PathBuf,
    pub(crate) servers: McpServers,
    /// The system prompt the session opens with, appended to the
    /// agent's own instructions; `None` sends no `systemPrompt`.
    pub(crate) system_prompt: Option<super::SystemPrompt>,
    pub(crate) reply: oneshot::Sender<Result<NewSessionReply, Error>>,
}

/// What a successful session creation hands back to the [`Session`] handle.
pub(crate) struct NewSessionReply {
    pub(crate) id: SessionId,
    /// The model selection the agent reported with the session, from
    /// the response's model config option, if any.
    pub(crate) model: Option<ModelSelection>,
    /// The session's other configuration options, in the order the
    /// agent reported them.
    pub(crate) config_options: Vec<ConfigOption>,
    pub(crate) commands: mpsc::Sender<SessionCommand>,
    pub(crate) task: JoinHandle<Result<(), Error>>,
}

/// The commands that drive one session: prompts while the session is
/// [`Active`](crate::session::Active), then the lifecycle requests.
pub(crate) enum SessionCommand {
    /// Sends a prompt and waits for the turn to complete.
    Prompt {
        text: String,
        reply: oneshot::Sender<Result<PromptResponse, Error>>,
    },
    /// Asks the agent to cancel the session's running turn. Sent while
    /// a prompt turn is in flight; the turn ends with its cancelled
    /// stop like any other.
    Cancel {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// Sends the `session/close` request.
    Close {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// Sends the `session/delete` request.
    Delete {
        reply: oneshot::Sender<Result<(), Error>>,
    },
    /// Selects the session's model through `session/set_config_option`.
    /// The reply carries the model the agent reports as current after
    /// the change, so the caller can reconcile its stored value.
    SetModel {
        value: String,
        reply: oneshot::Sender<Result<Option<String>, Error>>,
    },
    /// Selects a session configuration option through
    /// `session/set_config_option`. The reply carries the option's
    /// current value as the agent reports it after the change.
    SetConfigOption {
        config_id: String,
        value: String,
        reply: oneshot::Sender<Result<Option<String>, Error>>,
    },
}

/// Sends one command over a channel and waits for its reply.
pub(crate) async fn request<T, C>(
    commands: &mpsc::Sender<C>,
    command: impl FnOnce(oneshot::Sender<Result<T, Error>>) -> C,
) -> Result<T, Error> {
    let (reply, response) = oneshot::channel();
    commands
        .send(command(reply))
        .await
        .map_err(|_| Error::internal_error())?;
    response.await.map_err(|_| Error::internal_error())?
}

/// Client state: no agent is running — either a fresh client that has
/// not connected yet, or the end state of a
/// [`disconnect`](Client::disconnect). In both cases `connect` spawns a
/// fresh agent process from the stored command.
pub struct Disconnected {
    command: String,
}

/// Client state: the agent is spawned and the protocol is initialized.
pub struct Connected {
    command: String,
    agent_info: Option<Implementation>,
    /// Whether the agent advertised the `systemPrompt` session
    /// capability during initialization.
    system_prompt_supported: bool,
    pub(super) new_session_tx: mpsc::Sender<NewSessionCommand>,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<Result<(), Error>>,
}

/// An ACP client in a given protocol state.
pub struct Client<S> {
    pub(super) state: S,
}

impl Client<Disconnected> {
    /// Creates a client for the agent command without spawning it.
    #[must_use]
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            state: Disconnected {
                command: command.into(),
            },
        }
    }

    /// Spawns the agent, opens the connection and initializes the protocol.
    ///
    /// `events` receives the runtime observations (session updates and
    /// permission requests) of every session on this connection for the
    /// connection's lifetime.
    pub async fn connect(
        self,
        events: mpsc::Sender<AgentEvent>,
    ) -> Result<Client<Connected>, Error> {
        let Disconnected { command } = self.state;
        let agent = AcpAgent::from_str(&command)?;

        let (ready_tx, ready_rx) = oneshot::channel::<(Option<Implementation>, bool)>();
        let (error_tx, error_rx) = oneshot::channel();
        let (new_session_tx, mut new_session_rx) = mpsc::channel::<NewSessionCommand>(1);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let task = tokio::spawn(async move {
            let result = AcpClient
                .v1()
                .connect_with(agent, |connection: ConnectionTo<Agent>| async move {
                    let initialized = connection
                        .send_request(
                            InitializeRequest::new(ProtocolVersion::V1)
                                .client_capabilities(client_capabilities()),
                        )
                        .block_task()
                        .await?;
                    let mcp_capabilities = initialized.agent_capabilities.mcp_capabilities;
                    let mcp_capabilities = &mcp_capabilities;
                    // Deletion is optional: the agent advertises it during
                    // initialization, and each session task enforces it.
                    let can_delete =
                        initialized.agent_capabilities.session_capabilities.delete.is_some();
                    // A system prompt is optional too: an agent that does
                    // not advertise it silently ignores the field, so the
                    // request is stripped instead of trusted.
                    let can_system_prompt = initialized
                        .agent_capabilities
                        .session_capabilities
                        .system_prompt
                        .is_some();
                    tracing::debug!(?mcp_capabilities, can_delete, can_system_prompt, "agent capabilities");
                    ready_tx
                        .send((initialized.agent_info, can_system_prompt))
                        .map_err(|_| Error::internal_error())?;

                    // Each request adds one session; a failed session
                    // creation is reported to its requester but leaves the
                    // connection intact for further sessions. The loop ends
                    // on an explicit disconnect or when the client and every
                    // session are gone. Dropping the client without
                    // disconnecting cancels the shutdown channel but only
                    // removes the client's keepalive: the sessions keep the
                    // connection open through their own. The guard keeps the
                    // select from re-polling the exhausted channel.
                    let mut client_gone = false;
                    loop {
                        tokio::select! {
                            outcome = &mut shutdown_rx, if !client_gone => {
                                client_gone = true;
                                if outcome.is_ok() {
                                    break;
                                }
                            }
                            command = new_session_rx.recv() => {
                                let Some(NewSessionCommand { cwd, servers, system_prompt, reply }) = command else {
                                    break;
                                };
                                match start_session(
                                    &connection,
                                    mcp_capabilities,
                                    cwd,
                                    servers,
                                    can_system_prompt,
                                    system_prompt,
                                    &events,
                                )
                                .await
                                {
                                    Ok((setup, confetti_server)) => {
                                        let SessionSetup {
                                            response, session, ..
                                        } = setup;
                                        // The agent reports the session's
                                        // model selection in the response's
                                        // config options; later changes
                                        // surface as session updates.
                                        let model = model_selection_from_config_options(
                                            response
                                                .config_options
                                                .as_deref()
                                                .unwrap_or_default(),
                                        );
                                        let model_config_id = model
                                            .as_ref()
                                            .map(|selection| selection.config_id.clone());
                                        let config_options = config_options_from(
                                            response
                                                .config_options
                                                .as_deref()
                                                .unwrap_or_default(),
                                        );
                                        let (commands, commands_rx) =
                                            mpsc::channel::<SessionCommand>(1);
                                        let task = tokio::spawn(serve_session(
                                            session,
                                            commands_rx,
                                            events.clone(),
                                            can_delete,
                                            model_config_id,
                                            confetti_server,
                                        ));
                                        let _ = reply.send(Ok(NewSessionReply {
                                            id: response.session_id,
                                            model,
                                            config_options,
                                            commands,
                                            task,
                                        }));
                                    }
                                    Err(error) => {
                                        let _ = reply.send(Err(error));
                                    }
                                }
                            }
                        }
                    }
                    Ok(())
                })
                .await;
            if let Err(error) = &result {
                let _ = error_tx.send(error.clone());
            }
            result
        });

        let (agent_info, system_prompt_supported) = match ready_rx.await {
            Ok((agent_info, system_prompt_supported)) => (agent_info, system_prompt_supported),
            Err(_) => return Err(error_rx.await.map_err(|_| Error::internal_error())?),
        };
        Ok(Client {
            state: Connected {
                command,
                agent_info,
                system_prompt_supported,
                new_session_tx,
                shutdown: shutdown_tx,
                task,
            },
        })
    }
}

impl Client<Connected> {
    /// The agent implementation reported during initialization, if any.
    #[must_use]
    pub fn agent_info(&self) -> Option<&Implementation> {
        self.state.agent_info.as_ref()
    }

    /// Whether the agent advertised the `systemPrompt` session
    /// capability during initialization. A `false` means a session's
    /// system prompt cannot travel on `session/new`: the caller should
    /// send it with the session's first prompt instead.
    #[must_use]
    pub fn supports_system_prompt(&self) -> bool {
        self.state.system_prompt_supported
    }

    /// The command the agent was spawned from.
    #[must_use]
    pub fn command(&self) -> &str {
        &self.state.command
    }

    /// Shuts the connection down gracefully and returns the client to the
    /// [`Disconnected`] state.
    ///
    /// Open sessions are abandoned: their tasks end with the connection.
    /// The client can be connected again: `connect` spawns a fresh agent
    /// process from the original command.
    pub async fn disconnect(self) -> Result<Client<Disconnected>, Error> {
        let Connected {
            command,
            agent_info: _,
            system_prompt_supported: _,
            new_session_tx: _,
            shutdown,
            task,
        } = self.state;
        let _ = shutdown.send(());
        task.await.map_err(|_| Error::internal_error())??;
        Ok(Client {
            state: Disconnected { command },
        })
    }
}

/// Serves one session: commands until the channel closes, relaying the
/// session's updates to the events channel. A failed prompt ends the
/// session; `close` leaves the task alive so the closed session can still
/// be deleted; `delete` is terminal. The confetti HTTP server, when one
/// was started for the session, lives as long as the session does.
async fn serve_session(
    mut session: ActiveSession<'static, Agent>,
    mut commands: mpsc::Receiver<SessionCommand>,
    events: mpsc::Sender<AgentEvent>,
    can_delete: bool,
    model_config_id: Option<SessionConfigId>,
    confetti_server: Option<confetti_mcp::http::RunningServer>,
) -> Result<(), Error> {
    let id = session.session_id().clone();
    // Cloned once: during a turn the session handle is borrowed by the
    // turn, but a cancel must reach the agent while it still runs.
    let connection = session.connection().clone();
    'commands: while let Some(command) = commands.recv().await {
        match command {
            SessionCommand::Prompt { text, reply } => {
                // A prompt turn races the command channel: a cancel
                // arriving mid-turn is sent on immediately, and the
                // turn keeps running until the agent answers with its
                // stop. A prompt arriving mid-turn queues and runs
                // after the current one.
                let mut queued: Option<(String, oneshot::Sender<Result<PromptResponse, Error>>)> =
                    None;
                let mut current = Some((text, reply));
                while let Some((text, reply)) = current.take() {
                    let mut turn = std::pin::pin!(prompt_turn(&mut session, &events, &id, text));
                    let result = loop {
                        tokio::select! {
                            result = turn.as_mut() => break result,
                            command = commands.recv() => match command {
                                Some(SessionCommand::Cancel { reply }) => {
                                    let _ = reply.send(connection.send_notification_to(
                                        Agent,
                                        CancelNotification::new(id.clone()),
                                    ));
                                }
                                Some(SessionCommand::Prompt { text, reply }) => {
                                    queued = Some((text, reply));
                                }
                                Some(
                                    SessionCommand::Close { reply }
                                    | SessionCommand::Delete { reply },
                                ) => {
                                    // A lifecycle request during a
                                    // turn: the turn has to end first.
                                    let _ = reply.send(Err(Error::internal_error()));
                                }
                                Some(SessionCommand::SetModel { reply, .. })
                                | Some(SessionCommand::SetConfigOption { reply, .. }) => {
                                    // A configuration request during a
                                    // turn: the turn has to end first.
                                    let _ = reply.send(Err(Error::internal_error()));
                                }
                                // The command channel is gone; the
                                // turn still runs to its end.
                                None => {}
                            }
                        }
                    };
                    match result {
                        Ok(result) => {
                            let _ = reply.send(result);
                        }
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            break 'commands;
                        }
                    }
                    current = queued.take();
                }
            }
            // An idle session has nothing to cancel: the agent's turn
            // ended before the cancel arrived.
            SessionCommand::Cancel { reply } => {
                let _ = reply.send(Ok(()));
            }
            SessionCommand::SetModel { value, reply } => {
                // The model is selected through the config option the
                // agent reported with the session; the option's id was
                // captured at creation. A missing option id is the
                // caller's signal to fail fast.
                let result = match &model_config_id {
                    Some(config_id) => session
                        .connection()
                        .send_request(SetSessionConfigOptionRequest::new(
                            id.clone(),
                            config_id.clone(),
                            SessionConfigOptionValue::ValueId {
                                value: value.clone().into(),
                            },
                        ))
                        .block_task()
                        .await
                        .map(|response| model_from_config_options(&response.config_options)),
                    None => Err(Error::internal_error()
                        .data("the agent reported no model config option for the session")),
                };
                let _ = reply.send(result);
            }
            SessionCommand::SetConfigOption {
                config_id,
                value,
                reply,
            } => {
                // The option is set through the id the agent reported
                // with the session; the agent rejects an unknown id or
                // value, which surfaces as the caller's error.
                let result = session
                    .connection()
                    .send_request(SetSessionConfigOptionRequest::new(
                        id.clone(),
                        config_id.clone(),
                        SessionConfigOptionValue::ValueId {
                            value: value.clone().into(),
                        },
                    ))
                    .block_task()
                    .await
                    .map(|response| {
                        response
                            .config_options
                            .iter()
                            .find(|option| option.id.0.as_ref() == config_id)
                            .and_then(|option| match &option.kind {
                                SessionConfigKind::Select(select) => {
                                    Some(select.current_value.0.to_string())
                                }
                                _ => None,
                            })
                    });
                let _ = reply.send(result);
            }
            SessionCommand::Close { reply } => {
                let result = session
                    .connection()
                    .send_request(CloseSessionRequest::new(id.clone()))
                    .block_task()
                    .await
                    .map(|_| ());
                let _ = reply.send(result);
            }
            SessionCommand::Delete { reply } => {
                let result = if can_delete {
                    session
                        .connection()
                        .send_request(DeleteSessionRequest::new(id.clone()))
                        .block_task()
                        .await
                        .map(|_| ())
                } else {
                    Err(Error::method_not_found())
                };
                let _ = reply.send(result);
                break;
            }
        }
    }
    drop(confetti_server);
    Ok(())
}

/// Starts a session, attaching the requested MCP servers the way the
/// agent supports: confetti over MCP-over-ACP when advertised,
/// otherwise over Streamable HTTP. The extra HTTP servers are attached
/// only in the HTTP branch — an MCP-over-ACP agent cannot connect to
/// them.
///
/// The returned tuple carries the in-process confetti HTTP server that
/// must stay alive for the session's lifetime, when one was started.
async fn start_session(
    connection: &ConnectionTo<Agent>,
    capabilities: &McpCapabilities,
    cwd: PathBuf,
    servers: McpServers,
    can_system_prompt: bool,
    system_prompt: Option<super::SystemPrompt>,
    events: &mpsc::Sender<AgentEvent>,
) -> Result<
    (
        SessionSetup<'static, Agent, NewSessionResponse>,
        Option<confetti_mcp::http::RunningServer>,
    ),
    Error,
> {
    // The system prompt travels on the session request, in append mode:
    // the agent adds it to its own instructions. An agent that does not
    // advertise the capability may silently ignore the field, so the
    // prompt is dropped with a warning instead of being trusted.
    let system_prompt = match (system_prompt, can_system_prompt) {
        (Some(prompt), true) => Some(WireSystemPrompt::new(vec![ContentBlock::Text(
            TextContent::new(prompt.as_str()),
        )])),
        (Some(prompt), false) => {
            tracing::warn!(
                prompt = %prompt,
                "agent does not advertise the systemPrompt capability; the system prompt is not sent"
            );
            None
        }
        (None, _) => None,
    };
    let request = new_session_request(cwd, system_prompt);
    if capabilities.acp {
        if !servers.http.is_empty() {
            tracing::warn!(
                count = servers.http.len(),
                "agent supports only MCP-over-ACP; the extra HTTP MCP servers are not attached"
            );
        }
        if servers.confetti {
            tracing::debug!("starting session with MCP-over-ACP confetti server");
            let builder = connection
                .build_session_from(request)
                .with_mcp_server(confetti_mcp::acp::server(confetti_hook(events)))?;
            Ok((builder.block_task().start_session().await?, None))
        } else {
            let setup = connection
                .build_session_from(request)
                .block_task()
                .start_session()
                .await?;
            Ok((setup, None))
        }
    } else if capabilities.http {
        let mut http: Vec<McpServerConfig> = Vec::new();
        let mut confetti_server = None;
        if servers.confetti {
            let server = confetti_mcp::http::serve(confetti_hook(events))
                .await
                .map_err(|error| {
                    Error::internal_error()
                        .data(format!("failed to start the confetti MCP server: {error}"))
                })?;
            tracing::debug!(url = %server.url, "started in-process confetti HTTP server");
            let url = server.url.clone();
            http.push(McpServerConfig::Http(McpServerHttp::new(
                confetti_mcp::SERVER_NAME,
                url,
            )));
            confetti_server = Some(server);
        }
        for server in &servers.http {
            tracing::debug!(name = %server.name, url = %server.url, "attaching HTTP MCP server");
            http.push(McpServerConfig::Http(McpServerHttp::new(
                server.name.as_str(),
                server.url.as_str(),
            )));
        }
        let request = if http.is_empty() {
            request
        } else {
            request.mcp_servers(http)
        };
        let setup = connection
            .build_session_from(request)
            .block_task()
            .start_session()
            .await?;
        Ok((setup, confetti_server))
    } else {
        let setup = connection
            .build_session_from(request)
            .block_task()
            .start_session()
            .await?;
        Ok((setup, None))
    }
}

/// Builds the `session/new` request: the working directory and, when
/// given, the system prompt.
fn new_session_request(cwd: PathBuf, system_prompt: Option<WireSystemPrompt>) -> NewSessionRequest {
    let mut request = NewSessionRequest::new(cwd);
    if let Some(system_prompt) = system_prompt {
        request = request.system_prompt(system_prompt);
    }
    request
}

/// Serves one prompt turn on the session, relaying its updates to the
/// events channel until the prompt response arrives.
async fn prompt_turn(
    session: &mut ActiveSession<'static, Agent>,
    events: &mpsc::Sender<AgentEvent>,
    session_id: &SessionId,
    text: String,
) -> Result<Result<PromptResponse, Error>, Error> {
    tracing::debug!(len = text.len(), "sending prompt");
    session
        .send_prompt(text)
        .inspect_err(|error| tracing::debug!(?error, "send_prompt failed"))?;
    // One observator per turn: it joins a tool call's id with the name
    // the call was announced under, so a terminal status also yields the
    // finished fact.
    let mut observator = Observator::new();
    loop {
        let message = match session.read_update().await {
            Ok(message) => message,
            Err(error) => {
                tracing::debug!(?error, "read_update failed");
                return Err(error);
            }
        };
        match message {
            SessionMessage::Message(dispatch) => {
                let observator = &mut observator;
                MatchDispatch::new(dispatch.into_raw())
                    .if_notification(async move |notification: SessionNotification| {
                        // The events channel is observation-only: when its
                        // receiver is gone the event is dropped rather
                        // than failing the turn.
                        for observation in observator.observe(notification.update) {
                            let _ = events
                                .send(AgentEvent::Observation {
                                    session: session_id.clone(),
                                    observation,
                                })
                                .await;
                        }
                        Ok(())
                    })
                    .await
                    .if_request(async move |request: RequestPermissionRequest, responder| {
                        tracing::debug!(?request, "permission request");
                        let (reply, reply_rx) = oneshot::channel();
                        if events
                            .send(AgentEvent::PermissionRequested {
                                session: session_id.clone(),
                                request,
                                reply,
                            })
                            .await
                            .is_err()
                        {
                            let _ = responder.respond(RequestPermissionResponse::new(
                                RequestPermissionOutcome::Cancelled,
                            ));
                            return Ok(());
                        }
                        let outcome = reply_rx
                            .await
                            .unwrap_or(RequestPermissionOutcome::Cancelled);
                        let _ = responder.respond(RequestPermissionResponse::new(outcome));
                        Ok(())
                    })
                    .await
                    .if_request(async move |request: CreateElicitationRequest, responder| {
                        tracing::debug!(?request, "elicitation request");
                        let (reply, reply_rx) = oneshot::channel();
                        if events
                            .send(AgentEvent::QuestionRequested {
                                session: session_id.clone(),
                                request,
                                reply,
                            })
                            .await
                            .is_err()
                        {
                            let _ = responder.respond(CreateElicitationResponse::new(
                                ElicitationAction::Decline,
                            ));
                            return Ok(());
                        }
                        let response = reply_rx
                            .await
                            .unwrap_or(CreateElicitationResponse::new(ElicitationAction::Cancel));
                        let _ = responder.respond(response);
                        Ok(())
                    })
                    .await
                    .otherwise_ignore()
                    .inspect_err(|error| tracing::debug!(?error, "dispatch failed"))?;
            }
            SessionMessage::PromptResponse(result) => {
                match &result {
                    Ok(response) => tracing::debug!(?response.stop_reason, "prompt response"),
                    Err(error) => tracing::debug!(?error, "prompt response was an error"),
                }
                return Ok(result);
            }
            // Unknown stream item (forward compatibility): the session stream
            // is unusable, so the turn fails and the loop ends.
            _ => {
                tracing::debug!("unexpected session message variant");
                return Err(Error::internal_error());
            }
        }
    }
}

/// Builds the confetti hook: each invocation emits an
/// [`AgentEvent::Confetti`] over the events channel.
///
/// The hook is synchronous (it runs in a transport worker), so the send
/// is handed to a spawned task.
fn confetti_hook(events: &mpsc::Sender<AgentEvent>) -> impl Fn() + Send + Sync + 'static {
    let events = events.clone();
    move || {
        tracing::debug!("confetti tool invoked, emitting AgentEvent::Confetti");
        let events = events.clone();
        tokio::spawn(async move {
            let _ = events.send(AgentEvent::Confetti).await;
        });
    }
}

/// The client capabilities the connection advertises during
/// initialization.
///
/// The viewer answers the agent's questions: form (one property,
/// options or a typed answer) and URL mode are advertised so the agent
/// may ask at all — without the capability the agent declines its
/// questions before any elicitation request is sent.
fn client_capabilities() -> ClientCapabilities {
    ClientCapabilities::new().elicitation(
        ElicitationCapabilities::new()
            .form(ElicitationFormCapabilities::new())
            .url(ElicitationUrlCapabilities::new()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn a_command_without_a_listener_fails_as_internal_error() {
        let (commands, receiver) = mpsc::channel::<SessionCommand>(1);
        drop(receiver);

        let result = request(&commands, |reply| SessionCommand::Close { reply }).await;

        assert_eq!(result, Err(Error::internal_error()));
    }

    #[test]
    fn the_client_advertises_its_elicitation_capabilities() {
        let serialized = serde_json::to_value(
            InitializeRequest::new(ProtocolVersion::V1).client_capabilities(client_capabilities()),
        )
        .expect("the request serializes");
        let elicitation = &serialized["clientCapabilities"]["elicitation"];

        assert_eq!(
            elicitation["form"],
            serde_json::Value::Object(serde_json::Map::new()),
            "form mode is advertised so the agent may ask"
        );
        assert_eq!(
            elicitation["url"],
            serde_json::Value::Object(serde_json::Map::new()),
            "url mode is advertised so the agent may ask"
        );
    }
}
