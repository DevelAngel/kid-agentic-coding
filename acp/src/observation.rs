//! The neutral observation vocabulary the adapter speaks.
//!
//! [`Observator`] is the single place where a protocol session update
//! becomes observations. Consumers never see the protocol schema: they
//! receive distilled, protocol-neutral facts about the run.

use serde_json::Value;
use std::collections::HashMap;

use agent_client_protocol::v1::schema::{
    AudioContent, ContentBlock, EmbeddedResourceResource, ImageContent, SessionConfigId,
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
    SessionConfigSelectOptions, SessionConfigValueId, SessionUpdate, StopReason, TextContent,
    ToolCallContent, ToolCallStatus,
};

/// A protocol-neutral distillation of a session update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// A chunk of the agent's response.
    AgentChunk(String),
    /// A chunk of the agent's reasoning.
    ThoughtChunk(String),
    /// A tool call has been announced.
    ToolCall {
        id: String,
        title: String,
        kind: ToolKind,
        status: ToolStatus,
        parameters: Option<String>,
    },
    /// A previously announced tool call has changed.
    ToolCallUpdate {
        id: String,
        kind: Option<ToolKind>,
        status: Option<ToolStatus>,
        parameters: Option<String>,
        result: Option<String>,
    },
    /// The model the agent is using.
    Model(String),
    /// A tool call reached its terminal status, for the first time.
    ///
    /// The name is the one the call was announced under.
    ToolFinished { name: String, outcome: ToolOutcome },
    /// The session's context-window usage: the tokens currently in
    /// context and the window's total size.
    ///
    /// When the agent reports is its call: a turn's end — cancelled or
    /// not — carries no guaranteed report, so a latest value may sit
    /// stale until the next one arrives.
    ContextUsage { used: u64, size: u64 },
}

/// Progress of a tool call, in the adapter's vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolStatus {
    Pending,
    Running,
    Done,
    Failed,
}

/// What kind of work a tool call does, in the adapter's vocabulary.
///
/// The kind is the protocol's own coarse classification — it lets a
/// presentation pick the values worth showing and the icon to show them
/// under, without knowing the agent's tool names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    /// Reading files or data.
    Read,
    /// Modifying files or content.
    Edit,
    /// Removing files or data.
    Delete,
    /// Moving or renaming files.
    Move,
    /// Searching for information.
    Search,
    /// Running commands or code.
    Execute,
    /// Internal reasoning or planning.
    Think,
    /// Retrieving external data.
    Fetch,
    /// Switching the current session mode.
    SwitchMode,
    /// A kind this adapter version does not know, or none reported.
    Other,
}

/// The terminal outcome of a tool call, in the adapter's vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolOutcome {
    /// The tool call succeeded.
    Success,
    /// The tool call failed.
    Failure,
}

/// Why a turn ended, in the adapter's vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopKind {
    /// The turn ended successfully.
    EndTurn,
    /// The agent reached its maximum number of tokens.
    MaxTokens,
    /// The agent reached its maximum number of turn requests.
    MaxTurnRequests,
    /// The agent refused to continue.
    Refusal,
    /// The turn was cancelled.
    Cancelled,
    /// A stop reason this adapter version does not know.
    Other,
}

/// The single place where a protocol session update becomes observations.
///
/// An [`Observator`] is created per prompt turn. Besides distilling each
/// update, it joins a tool call's id with the name the call was
/// announced under, so that a terminal status also yields the
/// [`Observation::ToolFinished`] fact — exactly once per call: firing is
/// removing the id from the tracking map, so a finished call cannot
/// fire again.
#[derive(Debug, Default)]
pub(crate) struct Observator {
    /// Announced tool calls that have not finished yet: id -> name.
    pending: HashMap<String, String>,
}

impl Observator {
    /// Creates an observator without any tracked tool calls.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Turns one protocol session update into the observations it
    /// carries: the distilled update itself, and — when a tool call
    /// reaches a terminal status for the first time — its finished
    /// fact. Updates nothing can present (plans, modes, ...) carry
    /// none; they are dropped at debug level, never silently.
    pub(crate) fn observe(&mut self, update: SessionUpdate) -> Vec<Observation> {
        let mut observations = Vec::with_capacity(2);
        match update {
            SessionUpdate::AgentMessageChunk(chunk) => observations.push(Observation::AgentChunk(
                content_block_to_string(&chunk.content),
            )),
            SessionUpdate::AgentThoughtChunk(chunk) => observations.push(
                Observation::ThoughtChunk(content_block_to_string(&chunk.content)),
            ),
            SessionUpdate::ToolCall(tool_call) => {
                let id = tool_call.tool_call_id.to_string();
                let title = tool_call.title.clone();
                let kind = map_kind(tool_call.kind);
                let status = map_status(tool_call.status);
                let parameters = tool_call
                    .raw_input
                    .as_ref()
                    .map(|value| serde_json::to_string(value).unwrap_or_default());
                observations.push(Observation::ToolCall {
                    id: id.clone(),
                    title: title.clone(),
                    kind,
                    status,
                    parameters,
                });
                if let Some(outcome) = terminal_outcome(status) {
                    // The call is already over when it is announced: the
                    // fact fires without tracking the id.
                    observations.push(Observation::ToolFinished {
                        name: title,
                        outcome,
                    });
                } else {
                    self.pending.insert(id, title);
                }
            }
            SessionUpdate::ToolCallUpdate(update) => {
                let id = update.tool_call_id.to_string();
                let kind = update.fields.kind.map(map_kind);
                let status = update.fields.status.map(map_status);
                let parameters = update
                    .fields
                    .raw_input
                    .as_ref()
                    .map(|value| serde_json::to_string(value).unwrap_or_default());
                let result = tool_call_result(
                    update.fields.content.as_deref().unwrap_or_default(),
                    update.fields.raw_output.as_ref(),
                );
                observations.push(Observation::ToolCallUpdate {
                    id: id.clone(),
                    kind,
                    status,
                    parameters,
                    result,
                });
                if let Some(outcome) = status.and_then(terminal_outcome) {
                    match self.pending.remove(&id) {
                        Some(name) => {
                            observations.push(Observation::ToolFinished { name, outcome })
                        }
                        // No pending announcement for this id: a protocol
                        // anomaly, reported rather than swallowed.
                        None => {
                            tracing::warn!(%id, "terminal tool update without a pending announcement")
                        }
                    }
                }
            }
            SessionUpdate::ConfigOptionUpdate(update) => {
                if let Some(model) = model_from_config_options(&update.config_options) {
                    observations.push(Observation::Model(model));
                }
            }
            SessionUpdate::UsageUpdate(usage) => {
                observations.push(Observation::ContextUsage {
                    used: usage.used,
                    size: usage.size,
                });
            }
            update => {
                tracing::debug!(?update, "session update carries no presentation");
            }
        }
        observations
    }
}

/// The terminal outcome a tool status carries, if the status is
/// terminal.
fn terminal_outcome(status: ToolStatus) -> Option<ToolOutcome> {
    match status {
        ToolStatus::Done => Some(ToolOutcome::Success),
        ToolStatus::Failed => Some(ToolOutcome::Failure),
        ToolStatus::Pending | ToolStatus::Running => None,
    }
}

/// Maps a protocol stop reason onto the adapter's [`StopKind`].
pub(crate) fn stop_kind(reason: StopReason) -> StopKind {
    match reason {
        StopReason::EndTurn => StopKind::EndTurn,
        StopReason::MaxTokens => StopKind::MaxTokens,
        StopReason::MaxTurnRequests => StopKind::MaxTurnRequests,
        StopReason::Refusal => StopKind::Refusal,
        StopReason::Cancelled => StopKind::Cancelled,
        _ => StopKind::Other,
    }
}

/// Maps a protocol tool call status onto the adapter's [`ToolStatus`].
fn map_status(status: ToolCallStatus) -> ToolStatus {
    match status {
        ToolCallStatus::Pending => ToolStatus::Pending,
        ToolCallStatus::InProgress => ToolStatus::Running,
        ToolCallStatus::Completed => ToolStatus::Done,
        ToolCallStatus::Failed => ToolStatus::Failed,
        // A status this protocol version does not know: keep the entry in
        // its least-committed state until a known one arrives.
        _ => ToolStatus::Pending,
    }
}

/// Maps a protocol tool kind onto the adapter's [`ToolKind`].
fn map_kind(kind: agent_client_protocol::v1::schema::ToolKind) -> ToolKind {
    use agent_client_protocol::v1::schema::ToolKind as Protocol;
    match kind {
        Protocol::Read => ToolKind::Read,
        Protocol::Edit => ToolKind::Edit,
        Protocol::Delete => ToolKind::Delete,
        Protocol::Move => ToolKind::Move,
        Protocol::Search => ToolKind::Search,
        Protocol::Execute => ToolKind::Execute,
        Protocol::Think => ToolKind::Think,
        Protocol::Fetch => ToolKind::Fetch,
        Protocol::SwitchMode => ToolKind::SwitchMode,
        // A kind this protocol version does not know, or none reported.
        _ => ToolKind::Other,
    }
}

/// The model selection an agent session reports: the config option's id
/// to set it with, the currently selected value, and every selectable
/// value with its human-readable name.
#[derive(Clone, Debug)]
pub struct ModelSelection {
    /// The config option the model is selected through.
    pub(crate) config_id: SessionConfigId,
    /// The currently selected model value.
    pub(crate) current: SessionConfigValueId,
    /// Every selectable model value with its label.
    pub(crate) values: Vec<(SessionConfigValueId, String)>,
}

impl ModelSelection {
    /// Whether `value` is among the selectable model values.
    #[must_use]
    pub fn contains(&self, value: &str) -> bool {
        self.values
            .iter()
            .any(|candidate| candidate.0.0.as_ref() == value)
    }

    /// The currently selected model value, if any.
    #[must_use]
    pub fn current(&self) -> Option<&str> {
        Some(self.current.0.as_ref())
    }

    /// The selectable model values.
    pub fn values(&self) -> impl Iterator<Item = &str> {
        self.values.iter().map(|(value, _)| value.0.as_ref())
    }

    /// The selectable model values with their human-readable names.
    pub fn named_values(&self) -> impl Iterator<Item = (&str, &str)> {
        self.values
            .iter()
            .map(|(value, name)| (value.0.as_ref(), name.as_str()))
    }
}

/// Extracts the model selection, if the agent reports a model selector
/// among its configuration options.
pub(crate) fn model_selection_from_config_options(
    config_options: &[SessionConfigOption],
) -> Option<ModelSelection> {
    config_options
        .iter()
        .find(|option| option.category == Some(SessionConfigOptionCategory::Model))
        .and_then(|option| match &option.kind {
            SessionConfigKind::Select(select) => {
                let values = match &select.options {
                    SessionConfigSelectOptions::Ungrouped(options) => options
                        .iter()
                        .map(|option| (option.value.clone(), option.name.clone()))
                        .collect(),
                    SessionConfigSelectOptions::Grouped(groups) => groups
                        .iter()
                        .flat_map(|group| {
                            group
                                .options
                                .iter()
                                .map(|option| (option.value.clone(), option.name.clone()))
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                Some(ModelSelection {
                    config_id: option.id.clone(),
                    current: select.current_value.clone(),
                    values,
                })
            }
            _ => None,
        })
}

/// A session configuration option other than the model selection: a
/// knob the agent exposes on the session, such as the reasoning effort
/// or a context limit.
#[derive(Clone, Debug)]
pub struct ConfigOption {
    /// The config option's id, as `session/set_config_option` expects
    /// it.
    pub id: String,
    /// The human-readable name.
    pub name: String,
    /// The value currently selected.
    pub current: String,
    /// The selectable values with their human-readable names.
    pub values: Vec<(String, String)>,
}

/// Extracts the session's configuration options other than the model
/// selection, in the order the agent reported them.
pub(crate) fn config_options_from(config_options: &[SessionConfigOption]) -> Vec<ConfigOption> {
    config_options
        .iter()
        .filter(|option| option.category != Some(SessionConfigOptionCategory::Model))
        .filter_map(|option| match &option.kind {
            SessionConfigKind::Select(select) => {
                let values = match &select.options {
                    SessionConfigSelectOptions::Ungrouped(options) => options
                        .iter()
                        .map(|option| (option.value.0.to_string(), option.name.clone()))
                        .collect(),
                    SessionConfigSelectOptions::Grouped(groups) => groups
                        .iter()
                        .flat_map(|group| {
                            group
                                .options
                                .iter()
                                .map(|option| (option.value.0.to_string(), option.name.clone()))
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                Some(ConfigOption {
                    id: option.id.0.to_string(),
                    name: option.name.clone(),
                    current: select.current_value.0.to_string(),
                    values,
                })
            }
            _ => None,
        })
        .collect()
}

/// Extracts the model currently selected, if the agent reports a model
/// selector among its configuration options.
pub(crate) fn model_from_config_options(config_options: &[SessionConfigOption]) -> Option<String> {
    model_selection_from_config_options(config_options)
        .and_then(|selection| selection.current().map(str::to_owned))
}

/// Renders a tool call's result content into a display string, falling
/// back to pretty-printed `raw_output` when no content blocks were
/// provided. Returns `None` when the tool call carries no result yet.
///
/// The result is the full content: shrinking verbose results — a file
/// read's contents, a command's output — is the presentation's task,
/// which alone knows whether the entry is expanded.
fn tool_call_result(content: &[ToolCallContent], raw_output: Option<&Value>) -> Option<String> {
    let rendered = content
        .iter()
        .map(|item| match item {
            ToolCallContent::Content(content) => content_block_to_string(&content.content),
            ToolCallContent::Diff(diff) => format!("[diff: {}]", diff.path.display()),
            ToolCallContent::Terminal(terminal) => {
                format!("[terminal: {}]", terminal.terminal_id)
            }
            _ => "[unsupported content type]".to_owned(),
        })
        .collect::<Vec<_>>()
        .join("\n");
    if !rendered.is_empty() {
        return Some(rendered);
    }

    raw_output
        .map(|value| serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()))
}

/// Renders a content block as the text it should contribute to the
/// presentation, with placeholders for non-text blocks.
fn content_block_to_string(block: &ContentBlock) -> String {
    match block {
        ContentBlock::Text(TextContent { text, .. }) => text.clone(),
        ContentBlock::Image(ImageContent { mime_type, .. }) => format!("[Image: {mime_type}]"),
        ContentBlock::Audio(AudioContent { mime_type, .. }) => format!("[Audio: {mime_type}]"),
        ContentBlock::ResourceLink(link) => link.uri.clone(),
        ContentBlock::Resource(resource) => match &resource.resource {
            EmbeddedResourceResource::TextResourceContents(text) => text.uri.clone(),
            EmbeddedResourceResource::BlobResourceContents(blob) => blob.uri.clone(),
            _ => "[Unknown resource type]".to_owned(),
        },
        _ => "[Unknown content type]".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v1::schema::{
        Content, ContentBlock, ContentChunk, SessionConfigOption, SessionConfigOptionCategory,
        SessionConfigSelectOption, SessionUpdate, StopReason, TextContent, ToolCall,
        ToolCallContent, ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, UsageUpdate,
    };

    use super::*;

    fn text_chunk(text: &str) -> ContentChunk {
        ContentChunk::new(ContentBlock::Text(TextContent::new(text)))
    }

    fn announced_call(status: ToolCallStatus) -> SessionUpdate {
        SessionUpdate::ToolCall(ToolCall::new("call-1", "git_commit").status(status))
    }

    fn tool_update(status: ToolCallStatus) -> SessionUpdate {
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call-1",
            ToolCallUpdateFields::default().status(Some(status)),
        ))
    }

    fn model_option(options: &[(&str, &str)]) -> SessionConfigOption {
        SessionConfigOption::select(
            "model",
            "Model",
            options.first().expect("at least one option").0.to_owned(),
            options
                .iter()
                .map(|(value, name)| SessionConfigSelectOption::new((*value).to_owned(), *name))
                .collect::<Vec<_>>(),
        )
        .category(Some(SessionConfigOptionCategory::Model))
    }

    #[test]
    fn a_model_config_option_distills_to_its_selection() {
        let selection = model_selection_from_config_options(&[model_option(&[
            ("m-1", "Model One"),
            ("m-2", "Model Two"),
        ])])
        .expect("the model option is a selection");

        assert_eq!(selection.current(), Some("m-1"));
        assert!(selection.contains("m-2"));
        assert!(!selection.contains("m-3"));
        assert_eq!(selection.values().collect::<Vec<_>>(), vec!["m-1", "m-2"]);
        assert_eq!(
            selection.named_values().collect::<Vec<_>>(),
            vec![("m-1", "Model One"), ("m-2", "Model Two")]
        );
    }

    #[test]
    fn a_session_without_a_model_option_distills_to_no_selection() {
        assert!(model_selection_from_config_options(&[]).is_none());
    }

    #[test]
    fn the_current_model_comes_from_the_selection() {
        let model = model_from_config_options(&[model_option(&[("m-1", "Model One")])]);
        assert_eq!(model.as_deref(), Some("m-1"));
    }

    #[test]
    fn an_agent_chunk_distills_to_text() {
        let mut observator = Observator::new();

        let observations =
            observator.observe(SessionUpdate::AgentMessageChunk(text_chunk("hello")));

        assert_eq!(
            observations,
            vec![Observation::AgentChunk("hello".to_owned())]
        );
    }

    #[test]
    fn a_tool_call_distills_its_announcement() {
        let mut observator = Observator::new();

        let observations = observator.observe(SessionUpdate::ToolCall(
            ToolCall::new("call-1", "read file").status(ToolCallStatus::InProgress),
        ));
        assert_eq!(
            observations,
            vec![Observation::ToolCall {
                id: "call-1".to_owned(),
                title: "read file".to_owned(),
                kind: ToolKind::Other,
                status: ToolStatus::Running,
                parameters: None,
            }]
        );
    }

    #[test]
    fn a_completed_tool_call_update_distills_to_a_status() {
        let mut observator = Observator::new();

        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![Observation::ToolCallUpdate {
                id: "call-1".to_owned(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: None,
            }]
        );
    }

    #[test]
    fn a_terminal_update_fires_the_finish_of_the_announced_call() {
        let mut observator = Observator::new();
        observator.observe(announced_call(ToolCallStatus::InProgress));

        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![
                Observation::ToolCallUpdate {
                    id: "call-1".to_owned(),
                    kind: None,
                    status: Some(ToolStatus::Done),
                    parameters: None,
                    result: None,
                },
                Observation::ToolFinished {
                    name: "git_commit".to_owned(),
                    outcome: ToolOutcome::Success,
                },
            ]
        );
        // A duplicate update does not fire the fact again.
        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![Observation::ToolCallUpdate {
                id: "call-1".to_owned(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: None,
            }]
        );
    }

    #[test]
    fn a_completed_announcement_fires_without_tracking() {
        let mut observator = Observator::new();

        let observations = observator.observe(announced_call(ToolCallStatus::Failed));
        assert_eq!(
            observations,
            vec![
                Observation::ToolCall {
                    id: "call-1".to_owned(),
                    title: "git_commit".to_owned(),
                    kind: ToolKind::Other,
                    status: ToolStatus::Failed,
                    parameters: None,
                },
                Observation::ToolFinished {
                    name: "git_commit".to_owned(),
                    outcome: ToolOutcome::Failure,
                },
            ]
        );
        // The call was not tracked, so a later update fires nothing.
        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![Observation::ToolCallUpdate {
                id: "call-1".to_owned(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: None,
            }]
        );
    }

    #[test]
    fn an_update_for_an_unknown_call_fires_nothing() {
        let mut observator = Observator::new();

        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![Observation::ToolCallUpdate {
                id: "call-1".to_owned(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: None,
            }]
        );
    }

    #[test]
    fn a_non_terminal_update_keeps_the_call_tracked() {
        let mut observator = Observator::new();

        let observations = observator.observe(announced_call(ToolCallStatus::Pending));
        assert_eq!(
            observations,
            vec![Observation::ToolCall {
                id: "call-1".to_owned(),
                title: "git_commit".to_owned(),
                kind: ToolKind::Other,
                status: ToolStatus::Pending,
                parameters: None,
            }]
        );
        let observations = observator.observe(tool_update(ToolCallStatus::InProgress));
        assert!(
            observations
                .iter()
                .all(|observation| !matches!(observation, Observation::ToolFinished { .. }))
        );

        let observations = observator.observe(tool_update(ToolCallStatus::Completed));
        assert_eq!(
            observations,
            vec![
                Observation::ToolCallUpdate {
                    id: "call-1".to_owned(),
                    kind: None,
                    status: Some(ToolStatus::Done),
                    parameters: None,
                    result: None,
                },
                Observation::ToolFinished {
                    name: "git_commit".to_owned(),
                    outcome: ToolOutcome::Success,
                },
            ]
        );
    }

    #[test]
    fn every_stop_reason_maps_to_a_kind() {
        assert_eq!(stop_kind(StopReason::EndTurn), StopKind::EndTurn);
        assert_eq!(stop_kind(StopReason::MaxTokens), StopKind::MaxTokens);
        assert_eq!(stop_kind(StopReason::Cancelled), StopKind::Cancelled);
    }

    #[test]
    fn a_tool_call_distills_its_kind() {
        let mut observator = Observator::new();

        let observations = observator.observe(SessionUpdate::ToolCall(
            ToolCall::new("call-1", "read src/main.rs")
                .kind(agent_client_protocol::v1::schema::ToolKind::Read)
                .status(ToolCallStatus::InProgress),
        ));

        assert_eq!(
            observations,
            vec![Observation::ToolCall {
                id: "call-1".to_owned(),
                title: "read src/main.rs".to_owned(),
                kind: ToolKind::Read,
                status: ToolStatus::Running,
                parameters: None,
            }]
        );
    }

    #[test]
    fn a_read_result_keeps_its_full_content() {
        let mut observator = Observator::new();
        observator.observe(announced_call(ToolCallStatus::InProgress));

        let update = SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call-1",
            ToolCallUpdateFields::default()
                .kind(Some(agent_client_protocol::v1::schema::ToolKind::Read))
                .status(Some(ToolCallStatus::Completed))
                .content(Some(vec![ToolCallContent::Content(Content::new(
                    ContentBlock::Text(TextContent::new("line one\nline two")),
                ))])),
        ));
        let observations = observator.observe(update);

        assert_eq!(
            observations,
            vec![
                Observation::ToolCallUpdate {
                    id: "call-1".to_owned(),
                    kind: Some(ToolKind::Read),
                    status: Some(ToolStatus::Done),
                    parameters: None,
                    result: Some("line one\nline two".to_owned()),
                },
                Observation::ToolFinished {
                    name: "git_commit".to_owned(),
                    outcome: ToolOutcome::Success,
                },
            ]
        );
    }

    #[test]
    fn a_usage_update_distills_the_context_window() {
        let mut observator = Observator::new();

        let observations = observator.observe(SessionUpdate::UsageUpdate(UsageUpdate::new(
            53_000, 200_000,
        )));

        assert_eq!(
            observations,
            vec![Observation::ContextUsage {
                used: 53_000,
                size: 200_000,
            }]
        );
    }
}
