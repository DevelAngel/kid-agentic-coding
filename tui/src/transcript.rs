//! The rethought chat: an append-only transcript, one tab per workflow.
//!
//! A [`Transcript`] is an append-only record of what happened during a
//! run: the user's prompt, the agent's text, the agent's reasoning,
//! tool calls and their outcomes. It is fed with the adapter's neutral
//! observations.
//!
//! A run can hold several workflow sessions — the programming workflow
//! on the main session, delegated commit-fixes on sessions of their
//! own. Each session gets its own tab; the transcript routes every
//! observation to the tab of its session, and the viewer shows one tab
//! at a time.
//!
//! Delegated workflows reuse their tab across runs: a tab's identity
//! is its [`TabKey`] — the workflow's name and its repository
//! ([`RepoPath`]). When a workflow's session closes, its tab strikes
//! through and waits; the next run of the same workflow in the same
//! repository reopens it, with the previous run kept readable above
//! the new run's opening block. A closed tab never receives events
//! again — a run rebinds it to the fresh session, so the maps of open
//! and closed keys stay consistent and two open tabs of one key cannot
//! exist.
//!
//! Compared to a TUI chat model this transcript is lean: it records a
//! flat, ordered sequence instead of nested message/step structures,
//! and it keeps no rendering state (expansion, visibility).

use std::collections::HashMap;

use std::path::PathBuf;

use acp::{Observation, SessionId, StopKind, ToolKind, ToolStatus};
use paths::Directory;

use crate::repo::RepoPath;

/// Progress of a tool call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The tool call is queued or just announced.
    Pending,
    /// The tool call is executing.
    Running,
    /// The tool call finished successfully.
    Done,
    /// The tool call failed.
    Failed,
}

/// One thing that happened, in the order it happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// Text sent by the user.
    User(String),
    /// Text automatically sent by a workflow, opening its session.
    Auto(String),
    /// The system prompt a session was opened with: the contract it
    /// serves under.
    System(String),
    /// Text produced by the agent, stamped with the model that produced it.
    Agent { text: String, model: Option<String> },
    /// A chunk of the agent's reasoning, captured for inspection.
    Thought(String),
    /// A tool call and its progress.
    Tool {
        /// What kind of work the call does: the presentation picks the
        /// input values worth showing from it.
        kind: ToolKind,
        title: String,
        status: Status,
        parameters: Option<String>,
        result: Option<String>,
        /// The call's elicitation waits for the user's answer: the
        /// entry carries the question color until the answer went.
        highlighted: bool,
    },
    /// The outcome of the turn, when the agent did not end it normally.
    Notice(String),
    /// A workflow run's opening block: the run's session id, the model
    /// it runs with once reported, and, when known, its directory.
    /// Every run of a delegated workflow opens its transcript with
    /// one; on a reused tab it separates the runs. The main tab's
    /// block is there from the start — with an empty session id the
    /// main session's adoption fills in — so the adoption never
    /// shifts the entries below it.
    Opening {
        session: String,
        /// The model the run's session reported, if any.
        model: Option<String>,
        directory: Option<PathBuf>,
        /// The directory is the workspace root the main session runs
        /// in, shown as `Workspace Root` rather than `Workspace`.
        workspace_root: bool,
        /// The tab was reused: the block opens with a full-width accent
        /// rule separating the runs.
        separated: bool,
    },
}

/// One workflow session's record: the entries of one tab.
#[derive(Debug)]
struct Tab {
    session: SessionId,
    name: String,
    /// The tab's identity across runs: the workflow's name and the
    /// directory it runs in. A delegated workflow whose session has
    /// closed is reused for the next run of the same workflow in the
    /// same directory; `None` marks the main tab, which is never
    /// reused.
    key: Option<TabKey>,
    entries: Vec<Entry>,
    /// Tool call ids announced in this tab, mapped to their entry.
    tool_ids: HashMap<String, usize>,
    /// The model the agent is currently using, if it has reported one.
    model: Option<String>,
}

/// A delegated workflow tab's identity across runs: the workflow's
/// name and the directory it runs in.
pub(crate) type TabKey = (String, RepoPath);

/// Where a started workflow session runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartedTab {
    /// A closed tab of the same workflow in the same directory was
    /// reused for the run.
    Reused(usize),
    /// A fresh tab was opened for the run.
    Fresh(usize),
}

/// The append-only transcript of a run, one tab per workflow session.
#[derive(Debug)]
pub struct Transcript {
    tabs: Vec<Tab>,
    /// The closed tabs waiting for reuse, by their key. Several runs
    /// of one workflow can be in flight in one directory, so several
    /// keyed tabs of a key can exist; each closed one waits here for
    /// the next run of its key to reuse it.
    closed: HashMap<TabKey, Vec<usize>>,
    /// The tab the viewer shows.
    active: usize,
    /// The directory the main session runs in, shown in its opening
    /// block once the main session has adopted the main tab.
    main_workspace: Option<PathBuf>,
    /// The model the main session was opened with, shown in its
    /// opening block once the main session has adopted the main tab.
    main_model: Option<String>,
}

/// The session id of the main tab before the main session is known.
///
/// The user's first prompt is recorded before any event arrives; the
/// first real session adopts the tab.
const MAIN_PLACEHOLDER: &str = "\u{0}transcript-main";

impl Transcript {
    /// Creates a transcript with the main tab, named `main`, waiting
    /// for the main session to adopt it.
    #[must_use]
    pub fn new(main: impl Into<String>) -> Self {
        Self {
            tabs: vec![Tab {
                session: SessionId::from(MAIN_PLACEHOLDER),
                name: main.into(),
                key: None,
                entries: vec![Entry::Opening {
                    // The session id arrives when the main session
                    // adopts the tab; the empty id renders no session
                    // line until then.
                    session: String::new(),
                    model: None,
                    directory: None,
                    workspace_root: true,
                    separated: false,
                }],
                tool_ids: HashMap::new(),
                model: None,
            }],
            closed: HashMap::new(),
            active: 0,
            main_workspace: None,
            main_model: None,
        }
    }

    /// Sets the directory the main session runs in, shown in the main
    /// tab's opening block. Call before the main session adopts the
    /// tab.
    pub fn main_workspace(&mut self, workspace: Directory) {
        self.main_workspace = Some(workspace.as_path().to_owned());
        if let Some(Entry::Opening { directory, .. }) = self.tabs[0].entries.first_mut() {
            *directory = Some(workspace.as_path().to_owned());
        }
    }

    /// Sets the model the main session was opened with, shown in the
    /// main tab's opening block. Call before the main session adopts
    /// the tab.
    pub fn main_model(&mut self, model: impl Into<String>) {
        let model = model.into();
        self.main_model = Some(model.clone());
        if let Some(Entry::Opening { model: entry, .. }) = self.tabs[0].entries.first_mut() {
            *entry = Some(model);
        }
    }

    /// Opens (or renames) the tab of `session`, without switching to it.
    ///
    /// The first real session adopts the main tab and its entries. The
    /// tab carries no key: only delegated workflows are reused across
    /// runs.
    pub fn open(&mut self, session: &SessionId, name: impl Into<String>) {
        let name = name.into();
        if let Some(tab) = self.tabs.iter_mut().find(|tab| &tab.session == session) {
            tab.name = name;
        } else if self.tabs.len() == 1 && self.tabs[0].session.0.as_ref() == MAIN_PLACEHOLDER {
            // The first real session adopts the main tab and keeps
            // the tab's name.
            self.adopt_main(session);
        } else {
            self.tabs.push(Tab {
                session: session.clone(),
                name,
                key: None,
                entries: Vec::new(),
                tool_ids: HashMap::new(),
                model: None,
            });
        }
    }

    /// The tab a started workflow session runs in: the session's own
    /// tab, a reused closed tab of the same workflow in the same
    /// directory, or a fresh tab.
    ///
    /// Several runs of one workflow can be in flight in one directory
    /// — the explore, implement, verify, and review workflows allow it
    /// — so each run gets its own open tab, keyed the same. A run whose
    /// key has a closed tab reopens that tab.
    pub fn start(
        &mut self,
        session: &SessionId,
        workflow: &str,
        repo: Option<RepoPath>,
        model: Option<String>,
    ) -> StartedTab {
        if let Some(index) = self.tab_of(session) {
            return StartedTab::Reused(index);
        }
        let Some(repo) = repo else {
            return StartedTab::Fresh(self.open_run(session, workflow, None, None, model));
        };
        let key = (workflow.to_owned(), repo);
        if let Some(index) = self.closed.get_mut(&key).and_then(Vec::pop) {
            let directory = key.1.clone();
            self.rebind(index, session, Some(directory), model);
            return StartedTab::Reused(index);
        }
        StartedTab::Fresh(self.open_run(
            session,
            workflow,
            Some(key.1.clone()),
            Some(key.clone()),
            model,
        ))
    }

    /// Closes the tab at `index`: its session has ended, and the tab
    /// waits to be reused for the next run of its key. The main tab
    /// carries no key and is never reused.
    pub fn close(&mut self, index: usize) {
        if let Some(key) = self.tabs[index].key.clone() {
            self.closed.entry(key).or_default().push(index);
        }
    }

    /// Whether the tab at `index` has closed: a delegated workflow's
    /// session has ended and the tab awaits reuse.
    #[must_use]
    pub fn closed(&self, index: usize) -> bool {
        self.tabs[index].key.as_ref().is_some_and(|key| {
            self.closed
                .get(key)
                .is_some_and(|tabs| tabs.contains(&index))
        })
    }

    /// Rebinds a reused tab to a new session of the same workflow in
    /// the same directory, and heads the new run behind a full-width
    /// accent rule: the tab's previous run stays readable above it.
    fn rebind(
        &mut self,
        index: usize,
        session: &SessionId,
        directory: Option<RepoPath>,
        model: Option<String>,
    ) {
        let tab = &mut self.tabs[index];
        tab.session = session.clone();
        // The closed run's tool calls are settled; a fresh map keeps a
        // new run's updates from reaching the old entries.
        tab.tool_ids.clear();
        tab.model = model.clone();
        tab.entries.push(Entry::Opening {
            session: session.0.as_ref().to_owned(),
            model,
            directory: directory.map(|repo| repo.as_path().to_owned()),
            workspace_root: false,
            separated: true,
        });
    }

    /// Opens a fresh tab for a run, headed by the run's opening block.
    fn open_run(
        &mut self,
        session: &SessionId,
        workflow: &str,
        directory: Option<RepoPath>,
        key: Option<TabKey>,
        model: Option<String>,
    ) -> usize {
        let index = self.push(session, workflow, key);
        let tab = &mut self.tabs[index];
        tab.model = model.clone();
        tab.entries.push(Entry::Opening {
            session: session.0.as_ref().to_owned(),
            model,
            directory: directory.map(|repo| repo.as_path().to_owned()),
            workspace_root: false,
            separated: false,
        });
        index
    }

    /// The first real session adopts the main tab: it keeps the tab's
    /// name and fills in the opening block's session id — the header
    /// above every entry the main tab already carries (the system
    /// prompt, the user's first prompt). The block is seeded from the
    /// start, so filling it in never shifts the entries below.
    fn adopt_main(&mut self, session: &SessionId) {
        let directory = self.main_workspace.clone();
        let model = self.main_model.clone();
        let tab = &mut self.tabs[0];
        tab.session = session.clone();
        tab.model = model.clone();
        let Some(Entry::Opening {
            session: entry_session,
            model: entry_model,
            directory: entry_directory,
            workspace_root,
            ..
        }) = tab.entries.first_mut()
        else {
            panic!("the main tab opens with its seeded opening block");
        };
        *entry_session = session.0.as_ref().to_owned();
        *entry_model = model;
        *entry_directory = directory;
        *workspace_root = true;
    }

    /// Pushes a fresh tab, returning its index.
    fn push(&mut self, session: &SessionId, name: &str, key: Option<TabKey>) -> usize {
        self.tabs.push(Tab {
            session: session.clone(),
            name: name.to_owned(),
            key,
            entries: Vec::new(),
            tool_ids: HashMap::new(),
            model: None,
        });
        self.tabs.len().saturating_sub(1)
    }

    /// Shows the tab of `session`, if it exists.
    pub fn activate(&mut self, session: &SessionId) {
        if let Some(index) = self.tab_of(session) {
            self.active = index;
        }
    }

    /// Shows the tab at `index`, if it exists.
    pub fn activate_index(&mut self, index: usize) {
        if index < self.tabs.len() {
            self.active = index;
        }
    }

    /// The index of `session`'s tab.
    #[must_use]
    pub fn tab_of(&self, session: &SessionId) -> Option<usize> {
        self.tabs.iter().position(|tab| &tab.session == session)
    }

    /// The number of tabs.
    #[must_use]
    pub fn tab_count(&self) -> usize {
        self.tabs.len()
    }

    /// The tab names, in order.
    #[must_use]
    pub fn tab_names(&self) -> Vec<&str> {
        self.tabs.iter().map(|tab| tab.name.as_str()).collect()
    }

    /// The shown tab's index.
    #[must_use]
    pub fn active(&self) -> usize {
        self.active
    }

    /// The shown tab's session.
    #[must_use]
    pub fn active_session(&self) -> &SessionId {
        &self.tabs[self.active].session
    }

    /// Records the user's prompt on the shown tab.
    pub fn user(&mut self, text: impl Into<String>) {
        let tab = &mut self.tabs[self.active];
        tab.entries.push(Entry::User(text.into()));
    }

    /// Applies one streamed observation to the tab of `session`.
    ///
    /// An unknown session gets its own tab: the first one adopts the
    /// main tab and keeps its name, later ones start as `session`.
    pub fn apply(&mut self, session: &SessionId, observation: Observation) {
        let index = self.index_of_or_open(session);
        let tab = &mut self.tabs[index];
        match observation {
            Observation::AgentChunk(text) => tab.agent_chunk(text),
            Observation::ThoughtChunk(text) => tab.thought_chunk(text),
            Observation::ToolCall {
                id,
                title,
                kind,
                status,
                parameters,
            } => {
                tab.entries.push(Entry::Tool {
                    kind,
                    title,
                    status: map_status(status),
                    parameters,
                    result: None,
                    highlighted: false,
                });
                tab.tool_ids.insert(id, tab.entries.len().saturating_sub(1));
            }
            Observation::ToolCallUpdate {
                id,
                kind,
                status,
                parameters,
                result,
            } => {
                let Some(&entry_index) = tab.tool_ids.get(&id) else {
                    // An update for a tool call that was never announced.
                    return;
                };
                if let Entry::Tool {
                    kind: entry_kind,
                    status: entry_status,
                    parameters: entry_parameters,
                    result: entry_result,
                    ..
                } = &mut tab.entries[entry_index]
                {
                    if let Some(kind) = kind {
                        *entry_kind = kind;
                    }
                    if let Some(status) = status {
                        *entry_status = map_status(status);
                    }
                    if let Some(parameters) = parameters {
                        *entry_parameters = Some(parameters);
                    }
                    if let Some(result) = result {
                        *entry_result = Some(result);
                    }
                }
            }
            Observation::Model(model) => {
                tab.model = Some(model.clone());
                // The current run's opening block carries the model in
                // its header: the run's last opening block is the
                // current one, even on a reused tab.
                if let Some(Entry::Opening {
                    model: entry_model, ..
                }) = tab
                    .entries
                    .iter_mut()
                    .rev()
                    .find(|entry| matches!(entry, Entry::Opening { .. }))
                {
                    *entry_model = Some(model);
                }
            }
            // The finished fact is redundant for display: the tool
            // entry's status already arrived on the update.
            Observation::ToolFinished { .. } => {}
            // The context usage is a status-line concern, not a
            // transcript entry: the viewer keeps it per session and
            // shows it below the prompt.
            Observation::ContextUsage { .. } => {}
        }
    }

    /// The index of `session`'s tab, opening one if there is none: the
    /// first real session adopts the main tab and keeps its name,
    /// later ones start as `session`.
    fn index_of_or_open(&mut self, session: &SessionId) -> usize {
        if let Some(index) = self.tab_of(session) {
            return index;
        }
        if self.tabs.len() == 1 && self.tabs[0].session.0.as_ref() == MAIN_PLACEHOLDER {
            self.adopt_main(session);
            return 0;
        }
        self.tabs.push(Tab {
            session: session.clone(),
            name: "session".to_owned(),
            key: None,
            entries: Vec::new(),
            tool_ids: HashMap::new(),
            model: None,
        });
        self.tabs.len().saturating_sub(1)
    }

    /// Records how the session's turn ended, pushing a notice for an
    /// abnormal stop.
    pub fn finish(&mut self, session: &SessionId, stop: StopKind) {
        let index = self.index_of_or_open(session);
        if let Some(text) = stop_text(stop) {
            self.tabs[index]
                .entries
                .push(Entry::Notice(text.to_owned()));
        }
    }

    /// Records the system prompt the main session was opened with, as
    /// the main tab's first entry: the contract the session runs
    /// under, above everything the conversation adds.
    pub fn system(&mut self, text: impl Into<String>) {
        if let Some(tab) = self.tabs.first_mut() {
            tab.entries.push(Entry::System(text.into()));
        }
    }

    /// Records a free-form notice on the main tab.
    pub fn notice(&mut self, text: impl Into<String>) {
        if let Some(tab) = self.tabs.first_mut() {
            tab.entries.push(Entry::Notice(text.into()));
        }
    }

    /// Records a free-form notice on the tab of `session`.
    pub fn notice_on(&mut self, session: &SessionId, text: impl Into<String>) {
        let index = self.index_of_or_open(session);
        self.tabs[index].entries.push(Entry::Notice(text.into()));
    }

    /// Marks the session's tool call as highlighted — the call whose
    /// elicitation waits for the user's answer — or clears the mark.
    /// A call that was never announced is silently ignored: its
    /// announcement may still be on its way.
    pub fn highlight_tool_call(&mut self, session: &SessionId, id: &str, highlighted: bool) {
        let index = self.index_of_or_open(session);
        let Some(&entry_index) = self.tabs[index].tool_ids.get(id) else {
            return;
        };
        if let Entry::Tool {
            highlighted: entry_highlighted,
            ..
        } = &mut self.tabs[index].entries[entry_index]
        {
            *entry_highlighted = highlighted;
        }
    }

    /// Records a prompt a workflow sent automatically to open its
    /// `session`'s first turn.
    pub fn auto_on(&mut self, session: &SessionId, text: impl Into<String>) {
        let index = self.index_of_or_open(session);
        self.tabs[index].entries.push(Entry::Auto(text.into()));
    }

    /// Records the system prompt the `session` was opened with.
    pub fn system_on(&mut self, session: &SessionId, text: impl Into<String>) {
        let index = self.index_of_or_open(session);
        self.tabs[index].entries.push(Entry::System(text.into()));
    }

    /// The shown tab's entries, in order.
    #[must_use]
    pub fn entries(&self) -> &[Entry] {
        &self.tabs[self.active].entries
    }

    /// Renders the shown tab as plain text.
    #[must_use]
    pub fn render(&self) -> String {
        let mut lines = Vec::new();
        for entry in self.entries() {
            match entry {
                Entry::User(text) => lines.push(format!("user: {text}")),
                Entry::Auto(text) => lines.push(format!("auto: {text}")),
                Entry::System(text) => lines.push(format!("system prompt: {text}")),
                Entry::Agent { text, .. } => lines.push(text.clone()),
                Entry::Thought(text) => lines.push(format!("· {text}")),
                Entry::Tool { title, status, .. } => {
                    lines.push(format!("  - {title} ({})", status_word(*status)));
                }
                Entry::Notice(text) => lines.push(text.clone()),
                Entry::Opening {
                    session,
                    model,
                    directory,
                    workspace_root,
                    ..
                } => {
                    lines.push(format!("session: {session}"));
                    if let Some(model) = model {
                        lines.push(format!("model: {model}"));
                    }
                    if let Some(directory) = directory {
                        let label = if *workspace_root {
                            "workspace root"
                        } else {
                            "workspace"
                        };
                        lines.push(format!("{label}: {}", directory.display()));
                    }
                }
            }
        }
        lines.join("\n")
    }
}

impl Tab {
    fn agent_chunk(&mut self, text: String) {
        // Whitespace-only chunks carry no answer; letting them open an
        // entry would render as nothing but blank padding rows.
        if text.trim().is_empty() {
            return;
        }
        match self.entries.last_mut() {
            Some(Entry::Agent { text: open, .. }) => open.push_str(&text),
            _ => self.entries.push(Entry::Agent {
                text,
                model: self.model.clone(),
            }),
        }
    }

    fn thought_chunk(&mut self, text: String) {
        if text.trim().is_empty() {
            return;
        }
        match self.entries.last_mut() {
            Some(Entry::Thought(open)) => open.push_str(&text),
            _ => self.entries.push(Entry::Thought(text)),
        }
    }
}

/// Maps the adapter's tool status onto the transcript's [`Status`].
fn map_status(status: ToolStatus) -> Status {
    match status {
        ToolStatus::Pending => Status::Pending,
        ToolStatus::Running => Status::Running,
        ToolStatus::Done => Status::Done,
        ToolStatus::Failed => Status::Failed,
    }
}

/// The transcript text for a stop that is not [`StopKind::EndTurn`].
fn stop_text(stop: StopKind) -> Option<&'static str> {
    match stop {
        StopKind::EndTurn => None,
        StopKind::Cancelled => Some("Session cancelled."),
        StopKind::MaxTokens => Some("Session stopped: maximum tokens reached."),
        StopKind::MaxTurnRequests => Some("Session stopped: maximum turn requests reached."),
        StopKind::Refusal => Some("Session stopped: the agent refused the request."),
        StopKind::Other => Some("Session stopped."),
    }
}

/// The transcript word for a tool call status.
pub(crate) fn status_word(status: Status) -> &'static str {
    match status {
        Status::Pending => "pending",
        Status::Running => "running",
        Status::Done => "done",
        Status::Failed => "failed",
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn session(name: &str) -> SessionId {
        SessionId::from(name.to_owned())
    }

    #[test]
    fn agent_chunks_stream_into_a_single_entry() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(&session("main"), Observation::AgentChunk("2+2 is".into()));
        transcript.apply(&session("main"), Observation::AgentChunk(" 4.".into()));

        assert_eq!(transcript.entries().len(), 2);
        let Entry::Agent { text, .. } = &transcript.entries()[1] else {
            panic!("expected an agent entry");
        };
        assert_eq!(text, "2+2 is 4.");
    }

    #[test]
    fn a_whitespace_only_agent_chunk_opens_no_entry() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        for chunk in ["", "  ", "\n\n", "\t"] {
            transcript.apply(&session("main"), Observation::AgentChunk(chunk.into()));
        }

        // The adoption's opening block is the only entry: no agent
        // entry for blank chunks.
        assert_eq!(transcript.entries().len(), 1);
        assert!(matches!(&transcript.entries()[0], Entry::Opening { .. }));
    }

    #[test]
    fn a_tool_call_breaks_the_agent_stream() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(&session("main"), Observation::AgentChunk("before".into()));
        transcript.apply(
            &session("main"),
            Observation::ToolCall {
                id: "call-1".into(),
                title: "read file".into(),
                kind: ToolKind::Other,
                status: ToolStatus::Running,
                parameters: None,
            },
        );
        transcript.apply(&session("main"), Observation::AgentChunk("after".into()));

        assert_eq!(transcript.entries().len(), 4);
        assert!(matches!(transcript.entries()[2], Entry::Tool { .. }));
    }

    #[test]
    fn thought_chunks_stream_into_a_single_entry() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(&session("main"), Observation::ThoughtChunk("let me".into()));
        transcript.apply(&session("main"), Observation::ThoughtChunk(" think".into()));
        transcript.apply(&session("main"), Observation::ThoughtChunk("   ".into()));

        assert_eq!(transcript.entries().len(), 2);
        assert!(matches!(
            &transcript.entries()[1],
            Entry::Thought(text) if text == "let me think"
        ));
    }

    #[test]
    fn tool_updates_follow_the_announced_call() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(
            &session("main"),
            Observation::ToolCall {
                id: "call-1".into(),
                title: "read_file".into(),
                kind: ToolKind::Other,
                status: ToolStatus::Pending,
                parameters: Some(r#"{"path": "a.txt"}"#.into()),
            },
        );
        transcript.apply(
            &session("main"),
            Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: Some("1 line".into()),
            },
        );

        let Entry::Tool { status, result, .. } = &transcript.entries()[1] else {
            panic!("expected a tool entry");
        };
        assert_eq!(*status, Status::Done);
        assert_eq!(result.as_deref(), Some("1 line"));
    }

    #[test]
    fn an_update_for_an_unknown_call_is_ignored() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(
            &session("main"),
            Observation::ToolCallUpdate {
                id: "nope".into(),
                kind: None,
                status: Some(ToolStatus::Done),
                parameters: None,
                result: None,
            },
        );

        // Only the adoption's opening block remains: the unknown call
        // opened nothing.
        assert_eq!(transcript.entries().len(), 1);
        assert!(matches!(&transcript.entries()[0], Entry::Opening { .. }));
    }

    #[test]
    fn agent_text_is_stamped_with_the_current_model() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.apply(&session("main"), Observation::Model("qwen".into()));
        transcript.apply(&session("main"), Observation::AgentChunk("hi".into()));
        transcript.apply(&session("main"), Observation::Model("other".into()));

        let Entry::Agent { model, .. } = &transcript.entries()[1] else {
            panic!("expected an agent entry");
        };
        assert_eq!(model.as_deref(), Some("qwen"));
    }

    #[test]
    fn finish_pushes_a_notice_only_for_an_abnormal_stop() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.finish(&session("main"), StopKind::MaxTokens);
        assert!(matches!(&transcript.entries()[1], Entry::Notice(_)));

        let mut clean = Transcript::new("programming");
        clean.open(&session("main"), "programming");
        clean.finish(&session("main"), StopKind::EndTurn);
        // Only the adoption's opening block: no notice for a clean stop.
        assert_eq!(clean.entries().len(), 1);
        assert!(matches!(&clean.entries()[0], Entry::Opening { .. }));
    }

    #[test]
    fn a_started_run_records_the_reported_model_in_its_opening_block() {
        let mut transcript = Transcript::new("programming");
        transcript.start(
            &session("fix"),
            "commit-fix",
            Some(RepoPath::for_tests("/repo")),
            Some("qwen".to_owned()),
        );
        transcript.activate(&session("fix"));

        assert!(matches!(
            &transcript.entries()[0],
            Entry::Opening {
                model: Some(model),
                ..
            } if model == "qwen"
        ));
        // Later agent text is stamped with the reported model, before
        // any Model observation arrives.
        transcript.apply(&session("fix"), Observation::AgentChunk("hi".into()));
        let Entry::Agent { model, .. } = &transcript.entries()[1] else {
            panic!("expected an agent entry");
        };
        assert_eq!(model.as_deref(), Some("qwen"));
    }

    #[test]
    fn the_render_keeps_the_order_and_skips_tool_results() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.user("What is 2+2?");
        transcript.apply(
            &session("main"),
            Observation::ToolCall {
                id: "call-1".into(),
                title: "read_file".into(),
                kind: ToolKind::Other,
                status: ToolStatus::Done,
                parameters: None,
            },
        );
        transcript.apply(
            &session("main"),
            Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: None,
                parameters: None,
                result: Some("42".into()),
            },
        );
        transcript.apply(&session("main"), Observation::AgentChunk("It is 4.".into()));

        assert_eq!(
            transcript.render(),
            "session: main\nuser: What is 2+2?\n  - read_file (done)\nIt is 4."
        );
    }

    #[test]
    fn every_session_gets_its_own_tab() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("main"), "programming");
        transcript.user("Fix the parser");
        transcript.open(&session("fix"), "commit-fix");
        transcript.apply(
            &session("fix"),
            Observation::AgentChunk("committing".into()),
        );

        assert_eq!(transcript.tab_count(), 2);
        assert_eq!(transcript.tab_names(), vec!["programming", "commit-fix"]);
        // The user entry lives on the main tab, below the adoption's
        // opening block…
        assert!(matches!(&transcript.entries()[0], Entry::Opening { .. }));
        assert!(matches!(&transcript.entries()[1], Entry::User(_)));
        // …and the fix's agent text on its own.
        transcript.activate(&session("fix"));
        assert_eq!(transcript.active(), 1);
        assert!(matches!(&transcript.entries()[0], Entry::Agent { .. }));
    }

    #[test]
    fn reopening_a_session_renames_its_tab() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("fix"), "session");
        transcript.open(&session("fix"), "commit-fix");

        assert_eq!(transcript.tab_count(), 1);
        assert_eq!(transcript.tab_names(), vec!["commit-fix"]);
    }

    #[test]
    fn an_auto_prompt_is_recorded_on_the_workflow_tab() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("fix"), "commit-fix");
        transcript.auto_on(&session("fix"), "Fix the failing tests.");

        assert!(matches!(
            &transcript.entries()[1],
            Entry::Auto(text) if text == "Fix the failing tests."
        ));
        assert!(transcript.render().contains("auto: Fix the failing tests."));
    }

    #[test]
    fn a_system_prompt_is_recorded_as_its_own_entry() {
        let mut transcript = Transcript::new("programming");
        transcript.open(&session("fix"), "commit-fix");
        transcript.system_on(&session("fix"), "Finish by calling `git_commit`.");

        assert!(matches!(
            &transcript.entries()[1],
            Entry::System(text) if text == "Finish by calling `git_commit`."
        ));
        assert!(
            transcript
                .render()
                .contains("system prompt: Finish by calling `git_commit`.")
        );
    }

    #[test]
    fn a_reused_tab_rebinds_its_session_and_separates_its_runs() {
        let mut transcript = Transcript::new("programming");
        assert!(matches!(
            transcript.start(
                &session("fix-1"),
                "commit-fix",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Fresh(1)
        ));
        transcript.auto_on(&session("fix-1"), "Fix the first failure.");
        transcript.close(1);

        assert!(matches!(
            transcript.start(
                &session("fix-2"),
                "commit-fix",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Reused(1)
        ));
        transcript.auto_on(&session("fix-2"), "Fix the second failure.");

        // The tab answers to the new session only.
        assert_eq!(transcript.tab_of(&session("fix-1")), None);
        assert_eq!(transcript.tab_of(&session("fix-2")), Some(1));

        transcript.activate(&session("fix-2"));
        let entries = transcript.entries();
        // The first run opened with its session id and directory…
        assert!(matches!(
            &entries[0],
            Entry::Opening {
                session,
                directory,
                separated: false,
                ..
            } if session == "fix-1"
                && directory.as_deref() == Some(Path::new("/repo"))
        ));
        assert!(matches!(
            &entries[1],
            Entry::Auto(text) if text == "Fix the first failure."
        ));
        // …and the reused run opens behind an accent rule, separating
        // the runs.
        assert!(matches!(
            &entries[2],
            Entry::Opening {
                session,
                directory,
                separated: true,
                ..
            } if session == "fix-2"
                && directory.as_deref() == Some(Path::new("/repo"))
        ));
        assert!(matches!(
            &entries[3],
            Entry::Auto(text) if text == "Fix the second failure."
        ));
        assert_eq!(
            transcript.render(),
            "session: fix-1\nworkspace: /repo\nauto: Fix the first failure.\nsession: fix-2\nworkspace: /repo\nauto: Fix the second failure."
        );
    }

    #[test]
    fn concurrent_runs_of_one_workflow_get_their_own_keyed_tabs() {
        let mut transcript = Transcript::new("programming");
        assert!(matches!(
            transcript.start(
                &session("fix-1"),
                "commit-fix",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Fresh(1)
        ));

        // The explore, implement, verify, and review workflows allow
        // several runs in one directory: the second run opens its own
        // keyed tab beside the first.
        assert!(matches!(
            transcript.start(
                &session("fix-2"),
                "commit-fix",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Fresh(2)
        ));
        assert!(transcript.tab_of(&session("fix-2")) == Some(2));

        // A closed tab of the key is reused; the still-open one is not.
        transcript.close(1);
        assert!(matches!(
            transcript.start(
                &session("fix-3"),
                "commit-fix",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Reused(1)
        ));
    }

    #[test]
    fn every_concurrent_tab_of_a_key_closes_and_is_reusable() {
        let mut transcript = Transcript::new("programming");
        let StartedTab::Fresh(first) = transcript.start(
            &session("explore-1"),
            "explore",
            Some(RepoPath::for_tests("/repo")),
            None,
        ) else {
            panic!("the first run opens a fresh tab");
        };
        let StartedTab::Fresh(second) = transcript.start(
            &session("explore-2"),
            "explore",
            Some(RepoPath::for_tests("/repo")),
            None,
        ) else {
            panic!("the concurrent run opens its own fresh tab");
        };
        assert_ne!(first, second, "the concurrent runs have their own tabs");

        // Each run's tab closes on its own and is marked closed.
        transcript.close(first);
        assert!(transcript.closed(first));
        assert!(!transcript.closed(second), "the sibling still runs");

        // The second run's tab closes too; both wait for reuse.
        transcript.close(second);
        assert!(transcript.closed(second));

        // The next run reopens the latest closed tab of the key.
        assert!(matches!(
            transcript.start(
                &session("explore-3"),
                "explore",
                Some(RepoPath::for_tests("/repo")),
                None,
            ),
            StartedTab::Reused(index) if index == second
        ));
        assert!(!transcript.closed(second));
        assert!(transcript.closed(first), "the older tab stays closed");
    }
}
