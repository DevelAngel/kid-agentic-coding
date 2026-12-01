use super::{Defined, Running, Started, Workflow, WorkflowDefinition, WorkflowPrompt};
use crate::{Tool, ToolCall, ToolSet};
use derive_more::{Deref, Display};
use serde_json::Value;
use std::error::Error;
use std::fmt;

/// Adds the tools every workflow speaks to `tools`: the question tool
/// every session's agent asks the user through, whatever workflow the
/// session runs.
fn every_workflow_tools(tools: ToolSet) -> ToolSet {
    tools.with(Tool::new(question_tools::ASK_TOOL))
}

const COMMIT_FIX_ENTRY_TOOL: &str = "git_commit_with_fix";

/// The entry tool of the explore workflow.
const EXPLORE_ENTRY_TOOL: &str = "explore_repo";

/// The entry tool of the implement workflow.
const IMPLEMENT_ENTRY_TOOL: &str = "implement_task";

/// The explore session's completion tool: its successful call with the
/// summary ends the workflow.
const EXPLORE_SUMMARY_TOOL: &str = "explore_summary";

/// The explore session's abort tool, by which the explore agent ends
/// the workflow with an error.
const EXPLORE_ABORT_TOOL: &str = "explore_abort";

/// The implement session's completion tool: its successful call with
/// the summary ends the workflow.
const IMPLEMENT_SUMMARY_TOOL: &str = "implement_summary";

/// The implement session's abort tool, by which the implement agent
/// ends the workflow with an error.
const IMPLEMENT_ABORT_TOOL: &str = "implement_abort";

/// The entry tool of the verify workflow.
const VERIFY_ENTRY_TOOL: &str = "verify_change";

/// The verify session's completion tool: its successful call with the
/// report ends the workflow as a pass.
const VERIFY_SUMMARY_TOOL: &str = "verify_summary";

/// The verify session's abort tool, by which the verify agent ends the
/// workflow with an error: the deficiencies it found, or why the
/// change could not be reviewed at all.
const VERIFY_ABORT_TOOL: &str = "verify_abort";

/// The entry tool of the review workflow.
const REVIEW_ENTRY_TOOL: &str = "review_spec";

/// The review session's completion tool: its successful call with the
/// report ends the workflow as a pass — the change fulfills the spec.
const REVIEW_SUMMARY_TOOL: &str = "review_summary";

/// The review session's abort tool, by which the review agent ends the
/// workflow with an error: the deviations it found, or why the change
/// could not be reviewed at all.
const REVIEW_ABORT_TOOL: &str = "review_abort";

/// The entry tool of the specify workflow.
const SPECIFY_ENTRY_TOOL: &str = "specify_task";

/// The specify session's completion tool: its successful call with the
/// spec ends the workflow.
const SPECIFY_SUMMARY_TOOL: &str = "specify_summary";

/// The specify session's abort tool, by which the specify agent ends
/// the workflow with an error.
const SPECIFY_ABORT_TOOL: &str = "specify_abort";

/// The entry server the agent addresses for the commit-fix workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `commit_fix_open::SERVER_NAME`;
/// the workflow crate cannot depend on that crate, which depends back
/// on it.
const COMMIT_FIX_OPEN_SERVER: &str = "git-commit-fix-open-tools";

/// The fix session's abort tool, by which the fix agent ends the
/// workflow with an error.
const COMMIT_FIX_ABORT_TOOL: &str = git_tools::ABORT_TOOL;
/// The fix session's git tools server, as the agent addresses it: MCP
/// tool names are qualified with their server.
const COMMIT_FIX_GIT_TOOLS_SERVER: &str = git_tools::SERVER_NAME;

/// The question tool every session can ask the user through, and its
/// server, as the agent addresses them.
const QUESTION_ASK_TOOL: &str = question_tools::ASK_TOOL;
const QUESTION_TOOLS_SERVER: &str = question_tools::SERVER_NAME;

/// The entry server the agent addresses for the explore workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `explore_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const EXPLORE_OPEN_SERVER: &str = "explore-open-tools";

/// The explore session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `explore_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const EXPLORE_SESSION_SERVER: &str = "explore-session-tools";

/// The entry server the agent addresses for the implement workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `implement_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const IMPLEMENT_OPEN_SERVER: &str = "implement-open-tools";

/// The implement session's own tools server, as the agent addresses
/// it: MCP tool names are qualified with their server.
///
/// It mirrors `implement_tools::SERVER_NAME`; the workflow crate
/// cannot depend on that crate, which depends back on it.
const IMPLEMENT_SESSION_SERVER: &str = "implement-session-tools";

/// The entry server the agent addresses for the verify workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `verify_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const VERIFY_OPEN_SERVER: &str = "verify-open-tools";

/// The verify session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `verify_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const VERIFY_SESSION_SERVER: &str = "verify-session-tools";

/// The entry server the agent addresses for the review workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `review_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const REVIEW_OPEN_SERVER: &str = "review-open-tools";

/// The review session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `review_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const REVIEW_SESSION_SERVER: &str = "review-session-tools";

/// The entry server the agent addresses for the specify workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `specify_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPECIFY_OPEN_SERVER: &str = "specify-open-tools";

/// The specify session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `specify_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPECIFY_SESSION_SERVER: &str = "specify-session-tools";

/// Why a parameter value is not acceptable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParameterError {
    name: &'static str,
}

impl Display for ParameterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "`{}` must be a non-empty string", self.name)
    }
}

impl Error for ParameterError {}

/// Declares a parameter newtype: a trimmed, non-empty string that
/// validates itself on construction and on deserialization — its
/// consumers never re-check.
macro_rules! non_empty_parameter {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, Deref, Display, serde::Deserialize, serde::Serialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);

        impl $name {
            /// Creates the value from a non-empty, non-blank string.
            pub fn new(value: &str) -> Result<Self, ParameterError> {
                let value = value.trim();
                if value.is_empty() {
                    return Err(ParameterError { name: stringify!($name) });
                }
                Ok(Self(value.to_owned()))
            }
        }

        impl TryFrom<String> for $name {
            type Error = ParameterError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(&value)
            }
        }
    };
}

non_empty_parameter!(
    /// The Git repository the fix runs in, as the agent named it:
    /// absolute, or relative to the session directory.
    ///
    /// A lexical name only — unlike `paths::Directory`,
    /// it is not checked against the file system. The runner resolves
    /// and validates the path when the fix session opens.
    RepoLocation
);
non_empty_parameter!(
    /// The session contract a workflow's system prompt carries: the
    /// rules that hold for every prompt of a session, independent of
    /// the task a prompt carries. A trimmed, non-empty string,
    /// validated once where the workflow defines it — its consumers
    /// never re-check.
    SessionContract
);
non_empty_parameter!(
    /// One-line summary of the change, for a human skimming the fix
    /// session's queue.
    Tldr
);
non_empty_parameter!(
    /// The problem or motivation: why this change is needed.
    Why
);
non_empty_parameter!(
    /// What changed or should change, in prose — not a diff or file
    /// list.
    What
);
non_empty_parameter!(
    /// The question an explore session answers about a directory: the
    /// bounded thing to find out, not a task to perform.
    Question
);
non_empty_parameter!(
    /// The task an implement session carries out: the change to make
    /// in the directory, in prose — not a diff or file list.
    Task
);
non_empty_parameter!(
    /// The requirements a review session judges a change against, in
    /// prose: what the change must fulfill, not how the code is
    /// written.
    Spec
);

#[derive(Default)]
#[cfg_attr(test, derive(Debug))]
pub struct Programming;

#[derive(Default)]
pub struct Planning;

/// The explore workflow's kind: a read-only research session about one
/// directory, ended by its summary.
#[cfg_attr(test, derive(Debug))]
pub struct Explore {
    request: ExploreRequest,
}

/// The implement workflow's kind: a write session that carries out one
/// task in one directory, ended by its summary.
#[cfg_attr(test, derive(Debug))]
pub struct Implement {
    request: ImplementRequest,
}

/// The verify workflow's kind: a read-only review session that judges
/// one change in one directory against the quality requirements,
/// ended by its verdict.
#[cfg_attr(test, derive(Debug))]
pub struct Verify {
    request: VerifyRequest,
}

/// The review workflow's kind: a read-only session that checks one
/// change in one directory against the requirements its request
/// carries, ended by its verdict.
#[cfg_attr(test, derive(Debug))]
pub struct Review {
    request: ReviewRequest,
}

/// The specify workflow's kind: an interactive read-only session that
/// develops a shared understanding of one task in one directory with
/// the caller, ended by its spec.
#[cfg_attr(test, derive(Debug))]
pub struct Specify {
    request: SpecifyRequest,
}

/// The explore entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: exploring works on any folder.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct ExploreRequest {
    pub cwd: RepoLocation,
    pub question: Question,
}

impl ExploreRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, question: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            question: Question::new(question)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The implement entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: implementing works in any folder the agent can write.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct ImplementRequest {
    pub cwd: RepoLocation,
    pub task: Task,
}
impl ImplementRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, task: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            task: Task::new(task)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The verify entry request, as the entry tool's input carries it and
/// as the runner builds it.
///
/// It names the change to review the way a commit-fix request names
/// the change to commit: a one-line summary, the motivation, and what
/// changed — the reviewer reads the change in the directory, the
/// request tells it what it is looking at and why it exists.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: reviewing works in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct VerifyRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
}

impl VerifyRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, tldr: &str, why: &str, what: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The review entry request, as the entry tool's input carries it and
/// as the runner builds it.
///
/// The request carries the two things the reviewer cannot find on its
/// own: the requirements in prose — what the change must fulfill, not
/// how the code is written — and the change under review. The entry
/// tool names the directory `cwd` — the agent passes the directory the
/// way it names a working directory — and the field mirrors that wire
/// name. The directory need not be a Git repository: reviewing works
/// in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct ReviewRequest {
    pub cwd: RepoLocation,
    pub spec: Spec,
    pub what: What,
}

impl ReviewRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, spec: &str, what: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            spec: Spec::new(spec)?,
            what: What::new(what)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The specify entry request, as the entry tool's input carries it and
/// as the runner builds it.
///
/// The request carries the task to specify, in prose — it may be
/// under-specified: sharpening it is the specify session's job. The
/// entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: specifying works in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SpecifyRequest {
    pub cwd: RepoLocation,
    pub task: Task,
}

impl SpecifyRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, task: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            task: Task::new(task)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

impl Explore {
    /// The entry tool call that starts an explore workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &ExploreRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(EXPLORE_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the explore request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(EXPLORE_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(EXPLORE_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("explore")
            .entered_by(Tool::new(EXPLORE_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Implement {
    /// The entry tool call that starts an implement workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &ImplementRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(IMPLEMENT_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the implement request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(IMPLEMENT_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(IMPLEMENT_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("implement")
            .entered_by(Tool::new(IMPLEMENT_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Verify {
    /// The entry tool call that starts a verify workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &VerifyRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(VERIFY_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the verify request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(VERIFY_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(VERIFY_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("verify")
            .entered_by(Tool::new(VERIFY_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Review {
    /// The entry tool call that starts a review workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &ReviewRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(REVIEW_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the review request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(REVIEW_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(REVIEW_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("review")
            .entered_by(Tool::new(REVIEW_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Specify {
    /// The entry tool call that starts a specify workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &SpecifyRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(SPECIFY_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the specify request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(SPECIFY_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(SPECIFY_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("specify")
            .entered_by(Tool::new(SPECIFY_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

#[cfg_attr(test, derive(Debug))]
pub struct CommitFix {
    request: CommitFixRequest,
}
impl CommitFix {
    /// The entry tool call that starts a commit-fix workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &CommitFixRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(COMMIT_FIX_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the commit-fix request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let commit = Tool::new("git_commit");
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(Tool::new("git_status"))
                .with(Tool::new("git_diff"))
                .with(commit.clone())
                .with(Tool::new(git_tools::ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("commit-fix")
            .entered_by(Tool::new(COMMIT_FIX_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(commit)
    }
}

/// The commit-fix entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the repository `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct CommitFixRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
    #[serde(default)]
    pub amend: bool,
}

impl CommitFixRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(
        cwd: &str,
        tldr: &str,
        why: &str,
        what: &str,
        amend: bool,
    ) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
            amend,
        })
    }

    /// The request the entry tool's input carries.
    ///
    /// The parameter newtypes carry the validation: a missing field or
    /// an empty, blank, or non-string value is an invalid parameter.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntryError {
    NotEntryTool,
    InvalidParameters(String),
}

pub trait InitialWorkflow {
    fn initial() -> Self;
}

/// The prompt a continuation tool sends into a stopped workflow's
/// session: the session's history holds the task and the progress, so
/// the continuation stays bare.
#[must_use]
pub fn continuation_prompt() -> WorkflowPrompt {
    WorkflowPrompt::new("Continue.".to_owned())
}

pub trait WorkflowPromptProvider {
    fn prompt(&self, prompt: String) -> WorkflowPrompt;
}

impl WorkflowPromptProvider for Workflow<Programming, Started> {
    fn prompt(&self, prompt: String) -> WorkflowPrompt {
        WorkflowPrompt::new(format!(
            "Handle programming tasks within the Programming workflow.\n\n{prompt}"
        ))
    }
}

impl WorkflowPromptProvider for Workflow<Programming, Running> {
    fn prompt(&self, prompt: String) -> WorkflowPrompt {
        WorkflowPrompt::new(prompt)
    }
}

impl Workflow<Programming, Defined> {
    /// The system prompt the main session opens with.
    ///
    /// The contract is static per workflow: which rules hold for every
    /// prompt of the session, independent of the task a prompt carries.
    /// It travels as the session's `systemPrompt` (append mode), so the
    /// per-request prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Programming workflow: the per-request \
             prompt carries the task.\n\n\
             Do not use the shell tool. The MCP servers' tools have \
             priority: when a server offers a tool for a step of the \
             task, call that tool instead of a shell command.\n\n\
             The Programming workflow has transitive workflows: calling \
             the `{COMMIT_FIX_ENTRY_TOOL}` tool of the \
             `{COMMIT_FIX_OPEN_SERVER}` server enters a commit-fix \
             workflow, which commits in its own session; several \
             commit-fix workflows can be in flight at once.\n\n\
             Calling the `{EXPLORE_ENTRY_TOOL}` tool of the \
             `{EXPLORE_OPEN_SERVER}` server enters an explore workflow, \
             which researches a question about a directory in its own \
             read-only session and returns a summary; several explore \
             workflows can be in flight at once.\n\n\
             Calling the `{IMPLEMENT_ENTRY_TOOL}` tool of the \
             `{IMPLEMENT_OPEN_SERVER}` server enters an implement \
             workflow, which carries out a task in a directory in its \
             own write session and returns a summary of what changed; \
             several implement workflows can be in flight at once.\n\n\
             Calling the `{VERIFY_ENTRY_TOOL}` tool of the \
             `{VERIFY_OPEN_SERVER}` server enters a verify workflow, \
             which reviews a change in a directory in its own \
             read-only session against the quality requirements — \
             idiomatic style for the language, the newtype, builder, \
             and type-state patterns where they fit, and invariants \
             checked at compile time rather than at run time — and \
             reports its verdict; several verify workflows can be in \
             flight at once.\n\n\
             Implement and verify form the implement loop: enter an \
             implement workflow for a task, then a verify workflow for \
             the change it made. A change the verify workflow reports \
             deficient comes back as an error naming the \
             deficiencies: enter an implement workflow again to fix \
             them, and verify again. The loop is closed when a verify \
             workflow reports the change as meeting the requirements.\n\n\
             Calling the `{REVIEW_ENTRY_TOOL}` tool of the \
             `{REVIEW_OPEN_SERVER}` server enters a review workflow, \
             which checks a change in a directory against the \
             requirements its request carries, in its own read-only \
             session, and reports whether the change fulfills the \
             spec; several review workflows can be in flight at \
             once.\n\n\
             Review sits beside verify: verify judges how the code is \
             written, review judges what it does against the spec. A \
             change the review reports deviating comes back as an \
             error naming the deviations: enter an implement workflow \
             to close the gaps, and review again.\n\n\
             Calling the `{SPECIFY_ENTRY_TOOL}` tool of the \
             `{SPECIFY_OPEN_SERVER}` server enters a specify workflow, \
             which develops a shared understanding of a task in its \
             own read-only session: it interviews you in rounds of \
             questions until every decision is settled, and reports \
             the spec — the requirements, the decisions, and, when the \
             task was broken down, the components and their tasks. \
             Enter a specify workflow for a task whose subtasks are \
             not yet precise enough to implement, before entering an \
             implement workflow for it. The specify workflow is \
             exclusive: only one specify workflow can be in flight at \
             a time — enter the next one once the previous has \
             ended, also for tasks in different repositories."
        ))
        .expect("the workflow's contract is static and non-empty")
    }
}

impl InitialWorkflow for Workflow<Programming, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(
            WorkflowDefinition::default()
                .named("programming")
                .with_tools(every_workflow_tools(ToolSet::default())),
        )
    }
}

impl InitialWorkflow for Workflow<Planning, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(
            WorkflowDefinition::default()
                .named("planning")
                .with_tools(every_workflow_tools(ToolSet::default())),
        )
    }
}

impl Workflow<Programming, Running> {
    /// Enters a commit-fix workflow for an entry tool `call`.
    ///
    /// The caller stays running: several commit-fix workflows for
    /// different repositories can be in flight at once, so the entry
    /// does not hold the caller.
    pub fn enter(&self, call: &ToolCall) -> Result<Workflow<CommitFix, Started>, EntryError> {
        if call.tool().name() != COMMIT_FIX_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match CommitFixRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = CommitFix { request };
                Ok(Workflow::from_parts(kind, CommitFix::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters an explore workflow for an entry tool `call`.
    ///
    /// The caller stays running: several explore workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_explore(&self, call: &ToolCall) -> Result<Workflow<Explore, Started>, EntryError> {
        if call.tool().name() != EXPLORE_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match ExploreRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Explore { request };
                Ok(Workflow::from_parts(kind, Explore::definition()).start())
            }
            Err(error) => Err(error),
        }
    }
}

impl Workflow<Programming, Running> {
    /// Enters an implement workflow for an entry tool `call`.
    ///
    /// The caller stays running: several implement workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_implement(
        &self,
        call: &ToolCall,
    ) -> Result<Workflow<Implement, Started>, EntryError> {
        if call.tool().name() != IMPLEMENT_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match ImplementRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Implement { request };
                Ok(Workflow::from_parts(kind, Implement::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a verify workflow for an entry tool `call`.
    ///
    /// The caller stays running: several verify workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_verify(&self, call: &ToolCall) -> Result<Workflow<Verify, Started>, EntryError> {
        if call.tool().name() != VERIFY_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match VerifyRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Verify { request };
                Ok(Workflow::from_parts(kind, Verify::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a review workflow for an entry tool `call`.
    ///
    /// The caller stays running: several review workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_review(&self, call: &ToolCall) -> Result<Workflow<Review, Started>, EntryError> {
        if call.tool().name() != REVIEW_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match ReviewRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Review { request };
                Ok(Workflow::from_parts(kind, Review::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a specify workflow for an entry tool `call`.
    ///
    /// The specify workflow is exclusive: the runner allows one
    /// specification in flight at a time — interviewing in several
    /// sessions at once would have the user active in several
    /// conversations simultaneously — but it can be entered
    /// repeatedly, one after another. The caller stays running, so
    /// the entry does not hold the caller.
    pub fn enter_specify(&self, call: &ToolCall) -> Result<Workflow<Specify, Started>, EntryError> {
        if call.tool().name() != SPECIFY_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match SpecifyRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Specify { request };
                Ok(Workflow::from_parts(kind, Specify::definition()).start())
            }
            Err(error) => Err(error),
        }
    }
}

impl Workflow<Explore, Started> {
    /// The system prompt the explore session opens with.
    ///
    /// The contract is static per session: the read-only rules, which
    /// tool ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Explore workflow: answer the question about the \
             directory by exploring it read-only.\n\n\
             Do not change anything: do not create, modify, or delete files, do not \
             stage or commit, do not run shell commands. Read, search, and inspect \
             only.\n\n\
             Finish by calling the `{EXPLORE_SUMMARY_TOOL}` tool of the \
             `{EXPLORE_SESSION_SERVER}` server with your summary: prose that names \
             the files and symbols the answer rests on, not raw file contents. Its \
             success ends this session, and the summary is reported to the caller.\n\n\
             If the question cannot be answered, call the `{EXPLORE_ABORT_TOOL}` \
             tool of the same server with the reason: its call aborts this \
             workflow, and the caller receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The explore session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// exploration and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The explore session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &ExploreRequest) -> WorkflowPrompt {
        let ExploreRequest { cwd, question } = request;
        WorkflowPrompt::new(format!("Explore {cwd}.\n\nQuestion: {question}"))
    }
}

impl Workflow<Explore, Running> {
    /// The prompt a stopped explore session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &ExploreRequest) -> WorkflowPrompt {
        Workflow::<Explore, Started>::entry_prompt(request)
    }
}

impl Workflow<Implement, Started> {
    /// The system prompt the implement session opens with.
    ///
    /// The contract is static per session: the write rules, which tool
    /// ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Implement workflow: carry out the \
             task by changing the files in the directory.\n\n\
             Write code: create, modify, and delete files as the task \
             needs. Do not stage or commit: committing is the \
             commit-fix workflow's job. Do not use the shell tool; when \
             the directory holds a Rust project, use the rust tools \
             server's tools to build and test.\n\n\
             The change you make is reviewed afterwards by a verify \
             workflow: carry the task out so the code meets the \
             quality requirements — idiomatic style for the language, \
             the newtype, builder, and type-state patterns where they \
             fit, and invariants checked at compile time rather than \
             at run time — not only so it works.\n\n\
             Finish by calling the `{IMPLEMENT_SUMMARY_TOOL}` tool of \
             the `{IMPLEMENT_SESSION_SERVER}` server with your summary: \
             prose that names the files and symbols you changed, not \
             diffs or file contents. Its success ends this session, and \
             the summary is reported to the caller.\n\n\
             If the task cannot be carried out, call the \
             `{IMPLEMENT_ABORT_TOOL}` tool of the same server with the \
             reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The implement session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// task and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The implement session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &ImplementRequest) -> WorkflowPrompt {
        let ImplementRequest { cwd, task } = request;
        WorkflowPrompt::new(format!("Implement in {cwd}.\n\nTask: {task}"))
    }
}

impl Workflow<Implement, Running> {
    /// The prompt a stopped implement session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &ImplementRequest) -> WorkflowPrompt {
        Workflow::<Implement, Started>::entry_prompt(request)
    }
}

impl Workflow<Verify, Started> {
    /// The system prompt the verify session opens with.
    ///
    /// The contract is static per session: the read-only rules, the
    /// quality requirements the review judges, which tool ends the
    /// session as a pass, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Verify workflow: review the change the \
             request describes, read-only, against the quality \
             requirements.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit. Read, search, and inspect \
             only. When the directory holds a Rust project, use the \
             rust tools server's tools to build and test; they inform \
             the review, and never change the code.\n\n\
             Judge the code against the quality requirements: idiomatic \
             style for the language, the newtype, builder, and \
             type-state patterns where they fit, and invariants checked \
             at compile time rather than at run time. The goal is code \
             that is readable, maintainable, and as correct as the \
             compiler can make it.\n\n\
             If the change meets the requirements, call the \
             `{VERIFY_SUMMARY_TOOL}` tool of the `{VERIFY_SESSION_SERVER}` \
             server with your report: prose that names the files and \
             symbols you judged and the grounds you judged them on, not \
             diffs or file contents. Its success ends this session, and \
             the report is the verdict the caller receives.\n\n\
             If the change does not meet the requirements, call the \
             `{VERIFY_ABORT_TOOL}` tool of the same server with the \
             deficiencies: its call aborts this workflow, and the \
             caller receives the deficiencies as the error. Call it \
             likewise when the change cannot be reviewed at all."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The verify session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// review and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The verify session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &VerifyRequest) -> WorkflowPrompt {
        let VerifyRequest {
            cwd,
            tldr,
            why,
            what,
        } = request;
        WorkflowPrompt::new(format!(
            "Verify the change in {cwd}.\n\nTL;DR: {tldr}\nWhy: {why}\nWhat: {what}"
        ))
    }
}

impl Workflow<Verify, Running> {
    /// The prompt a stopped verify session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &VerifyRequest) -> WorkflowPrompt {
        Workflow::<Verify, Started>::entry_prompt(request)
    }
}

impl Workflow<Review, Started> {
    /// The system prompt the review session opens with.
    ///
    /// The contract is static per session: the read-only rules, what a
    /// check against the spec judges, which tool ends the session as a
    /// pass, and which aborts it. It travels as the session's
    /// `systemPrompt` (append mode), so the per-request prompt stays
    /// data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Review workflow: check the change the \
             request describes against the requirements the request \
             carries, read-only.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit, do not run shell commands. \
             Read, search, and inspect only.\n\n\
             The review is a check against the spec, not a code \
             review: judge \
             what the change does against what the requirements ask, \
             not how the code is written. Name what is missing, what \
             diverges, and what the requirements ask that the change \
             does not address. A requirement the change cannot fulfill \
             in its current form is a deviation.\n\n\
             If the change fulfills the requirements, call the \
             `{REVIEW_SUMMARY_TOOL}` tool of the `{REVIEW_SESSION_SERVER}` \
             server with your report: prose that names the requirements \
             you checked and the files and symbols that fulfill them, \
             not diffs or file contents. Its success ends this session, \
             and the report is the verdict the caller receives.\n\n\
             If the change does not fulfill the requirements, call the \
             `{REVIEW_ABORT_TOOL}` tool of the same server with the \
             deviations: its call aborts this workflow, and the caller \
             receives the deviations as the error. Call it likewise \
             when the change cannot be reviewed at all."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The review session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// review and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The review session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &ReviewRequest) -> WorkflowPrompt {
        let ReviewRequest { cwd, spec, what } = request;
        WorkflowPrompt::new(format!(
            "Review the change in {cwd} against the spec.\n\nSpec: {spec}\nChange: {what}"
        ))
    }
}

impl Workflow<Review, Running> {
    /// The prompt a stopped review session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &ReviewRequest) -> WorkflowPrompt {
        Workflow::<Review, Started>::entry_prompt(request)
    }
}

impl Workflow<Specify, Started> {
    /// The system prompt the specify session opens with.
    ///
    /// The contract is static per session: the read-only rules, the
    /// interview the shared understanding is developed with, which
    /// tool ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Specify workflow: develop a shared \
             understanding of the task with the caller, and report it \
             back as the spec.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit, do not run shell commands. \
             Read, search, and inspect only.\n\n\
             Interview the caller relentlessly until you reach a \
             shared understanding. Map the task as a design tree: \
             every decision branches into the decisions that hang off \
             it.\n\n\
             Work the tree in rounds. The frontier is every decision \
             whose prerequisites are already settled: the questions \
             you can ask now without guessing at answers you have not \
             heard yet. Ask the whole frontier in one turn: number \
             each question and give your recommended answer. Then end \
             your turn and wait for the caller's answers before the \
             next round. Word each question so that yes accepts your \
             recommended answer.\n\n\
             Each round of answers reshapes the tree: settled \
             decisions push the frontier outward and unblock questions \
             that depended on them. Recompute the frontier and ask the \
             next round. A question whose answer depends on another \
             question still open in this round belongs to a later \
             round, not this one.\n\n\
             Finding facts is your job, never the caller's. When a \
             question needs a fact from the directory, look it up \
             yourself, read-only, before asking; do not ask for \
             anything you can find out yourself. The decisions are \
             the caller's: put each to them and wait.\n\n\
             When a question fits a choice, ask it with the \
             `{QUESTION_ASK_TOOL}` tool of the \
             `{QUESTION_TOOLS_SERVER}` server instead of ending your \
             turn: the caller answers the options through a form — \
             with a free-text alternative added automatically — and \
             the tool's result carries the answers, so a round can \
             continue in the same turn. Questions the tool cannot \
             express stay in the prompt rounds.\n\n\
             The interview is done when the frontier is empty: every \
             branch of the design tree visited, nothing left silently \
             assumed. When the task is bigger than one implement \
             session can carry out, break it down: name the \
             components, and for each the task it carries.\n\n\
             Finish by calling the `{SPECIFY_SUMMARY_TOOL}` tool of the \
             `{SPECIFY_SESSION_SERVER}` server with the spec: prose \
             that states what was settled — the requirements, the \
             decisions, and, when the task was broken down, the \
             components and their tasks — precise enough that an \
             implement workflow can carry the task out from it. Its \
             success ends this session, and the spec is reported to \
             the caller.\n\n\
             If the task cannot be specified, call the \
             `{SPECIFY_ABORT_TOOL}` tool of the same server with the \
             reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The specify session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// task and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The specify session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &SpecifyRequest) -> WorkflowPrompt {
        let SpecifyRequest { cwd, task } = request;
        WorkflowPrompt::new(format!("Specify {cwd}.\n\nTask: {task}"))
    }
}

impl Workflow<Specify, Running> {
    /// The prompt a stopped specify session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &SpecifyRequest) -> WorkflowPrompt {
        Workflow::<Specify, Started>::entry_prompt(request)
    }
}

impl Workflow<CommitFix, Started> {
    /// The system prompt the fix session opens with.
    ///
    /// The contract is static per session: which workflow the session
    /// serves, which tool ends it, and which aborts it. It travels as
    /// the session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the CommitFix workflow: commit the changes the \
             request names in the session's Git repository.\n\n\
             Do not run shell commands, in particular not `git` commands. \
             Inspect the changes with the `git_status` and `git_diff` tools of \
             the `{COMMIT_FIX_GIT_TOOLS_SERVER}` server.\n\n\
             Finish by calling that server's `git_commit` tool: its success \
             ends this session. Do not call any other commit tool, and never \
             stage or commit with a shell command.\n\n\
             If the commit cannot be made, call the `{COMMIT_FIX_ABORT_TOOL}` \
             tool of the same server with the reason: its call aborts this \
             workflow, and the caller receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The fix session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// fix and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The fix session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &CommitFixRequest) -> WorkflowPrompt {
        let CommitFixRequest {
            cwd,
            tldr,
            why,
            what,
            amend,
        } = request;
        let commit = if *amend {
            "amend the previous commit"
        } else {
            "create a new commit"
        };
        WorkflowPrompt::new(format!(
            "Commit the changes in {cwd}.\n\n\
             TL;DR: {tldr}\nWhy: {why}\nWhat: {what}\nCommit: {commit}"
        ))
    }
}

impl Workflow<CommitFix, Running> {
    /// The prompt a stopped fix session resumes with: the new entry
    /// request's data, as a first start would carry it — the session's
    /// history holds the progress so far.
    pub fn resume_prompt(request: &CommitFixRequest) -> WorkflowPrompt {
        Workflow::<CommitFix, Started>::entry_prompt(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CompletionTool;
    use serde_json::json;

    #[test]
    fn a_parameter_newtype_requires_a_non_blank_value() {
        assert!(RepoLocation::new("").is_err());
        assert!(Tldr::new("   ").is_err());
        assert!(Why::new(" \t ").is_err());
        assert!(What::new("content").is_ok());

        let error = Tldr::new("  ").expect_err("blank is rejected");
        assert_eq!(error.to_string(), "`Tldr` must be a non-empty string");
    }

    #[test]
    fn the_commit_fix_definition_declares_git_tools_and_completion() {
        let definition = CommitFix::definition();

        assert_eq!(definition.name().as_str(), "commit-fix");
        assert!(definition.tools().contains("git_status"));
        assert!(definition.tools().contains("git_diff"));
        assert!(definition.tools().contains("git_commit"));
        assert!(definition.tools().contains("commit_fix_abort"));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some("git_commit")
        );
    }

    fn started_with(request: CommitFixRequest) -> Workflow<CommitFix, Started> {
        Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter(&CommitFix::entry_call(&request))
            .expect("valid entry parameters")
    }

    #[test]
    fn the_programming_system_prompt_carries_the_session_contract() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Programming workflow"));
        assert!(system_prompt.contains("Do not use the shell tool"));
        assert!(system_prompt.contains(
            "The MCP servers' tools have priority: when a server offers a \
                 tool for a step of the task, call that tool instead of a \
                 shell command"
        ));
        assert!(system_prompt.contains("transitive workflows"));
        assert!(system_prompt.contains("the `git_commit_with_fix` tool"));
        assert!(system_prompt.contains("several commit-fix workflows can be in flight"));
        // The contract is per session: no task data in it.
        assert!(!system_prompt.contains("Fix the parser"));
    }

    #[test]
    fn the_initial_prompt_carries_the_typed_request() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );

        assert_eq!(
            started.initial_prompt().as_str(),
            "Commit the changes in /repo.\n\n\
             TL;DR: Fix parser\nWhy: It panics\nWhat: Return an error\n\
             Commit: create a new commit"
        );
    }

    #[test]
    fn the_system_prompt_carries_the_session_contract() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the CommitFix workflow"));
        assert!(system_prompt.contains(
            "Do not run shell commands, in particular not `git` commands. \
                 Inspect the changes with the `git_status` and `git_diff` tools"
        ));
        assert!(system_prompt.contains(
            "Finish by calling that server's `git_commit` tool: its success \
                 ends this session. Do not call any other commit tool, and \
                 never stage or commit with a shell command"
        ));
        assert!(system_prompt.contains("call the `commit_fix_abort` tool"));
        // `git_commit` is named once: the tools paragraph names only the
        // inspection tools, the finish paragraph the commit tool.
        assert_eq!(system_prompt.matches("`git_commit`").count(), 1);
        assert!(system_prompt.contains("call the `commit_fix_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Fix parser"));
    }

    #[test]
    fn the_initial_prompt_names_an_amend_when_requested() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", true)
                .expect("valid parameters"),
        );

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Commit: amend the previous commit")
        );
    }

    #[test]
    fn entry_call_builds_the_entry_tool_call_from_the_typed_request() {
        let call = CommitFix::entry_call(
            &CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", true)
                .expect("valid parameters"),
        );

        assert_eq!(call.tool().name(), COMMIT_FIX_ENTRY_TOOL);
        let input = call.input();
        assert_eq!(input["cwd"], "/repo");
        assert_eq!(input["tldr"], "Fix parser");
        assert_eq!(input["why"], "It panics");
        assert_eq!(input["what"], "Return an error");
        assert_eq!(input["amend"], true);
    }

    #[test]
    fn entry_call_round_trips_through_enter() {
        let call = CommitFix::entry_call(
            &CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("create a new commit")
        );
    }

    #[test]
    fn a_missing_field_rejects_the_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the missing cwd field is invalid, so the typed struct cannot express it"
        )]
        let call = ToolCall::new(
            Tool::new(COMMIT_FIX_ENTRY_TOOL),
            json!({ "tldr": "Fix parser", "why": "It panics", "what": "Return an error" }),
        );

        assert!(matches!(
            programming.enter(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    fn explore_request() -> ExploreRequest {
        ExploreRequest::new("/repo", "Where is the parser parsed?").expect("valid parameters")
    }

    #[test]
    fn the_explore_definition_declares_summary_and_abort() {
        let definition = Explore::definition();

        assert_eq!(definition.name().as_str(), "explore");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(EXPLORE_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(EXPLORE_SUMMARY_TOOL));
        assert!(definition.tools().contains(EXPLORE_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(EXPLORE_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_explore_system_prompt_carries_the_read_only_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&Explore::entry_call(&explore_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Explore workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("do not run shell commands"));
        assert!(system_prompt.contains("the `explore_summary` tool"));
        assert!(system_prompt.contains("not raw file contents"));
        assert!(system_prompt.contains("call the `explore_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Where is the parser parsed?"));
    }

    #[test]
    fn the_explore_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&Explore::entry_call(&explore_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Explore /repo.\n\nQuestion: Where is the parser parsed?"
        );
    }

    #[test]
    fn explore_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_explore(&Explore::entry_call(&explore_request()));
        let second = programming.enter_explore(&Explore::entry_call(&explore_request()));

        assert!(first.is_ok());
        // Several explores can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn explore_entry_call_round_trips_through_enter_explore() {
        let call = Explore::entry_call(&explore_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Where is the parser parsed?")
        );
    }

    #[test]
    fn a_blank_question_rejects_the_explore_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank
        // question is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank question is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(EXPLORE_ENTRY_TOOL),
            json!({ "cwd": "/repo", "question": "  " }),
        );

        assert!(matches!(
            programming.enter_explore(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_explore() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_explore(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    fn implement_request() -> ImplementRequest {
        ImplementRequest::new("/repo", "Rename the parser module to parse.")
            .expect("valid parameters")
    }

    #[test]
    fn the_implement_definition_declares_summary_and_abort() {
        let definition = Implement::definition();

        assert_eq!(definition.name().as_str(), "implement");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(IMPLEMENT_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(IMPLEMENT_SUMMARY_TOOL));
        assert!(definition.tools().contains(IMPLEMENT_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(IMPLEMENT_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_implement_system_prompt_carries_the_write_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&Implement::entry_call(&implement_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Implement workflow"));
        assert!(system_prompt.contains("Write code"));
        assert!(system_prompt.contains("Do not stage or commit"));
        assert!(system_prompt.contains("Do not use the shell tool"));
        assert!(system_prompt.contains("the `implement_summary` tool"));
        assert!(system_prompt.contains("not diffs or file contents"));
        assert!(system_prompt.contains("call the `implement_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Rename the parser module"));
    }

    #[test]
    fn the_implement_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&Implement::entry_call(&implement_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Implement in /repo.\n\nTask: Rename the parser module to parse."
        );
    }

    #[test]
    fn implement_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_implement(&Implement::entry_call(&implement_request()));
        let second = programming.enter_implement(&Implement::entry_call(&implement_request()));

        assert!(first.is_ok());
        // Several implements can be in flight at once, even for the
        // same directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn implement_entry_call_round_trips_through_enter_implement() {
        let call = Implement::entry_call(&implement_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Rename the parser module")
        );
    }

    #[test]
    fn a_blank_task_rejects_the_implement_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank task
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank task is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(IMPLEMENT_ENTRY_TOOL),
            json!({ "cwd": "/repo", "task": "  " }),
        );

        assert!(matches!(
            programming.enter_implement(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_implement() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_implement(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    fn verify_request() -> VerifyRequest {
        VerifyRequest::new(
            "/repo",
            "Rename the parser module to parse.",
            "The name collides with the parser crate.",
            "parser.rs became parse.rs, and its callers follow.",
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_verify_definition_declares_summary_and_abort() {
        let definition = Verify::definition();

        assert_eq!(definition.name().as_str(), "verify");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(VERIFY_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(VERIFY_SUMMARY_TOOL));
        assert!(definition.tools().contains(VERIFY_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(VERIFY_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_verify_system_prompt_carries_the_review_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&Verify::entry_call(&verify_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Verify workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("idiomatic"));
        assert!(system_prompt.contains("newtype, builder, and type-state patterns"));
        assert!(system_prompt.contains("invariants checked at compile time"));
        assert!(system_prompt.contains("the `verify_summary` tool"));
        assert!(system_prompt.contains("call the `verify_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Rename the parser module"));
    }

    #[test]
    fn the_verify_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&Verify::entry_call(&verify_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Verify the change in /repo.\n\n\
             TL;DR: Rename the parser module to parse.\n\
             Why: The name collides with the parser crate.\n\
             What: parser.rs became parse.rs, and its callers follow."
        );
    }

    #[test]
    fn verify_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_verify(&Verify::entry_call(&verify_request()));
        let second = programming.enter_verify(&Verify::entry_call(&verify_request()));

        assert!(first.is_ok());
        // Several verifies can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn verify_entry_call_round_trips_through_enter_verify() {
        let call = Verify::entry_call(&verify_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Rename the parser module")
        );
    }

    #[test]
    fn a_blank_tldr_rejects_the_verify_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank TL;DR
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank tldr is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(VERIFY_ENTRY_TOOL),
            json!({ "cwd": "/repo", "tldr": "  ", "why": "why", "what": "what" }),
        );

        assert!(matches!(
            programming.enter_verify(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_verify() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_verify(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_implement_loop() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `verify_change` tool"));
        assert!(system_prompt.contains("Implement and verify form the implement loop"));
        assert!(system_prompt.contains("several verify workflows can be in flight"));
    }

    fn review_request() -> ReviewRequest {
        ReviewRequest::new(
            "/repo",
            "The parser module is named parse and exposes no internals.",
            "parser.rs became parse.rs, and its callers follow.",
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_review_definition_declares_summary_and_abort() {
        let definition = Review::definition();

        assert_eq!(definition.name().as_str(), "review");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(REVIEW_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(REVIEW_SUMMARY_TOOL));
        assert!(definition.tools().contains(REVIEW_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(REVIEW_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_review_system_prompt_carries_the_spec_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_review(&Review::entry_call(&review_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Review workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("a check against the spec, not a code review"));
        assert!(system_prompt.contains("the `review_summary` tool"));
        assert!(system_prompt.contains("call the `review_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("The parser module is named parse"));
    }

    #[test]
    fn the_review_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_review(&Review::entry_call(&review_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Review the change in /repo against the spec.\n\n\
             Spec: The parser module is named parse and exposes no internals.\n\
             Change: parser.rs became parse.rs, and its callers follow."
        );
    }

    #[test]
    fn review_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_review(&Review::entry_call(&review_request()));
        let second = programming.enter_review(&Review::entry_call(&review_request()));

        assert!(first.is_ok());
        // Several reviews can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn review_entry_call_round_trips_through_enter_review() {
        let call = Review::entry_call(&review_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_review(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("The parser module is named parse")
        );
    }

    #[test]
    fn a_blank_spec_rejects_the_review_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank spec
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank spec is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(REVIEW_ENTRY_TOOL),
            json!({ "cwd": "/repo", "spec": "  ", "what": "what" }),
        );

        assert!(matches!(
            programming.enter_review(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_review() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_review(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_review_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `review_spec` tool"));
        assert!(system_prompt.contains("several review workflows can be in flight"));
        assert!(system_prompt.contains("verify judges how the code is written"));
    }

    fn specify_request() -> SpecifyRequest {
        SpecifyRequest::new("/repo", "Add a parser cache.").expect("valid parameters")
    }

    #[test]
    fn the_specify_definition_declares_summary_and_abort() {
        let definition = Specify::definition();

        assert_eq!(definition.name().as_str(), "specify");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(SPECIFY_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(SPECIFY_SUMMARY_TOOL));
        assert!(definition.tools().contains(SPECIFY_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(SPECIFY_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_specify_system_prompt_carries_the_interview_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&Specify::entry_call(&specify_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Specify workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("shared understanding"));
        assert!(system_prompt.contains("design tree"));
        assert!(system_prompt.contains("the frontier"));
        assert!(system_prompt.contains("recommended answer"));
        assert!(system_prompt.contains("Finding facts is your job"));
        assert!(system_prompt.contains("name the components"));
        assert!(system_prompt.contains("the `specify_summary` tool"));
        assert!(system_prompt.contains("call the `specify_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Add a parser cache"));
    }

    #[test]
    fn the_specify_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&Specify::entry_call(&specify_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Specify /repo.\n\nTask: Add a parser cache."
        );
    }

    #[test]
    fn specify_entry_does_not_hold_the_caller() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        // The specify workflow is exclusive at the runner — one
        // specification in flight at a time — but entering it must
        // not consume the caller: the next specification is entered
        // once the previous has ended.
        let entered = programming.enter_specify(&Specify::entry_call(&specify_request()));
        assert!(entered.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn specify_entry_call_round_trips_through_enter_specify() {
        let call = Specify::entry_call(&specify_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Add a parser cache")
        );
    }

    #[test]
    fn a_blank_task_rejects_the_specify_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank task
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank task is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(SPECIFY_ENTRY_TOOL),
            json!({ "cwd": "/repo", "task": "  " }),
        );

        assert!(matches!(
            programming.enter_specify(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_specify() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_specify(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_specify_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `specify_task` tool"));
        assert!(system_prompt.contains("only one specify workflow can be in flight at a time"));
        assert!(system_prompt.contains("interviews you in rounds of questions"));
    }

    #[test]
    fn every_workflow_declares_the_question_tool() {
        let programming = Workflow::<Programming, Defined>::initial();
        let planning = Workflow::<Planning, Defined>::initial();
        let definitions = [
            programming.definition(),
            planning.definition(),
            &CommitFix::definition(),
            &Explore::definition(),
            &Implement::definition(),
            &Verify::definition(),
            &Review::definition(),
            &Specify::definition(),
        ];

        for definition in &definitions {
            assert!(
                definition.tools().contains(question_tools::ASK_TOOL),
                "the {} workflow can ask the user questions",
                definition.name()
            );
        }
    }

    #[test]
    fn the_resume_prompt_composes_the_entry_requests_data() {
        // The resume prompt of a stopped session is the new entry
        // request's data, composed as a first start would compose it.
        let explore =
            ExploreRequest::new("/docs", "Where does the parser live?").expect("valid parameters");
        assert_eq!(
            Workflow::<Explore, Running>::resume_prompt(&explore).into_inner(),
            "Explore /docs.\n\nQuestion: Where does the parser live?"
        );

        let implement =
            ImplementRequest::new("/src", "Add a cache behind a trait.").expect("valid parameters");
        assert_eq!(
            Workflow::<Implement, Running>::resume_prompt(&implement).into_inner(),
            "Implement in /src.\n\nTask: Add a cache behind a trait."
        );

        let verify = VerifyRequest::new("/src", "Summary", "Motivation", "Change")
            .expect("valid parameters");
        assert_eq!(
            Workflow::<Verify, Running>::resume_prompt(&verify).into_inner(),
            "Verify the change in /src.\n\nTL;DR: Summary\nWhy: Motivation\nWhat: Change"
        );

        let review = ReviewRequest::new("/src", "The requirements.", "The change.")
            .expect("valid parameters");
        assert_eq!(
            Workflow::<Review, Running>::resume_prompt(&review).into_inner(),
            "Review the change in /src against the spec.\n\nSpec: The requirements.\nChange: The change."
        );

        let specify = SpecifyRequest::new("/docs", "Specify the cache.").expect("valid parameters");
        assert_eq!(
            Workflow::<Specify, Running>::resume_prompt(&specify).into_inner(),
            "Specify /docs.\n\nTask: Specify the cache."
        );

        let fix = CommitFixRequest::new("/repo", "Summary", "Motivation", "Change", true)
            .expect("valid parameters");
        assert_eq!(
            Workflow::<CommitFix, Running>::resume_prompt(&fix).into_inner(),
            "Commit the changes in /repo.\n\nTL;DR: Summary\nWhy: Motivation\nWhat: Change\nCommit: amend the previous commit"
        );
    }
}
