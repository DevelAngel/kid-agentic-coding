use super::{Defined, Running, Started, Workflow, WorkflowDefinition, WorkflowPrompt};
use crate::{Tool, ToolCall, ToolSet};
use derive_more::{Deref, Display};
use std::error::Error;
use std::fmt;

const COMMIT_FIX_ENTRY_TOOL: &str = "git_commit_with_fix";

/// The entry server the agent addresses for the commit-fix workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `kid_agentic_coding_commit_fix_open_mcp::SERVER_NAME`;
/// the workflow crate cannot depend on that crate, which depends back
/// on it.
const COMMIT_FIX_OPEN_SERVER: &str = "git-commit-fix-open-tools";

/// The fix session's abort tool, by which the fix agent ends the
/// workflow with an error.
const COMMIT_FIX_ABORT_TOOL: &str = kid_agentic_coding_git_tools_mcp::ABORT_TOOL;

/// The fix session's git tools server, as the agent addresses it: MCP
/// tool names are qualified with their server.
const COMMIT_FIX_GIT_TOOLS_SERVER: &str = kid_agentic_coding_git_tools_mcp::SERVER_NAME;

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
    /// A lexical name only — unlike `kid_agentic_coding_paths::Directory`,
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

#[derive(Default)]
#[cfg_attr(test, derive(Debug))]
pub struct Programming;

#[derive(Default)]
pub struct Planning;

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
        let tools = ToolSet::default()
            .with(Tool::new("git_status"))
            .with(Tool::new("git_diff"))
            .with(commit.clone())
            .with(Tool::new(kid_agentic_coding_git_tools_mcp::ABORT_TOOL));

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
    fn from_input(input: &serde_json::Value) -> Result<Self, EntryError> {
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
             commit-fix workflows can be in flight at once."
        ))
        .expect("the workflow's contract is static and non-empty")
    }
}

impl InitialWorkflow for Workflow<Programming, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(WorkflowDefinition::default().named("programming"))
    }
}

impl InitialWorkflow for Workflow<Planning, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(WorkflowDefinition::default().named("planning"))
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
        let CommitFixRequest {
            cwd,
            tldr,
            why,
            what,
            amend,
        } = &self.kind.request;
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
}
