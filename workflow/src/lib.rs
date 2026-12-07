//! kid-agentic-coding-workflow — workflow policy and lifecycle.
//!
//! A workflow is a bounded unit of work with an identity, a set of tools
//! available to it, and a completion policy. The crate owns workflow
//! policy only: definitions, lifecycle transitions, prompt context, entry
//! into delegated workflows and completion rules. Transport (how a tool
//! call or prompt reaches an agent) and sessions belong to other modules.
//!
//! The root exposes the vocabulary ([`Tool`], [`ToolSet`], [`ToolCall`],
//! [`ToolResult`]), the [`Workflow`] state machine and its states
//! ([`Defined`], [`Started`], [`Running`], [`Completed`]), and the
//! workflow kinds ([`Programming`], [`Planning`], [`CommitFix`],
//! [`Explore`], [`Implement`], [`Verify`], [`SpecReview`], [`GithubPr`],
//! [`GitlabMr`], [`Specify`]).

mod tool;
mod workflow;

pub use tool::{CompletionTool, Tool, ToolCall, ToolEvent, ToolResult, ToolSet};
pub use workflow::{
    CommitFix, CommitFixRequest, Completed, Defined, EntryError, Explore, ExploreRequest, GithubPr,
    GithubPrRequest, GithubPrRequestError, GitlabMr, GitlabMrRequest, GitlabMrRequestError,
    Implement, ImplementRequest, InitialWorkflow, ParameterError, Planning, Programming, Question,
    RepoLocation, Running, SessionContract, Spec, SpecReview, SpecReviewRequest, Specify,
    SpecifyRequest, Started, Task, Tldr, Verify, VerifyRequest, What, Why, Workflow,
    WorkflowCompletionReason, WorkflowDefinition, WorkflowName, WorkflowPrompt,
    WorkflowPromptProvider, continuation_prompt,
};
