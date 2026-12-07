//! The workflow state machine: kinds, definitions and lifecycle states.
//!
//! Lifecycle is a type state: a [`Workflow`] moves
//! `Defined` → `Started` → `Running` → `Completed`, and a running
//! [`Programming`] workflow can enter delegated [`CommitFix`] workflows
//! without holding the caller, so several fixes for different
//! repositories can be in flight at once.

mod definition;
mod kind;
mod state;

pub use definition::{WorkflowCompletionReason, WorkflowDefinition, WorkflowName, WorkflowPrompt};
pub use kind::{
    CommitFix, CommitFixRequest, EntryError, Explore, ExploreRequest, GithubPr, GithubPrRequest,
    GithubPrRequestError, GitlabMr, GitlabMrRequest, GitlabMrRequestError, Implement,
    ImplementRequest, InitialWorkflow, ParameterError, Planning, Programming, Question,
    RepoLocation, SessionContract, Spec, SpecReview, SpecReviewRequest, Specify, SpecifyRequest,
    Task, Tldr, Verify, VerifyRequest, What, Why, WorkflowPromptProvider, continuation_prompt,
};
pub use state::{Completed, Defined, Running, Started};
#[cfg_attr(test, derive(Debug))]
pub struct Workflow<K, S> {
    definition: WorkflowDefinition,
    state: S,
    kind: K,
}

impl<K, S> Workflow<K, S> {
    pub fn definition(&self) -> &WorkflowDefinition {
        &self.definition
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Tool, ToolCall, ToolResult};
    use serde_json::{Value, json};
    use std::assert_matches;

    fn commit_tool() -> Tool {
        Tool::new("git_commit")
    }

    fn valid_input() -> CommitFixRequest {
        CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
            .expect("valid parameters")
    }

    fn entry_call(input: Value) -> ToolCall {
        ToolCall::new(Tool::new("git_commit_with_fix"), input)
    }

    fn commit_fix_workflow() -> Workflow<CommitFix, Running> {
        Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter(&CommitFix::entry_call(&valid_input()))
            .expect("valid entry parameters")
            .run()
    }

    #[test]
    fn initial_workflow_uses_initial_entry_state() {
        let workflow = Workflow::<Programming, Defined>::initial();
        let _: Workflow<Programming, Started> = workflow.start();
    }

    #[test]
    fn programming_combines_workflow_context_with_first_prompt() {
        let workflow = Workflow::<Programming, Defined>::initial().start();

        assert_eq!(
            workflow.prompt("Fix the parser".to_owned()).as_str(),
            "Handle programming tasks within the Programming workflow.\n\nFix the parser"
        );
    }

    #[test]
    fn programming_sends_user_prompt_without_workflow_context_after_startup() {
        let workflow = Workflow::<Programming, Defined>::initial().start().run();

        assert_eq!(
            workflow.prompt("Fix the parser".to_owned()).as_str(),
            "Fix the parser"
        );
    }

    #[test]
    fn programming_enters_commit_fix_through_the_entry_tool() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let entered = programming.enter(&CommitFix::entry_call(&valid_input()));

        assert_matches!(entered, Ok(_));
    }

    #[test]
    fn other_tools_do_not_enter_commit_fix() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert_matches!(programming.enter(&call), Err(EntryError::NotEntryTool));
    }

    #[test]
    fn blank_parameters_do_not_enter_commit_fix() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: blank
        // parameters are invalid, so the typed struct cannot carry
        // them.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank parameters are invalid, so the typed struct cannot carry them"
        )]
        let input = json!({ "cwd": "  ", "tldr": "  ", "why": "why", "what": "what" });

        assert_matches!(
            programming.enter(&entry_call(input)),
            Err(EntryError::InvalidParameters(_))
        );
    }

    #[test]
    fn successful_completion_transitions_to_completed() {
        let workflow = commit_fix_workflow();

        let completed = match workflow.try_complete(&ToolResult::success(commit_tool())) {
            Ok(completed) => completed,
            Err(_) => panic!("successful completion must transition to completed"),
        };

        assert_eq!(
            completed.completion_reason(),
            &WorkflowCompletionReason::ToolSucceeded {
                tool: commit_tool().into(),
            }
        );
    }

    #[test]
    fn failed_completion_keeps_workflow_running() {
        let workflow = commit_fix_workflow();

        assert_matches!(
            workflow.try_complete(&ToolResult::failure(commit_tool())),
            Err(_)
        );
    }

    #[test]
    fn unrelated_success_keeps_workflow_running() {
        let workflow = commit_fix_workflow();

        assert_matches!(
            workflow.try_complete(&ToolResult::success(Tool::new("git_status"))),
            Err(_)
        );
    }

    #[test]
    fn entering_commit_fix_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let _fix = programming
            .enter(&CommitFix::entry_call(&valid_input()))
            .expect("valid entry parameters");

        // The caller was not consumed: it composes prompts and can
        // enter further fixes, one per repository.
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
        assert_matches!(
            programming.enter(&CommitFix::entry_call(&valid_input())),
            Ok(_)
        );
    }
}
