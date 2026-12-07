use std::fmt;

use cucumber::{World as _, given, then, when};
use serde_json::{Value, json};
use workflow::{
    Completed, CompletionTool, Defined, EntryError, Explore, ExploreRequest, InitialWorkflow,
    Programming, Running, Started, Tool, ToolCall, ToolResult, Workflow, WorkflowCompletionReason,
};

#[derive(Default, cucumber::World)]
struct World {
    programming: Option<Workflow<Programming, Running>>,
    started: Vec<Workflow<Explore, Started>>,
    workflow: Option<Workflow<Explore, Running>>,
    error: Option<EntryError>,
    completed: Option<Workflow<Explore, Completed>>,
}

impl fmt::Debug for World {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("World")
            .field("programming_running", &self.programming.is_some())
            .field("explore_started", &self.started.len())
            .field("workflow_running", &self.workflow.is_some())
            .field("workflow_completed", &self.completed.is_some())
            .finish()
    }
}

fn programming() -> Workflow<Programming, Running> {
    Workflow::<Programming, Defined>::initial().start().run()
}

fn entry_call(input: Value) -> ToolCall {
    ToolCall::new(Tool::new("explore_repo"), input)
}

fn valid_request() -> ExploreRequest {
    ExploreRequest::new("/repo", "Where is the parser parsed?").expect("valid parameters")
}

#[given("a running programming workflow")]
async fn running_programming_workflow(world: &mut World) {
    world.programming = Some(programming());
}

#[given("a running explore workflow")]
async fn running_explore_workflow(world: &mut World) {
    let started = programming()
        .enter_explore(&Explore::entry_call(&valid_request()))
        .expect("entry parameters are valid");
    world.workflow = Some(started.run());
}

#[when("the agent invokes the explore entry tool with cwd and question")]
async fn invoke_entry_tool(world: &mut World) {
    let programming = world.programming.take().expect("programming is running");
    match programming.enter_explore(&Explore::entry_call(&valid_request())) {
        Ok(started) => world.started.push(started),
        Err(error) => world.error = Some(error),
    }
    world.programming = Some(programming);
}

#[when("the agent invokes the explore entry tool with a blank question")]
async fn invoke_entry_tool_blank_question(world: &mut World) {
    let programming = world.programming.take().expect("programming is running");
    // The wire format is written by hand on purpose: a blank question
    // is invalid, so the typed struct cannot carry it.
    #[expect(
        clippy::disallowed_macros,
        reason = "the blank question is invalid, so the typed struct cannot carry it"
    )]
    let call = entry_call(json!({ "cwd": "/repo", "question": "   " }));
    match programming.enter_explore(&call) {
        Ok(started) => world.started.push(started),
        Err(error) => world.error = Some(error),
    }
    world.programming = Some(programming);
}

#[when("the agent invokes the explore entry tool twice")]
async fn invoke_entry_tool_twice(world: &mut World) {
    for _ in 0..2 {
        invoke_entry_tool(world).await;
    }
}

#[when(regex = r"^explore_(summary|abort) (succeeds|fails)$")]
async fn run_explore_tool(world: &mut World, tool: String, outcome: String) {
    let workflow = world.workflow.take().expect("workflow is running");
    let result = match outcome.as_str() {
        "succeeds" => ToolResult::success(Tool::new(format!("explore_{tool}"))),
        "fails" => ToolResult::failure(Tool::new(format!("explore_{tool}"))),
        _ => unreachable!("the feature file only provides valid outcomes"),
    };

    match workflow.try_complete(&result) {
        Ok(completed) => world.completed = Some(completed),
        Err(workflow) => world.workflow = Some(workflow),
    }
}

#[then("an explore workflow starts")]
async fn explore_starts(world: &mut World) {
    assert_eq!(world.started.len(), 1);
}

#[then("its prompt contains the cwd and the question")]
async fn prompt_contains_parameters(world: &mut World) {
    let started = world.started.first().expect("explore started");
    let prompt = started.initial_prompt();
    for expected in ["/repo", "Where is the parser parsed?"] {
        assert!(prompt.as_str().contains(expected), "missing: {expected}");
    }
}

#[then("the explore definition declares its identity, tool names, and tools")]
async fn definition_declares_contract(world: &mut World) {
    let started = world.started.first().expect("explore started");
    let definition = started.definition();

    assert_eq!(definition.name().as_str(), "explore");
    assert_eq!(
        definition.entry_tool().map(Tool::name),
        Some("explore_repo")
    );
    assert_eq!(
        definition.exit_tool().map(CompletionTool::name),
        Some("explore_summary")
    );
    for tool in ["explore_summary", "explore_abort", "git_status", "git_diff"] {
        assert!(definition.tools().contains(tool), "missing: {tool}");
    }
}

#[then("two explore workflows are in flight")]
async fn two_explores_in_flight(world: &mut World) {
    assert_eq!(world.started.len(), 2);
}

#[then("the programming workflow is still running")]
async fn programming_still_running(world: &mut World) {
    assert!(world.programming.is_some());
}

#[then("no transition happens")]
async fn no_transition(world: &mut World) {
    assert!(world.started.is_empty());
    assert!(world.programming.is_some());
}

#[then("the failure is reported")]
async fn failure_is_reported(world: &mut World) {
    assert!(matches!(
        world.error,
        Some(EntryError::InvalidParameters(_))
    ));
}

#[then("the workflow is complete")]
async fn workflow_is_complete(world: &mut World) {
    assert!(world.completed.is_some());
    assert!(world.workflow.is_none());
}

#[then("the workflow remains active")]
async fn workflow_remains_active(world: &mut World) {
    assert!(world.completed.is_none());
    assert!(world.workflow.is_some());
}

#[then("the completion reason names the tool")]
async fn completion_reason_names_the_tool(world: &mut World) {
    let completed = world.completed.take().expect("workflow is complete");

    assert_eq!(
        completed.completion_reason(),
        &WorkflowCompletionReason::ToolSucceeded {
            tool: Tool::new("explore_summary").into(),
        }
    );
}

#[tokio::test]
async fn explore_workflow() {
    World::cucumber()
        .with_default_cli()
        .run("tests/explore_workflow.feature")
        .await;
}
