use std::fmt;

use cucumber::{World as _, given, then, when};
use serde_json::{Value, json};
use workflow::{
    Completed, CompletionTool, Defined, EntryError, Implement, ImplementRequest, InitialWorkflow,
    Programming, Running, Started, Tool, ToolCall, ToolResult, Workflow, WorkflowCompletionReason,
};

#[derive(Default, cucumber::World)]
struct World {
    programming: Option<Workflow<Programming, Running>>,
    started: Vec<Workflow<Implement, Started>>,
    workflow: Option<Workflow<Implement, Running>>,
    error: Option<EntryError>,
    completed: Option<Workflow<Implement, Completed>>,
}

impl fmt::Debug for World {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("World")
            .field("programming_running", &self.programming.is_some())
            .field("implement_started", &self.started.len())
            .field("workflow_running", &self.workflow.is_some())
            .field("workflow_completed", &self.completed.is_some())
            .finish()
    }
}

fn programming() -> Workflow<Programming, Running> {
    Workflow::<Programming, Defined>::initial().start().run()
}

fn entry_call(input: Value) -> ToolCall {
    ToolCall::new(Tool::new("implement_task"), input)
}

fn valid_request() -> ImplementRequest {
    ImplementRequest::new("/repo", "Rename the parser module to parse.").expect("valid parameters")
}

#[given("a running programming workflow")]
async fn running_programming_workflow(world: &mut World) {
    world.programming = Some(programming());
}

#[given("a running implement workflow")]
async fn running_implement_workflow(world: &mut World) {
    let started = programming()
        .enter_implement(&Implement::entry_call(&valid_request()))
        .expect("entry parameters are valid");
    world.workflow = Some(started.run());
}

#[when("the agent invokes the implement entry tool with cwd and task")]
async fn invoke_entry_tool(world: &mut World) {
    let programming = world.programming.take().expect("programming is running");
    match programming.enter_implement(&Implement::entry_call(&valid_request())) {
        Ok(started) => world.started.push(started),
        Err(error) => world.error = Some(error),
    }
    world.programming = Some(programming);
}

#[when("the agent invokes the implement entry tool with a blank task")]
async fn invoke_entry_tool_blank_task(world: &mut World) {
    let programming = world.programming.take().expect("programming is running");
    // The wire format is written by hand on purpose: a blank task is
    // invalid, so the typed struct cannot carry it.
    #[expect(
        clippy::disallowed_macros,
        reason = "the blank task is invalid, so the typed struct cannot carry it"
    )]
    let call = entry_call(json!({ "cwd": "/repo", "task": "   " }));
    match programming.enter_implement(&call) {
        Ok(started) => world.started.push(started),
        Err(error) => world.error = Some(error),
    }
    world.programming = Some(programming);
}

#[when("the agent invokes the implement entry tool twice")]
async fn invoke_entry_tool_twice(world: &mut World) {
    for _ in 0..2 {
        invoke_entry_tool(world).await;
    }
}

#[when(regex = r"^implement_(summary|abort) (succeeds|fails)$")]
async fn run_implement_tool(world: &mut World, tool: String, outcome: String) {
    let workflow = world.workflow.take().expect("workflow is running");
    let result = match outcome.as_str() {
        "succeeds" => ToolResult::success(Tool::new(format!("implement_{tool}"))),
        "fails" => ToolResult::failure(Tool::new(format!("implement_{tool}"))),
        _ => unreachable!("the feature file only provides valid outcomes"),
    };

    match workflow.try_complete(&result) {
        Ok(completed) => world.completed = Some(completed),
        Err(workflow) => world.workflow = Some(workflow),
    }
}

#[then("an implement workflow starts")]
async fn implement_starts(world: &mut World) {
    assert_eq!(world.started.len(), 1);
}

#[then("its prompt contains the cwd and the task")]
async fn prompt_contains_parameters(world: &mut World) {
    let started = world.started.first().expect("implement started");
    let prompt = started.initial_prompt();
    for expected in ["/repo", "Rename the parser module to parse."] {
        assert!(prompt.as_str().contains(expected), "missing: {expected}");
    }
}

#[then("the implement definition declares its identity, tool names, and tools")]
async fn definition_declares_contract(world: &mut World) {
    let started = world.started.first().expect("implement started");
    let definition = started.definition();

    assert_eq!(definition.name().as_str(), "implement");
    assert_eq!(
        definition.entry_tool().map(Tool::name),
        Some("implement_task")
    );
    assert_eq!(
        definition.exit_tool().map(CompletionTool::name),
        Some("implement_summary")
    );
    for tool in ["implement_summary", "implement_abort"] {
        assert!(definition.tools().contains(tool), "missing: {tool}");
    }
}

#[then("two implement workflows are in flight")]
async fn two_implements_in_flight(world: &mut World) {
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
            tool: Tool::new("implement_summary").into(),
        }
    );
}

#[tokio::test]
async fn implement_workflow() {
    World::cucumber()
        .with_default_cli()
        .run("tests/implement_workflow.feature")
        .await;
}
