//! The commit-fix entry server over Streamable HTTP, driven by an MCP
//! client the way an agent would.

use kid_agentic_coding_commit_fix_open_mcp::{CommitFixRequest, CommitFixVerdict};
use kid_agentic_coding_workflow::CommitFixRequest as TypedEntryRequest;
use rmcp::ServiceExt;
use rmcp::model::CallToolRequestParams;
use rmcp::transport::StreamableHttpClientTransport;
use tokio::sync::mpsc;

async fn connect(url: &str) -> rmcp::service::RunningService<rmcp::service::RoleClient, ()> {
    ().serve(StreamableHttpClientTransport::from_uri(url.to_owned()))
        .await
        .expect("client connects")
}

fn arguments(value: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    value.as_object().cloned().unwrap_or_default()
}

#[tokio::test]
async fn the_open_server_exposes_the_entry_tool_over_http() {
    let (events, _receiver) = mpsc::channel::<CommitFixRequest>(8);
    let server = kid_agentic_coding_commit_fix_open_mcp::serve(events)
        .await
        .expect("server starts");

    let client = connect(&server.url).await;
    let tools = client.list_tools(None).await.expect("tools list");
    assert_eq!(tools.tools.len(), 1);
    assert_eq!(tools.tools[0].name, "git_commit_with_fix");
    client.cancel().await.expect("client cancels");
}

#[tokio::test]
async fn the_open_server_holds_the_call_until_the_verdict_arrives() {
    let (events, mut receiver) = mpsc::channel::<CommitFixRequest>(8);
    let server = kid_agentic_coding_commit_fix_open_mcp::serve(events)
        .await
        .expect("server starts");

    let client = connect(&server.url).await;
    let call = tokio::spawn({
        let client = client;
        async move {
            client
                .call_tool(
                    CallToolRequestParams::new("git_commit_with_fix").with_arguments(arguments(
                        // The entry request's typed struct serializes
                        // to the tool's wire format: a misspelled or
                        // missing field is a compile error, not a
                        // runtime rejection.
                        serde_json::to_value(
                            TypedEntryRequest::new(
                                "/repo",
                                "A summary",
                                "The motivation",
                                "The change",
                                true,
                            )
                            .expect("a valid entry request"),
                        )
                        .expect("the entry request serializes"),
                    )),
                )
                .await
        }
    });

    let request = receiver.recv().await.expect("the request arrives");
    assert_eq!(request.tldr, "A summary");
    assert_eq!(request.why, "The motivation");
    assert_eq!(request.what, "The change");
    assert!(request.amend);

    request
        .verdict
        .send(CommitFixVerdict::Committed {
            reason: "the tool `git_commit` succeeded".to_owned(),
        })
        .expect("the verdict is delivered");
    let result = call
        .await
        .expect("the call finishes")
        .expect("the call succeeds");
    assert_eq!(result.is_error, Some(false));
}
