//! The implement entry server over Streamable HTTP, driven by an MCP
//! client the way an agent would.

use implement_open::{ImplementRequest, ImplementVerdict};
use rmcp::ServiceExt;
use rmcp::model::CallToolRequestParams;
use rmcp::transport::StreamableHttpClientTransport;
use tokio::sync::mpsc;
use workflow::ImplementRequest as TypedEntryRequest;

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
    let (events, _receiver) = mpsc::channel::<ImplementRequest>(8);
    let server = implement_open::serve(events).await.expect("server starts");

    let client = connect(&server.url).await;
    let tools = client.list_tools(None).await.expect("tools list");
    // The test client declares no tasks capability, so the
    // continuation tool is advertised next to the entry tool.
    let names: Vec<String> = tools
        .tools
        .iter()
        .map(|tool| tool.name.to_string())
        .collect();
    assert_eq!(names.len(), 2);
    assert!(names.contains(&"implement_task".to_owned()));
    assert!(names.contains(&"implement_continue".to_owned()));
    client.cancel().await.expect("client cancels");
}

#[tokio::test]
async fn the_open_server_holds_the_call_until_the_verdict_arrives() {
    let (events, mut receiver) = mpsc::channel::<ImplementRequest>(8);
    let server = implement_open::serve(events).await.expect("server starts");

    let client = connect(&server.url).await;
    let call = tokio::spawn({
        let client = client;
        async move {
            client
                .call_tool(
                    CallToolRequestParams::new("implement_task").with_arguments(arguments(
                        // The entry request's typed struct serializes
                        // to the tool's wire format: a misspelled or
                        // missing field is a compile error, not a
                        // runtime rejection.
                        serde_json::to_value(
                            TypedEntryRequest::new("/repo", "Rename the parser module to parse.")
                                .expect("a valid entry request"),
                        )
                        .expect("the entry request serializes"),
                    )),
                )
                .await
        }
    });

    let request = receiver.recv().await.expect("the request arrives");
    assert_eq!(request.directory, "/repo");
    assert_eq!(request.task, "Rename the parser module to parse.");

    request
        .verdict
        .send(ImplementVerdict::Implemented {
            summary: "parser.rs became parse.rs.".to_owned(),
        })
        .expect("the verdict is delivered");
    let result = call
        .await
        .expect("the call finishes")
        .expect("the call succeeds");
    assert_eq!(result.is_error, Some(false));
}
