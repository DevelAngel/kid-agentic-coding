//! The rust tools server over Streamable HTTP: served in-process and
//! driven by an MCP client, the way an agent would.

use paths::Directory;
use rmcp::ServiceExt;
use rmcp::transport::StreamableHttpClientTransport;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;

async fn connect(url: &str) -> rmcp::service::RunningService<rmcp::service::RoleClient, ()> {
    ().serve(StreamableHttpClientTransport::from_uri(url.to_owned()))
        .await
        .expect("client connects")
}

fn temp_dir(name: &str) -> PathBuf {
    let directory = env::temp_dir().join(format!(
        "kid-agentic-coding-rust-tools-{name}-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create temp directory");
    directory
}

#[tokio::test]
async fn the_rust_server_exposes_the_rust_tools_over_http() {
    let directory = temp_dir("rust-tools");
    let server =
        rust_tools::serve(Directory::new(directory.clone()).expect("the temp directory exists"))
            .await
            .expect("server starts");

    let client = connect(&server.url).await;
    let tools = client.list_tools(None).await.expect("tools list");
    let names = tools
        .tools
        .into_iter()
        .map(|tool| tool.name)
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "cargo_check",
            "cargo_clippy",
            "cargo_deny_check",
            "cargo_fmt",
            "cargo_nextest",
            "cargo_test_target",
        ]
    );
    client.cancel().await.expect("client cancels");
    let _ = fs::remove_dir_all(directory);
}
