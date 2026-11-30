//! Plain-text rendering of a [`ChatLog`], for callers that present the
//! history as a transcript rather than an interactive UI.

use crate::{ChatLog, Message, Status, Step};

/// Renders the chat log as a plain-text transcript.
///
/// User and auto messages are prefixed, agent messages render verbatim, a
/// tool cluster renders one line per tool call with its result indented
/// below it, and session notices render as their own line. Thoughts are
/// captured for inspection but not rendered, mirroring the interactive UI.
/// An empty log renders as an empty string.
pub fn transcript(log: &ChatLog) -> String {
    let mut lines = Vec::new();
    for message in log.messages() {
        match message {
            Message::User(user) => lines.push(format!("user: {}", user.text)),
            Message::Auto(auto) => lines.push(format!("auto: {}", auto.text)),
            Message::Agent(agent) => lines.push(agent.text.clone()),
            Message::ToolCluster(cluster) => {
                for step in cluster.steps() {
                    lines.extend(step_lines(step));
                }
            }
            Message::SessionNotice(notice) => lines.push(notice.text.clone()),
            Message::SessionTransition(transition) => {
                lines.push(format!("[workflow: {}]", transition.workflow_name));
            }
        }
    }
    lines.join("\n")
}

/// The transcript lines for one step of a tool cluster.
fn step_lines(step: &Step) -> Vec<String> {
    match step {
        Step::Thought { .. } => Vec::new(),
        Step::ToolCall(entry) => {
            let mut lines = vec![format!(
                "  - {} ({})",
                entry.name,
                status_word(entry.status)
            )];
            if let Some(result) = &entry.result {
                lines.extend(result.lines().map(|line| format!("    {line}")));
            }
            lines
        }
    }
}

fn status_word(status: Status) -> &'static str {
    match status {
        Status::Pending => "pending",
        Status::Running => "running",
        Status::Done => "done",
        Status::Failed => "failed",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_log_renders_as_an_empty_transcript() {
        assert_eq!(transcript(&ChatLog::new()), "");
    }

    #[test]
    fn the_transcript_keeps_the_message_order() {
        let mut log = ChatLog::new();
        log.push_user("What is 2+2?");
        log.push_tool_call("read_file");
        log.push_agent("It is 4.");

        assert_eq!(
            transcript(&log),
            "user: What is 2+2?\n  - read_file (pending)\nIt is 4."
        );
    }

    #[test]
    fn tool_results_render_indented_below_their_call() {
        let mut log = ChatLog::new();
        let id = log.push_tool_call("read_file");
        log.update_tool_call_status(id, Status::Done);
        log.update_tool_call_result(id, "line one\nline two".to_owned());

        assert_eq!(
            transcript(&log),
            "  - read_file (done)\n    line one\n    line two"
        );
    }

    #[test]
    fn thought_only_clusters_render_nothing() {
        let mut log = ChatLog::new();
        log.push_thought("mulling");
        log.push_agent("done");

        assert_eq!(transcript(&log), "done");
    }

    #[test]
    fn session_notices_render_as_their_own_line() {
        let mut log = ChatLog::new();
        log.push_session_notice(
            crate::SessionNoticeKind::Stopped,
            "Session stopped: maximum tokens reached.",
        );

        assert_eq!(transcript(&log), "Session stopped: maximum tokens reached.");
    }
}
