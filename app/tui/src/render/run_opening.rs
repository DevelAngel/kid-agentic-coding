//! A workflow run's opening block as a transcript entry.

use std::path::Path;

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span, Text};
use textwrap::Options;

use crate::widgets::theme::ACCENT;

/// The lines of a workflow run's opening block: the run's session id,
/// the model it runs with when reported, and, when known, its
/// directory, in the muted look of the thoughts.
///
/// `workspace_root` names the directory `Workspace Root` — the main
/// session's own root, distinct from a delegated workflow's workspace
/// relative to it.
///
/// A reused run's block opens with a full-width rule in the accent
/// color, then a blank row — the seam between the runs; a first run's
/// block opens with a blank padding row instead.
#[must_use]
pub fn opening_text(
    session: &str,
    model: Option<&str>,
    directory: Option<&Path>,
    workspace_root: bool,
    separated: bool,
    width: u16,
) -> Text<'static> {
    let muted = Style::default()
        .fg(Color::DarkGray)
        .add_modifier(Modifier::ITALIC);
    let wrap = |text: &str| {
        textwrap::fill(text, Options::new(width.max(1) as usize))
            .lines()
            .map(|line| Line::from(Span::styled(line.to_owned(), muted)))
            .collect::<Vec<Line>>()
    };

    let mut lines = if separated {
        let rule = Span::styled("─".repeat(usize::from(width)), Style::default().fg(ACCENT));
        vec![Line::from(vec![rule]), Line::default()]
    } else {
        vec![Line::default()]
    };
    // The main tab's block waits for the main session's adoption: an
    // empty id renders a placeholder, so the block's height — and the
    // layout of everything below it — never changes on adoption.
    if session.is_empty() {
        lines.extend(wrap("Session: …"));
    } else {
        lines.extend(wrap(&format!("Session: {session}")));
    }
    if let Some(model) = model {
        lines.extend(wrap(&format!("Model: {model}")));
    }
    if let Some(directory) = directory {
        let label = if workspace_root {
            "Workspace Root"
        } else {
            "Workspace"
        };
        lines.extend(wrap(&format!("{label}: {}", directory.display())));
    }

    Text::from(lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line_text(line: &Line) -> String {
        line.iter().map(|span| span.content.as_ref()).collect()
    }

    #[test]
    fn a_first_run_opens_with_a_blank_row_and_the_session() {
        let lines = opening_text(
            "fix-1",
            Some("qwen"),
            Some(Path::new("/repo")),
            false,
            false,
            80,
        );

        assert!(lines.iter().next().expect("a row").iter().count() == 0);
        assert_eq!(
            line_text(lines.iter().nth(1).expect("the session")),
            "Session: fix-1"
        );
        assert_eq!(
            line_text(lines.iter().nth(2).expect("the model")),
            "Model: qwen"
        );
        assert_eq!(
            line_text(lines.iter().nth(3).expect("the workspace")),
            "Workspace: /repo"
        );
    }

    #[test]
    fn a_reused_run_opens_with_a_full_width_accent_rule() {
        let lines = opening_text("fix-2", None, None, false, true, 40);

        let rule = line_text(lines.iter().next().expect("the rule"));
        assert_eq!(rule.chars().count(), 40);
        assert!(rule.chars().all(|c| c == '─'));
        // The rule is followed by a blank row, then the session.
        assert!(lines.iter().nth(1).expect("a row").iter().count() == 0);
        assert_eq!(
            line_text(lines.iter().nth(2).expect("the session")),
            "Session: fix-2"
        );
        assert_eq!(
            lines.iter().count(),
            3,
            "no model or cwd line without a report"
        );
    }

    #[test]
    fn a_reported_model_sits_between_the_session_and_the_workspace() {
        let lines = opening_text("fix-1", None, Some(Path::new("/repo")), false, false, 80);

        assert_eq!(
            line_text(lines.iter().nth(1).expect("the session")),
            "Session: fix-1"
        );
        assert_eq!(
            line_text(lines.iter().nth(2).expect("the workspace")),
            "Workspace: /repo"
        );
        assert_eq!(lines.iter().count(), 3, "no model line without a model");
    }

    #[test]
    fn the_main_session_names_its_directory_the_workspace_root() {
        let lines = opening_text("main", None, Some(Path::new("/ws")), true, false, 80);

        assert_eq!(
            line_text(lines.iter().nth(2).expect("the workspace root")),
            "Workspace Root: /ws"
        );
    }
}
