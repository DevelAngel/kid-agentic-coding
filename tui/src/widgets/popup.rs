//! The popup panel: the look every popup of the TUI shares — a
//! centered filled panel with an accent bar, a title row on top, a
//! hint row at the bottom, and a scrollable body, no frame.

use ansi_to_tui::IntoText;
use ratatui::buffer::Buffer;
use ratatui::layout::{Alignment, Constraint, Layout, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Text};
use ratatui::widgets::{Clear, Paragraph, Widget, Wrap};

use super::theme::{ACCENT, MUTED, PANEL_BG, accent_block};

/// The popup panel over the whole screen.
///
/// The body's lines are parsed for ANSI escape sequences; a body
/// without lines announces the absence with `empty`.
#[derive(Debug)]
pub(crate) struct PopupPanel<'a> {
    /// The title row's text.
    title: String,
    /// The hint row's text, at the bottom edge.
    hint: &'a str,
    /// The body's lines.
    lines: Vec<&'a str>,
    /// The body's text when there are no lines.
    empty: &'a str,
    /// Rows the body is scrolled from its top.
    scroll: u16,
}

impl<'a> PopupPanel<'a> {
    /// Builds the panel showing `title`, its body `lines` — or `empty`
    /// when there are none — and the `hint` row, scrolled by `scroll`.
    pub(crate) fn new(
        title: impl Into<String>,
        hint: &'a str,
        lines: Vec<&'a str>,
        empty: &'a str,
        scroll: u16,
    ) -> Self {
        Self {
            title: title.into(),
            hint,
            lines,
            empty,
            scroll,
        }
    }
}

impl<'a> PopupPanel<'a> {
    /// The rect the panel's body text renders into over `area`: the
    /// centered panel minus its bar, title row, hint row, and padding —
    /// the same area the paragraph draws into, so a selection's screen
    /// mapping matches what the screen shows.
    pub(crate) fn body_rect(area: Rect) -> Rect {
        let popup = centered_rect(80, 70, area);
        accent_block("┃")
            .padding(ratatui::widgets::Padding::new(2, 2, 0, 1))
            .inner(popup)
    }

    /// The body's text: `lines` parsed for ANSI escape sequences, or
    /// `empty` when there are no lines.
    pub(crate) fn body_text<'t>(lines: &[&'t str], empty: &str) -> Text<'t> {
        if lines.is_empty() {
            return Text::raw(empty.to_owned());
        }
        let mut text = Text::default();
        for line in lines {
            match line.as_bytes().to_vec().into_text() {
                Ok(parsed) => text.extend(parsed),
                Err(_) => text.push_line(Line::raw(line.to_owned())),
            }
        }
        text
    }
}

impl Widget for PopupPanel<'_> {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let popup = centered_rect(80, 70, area);
        let text = Self::body_text(&self.lines, self.empty);
        let paragraph = Paragraph::new(text)
            .wrap(Wrap { trim: false })
            .scroll((self.scroll, 0))
            .block(
                accent_block("┃")
                    .title_top(
                        Line::from(format!(" {} ", self.title))
                            .style(Style::default().fg(ACCENT).bg(PANEL_BG)),
                    )
                    .title_bottom(
                        Line::from(self.hint)
                            .style(Style::default().fg(MUTED).bg(PANEL_BG))
                            .alignment(Alignment::Center),
                    )
                    .padding(ratatui::widgets::Padding::new(2, 2, 0, 1)),
            );
        Clear.render(popup, buf);
        paragraph.render(popup, buf);
    }
}

/// A centered rectangle covering the given percentages of `area`.
pub(crate) fn centered_rect(percent_x: u16, percent_y: u16, area: Rect) -> Rect {
    let margin_x = 100u16.saturating_sub(percent_x) / 2;
    let margin_y = 100u16.saturating_sub(percent_y) / 2;
    let [_, horizontal, _] = Layout::horizontal([
        Constraint::Percentage(margin_x),
        Constraint::Percentage(percent_x),
        Constraint::Percentage(100u16.saturating_sub(percent_x).saturating_sub(margin_x)),
    ])
    .areas(area);
    let [_, vertical, _] = Layout::vertical([
        Constraint::Percentage(margin_y),
        Constraint::Percentage(percent_y),
        Constraint::Percentage(100u16.saturating_sub(percent_y).saturating_sub(margin_y)),
    ])
    .areas(area);
    Rect {
        x: horizontal.x,
        width: horizontal.width,
        y: vertical.y,
        height: vertical.height,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    /// The popup area's text, cell by cell.
    fn popup_text(area: Rect, buffer: &ratatui::buffer::Buffer) -> String {
        let popup = centered_rect(80, 70, area);
        (popup.y..popup.y.saturating_add(popup.height))
            .flat_map(|y| {
                (popup.x..popup.x.saturating_add(popup.width)).map(move |x| {
                    buffer
                        .cell((x, y))
                        .map(|cell| cell.symbol().to_owned())
                        .unwrap_or_default()
                })
            })
            .collect()
    }

    fn drawn<F: FnOnce(&mut ratatui::Frame)>(area: Rect, render: F) -> ratatui::buffer::Buffer {
        let mut terminal = Terminal::new(TestBackend::new(area.width, area.height))
            .expect("a working test terminal");
        terminal.draw(render).expect("the draw succeeds");
        terminal.backend().buffer().clone()
    }

    #[test]
    fn the_popup_panel_is_centered_over_the_screen() {
        let popup = centered_rect(80, 70, Rect::new(0, 0, 100, 50));

        // Horizontal exact: a tenth margin on each side.
        assert_eq!(popup.x, 10);
        assert_eq!(popup.width, 80);
        // Vertical centered: margins on both sides, not glued to an edge.
        // Percentage rounding may leave a row on the bottom margin.
        assert!(popup.y > 0);
        assert!(popup.y + popup.height <= 50);
        assert!(popup.height >= 30);
    }

    #[test]
    fn the_popup_panel_carries_its_title_hint_and_body() {
        let area = Rect::new(0, 0, 80, 24);
        let buffer = drawn(area, |frame| {
            frame.render_widget(
                PopupPanel::new(
                    "Logs",
                    "Esc or Ctrl+L to close",
                    vec!["line one", "line two"],
                    "No log output yet.",
                    0,
                ),
                area,
            )
        });
        let text = popup_text(area, &buffer);

        assert!(text.contains(" Logs "), "{text}");
        assert!(text.contains("Esc or Ctrl+L to close"), "{text}");
        assert!(text.contains("line one"), "{text}");
        assert!(text.contains("line two"), "{text}");
        assert!(!text.contains("No log output yet."), "{text}");
    }

    #[test]
    fn an_empty_body_announces_the_absence() {
        let area = Rect::new(0, 0, 80, 24);
        let buffer = drawn(area, |frame| {
            frame.render_widget(
                PopupPanel::new("Logs", "Esc to close", Vec::new(), "No output yet.", 0),
                area,
            )
        });
        let text = popup_text(area, &buffer);

        assert!(text.contains("No output yet."), "{text}");
    }

    #[test]
    fn the_popup_panel_uses_the_panel_look_not_a_frame() {
        let area = Rect::new(0, 0, 80, 24);
        let buffer = drawn(area, |frame| {
            frame.render_widget(
                PopupPanel::new("Logs", "Esc to close", vec!["out"], "empty", 0),
                area,
            )
        });
        let popup = centered_rect(80, 70, area);

        // The accent bar marks the popup's left edge…
        assert_eq!(
            buffer.cell((popup.x, popup.y + 1)).expect("bar").symbol(),
            "┃"
        );
        // …and no frame is drawn anywhere.
        for y in 0..area.height {
            for x in 0..area.width {
                let symbol = buffer.cell((x, y)).expect("cell").symbol();
                assert_ne!(symbol, "╭", "no frame corner at ({x}, {y})");
                assert_ne!(symbol, "┌", "no frame corner at ({x}, {y})");
            }
        }
    }
}
