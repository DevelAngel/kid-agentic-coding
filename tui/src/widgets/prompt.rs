//! The prompt input: the accent panel, an icon row, the text area, and
//! a blank row at the panel's bottom.
//!
//! While a turn is in flight the panel locks: a thin bar, the acting
//! placeholder, and no cursor. The widget draws the panel and reports
//! where the cursor belongs; the event loop sets it.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::widgets::{Paragraph, Widget};
use ratatui_textarea::{TextArea, WrapMode};
use textwrap::Options;

use super::theme::{ACCENT, MUTED, PANEL_BG, accent_block};

/// The icon in front of the prompt input.
const PROMPT_ICON: &str = nerdicons_rs::fa::RSUSER_PEN;
/// The placeholder of the prompt input.
pub(crate) const PLACEHOLDER: &str = "Type a message, or :q / :quit to exit";
/// The placeholder of the prompt input while a turn is in flight.
pub(crate) const ACTING_PLACEHOLDER: &str = "Agent is acting…";
/// The placeholder of the prompt input once the run has ended.
pub(crate) const ENDED_PLACEHOLDER: &str = "Run finished — press Ctrl+C to quit";
/// The placeholder of the prompt input of a closed workflow tab,
/// pointing at the Tab key for switching.
pub(crate) const CLOSED_PLACEHOLDER: &str = "Session ended. Tab cycles the tabs.";

/// The prompt input panel of the shown tab.
#[derive(Debug)]
pub(crate) struct Prompt<'a> {
    /// The tab's text input.
    textarea: &'a TextArea<'static>,
    /// The placeholder, shown while the input is empty.
    placeholder: &'static str,
    /// The panel is locked: a thin bar and no cursor.
    locked: bool,
}

impl<'a> Prompt<'a> {
    /// Builds the prompt panel for `textarea`.
    pub(crate) fn new(
        textarea: &'a TextArea<'static>,
        placeholder: &'static str,
        locked: bool,
    ) -> Self {
        Self {
            textarea,
            placeholder,
            locked,
        }
    }

    /// The cursor's screen position within the panel's `area`, or
    /// `None` while the panel is locked: a locked prompt has no
    /// cursor.
    pub(crate) fn cursor_position(&self, area: Rect) -> Option<(u16, u16)> {
        if self.locked {
            return None;
        }
        let text = text_area(area);
        let cursor = self.textarea.screen_cursor();
        Some((
            text.x.saturating_add(cursor.col as u16),
            text.y.saturating_add(cursor.row as u16),
        ))
    }
}

/// The text area's rect within the panel's `area`: right of the icon
/// column, below the icon row, above the blank bottom row.
fn text_area(area: Rect) -> Rect {
    Rect::new(
        area.x.saturating_add(3),
        area.y.saturating_add(1),
        area.width.saturating_sub(3),
        area.height.saturating_sub(2),
    )
}

impl Widget for Prompt<'_> {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let bar = if self.locked { "│" } else { "┃" };
        accent_block(bar).render(area, buf);

        Paragraph::new(PROMPT_ICON)
            .style(Style::default().fg(ACCENT))
            .render(Rect::new(area.x.saturating_add(1), area.y, 1, 1), buf);

        let text = text_area(area);
        self.textarea.render(text, buf);

        if self.textarea.is_empty() {
            Paragraph::new(self.placeholder)
                .style(Style::default().fg(MUTED))
                .render(text, buf);
        }
    }
}

/// A fresh prompt input, styled like the user panel.
pub(crate) fn new_prompt_textarea() -> TextArea<'static> {
    let mut textarea = TextArea::default();
    textarea.set_block(ratatui::widgets::Block::default().style(Style::default().bg(PANEL_BG)));
    textarea.set_wrap_mode(WrapMode::WordOrGlyph);
    textarea.set_cursor_line_style(Style::default());
    textarea.set_cursor_style(Style::default());
    textarea
}

/// The prompt area's height: an icon row, the wrapped input rows, and a
/// blank row at the panel's bottom.
pub(crate) fn prompt_height(textarea: &TextArea<'_>, width: u16) -> u16 {
    let content_width = usize::from(width.saturating_sub(3)).max(1);
    let wrapped_lines = textarea
        .lines()
        .iter()
        .map(|line| {
            textwrap::wrap(line, Options::new(content_width).break_words(true))
                .len()
                .max(1)
        })
        .sum::<usize>();
    u16::try_from(wrapped_lines.saturating_add(2).max(3)).unwrap_or(u16::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    #[test]
    fn the_prompt_area_shows_bar_icon_and_placeholder() {
        let textarea = new_prompt_textarea();
        let area = Rect::new(0, 2, 80, 3);

        let mut terminal = Terminal::new(TestBackend::new(80, 5)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(Prompt::new(&textarea, PLACEHOLDER, false), area))
            .expect("the draw succeeds");
        let buffer = terminal.backend().buffer().clone();
        assert_eq!(buffer.cell((0, 2)).expect("bar").symbol(), "┃");
        assert_eq!(buffer.cell((1, 2)).expect("icon").symbol(), PROMPT_ICON);
        // The placeholder starts where typed input starts: "Type…".
        assert_eq!(buffer.cell((3, 3)).expect("placeholder").symbol(), "T");

        let mut terminal = Terminal::new(TestBackend::new(80, 5)).expect("a working test terminal");
        terminal
            .draw(|frame| {
                frame.render_widget(Prompt::new(&textarea, ACTING_PLACEHOLDER, true), area)
            })
            .expect("the draw succeeds");
        let buffer = terminal.backend().buffer().clone();
        assert_eq!(buffer.cell((0, 2)).expect("bar").symbol(), "│");
        assert_eq!(buffer.cell((3, 3)).expect("placeholder").symbol(), "A");
    }

    #[test]
    fn the_ended_and_closed_placeholders_show_while_the_input_is_empty() {
        let textarea = new_prompt_textarea();
        let area = Rect::new(0, 2, 80, 3);

        let mut terminal = Terminal::new(TestBackend::new(80, 5)).expect("a working test terminal");
        terminal
            .draw(|frame| {
                frame.render_widget(Prompt::new(&textarea, ENDED_PLACEHOLDER, false), area)
            })
            .expect("the draw succeeds");
        // "Run finished — …" starts at column 3 of the text row.
        assert_eq!(
            terminal
                .backend()
                .buffer()
                .cell((3, 3))
                .expect("placeholder")
                .symbol(),
            "R"
        );

        let mut terminal = Terminal::new(TestBackend::new(80, 5)).expect("a working test terminal");
        terminal
            .draw(|frame| {
                frame.render_widget(Prompt::new(&textarea, CLOSED_PLACEHOLDER, false), area)
            })
            .expect("the draw succeeds");
        // "Session ended." starts at column 3 of the text row.
        assert_eq!(
            terminal
                .backend()
                .buffer()
                .cell((3, 3))
                .expect("placeholder")
                .symbol(),
            "S"
        );
    }

    #[test]
    fn a_filled_input_hides_the_placeholder() {
        let mut textarea = new_prompt_textarea();
        textarea.insert_char('h');
        let area = Rect::new(0, 2, 80, 3);

        let mut terminal = Terminal::new(TestBackend::new(80, 5)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(Prompt::new(&textarea, PLACEHOLDER, false), area))
            .expect("the draw succeeds");
        assert_eq!(
            terminal
                .backend()
                .buffer()
                .cell((3, 3))
                .expect("cell")
                .symbol(),
            "h"
        );
    }

    #[test]
    fn the_cursor_sits_in_the_text_area_while_unlocked() {
        let textarea = new_prompt_textarea();
        let prompt = Prompt::new(&textarea, PLACEHOLDER, false);

        assert_eq!(prompt.cursor_position(Rect::new(0, 2, 80, 3)), Some((3, 3)));

        let locked = Prompt::new(&textarea, ACTING_PLACEHOLDER, true);
        assert_eq!(locked.cursor_position(Rect::new(0, 2, 80, 3)), None);
    }

    #[test]
    fn the_prompt_height_grows_with_wrapped_lines() {
        let mut textarea = new_prompt_textarea();
        assert_eq!(prompt_height(&textarea, 80), 3);

        textarea.insert_str("x".repeat(160));
        assert_eq!(prompt_height(&textarea, 80), 5);
    }
}
