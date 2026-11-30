//! The question widget: the prompt panel's look while the shown tab's
//! agent question waits for the user's answer — the question's text,
//! every option with the highlighted one marked, an input row for a
//! confirmed own answer, and the hint row at the bottom. A question is
//! neither the user speaking nor the agent answering, so it renders in
//! the question color instead of the accent.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::widgets::{Paragraph, Widget};
use ratatui_textarea::TextArea;

use super::prompt;
use super::theme::{MUTED, PANEL_BG, QUESTION, question_block};

/// The icon in front of the question bar.
const QUESTION_ICON: &str = nerdicons_rs::fa::RSQUESTION;

/// The hint of a typed-answer step.
pub(crate) const TEXT_HINT: &str =
    " Type the answer · Enter sends it · empty Enter skips · Esc declines";
/// The hint while the custom alternative's input is open.
pub(crate) const TYPING_HINT: &str =
    " Type the answer · Enter sends · ↑/↓ back to the options · Esc declines";
/// The hint while the multi-select custom alternative's input is open.
pub(crate) const MULTI_TYPING_HINT: &str =
    " Type to add your own · Enter sends · ↑/↓ back to the options · Esc declines";
/// The hint of a URL question.
pub(crate) const URL_HINT: &str = " Enter confirms · Esc declines";

/// One row of the question bar's body, with the style it renders in.
///
/// A row may carry a `detail` — the schema's `description` — which
/// renders after the text in the muted color.
#[derive(Debug, Clone)]
pub(crate) enum BarRow {
    /// The question's progress — “Question 1 of 3” — with the agent's
    /// message as its detail, shown when the form holds more than one
    /// step, in the question color.
    Progress(String, Option<String>),
    /// The agent's message, muted.
    Muted(String),
    /// The step's own question: title and description.
    Plain(String, Option<String>),
    /// An option row that is not highlighted.
    Option(String, Option<String>),
    /// The highlighted option row, in the question color.
    Selected(String, Option<String>),
}

impl BarRow {
    /// The row's text.
    pub(crate) fn text(&self) -> &str {
        match self {
            Self::Progress(text, _)
            | Self::Muted(text)
            | Self::Plain(text, _)
            | Self::Option(text, _)
            | Self::Selected(text, _) => text,
        }
    }

    /// The row's detail, the schema's description.
    pub(crate) fn detail(&self) -> Option<&str> {
        match self {
            Self::Progress(_, detail) => detail.as_deref(),
            Self::Muted(_) => None,
            Self::Plain(_, detail) | Self::Option(_, detail) | Self::Selected(_, detail) => {
                detail.as_deref()
            }
        }
    }

    /// The row's style.
    fn style(&self) -> Style {
        let base = Style::default().bg(PANEL_BG);
        match self {
            Self::Progress(_, _) => base.fg(QUESTION).bold(),
            Self::Muted(_) => base.fg(MUTED),
            Self::Plain(_, _) => base,
            Self::Option(_, _) => base,
            Self::Selected(_, _) => base.fg(QUESTION),
        }
    }
}

/// The prompt panel while the user answers the agent's question.
///
/// The caller builds the `rows` — the question's message, the step's
/// own question, the option rows — so the widget stays a dumb
/// renderer. A typed answer renders the tab's prompt `input` inside
/// the bar.
#[derive(Debug)]
pub(crate) struct QuestionBar<'a> {
    /// The body rows.
    rows: &'a [BarRow],
    /// The input the user types a free-text answer into, if the step
    /// asks for one.
    input: Option<&'a TextArea<'static>>,
    /// The hint row's text.
    hint: &'a str,
}

impl<'a> QuestionBar<'a> {
    /// Builds the bar showing `rows`, the optional `input`, and the
    /// `hint` row.
    pub(crate) fn new(
        rows: &'a [BarRow],
        input: Option<&'a TextArea<'static>>,
        hint: &'a str,
    ) -> Self {
        Self { rows, input, hint }
    }

    /// The bar's height for `row_count` body rows and an input of
    /// `input_rows` rows: an icon row, the body, the input, the hint
    /// row, and the blank row at the panel's bottom.
    pub(crate) fn height(row_count: usize, input_rows: u16) -> u16 {
        let rows = u16::try_from(row_count).unwrap_or(u16::MAX);
        rows.saturating_add(input_rows).saturating_add(3)
    }

    /// The input's rect within the panel's `area`, for `row_count`
    /// body rows and an input of `input_rows` rows.
    pub(crate) fn input_rect(area: Rect, row_count: usize, input_rows: u16) -> Rect {
        let rows = u16::try_from(row_count).unwrap_or(u16::MAX);
        Rect::new(
            area.x.saturating_add(3),
            area.y.saturating_add(1).saturating_add(rows),
            area.width.saturating_sub(3),
            input_rows,
        )
    }

    /// The cursor's screen position within the panel's `area`, or
    /// `None` when the bar takes no typed input.
    pub(crate) fn cursor_position(&self, area: Rect) -> Option<(u16, u16)> {
        let textarea = self.input?;
        let input_rows = prompt::prompt_height(textarea, area.width.saturating_sub(3));
        let rect = Self::input_rect(area, self.rows.len(), input_rows);
        let cursor = textarea.screen_cursor();
        Some((
            rect.x.saturating_add(cursor.col as u16),
            rect.y.saturating_add(cursor.row as u16),
        ))
    }
}

impl Widget for QuestionBar<'_> {
    fn render(self, area: Rect, buf: &mut Buffer) {
        question_block("┃").render(area, buf);
        Paragraph::new(QUESTION_ICON)
            .style(Style::default().fg(QUESTION).bg(PANEL_BG))
            .render(Rect::new(area.x.saturating_add(1), area.y, 1, 1), buf);

        let body_x = area.x.saturating_add(3);
        let body_width = area.width.saturating_sub(3);
        let mut row = area.y.saturating_add(1);
        for bar_row in self.rows {
            let mut spans = vec![ratatui::text::Span::styled(
                bar_row.text().to_owned(),
                bar_row.style(),
            )];
            if let Some(detail) = bar_row.detail() {
                spans.push(ratatui::text::Span::styled(
                    format!(" {detail}"),
                    Style::default().fg(MUTED).bg(PANEL_BG),
                ));
            }
            Paragraph::new(ratatui::text::Line::from(spans))
                .render(Rect::new(body_x, row, body_width, 1), buf);
            row = row.saturating_add(1);
        }
        if let Some(textarea) = self.input {
            let input_rows = prompt::prompt_height(textarea, body_width);
            textarea.render(Self::input_rect(area, self.rows.len(), input_rows), buf);
            row = row.saturating_add(input_rows);
        }

        Paragraph::new(self.hint)
            .style(Style::default().fg(MUTED).bg(PANEL_BG))
            .render(Rect::new(body_x, row, body_width, 1), buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    #[test]
    fn the_bar_shows_message_options_and_highlight_in_the_question_color() {
        let rows = vec![
            BarRow::Muted("Questions".to_owned()),
            BarRow::Plain("Wie geht's?".to_owned(), None),
            BarRow::Selected("› 1. Sehr gut".to_owned(), None),
            BarRow::Option("  2. Okay".to_owned(), None),
        ];
        let hint = " 1 of 2 · ↑/↓ select";
        let area = Rect::new(0, 0, 40, QuestionBar::height(rows.len(), 0));

        let mut terminal =
            Terminal::new(TestBackend::new(40, 10)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(QuestionBar::new(&rows, None, hint), area))
            .expect("the draw succeeds");
        let buffer = terminal.backend().buffer().clone();

        assert_eq!(buffer.cell((0, 0)).expect("bar").symbol(), "┃");
        assert_eq!(
            buffer.cell((0, 0)).expect("bar").style().fg,
            Some(QUESTION),
            "the bar carries the question color"
        );
        assert_eq!(buffer.cell((3, 1)).expect("message").symbol(), "Q");
        assert_eq!(buffer.cell((3, 3)).expect("option").symbol(), "›");
        let highlighted = buffer.cell((3, 3)).expect("option").style();
        assert_eq!(
            highlighted.fg,
            Some(QUESTION),
            "the highlighted row is in the question color"
        );
        let plain = buffer.cell((3, 4)).expect("option").style();
        assert_ne!(plain.fg, Some(QUESTION), "the other row is plain");
        // The hint starts with a padding space, then the counter.
        assert_eq!(buffer.cell((4, 5)).expect("hint").symbol(), "1");
    }

    #[test]
    fn the_description_renders_muted_after_its_title() {
        let rows = vec![
            BarRow::Plain("Top!".to_owned(), Some("Alles läuft super".to_owned())),
            BarRow::Selected("› 2. Geht so".to_owned(), Some("Nicht schlecht".to_owned())),
        ];
        let area = Rect::new(0, 0, 60, QuestionBar::height(rows.len(), 0));

        let mut terminal = Terminal::new(TestBackend::new(60, 6)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(QuestionBar::new(&rows, None, " hint"), area))
            .expect("the draw succeeds");
        let buffer = terminal.backend().buffer().clone();

        // The title's "Top!" sits at the row's start; the description
        // follows right after it, muted.
        assert_eq!(buffer.cell((3, 1)).expect("title").symbol(), "T");
        let detail_cell = buffer.cell((8, 1)).expect("detail");
        assert_eq!(
            detail_cell.symbol(),
            "A",
            "the description follows the title"
        );
        assert_eq!(
            detail_cell.style().fg,
            Some(MUTED),
            "the description is muted"
        );

        // The highlighted row carries its description too.
        assert_eq!(buffer.cell((16, 2)).expect("detail").symbol(), "N");
    }

    #[test]
    fn the_height_grows_with_the_rows_and_the_input() {
        assert_eq!(QuestionBar::height(0, 0), 3);
        assert_eq!(QuestionBar::height(3, 0), 6);
        let textarea = TextArea::default();
        let input_rows = prompt::prompt_height(&textarea, 37);
        assert_eq!(QuestionBar::height(1, input_rows), 4 + input_rows);
    }

    #[test]
    fn the_cursor_sits_in_the_input_below_the_rows() {
        let textarea = TextArea::default();
        let rows = vec![BarRow::Plain("Wie geht's?".to_owned(), None)];
        let bar = QuestionBar::new(&rows, Some(&textarea), " hint");
        let area = Rect::new(0, 5, 40, QuestionBar::height(rows.len(), 1));

        let (column, row) = bar.cursor_position(area).expect("the bar takes input");

        assert_eq!(column, 3, "the input starts right of the bar");
        assert_eq!(row, 7, "the input sits below the one body row");
    }

    #[test]
    fn a_bar_without_input_has_no_cursor() {
        let rows = vec![BarRow::Plain("Wie geht's?".to_owned(), None)];
        let bar = QuestionBar::new(&rows, None, " hint");

        assert!(bar.cursor_position(Rect::new(0, 0, 40, 6)).is_none());
    }
}
