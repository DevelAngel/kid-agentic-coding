//! The user's or a workflow's auto prompt as a transcript entry: a
//! separator row, then a panel with a left accent bar and filled
//! background, an icon row, the markdown text, and a blank row at the
//! panel's bottom, followed by a blank row below the panel.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Text;
use ratatui::widgets::{Paragraph, Widget, Wrap};

use super::theme::{ACCENT, accent_block};

/// The user's or a workflow's auto prompt panel, placed inside the
/// scrolling transcript viewport.
#[derive(Debug)]
pub(crate) struct UserPanel {
    /// The markdown text to render.
    text: Text<'static>,
    /// The icon in the panel's first row.
    icon: String,
    /// The transcript viewport's rect on the screen.
    viewport: Rect,
    /// The buffer row at the top of the viewport.
    scroll: u16,
    /// The buffer row below the viewport's bottom.
    viewport_bottom: u16,
    /// The entry's rect in content space.
    entry_rect: Rect,
}

impl UserPanel {
    /// Builds the panel for a markdown `text` with an `icon`.
    pub(crate) fn new(text: Text<'static>, icon: &str) -> Self {
        Self {
            text,
            icon: icon.to_owned(),
            viewport: Rect::default(),
            scroll: 0,
            viewport_bottom: 0,
            entry_rect: Rect::default(),
        }
    }

    /// Places the panel inside the scrolling viewport: the entry sits
    /// at `entry_rect` in content space, the viewport shows the rows
    /// `scroll..viewport_bottom` of the content.
    pub(crate) fn placed_in(
        mut self,
        viewport: Rect,
        scroll: u16,
        viewport_bottom: u16,
        entry_rect: Rect,
    ) -> Self {
        self.viewport = viewport;
        self.scroll = scroll;
        self.viewport_bottom = viewport_bottom;
        self.entry_rect = entry_rect;
        self
    }
}

impl Widget for UserPanel {
    fn render(self, _area: Rect, buf: &mut Buffer) {
        let Self {
            text,
            icon,
            viewport: log_area,
            scroll,
            viewport_bottom,
            entry_rect,
        } = self;
        let top = entry_rect.y;
        let bottom = entry_rect.y.saturating_add(entry_rect.height);
        let y = |row: u16| log_area.y.saturating_add(row.saturating_sub(scroll));

        let panel_top = top.saturating_add(1);
        // The panel ends one row above the entry's bottom; that last row
        // stays blank and unstyled — the gap below the prompt.
        let panel_bottom = bottom.saturating_sub(1);
        let p_top = panel_top.max(scroll);
        let p_bottom = panel_bottom.min(viewport_bottom);
        if p_top >= p_bottom {
            return;
        }

        let panel = Rect::new(
            log_area.x,
            y(p_top),
            log_area.width,
            p_bottom.saturating_sub(p_top),
        );
        accent_block("┃").render(panel, buf);

        if p_top == panel_top {
            Paragraph::new(icon)
                .style(Style::default().fg(ACCENT))
                .render(Rect::new(panel.x.saturating_add(1), panel.y, 1, 1), buf);
        }

        let text_top = top.saturating_add(2);
        let text_bottom = bottom.saturating_sub(1);
        let t_top = text_top.max(scroll).max(p_top);
        let t_bottom = text_bottom.min(viewport_bottom).min(p_bottom);
        if t_top < t_bottom {
            Paragraph::new(text)
                .wrap(Wrap { trim: true })
                .scroll((t_top.saturating_sub(text_top), 0))
                .render(
                    Rect::new(
                        panel.x.saturating_add(3),
                        y(t_top),
                        log_area.width.saturating_sub(3),
                        t_bottom.saturating_sub(t_top),
                    ),
                    buf,
                );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    #[test]
    fn the_user_panel_stays_inside_the_entry_rect_when_clipped() {
        // A user entry at rows 0..5 of a 2-row viewport scrolled to row 2:
        // row 2 is the text row, row 3 the blank row inside the panel.
        let entry_rect = Rect::new(0, 0, 80, 5);
        let viewport = Rect::new(0, 0, 80, 2);

        let panel =
            UserPanel::new(Text::from("hi"), "\u{f007}").placed_in(viewport, 2, 4, entry_rect);

        let mut terminal = Terminal::new(TestBackend::new(80, 2)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(panel, viewport))
            .expect("the draw succeeds");

        let buffer = terminal.backend().buffer().clone();
        // The accent bar covers the visible panel slice, blank row included.
        assert_eq!(buffer.cell((0, 0)).expect("cell").symbol(), "┃");
        assert_eq!(buffer.cell((0, 1)).expect("cell").symbol(), "┃");
        // The text starts three columns in, after the bar.
        assert_eq!(buffer.cell((3, 0)).expect("cell").symbol(), "h");
        // The blank row inside the panel carries no text.
        assert_eq!(buffer.cell((3, 1)).expect("cell").symbol(), " ");
    }
}
