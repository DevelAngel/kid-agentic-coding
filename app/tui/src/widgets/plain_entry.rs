//! A pre-wrapped transcript entry (thought, tool, notice) rendered at
//! its visible slice of the viewport.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::Text;
use ratatui::widgets::{Paragraph, Widget};

use crate::layout::VisibleRect;

/// A pre-wrapped entry rendered into its visible slice.
#[derive(Debug)]
pub(crate) struct PlainEntry {
    /// The pre-wrapped text, wrapped at the viewport's width.
    text: Text<'static>,
    /// How many of the entry's rows are hidden above the viewport.
    text_line_skip: u16,
    /// The entry's rect on the screen.
    screen: Rect,
}

impl PlainEntry {
    /// Builds the entry for a pre-wrapped `text`, placed at the
    /// visible slice `vis` inside the `viewport`.
    pub(crate) fn at(viewport: Rect, vis: &VisibleRect, text: Text<'static>) -> Self {
        Self {
            text,
            text_line_skip: vis.text_line_skip,
            screen: Rect::new(
                viewport.x,
                viewport.y.saturating_add(vis.rect.y),
                vis.rect.width,
                vis.rect.height,
            ),
        }
    }
}

impl Widget for PlainEntry {
    fn render(self, _area: Rect, buf: &mut Buffer) {
        Paragraph::new(self.text)
            .scroll((self.text_line_skip, 0))
            .render(self.screen, buf);
    }
}
