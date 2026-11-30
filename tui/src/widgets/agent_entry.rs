//! An agent transcript entry: the markdown text, wrapped at the
//! viewport's width, rendered at its visible slice of the viewport.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::widgets::{Paragraph, Widget, Wrap};

use crate::layout::VisibleRect;
use crate::render;

/// An agent entry rendered into its visible slice.
#[derive(Debug)]
pub(crate) struct AgentEntry {
    /// The markdown text, with its blank padding row.
    text: ratatui::text::Text<'static>,
    /// How many of the entry's rows are hidden above the viewport.
    text_line_skip: u16,
    /// The entry's rect on the screen.
    screen: Rect,
}

impl AgentEntry {
    /// Builds the entry for an agent `text`, placed at the visible
    /// slice `vis` inside the `viewport`.
    pub(crate) fn at(viewport: Rect, vis: &VisibleRect, text: &str) -> Self {
        Self {
            text: render::agent_text(text),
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

impl Widget for AgentEntry {
    fn render(self, _area: Rect, buf: &mut Buffer) {
        Paragraph::new(self.text)
            .wrap(Wrap { trim: true })
            .scroll((self.text_line_skip, 0))
            .render(self.screen, buf);
    }
}
