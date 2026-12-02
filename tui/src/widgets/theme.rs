//! The shared colors and the panel look of the TUI's widgets.

use ratatui::style::{Color, Style};
use ratatui::symbols::border::Set as BorderSet;
use ratatui::widgets::{Block, Borders};

/// The accent color of the user and prompt panels.
pub(crate) const ACCENT: Color = Color::Rgb(80, 230, 230);
/// The color of the agent's question: a question is neither the user
/// speaking nor the agent answering, so it carries its own color.
pub(crate) const QUESTION: Color = Color::Yellow;
/// The background of the user and prompt panels.
pub(crate) const PANEL_BG: Color = Color::Rgb(30, 30, 38);
/// The color of secondary details.
pub(crate) const MUTED: Color = Color::Rgb(118, 118, 118);
/// The color of the context bar's cells for the window's first 40%:
/// a bright green — the filled cells brightly, the track dimmed.
///
/// The pair of colors is not green and orange alone — which a
/// colorblind user cannot reliably tell apart — but a bright green
/// against a dark orange, chosen for strong luminance separation so
/// the two states stay distinguishable for colorblind users.
pub(crate) const USAGE_OK: Color = Color::Rgb(126, 224, 126);
/// The color of the context bar's cells beyond the window's first
/// 40%: a dark orange — the filled cells brightly, the track dimmed;
/// see [`USAGE_OK`] for why the pair is bright against dark.
pub(crate) const USAGE_WARN: Color = Color::Rgb(233, 116, 18);

/// The accent panel: a left bar in the accent color and a filled
/// background.
pub(crate) fn accent_block(bar: &str) -> Block<'_> {
    bordered_block(bar, ACCENT)
}

/// The question panel: a left bar in the question color and a filled
/// background.
pub(crate) fn question_block(bar: &str) -> Block<'_> {
    bordered_block(bar, QUESTION)
}

/// The left-bar panel in `color` over the filled background.
fn bordered_block(bar: &str, color: Color) -> Block<'_> {
    Block::default()
        .borders(Borders::LEFT)
        .border_set(BorderSet {
            top_left: " ",
            top_right: " ",
            bottom_left: " ",
            bottom_right: " ",
            vertical_left: bar,
            vertical_right: " ",
            horizontal_top: " ",
            horizontal_bottom: " ",
        })
        .border_style(Style::default().fg(color))
        .style(Style::default().bg(PANEL_BG))
}
