//! The context bar: the context-window usage status line — a bar of
//! filled cells over a dimmed track, the usage as a percentage, and
//! the used and total token counts.
//!
//! The bar is two zones: the cells for the window's first 40% carry
//! the ok color, the cells beyond the warning color — so the color
//! switch sits visibly inside the bar, and a fill crossing the mark
//! turns orange cell by cell. The two colors are chosen for strong
//! luminance separation, so the states stay distinguishable for
//! colorblind users — green and orange alone are not. The track
//! carries its zone's color too, dimmed: the whole bar stays visible,
//! so the fill's share of it shows how far the usage has come.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Widget;

use super::theme::{MUTED, USAGE_OK, USAGE_WARN};

/// The context-window usage, in percent, above which the usage counts
/// as warned: the percentage takes the warning color, and the bar's
/// cells beyond the mark (see [`WARN_CELLS`]) carry it too.
const WARN_PERCENT: u64 = 40;
/// The bar's width in cells.
const BAR_CELLS: u64 = 16;
/// The bar's cells that stand for the window's first [`WARN_PERCENT`]
/// percent — where the bar's color switches: the cells before it are
/// the ok color, the cells from it on the warning color. Rounded from
/// the mark's share of the cells, (40 × 16 + 50) / 100.
const WARN_CELLS: u64 = (WARN_PERCENT * BAR_CELLS + 50) / 100;
/// The symbol of a filled cell: a full block.
const BAR_FILL: &str = "█";
/// The symbol of a track cell: a light shade, dimmed, so the unused
/// part of the window stays visible without outshining the fill.
const BAR_TRACK: &str = "░";

/// The context-window usage status line of a session.
///
/// One row, left-aligned: a fixed-width bar of filled cells over a
/// dimmed track, two spaces, the usage as an integer percentage, two
/// spaces, and the used/total token counts with thousands separators.
/// A usage with tokens but without a known size — a zero window —
/// renders nothing; a fresh session with no usage at all renders an
/// empty bar at 0%, the window still unknown.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ContextBar {
    /// The tokens currently in context.
    used: u64,
    /// The context window's total size in tokens.
    size: u64,
}

impl ContextBar {
    /// Builds the status line for `used` of `size` tokens.
    pub(crate) fn new(used: u64, size: u64) -> Self {
        Self { used, size }
    }

    /// The usage as an integer percentage of the window, capped at
    /// 100, or `None` when the usage cannot be a share of a window:
    /// tokens used while the window's size is unknown. A session with
    /// no usage at all — nothing used, no known window — counts as 0%,
    /// so the status line has a number from the start.
    fn percent(&self) -> Option<u64> {
        if self.used == 0 {
            return Some(0);
        }
        let percent = u128::from(self.used)
            .saturating_mul(100)
            .checked_div(u128::from(self.size))?;
        Some(u64::try_from(percent).unwrap_or(u64::MAX).min(100))
    }

    /// The bar's filled cells: the usage's share of the window,
    /// rounded, out of [`BAR_CELLS`] — clamped, so an overfull window
    /// fills the bar completely.
    fn filled_cells(&self) -> u16 {
        // The rounding keeps the arithmetic in integers:
        // round(used / size * 16) = (used * 32 + size) / (2 * size).
        let cells = u128::from(self.used)
            .saturating_mul(u128::from(BAR_CELLS).saturating_mul(2))
            .checked_add(u128::from(self.size))
            .and_then(|num| num.checked_div(u128::from(self.size).saturating_mul(2)))
            .unwrap_or(0);
        u16::try_from(cells.min(u128::from(BAR_CELLS))).expect("the cells fit in a u16")
    }

    /// The color the usage state carries for the percentage: the ok
    /// color while the window is at most [`WARN_PERCENT`] percent
    /// used, the warning color above.
    fn state_color(&self) -> Color {
        if self.percent().is_some_and(|percent| percent > WARN_PERCENT) {
            USAGE_WARN
        } else {
            USAGE_OK
        }
    }
}

/// The number with thousands separators: 46000 becomes `"46,000"`.
fn thousands(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len().saturating_add(digits.len() / 3));
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && digits.len().saturating_sub(index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

impl Widget for ContextBar {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let Some(percent) = self.percent() else {
            return;
        };
        let filled = u64::from(self.filled_cells());
        // The window's size is unknown until the first report names
        // it; the fresh-session zero then renders with a dash.
        let tokens = if self.size == 0 {
            format!("{}/—", thousands(self.used))
        } else {
            format!("{}/{}", thousands(self.used), thousands(self.size))
        };
        // The bar's cells: the window's first [`WARN_CELLS`] carry the
        // ok color and the rest the warning color — the color switch
        // sits visibly inside the bar — with the filled cells bright
        // and the track dimmed.
        let mut spans = (0..BAR_CELLS)
            .map(|index| {
                let color = if index < WARN_CELLS {
                    USAGE_OK
                } else {
                    USAGE_WARN
                };
                if index < filled {
                    Span::styled(BAR_FILL, Style::default().fg(color))
                } else {
                    Span::styled(BAR_TRACK, Style::default().fg(color).dim())
                }
            })
            .collect::<Vec<_>>();
        spans.push(Span::raw("  "));
        spans.push(Span::styled(
            format!("{percent}%"),
            Style::default().fg(self.state_color()),
        ));
        spans.push(Span::raw("  "));
        spans.push(Span::styled(tokens, Style::default().fg(MUTED)));
        Line::from(spans).render(area, buf);
    }
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::style::Modifier;

    use super::*;

    fn buffer_text(terminal: &Terminal<TestBackend>) -> String {
        terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|c| c.symbol())
            .collect()
    }

    #[test]
    fn the_bar_renders_its_fill_the_percent_and_the_tokens() {
        let bar = ContextBar::new(46_000, 200_000);
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // 23% of 16 cells rounds to 4 filled cells, then the dimmed
        // track, the percentage, and the token counts.
        assert!(text.starts_with("████░░░░░░░░░░░░"), "{text}");
        assert!(text.contains("23%"), "{text}");
        assert!(text.contains("46,000/200,000"), "{text}");
        let fill = &terminal.backend().buffer().content()[0];
        assert_eq!(fill.fg, USAGE_OK, "the fill is green below the mark");
        assert!(!fill.modifier.contains(Modifier::DIM), "the fill is bright");
        let track = &terminal.backend().buffer().content()[4];
        assert_eq!(
            track.fg, USAGE_OK,
            "the track before the mark keeps the ok color"
        );
        assert!(
            track.modifier.contains(Modifier::DIM),
            "the track is dimmed"
        );
        let warned = &terminal.backend().buffer().content()[10];
        assert_eq!(
            warned.fg, USAGE_WARN,
            "the track beyond the mark carries the warning color"
        );
        let tokens = &terminal.backend().buffer().content()[23];
        assert_eq!(tokens.fg, MUTED, "the token counts are muted");
    }

    #[test]
    fn an_exact_40_percent_usage_stays_green() {
        let bar = ContextBar::new(80_000, 200_000);

        assert_eq!(bar.percent(), Some(40));
        assert_eq!(bar.state_color(), USAGE_OK);
        assert_eq!(bar.filled_cells(), 6);
    }

    #[test]
    fn the_color_switch_sits_at_the_mark_inside_the_bar() {
        let area = Rect::new(0, 0, 40, 1);

        // Exactly 40%: the six rounded cells at the mark are all
        // green; the orange zone starts as dimmed track.
        let bar = ContextBar::new(80_000, 200_000);
        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        assert_eq!(
            terminal.backend().buffer().content()[5].fg,
            USAGE_OK,
            "the last cell at the mark is green"
        );
        assert_eq!(
            terminal.backend().buffer().content()[6].fg,
            USAGE_WARN,
            "the cell beyond the mark is orange"
        );

        // 45%: the fill crosses the mark, and its first cell beyond
        // the mark renders bright orange.
        let bar = ContextBar::new(90_000, 200_000);
        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let crossed = &terminal.backend().buffer().content()[6];
        assert_eq!(crossed.fg, USAGE_WARN, "the crossed cell is orange");
        assert!(
            !crossed.modifier.contains(Modifier::DIM),
            "the crossed cell is filled, so bright"
        );
    }

    #[test]
    fn a_usage_above_40_percent_turns_orange() {
        let bar = ContextBar::new(90_000, 200_000);

        assert_eq!(bar.percent(), Some(45));
        assert_eq!(bar.state_color(), USAGE_WARN);
    }

    #[test]
    fn a_full_window_fills_the_bar_completely() {
        let bar = ContextBar::new(200_000, 200_000);

        assert_eq!(bar.percent(), Some(100));
        assert_eq!(bar.state_color(), USAGE_WARN);
        assert_eq!(bar.filled_cells(), 16);
    }

    #[test]
    fn an_overfull_window_caps_at_a_full_bar() {
        let bar = ContextBar::new(250_000, 200_000);

        assert_eq!(bar.percent(), Some(100));
        assert_eq!(bar.filled_cells(), 16);
    }

    #[test]
    fn a_fresh_session_renders_an_empty_bar_at_zero_percent() {
        let bar = ContextBar::new(0, 0);
        let area = Rect::new(0, 0, 40, 1);

        assert_eq!(bar.percent(), Some(0));
        assert_eq!(bar.state_color(), USAGE_OK);
        assert_eq!(bar.filled_cells(), 0);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // The whole bar is dimmed track — the first cells in the ok
        // color, the rest in the warning color — the percentage is 0,
        // and the window size is still unknown.
        assert!(text.starts_with("░░░░░░░░░░░░░░░░"), "{text}");
        assert!(text.contains("0%"), "{text}");
        assert!(text.contains("0/—"), "{text}");
        assert_eq!(
            terminal.backend().buffer().content()[0].fg,
            USAGE_OK,
            "the fresh track keeps the ok color before the mark"
        );
        assert_eq!(
            terminal.backend().buffer().content()[10].fg,
            USAGE_WARN,
            "the fresh track carries the warning color beyond the mark"
        );
    }

    #[test]
    fn a_window_of_unknown_size_renders_nothing() {
        let bar = ContextBar::new(46_000, 0);
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");

        assert!(bar.percent().is_none());
        assert_eq!(bar.filled_cells(), 0);
        assert_eq!(
            buffer_text(&terminal),
            " ".repeat(40),
            "the row stays empty"
        );
    }
}
