//! The context bar: the context-window usage status line — a bar of
//! filled cells over a dimmed track, the usage as a percentage, and
//! the used and total token counts.
//!
//! While a turn is in flight, the status line carries two segments
//! side by side: the last finished turn's usage in the full bar, and
//! the in-flight turn's latest report in a compact bar behind it — or
//! a dimmed placeholder for a segment that has no number yet.
//! [`ContextLine`] composes the segments; a row narrower than the
//! two segments and their gap falls back to the single full bar.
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
use unicode_width::UnicodeWidthStr;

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
/// The width of the compact bar in cells — the segment that shows an
/// in-flight turn's usage beside the full bar.
const COMPACT_BAR_CELLS: u64 = 8;
/// The compact bar's cells that stand for the window's first
/// [`WARN_PERCENT`] percent — where its color switches, at the same
/// share of the cells as the full bar's mark: (40 × 8 + 50) / 100.
const COMPACT_WARN_CELLS: u64 = (WARN_PERCENT * COMPACT_BAR_CELLS + 50) / 100;
/// The cells of the gap between the two segments of the status line.
const SPACER_CELLS: u16 = 2;
/// The placeholder of the in-flight segment while the turn has not
/// reported its usage yet.
const PENDING_PLACEHOLDER: &str = "no report yet";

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

/// The usage as an integer percentage of the window, capped at 100,
/// or `None` when the usage cannot be a share of a window: tokens
/// used while the window's size is unknown. No usage at all — nothing
/// used, no known window — counts as 0%, so a segment has a number
/// from the start.
fn usage_percent(used: u64, size: u64) -> Option<u64> {
    if used == 0 {
        return Some(0);
    }
    let percent = u128::from(used)
        .saturating_mul(100)
        .checked_div(u128::from(size))?;
    Some(u64::try_from(percent).unwrap_or(u64::MAX).min(100))
}

/// The color the percentage of a usage carries: the ok color at or
/// below [`WARN_PERCENT`], the warning color above it.
fn state_color(percent: u64) -> Color {
    if percent > WARN_PERCENT {
        USAGE_WARN
    } else {
        USAGE_OK
    }
}

/// The compact bar's filled cells: the usage's share of the window,
/// rounded, out of [`COMPACT_BAR_CELLS`] — clamped, so an overfull
/// window fills the bar completely.
fn compact_filled_cells(used: u64, size: u64) -> u16 {
    // The rounding keeps the arithmetic in integers:
    // round(used / size * cells) = (used * 2*cells + size) / (2*size).
    let cells = u128::from(used)
        .saturating_mul(u128::from(COMPACT_BAR_CELLS).saturating_mul(2))
        .checked_add(u128::from(size))
        .and_then(|num| num.checked_div(u128::from(size).saturating_mul(2)))
        .unwrap_or(0);
    u16::try_from(cells.min(u128::from(COMPACT_BAR_CELLS))).expect("the cells fit in a u16")
}

/// The width in cells of [`ContextBar`]'s output for the usage: the
/// bar, two spaces, the percentage and its sign, two spaces, and the
/// used/total token counts. A usage that cannot be a share of the
/// window renders nothing, for a width of 0.
fn full_width(used: u64, size: u64) -> u16 {
    let Some(percent) = usage_percent(used, size) else {
        return 0;
    };
    // The window's size is unknown until the first report names it;
    // the fresh-session zero then renders with a dash.
    let tokens = if size == 0 {
        format!("{}/—", thousands(used))
    } else {
        format!("{}/{}", thousands(used), thousands(size))
    };
    let width = u128::from(BAR_CELLS)
        .saturating_add(2)
        .saturating_add(
            u128::try_from(percent.to_string().len()).expect("the digits fit in a u128"),
        )
        .saturating_add(1)
        .saturating_add(2)
        .saturating_add(u128::try_from(tokens.width()).expect("the counts fit in a u128"));
    u16::try_from(width).expect("the status line fits in a row")
}

/// The in-flight turn's segment of the status line: the turn's
/// latest usage report in a compact bar, or a dimmed placeholder
/// while the turn has not reported yet.
///
/// The compact bar carries the same glyphs, zone colors, and warning
/// mark — at the same share of the cells — as [`ContextBar`]'s full
/// bar, minus the token counts, so the two segments share one row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UsageSegment {
    /// The segment's usage — the in-flight turn's latest report — or
    /// `None` for the placeholder while the turn has not reported.
    value: Option<(u64, u64)>,
}

impl UsageSegment {
    /// The placeholder for an in-flight turn without a report yet.
    pub(crate) fn pending() -> Self {
        Self { value: None }
    }

    /// The segment for the in-flight turn's latest report.
    pub(crate) fn report(used: u64, size: u64) -> Self {
        Self {
            value: Some((used, size)),
        }
    }

    /// The width in cells the segment renders: the placeholder's
    /// text, or the compact bar, a space, the percentage and its
    /// sign. A report whose usage cannot be a share of the window
    /// renders nothing, for a width of 0.
    pub(crate) fn width(&self) -> u16 {
        match self.value {
            None => u16::try_from(PENDING_PLACEHOLDER.width()).expect("the placeholder fits"),
            Some((used, size)) => match usage_percent(used, size) {
                None => 0,
                Some(percent) => u16::try_from(
                    COMPACT_BAR_CELLS
                        .saturating_add(1)
                        .saturating_add(
                            u64::try_from(percent.to_string().len())
                                .expect("the digits fit in a u64"),
                        )
                        .saturating_add(1),
                )
                .expect("the segment fits in a row"),
            },
        }
    }
}

impl Widget for UsageSegment {
    fn render(self, area: Rect, buf: &mut Buffer) {
        match self.value {
            // The in-flight turn has not reported yet: the dimmed
            // placeholder in the segment's place.
            None => {
                Line::from(Span::styled(
                    PENDING_PLACEHOLDER,
                    Style::default().fg(MUTED),
                ))
                .render(area, buf);
            }
            Some((used, size)) => {
                let Some(percent) = usage_percent(used, size) else {
                    return;
                };
                let filled = u64::from(compact_filled_cells(used, size));
                // The compact bar's cells: the window's first
                // [`COMPACT_WARN_CELLS`] carry the ok color and the
                // rest the warning color, the fill bright and the
                // track dimmed — the same zones as the full bar.
                let mut spans = (0..COMPACT_BAR_CELLS)
                    .map(|index| {
                        let color = if index < COMPACT_WARN_CELLS {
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
                spans.push(Span::raw(" "));
                spans.push(Span::styled(
                    format!("{percent}%"),
                    Style::default().fg(state_color(percent)),
                ));
                Line::from(spans).render(area, buf);
            }
        }
    }
}

/// The context-usage status line in its two-segment form: the last
/// finished turn's usage in the full [`ContextBar`], and — while the
/// tab's turn is in flight — that turn's report, or its placeholder,
/// in a compact [`UsageSegment`] behind a fixed gap.
///
/// A row narrower than the two segments and their gap falls back to
/// the single full bar of the last finished usage: the in-flight
/// report is not worth a clipped row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ContextLine {
    /// The last finished turn's usage — the session's current usage —
    /// or `None` while the session has finished no turn with a
    /// report: the previous segment then shows the fresh-session
    /// zero.
    previous: Option<(u64, u64)>,
    /// The in-flight turn's segment, while the tab's turn is in
    /// flight; `None` for the single full bar.
    segment: Option<UsageSegment>,
}

impl ContextLine {
    /// Builds the status line from the last finished usage and, while
    /// a turn is in flight, the in-flight turn's segment.
    pub(crate) fn new(previous: Option<(u64, u64)>, segment: Option<UsageSegment>) -> Self {
        Self { previous, segment }
    }
}

impl Widget for ContextLine {
    fn render(self, area: Rect, buf: &mut Buffer) {
        // Without an in-flight turn the line is the single full bar:
        // the last finished usage, or the fresh-session zero.
        let Some(segment) = self.segment else {
            let (used, size) = self.previous.unwrap_or((0, 0));
            ContextBar::new(used, size).render(area, buf);
            return;
        };
        // The previous segment's width: the full bar's output, or —
        // while the session has finished no turn yet — the width the
        // fresh-session zero takes.
        let previous_width = match self.previous {
            Some((used, size)) => full_width(used, size),
            None => full_width(0, 0),
        };
        // The row narrower than the two segments plus the gap falls
        // back to the single full bar.
        let two_segment_width = previous_width
            .saturating_add(SPACER_CELLS)
            .saturating_add(segment.width());
        if area.width < two_segment_width {
            let (used, size) = self.previous.unwrap_or((0, 0));
            ContextBar::new(used, size).render(area, buf);
            return;
        }
        let previous_area = Rect::new(area.x, area.y, previous_width, area.height);
        match self.previous {
            Some((used, size)) => ContextBar::new(used, size).render(previous_area, buf),
            None => {
                // The session has finished no turn with a report yet:
                // the fresh-session zero in the previous segment's
                // place.
                ContextBar::new(0, 0).render(previous_area, buf);
            }
        }
        // The gap, then the in-flight turn's compact segment.
        let spacer_x = area.x.saturating_add(previous_width);
        Line::from(Span::raw(" ".repeat(usize::from(SPACER_CELLS))))
            .render(Rect::new(spacer_x, area.y, SPACER_CELLS, area.height), buf);
        segment.render(
            Rect::new(
                spacer_x.saturating_add(SPACER_CELLS),
                area.y,
                segment.width(),
                area.height,
            ),
            buf,
        );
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

    #[test]
    fn the_compact_segment_renders_its_fill_and_percent() {
        let segment = UsageSegment::report(84_000, 200_000);
        let area = Rect::new(0, 0, 12, 1);

        assert_eq!(segment.width(), 12);
        let mut terminal = Terminal::new(TestBackend::new(12, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(segment, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // 42% of 8 cells rounds to 3 filled cells, then the
        // percentage, above the mark, in the warning color.
        assert_eq!(text, "███░░░░░ 42%", "{text}");
        let fill = &terminal.backend().buffer().content()[0];
        assert_eq!(fill.fg, USAGE_OK, "the fill before the mark is green");
        assert!(!fill.modifier.contains(Modifier::DIM), "the fill is bright");
        let track = &terminal.backend().buffer().content()[3];
        assert_eq!(track.fg, USAGE_WARN, "the track at the mark is orange");
        assert!(
            track.modifier.contains(Modifier::DIM),
            "the track is dimmed"
        );
        let percent = &terminal.backend().buffer().content()[9];
        assert_eq!(
            percent.fg, USAGE_WARN,
            "the percentage above the mark is orange"
        );
    }

    #[test]
    fn a_fresh_compact_segment_renders_an_empty_bar_at_zero_percent() {
        let segment = UsageSegment::report(0, 0);
        let area = Rect::new(0, 0, 11, 1);

        assert_eq!(segment.width(), 11);
        let mut terminal = Terminal::new(TestBackend::new(11, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(segment, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert_eq!(text, "░░░░░░░░ 0%", "{text}");
        let percent = &terminal.backend().buffer().content()[9];
        assert_eq!(percent.fg, USAGE_OK, "0% stays green");
    }

    #[test]
    fn an_overfull_compact_segment_fills_the_bar_completely() {
        let segment = UsageSegment::report(250_000, 200_000);
        let area = Rect::new(0, 0, 13, 1);

        assert_eq!(segment.width(), 13);
        let mut terminal = Terminal::new(TestBackend::new(13, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(segment, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert_eq!(text, "████████ 100%", "{text}");
        let crossed = &terminal.backend().buffer().content()[4];
        assert_eq!(crossed.fg, USAGE_WARN, "the fill beyond the mark is orange");
        assert!(
            !crossed.modifier.contains(Modifier::DIM),
            "the crossed cell is bright"
        );
    }

    #[test]
    fn a_compact_usage_of_unknown_window_renders_nothing() {
        let segment = UsageSegment::report(46_000, 0);
        let area = Rect::new(0, 0, 12, 1);

        assert_eq!(segment.width(), 0);
        let mut terminal = Terminal::new(TestBackend::new(12, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(segment, area))
            .expect("the draw succeeds");

        assert_eq!(
            buffer_text(&terminal),
            " ".repeat(12),
            "the segment stays empty"
        );
    }

    #[test]
    fn a_pending_segment_renders_its_placeholder() {
        let segment = UsageSegment::pending();
        let area = Rect::new(0, 0, 13, 1);

        assert_eq!(segment.width(), 13);
        let mut terminal = Terminal::new(TestBackend::new(13, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(segment, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert_eq!(text, "no report yet", "{text}");
        let placeholder = &terminal.backend().buffer().content()[0];
        assert_eq!(placeholder.fg, MUTED, "the placeholder is muted");
    }

    #[test]
    fn the_two_segment_line_renders_previous_and_in_flight() {
        let line = ContextLine::new(
            Some((46_000, 200_000)),
            Some(UsageSegment::report(84_000, 200_000)),
        );
        let area = Rect::new(0, 0, 51, 1);

        // The two segments take 37 + 2 + 12 = 51 cells: a row at
        // exactly that width still fits both.
        let mut terminal = Terminal::new(TestBackend::new(51, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // The previous turn's full bar, the gap, and the in-flight
        // turn's compact segment.
        assert_eq!(
            text, "████░░░░░░░░░░░░  23%  46,000/200,000  ███░░░░░ 42%",
            "{text}"
        );
        let previous = &terminal.backend().buffer().content()[18];
        assert_eq!(previous.fg, USAGE_OK, "the previous 23% is below the mark");
        let current = &terminal.backend().buffer().content()[48];
        assert_eq!(
            current.fg, USAGE_WARN,
            "the in-flight 42% is above the mark"
        );
        let compact_track = &terminal.backend().buffer().content()[42];
        assert_eq!(
            compact_track.fg, USAGE_WARN,
            "the compact track at its own mark is orange"
        );
    }

    #[test]
    fn each_segment_colors_by_its_own_percent() {
        let line = ContextLine::new(
            Some((90_000, 200_000)),
            Some(UsageSegment::report(40_000, 200_000)),
        );
        let area = Rect::new(0, 0, 51, 1);

        let mut terminal = Terminal::new(TestBackend::new(51, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // 45% of the last finished turn beside 20% of the in-flight
        // one: the colors follow their own percentages.
        assert_eq!(
            text, "███████░░░░░░░░░  45%  90,000/200,000  ██░░░░░░ 20%",
            "{text}"
        );
        let previous = &terminal.backend().buffer().content()[18];
        assert_eq!(previous.fg, USAGE_WARN, "45% is orange");
        let current = &terminal.backend().buffer().content()[48];
        assert_eq!(current.fg, USAGE_OK, "20% stays green");
    }

    #[test]
    fn a_narrow_row_falls_back_to_the_single_full_bar() {
        let line = ContextLine::new(
            Some((46_000, 200_000)),
            Some(UsageSegment::report(84_000, 200_000)),
        );

        // The two segments take 37 + 2 + 12 = 51 cells: one cell
        // less, the row shows only the previous turn's full bar.
        let area = Rect::new(0, 0, 50, 1);
        let mut terminal = Terminal::new(TestBackend::new(50, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert!(
            text.starts_with("████░░░░░░░░░░░░  23%  46,000/200,000"),
            "{text}"
        );
        assert!(
            !text.contains("42%"),
            "the in-flight segment is dropped, {text}"
        );
    }

    #[test]
    fn a_first_turn_shows_the_zero_bar_in_the_previous_segment() {
        let line = ContextLine::new(None, Some(UsageSegment::report(84_000, 200_000)));
        let area = Rect::new(0, 0, 39, 1);

        let mut terminal = Terminal::new(TestBackend::new(39, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // The previous segment takes the width of the fresh-session
        // zero — 25 cells — so the in-flight segment starts at
        // column 27.
        assert_eq!(text, "░░░░░░░░░░░░░░░░  0%  0/—  ███░░░░░ 42%", "{text}");
        let track = &terminal.backend().buffer().content()[0];
        assert_eq!(track.fg, USAGE_OK, "the fresh track keeps the ok color");
        assert!(
            track.modifier.contains(Modifier::DIM),
            "the track is dimmed"
        );
    }

    #[test]
    fn a_first_turn_without_a_report_shows_the_zero_bar_and_the_placeholder() {
        let line = ContextLine::new(None, Some(UsageSegment::pending()));
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // The previous segment takes the width of the fresh-session
        // zero — 25 cells — so the placeholder starts at column 27.
        assert_eq!(text, "░░░░░░░░░░░░░░░░  0%  0/—  no report yet", "{text}");
        let placeholder = &terminal.backend().buffer().content()[27];
        assert_eq!(placeholder.fg, MUTED, "the placeholder is muted");
    }

    #[test]
    fn a_pending_segment_sits_behind_the_previous_bar() {
        let line = ContextLine::new(Some((46_000, 200_000)), Some(UsageSegment::pending()));
        let area = Rect::new(0, 0, 52, 1);

        let mut terminal = Terminal::new(TestBackend::new(52, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert_eq!(
            text, "████░░░░░░░░░░░░  23%  46,000/200,000  no report yet",
            "{text}"
        );
    }

    #[test]
    fn without_a_segment_the_line_is_the_single_full_bar() {
        let line = ContextLine::new(Some((46_000, 200_000)), None);
        let area = Rect::new(0, 0, 50, 1);

        let mut terminal = Terminal::new(TestBackend::new(50, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        // Without a segment the line is the bare full bar: the same
        // row a standalone ContextBar renders, nothing more.
        let mut expected = Terminal::new(TestBackend::new(50, 1)).expect("a working test terminal");
        expected
            .draw(|frame| frame.render_widget(ContextBar::new(46_000, 200_000), area))
            .expect("the draw succeeds");
        assert_eq!(text, buffer_text(&expected), "{text}");
    }

    #[test]
    fn a_fresh_session_without_a_turn_shows_the_zero_bar() {
        let line = ContextLine::new(None, None);
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(line, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);

        assert!(text.starts_with("░░░░░░░░░░░░░░░░  0%  0/—"), "{text}");
    }
}
