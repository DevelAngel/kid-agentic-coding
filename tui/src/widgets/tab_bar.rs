//! The tab bar: one entry per workflow tab, the shown one accented.
//!
//! Each title carries a dot in the tab's turn state: yellow while a
//! turn is in flight, red after the last turn ended abnormally
//! (cancelled, refused, limits reached, or the prompt failed), and
//! green otherwise (once the run has ended, every tab is done). A
//! closed workflow tab strikes its name through.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Tabs, Widget};
use unicode_width::UnicodeWidthStr;

use super::theme::{ACCENT, MUTED, PANEL_BG};

/// One tab's presentation: its name, its turn state dot, and whether
/// its session has ended.
#[derive(Debug, Clone)]
pub(crate) struct TabTitle {
    /// The tab's name, the workflow's name.
    pub(crate) name: String,
    /// The color of the state dot.
    pub(crate) dot: Color,
    /// The tab's session has ended; the name is struck through.
    pub(crate) closed: bool,
}

/// The tab bar along the top edge of the screen.
#[derive(Debug)]
pub(crate) struct TabBar {
    /// One title per tab, in tab order.
    titles: Vec<TabTitle>,
    /// The shown tab's index.
    active: usize,
}

impl TabBar {
    /// Builds the tab bar from `titles`, showing `active`.
    pub(crate) fn new(titles: Vec<TabTitle>, active: usize) -> Self {
        Self { titles, active }
    }

    /// Builds the title line of one tab, exactly as the widget renders
    /// it: a state dot, the padded name, and the panel background.
    fn title_line(title: &TabTitle, active: bool) -> Line<'static> {
        let name_color = if active { ACCENT } else { MUTED };
        let panel_style = Style::default().fg(name_color).bg(PANEL_BG);
        let mut name_style = panel_style;
        if title.closed {
            // The workflow's session has ended; the name alone says
            // so, without the padding or the dot.
            name_style = name_style.add_modifier(Modifier::CROSSED_OUT);
        }
        Line::from(vec![
            Span::styled("●", Style::default().fg(title.dot)),
            Span::styled(" ", panel_style),
            Span::styled(title.name.clone(), name_style),
            Span::styled(" ", panel_style),
        ])
    }

    /// The tab whose title sits at `column` on the tab bar's `area`'s
    /// row, mirroring how [`Tabs`] lays its titles out: each title is
    /// padded with a space on either side, and a one-column divider
    /// sits between consecutive titles.
    pub(crate) fn hit_test(
        titles: &[TabTitle],
        area: Rect,
        column: u16,
        row: u16,
    ) -> Option<usize> {
        if row != area.y {
            return None;
        }
        let mut x = area.x;
        for (index, title) in titles.iter().enumerate() {
            // The widget pads each title with a space, the title
            // itself opens with the state dot, and a one-column
            // divider sits between consecutive titles.
            let width = (title.name.width() as u16).saturating_add(5);
            if (x..x.saturating_add(width)).contains(&column) {
                return Some(index);
            }
            x = x.saturating_add(width).saturating_add(1);
        }
        None
    }
}

impl Widget for TabBar {
    fn render(self, area: Rect, buf: &mut Buffer) {
        let lines: Vec<Line<'static>> = self
            .titles
            .iter()
            .enumerate()
            .map(|(index, title)| Self::title_line(title, index == self.active))
            .collect();
        let tabs = Tabs::new(lines)
            .select(self.active)
            // The titles already carry the accent; the widget's default
            // highlight would invert the selected tab's colors.
            .highlight_style(Style::default())
            .style(Style::default().bg(PANEL_BG));
        tabs.render(area, buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;

    fn title(name: &str, dot: Color) -> TabTitle {
        TabTitle {
            name: name.to_owned(),
            dot,
            closed: false,
        }
    }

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
    fn the_tab_titles_carry_the_turn_state_dot() {
        let bar = TabBar::new(
            vec![
                title("programming", Color::Green),
                title("commit-fix", Color::Green),
            ],
            0,
        );
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);
        assert!(text.contains("● programming "), "{text}");
        assert!(text.contains("commit-fix"), "{text}");

        // A turn in flight turns the main tab's dot yellow; the state
        // stays on the title when the tab is not the shown one.
        let bar = TabBar::new(
            vec![
                title("programming", Color::Yellow),
                title("commit-fix", Color::Green),
            ],
            1,
        );
        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let cell = &terminal.backend().buffer().content()[1];
        assert_eq!(cell.fg, Color::Yellow);
    }

    #[test]
    fn an_abnormally_ended_turn_turns_the_tab_dot_red() {
        let mut titles = vec![
            title("programming", Color::Green),
            title("commit-fix", Color::Green),
        ];
        titles[1].dot = Color::Red;
        let bar = TabBar::new(titles, 0);
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);
        let fix_offset = text.find("● commit-fix").expect("the fix tab title");
        let fix_offset = text[..fix_offset].chars().count();
        let cell = &terminal.backend().buffer().content()[fix_offset];
        assert_eq!(cell.fg, Color::Red);
    }

    #[test]
    fn a_closed_tab_strikes_its_name_through() {
        let mut titles = vec![
            title("programming", Color::Green),
            title("commit-fix", Color::Green),
        ];
        titles[1].closed = true;
        let bar = TabBar::new(titles, 0);
        let area = Rect::new(0, 0, 40, 1);

        let mut terminal = Terminal::new(TestBackend::new(40, 1)).expect("a working test terminal");
        terminal
            .draw(|frame| frame.render_widget(bar, area))
            .expect("the draw succeeds");
        let text = buffer_text(&terminal);
        let name_offset = text.find(" commit-fix ").expect("the fix tab title");
        // The padding and the dot stay clean; the name alone is struck
        // through.
        let name_offset = text[..name_offset].chars().count() + 1;
        let cell = &terminal.backend().buffer().content()[name_offset];
        assert!(
            cell.modifier.contains(Modifier::CROSSED_OUT),
            "the closed tab's name is struck through"
        );
        let padding = &terminal.backend().buffer().content()[name_offset - 1];
        assert!(
            !padding.modifier.contains(Modifier::CROSSED_OUT),
            "the padding is not struck through"
        );
    }

    #[test]
    fn a_click_on_the_tab_bar_maps_to_the_tab() {
        let titles = vec![
            title("programming", Color::Green),
            title("commit-fix", Color::Green),
        ];
        let area = Rect::new(0, 0, 80, 1);

        // The rendered title is " ● programming " spanning columns
        // 0..16, then the divider, then " ● commit-fix " from 17.
        assert_eq!(TabBar::hit_test(&titles, area, 1, 0), Some(0));
        assert_eq!(TabBar::hit_test(&titles, area, 18, 0), Some(1));

        // A click on the divider, another row, or elsewhere hits nothing.
        assert_eq!(TabBar::hit_test(&titles, area, 16, 0), None);
        assert_eq!(TabBar::hit_test(&titles, area, 1, 2), None);
        assert_eq!(TabBar::hit_test(&titles, area, 200, 0), None);
    }
}
