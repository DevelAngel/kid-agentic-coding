//! Pure selection logic for the transcript: document positions, range
//! normalization, clamping, grapheme/wide-character snapping, screen to
//! document mapping, and text extraction. No terminal or I/O.
//!
//! A position names an entry, a visual line within it, and a grapheme
//! column within that line. A selection is a (start, end) pair of such
//! positions, normalized so start is the earlier one in document order.
//! The visual lines an entry renders to are read back from a scratch
//! buffer — exactly what the screen shows — so wide characters and
//! combining clusters are never split.
//
// Unused until the transcript wires the selection in.
#![expect(dead_code, reason = "unused until the transcript wires this in")]

use ratatui::buffer::{Buffer, CellWidth};
use ratatui::layout::Rect;
use ratatui::text::Text;
use ratatui::widgets::{Paragraph, Widget, Wrap};

/// Where the text of an entry starts within its rect, and how wide it
/// is. For a plain (pre-wrapped) entry the text starts at the entry's
/// top-left; for the user/auto panel it starts below the separator and
/// icon rows and to the right of the accent bar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryGeometry {
    /// The row, within the entry, where the first text line sits.
    pub text_top: u16,
    /// The column where the text starts.
    pub text_left: u16,
    /// The width the text wraps at.
    pub text_width: u16,
}

/// A position in the rendered document: entry, visual line within the
/// entry, and grapheme column within the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DocPos {
    pub entry: usize,
    pub line: usize,
    pub col: usize,
}

/// The active selection: a start and end, ordered in document order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Selection {
    pub start: DocPos,
    pub end: DocPos,
}

impl Selection {
    /// Normalizes two endpoints into a selection, ordering them so
    /// `start` is the earlier position in document order.
    #[must_use]
    pub fn new(start: DocPos, end: DocPos) -> Self {
        if start <= end {
            Self { start, end }
        } else {
            Self {
                start: end,
                end: start,
            }
        }
    }

    /// Whether the selection spans no cells (both ends coincide).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    /// The selected grapheme sub-range, inclusive `[a, b]`, on the line
    /// `(entry, line)`, if the selection touches that line. `b` may be
    /// `usize::MAX` as a sentinel for "to the line's end"; the caller
    /// clamps it to the line's grapheme count.
    #[must_use]
    pub fn line_range(&self, entry: usize, line: usize) -> Option<(usize, usize)> {
        let line_lo = DocPos {
            entry,
            line,
            col: 0,
        };
        let line_hi = DocPos {
            entry,
            line,
            col: usize::MAX,
        };
        if self.start > line_hi || self.end < line_lo {
            return None;
        }
        let a = max_pos(self.start, line_lo);
        let b = min_pos(self.end, line_hi);
        Some((a.col, b.col))
    }
}

fn max_pos(a: DocPos, b: DocPos) -> DocPos {
    if a >= b { a } else { b }
}

fn min_pos(a: DocPos, b: DocPos) -> DocPos {
    if a <= b { a } else { b }
}

/// The rendered visual lines of an entry: each line a list of grapheme
/// clusters (each a `String`).
pub type RenderedLines = Vec<Vec<String>>;

/// Clamps a document position to fit `entry_lines`: the entry to the
/// last one, the line to that entry's last line, the column to that
/// line's grapheme count. `None` when there is no entry at all.
#[must_use]
pub fn clamp(pos: DocPos, entry_lines: &[RenderedLines]) -> Option<DocPos> {
    if entry_lines.is_empty() {
        return None;
    }
    let entry = pos.entry.min(entry_lines.len().saturating_sub(1));
    let lines = &entry_lines[entry];
    if lines.is_empty() {
        return Some(DocPos {
            entry,
            line: 0,
            col: 0,
        });
    }
    let line = pos.line.min(lines.len().saturating_sub(1));
    let col = pos.col.min(lines[line].len());
    Some(DocPos { entry, line, col })
}

/// The max screen-cell movement (Chebyshev distance) that still counts
/// as a plain click rather than a selection drag.
pub const CLICK_MOVE: u16 = 1;

/// Whether a press at `press` and a release at `release` (each a
/// `(column, row)`) are a plain click — movement within the threshold —
/// rather than a drag.
#[must_use]
pub fn is_click(press: (u16, u16), release: (u16, u16)) -> bool {
    let dc = press.0.abs_diff(release.0);
    let dr = press.1.abs_diff(release.1);
    dc.max(dr) <= CLICK_MOVE
}

/// Maps a click at `row_in_entry`/`column` (within the entry's rect) onto
/// the `(line, grapheme column)` of the entry's rendered text, given the
/// entry's text geometry and rendered lines. A click on the entry's
/// chrome snaps to the nearest text line.
#[must_use]
pub fn map_click(
    row_in_entry: u16,
    column: u16,
    geom: &EntryGeometry,
    lines: &RenderedLines,
) -> Option<(usize, usize)> {
    if lines.is_empty() {
        return None;
    }
    let line_count = lines.len();
    let text_top = geom.text_top as usize;
    let text_bottom = text_top.saturating_add(line_count);
    let row = row_in_entry as usize;
    let line = if row < text_top {
        0
    } else if row >= text_bottom {
        line_count.saturating_sub(1)
    } else {
        row.saturating_sub(text_top)
    };
    let target_col = column.saturating_sub(geom.text_left) as usize;
    let col = snap_column(&lines[line], target_col);
    Some((line, col))
}

/// The grapheme index of the boundary nearest to display column
/// `target_col` in `line` (a list of grapheme clusters). A column in the
/// second half of a wide grapheme snaps to its boundary, so a wide
/// character is never split.
#[must_use]
pub fn snap_column(line: &[String], target_col: usize) -> usize {
    let mut col = 0usize;
    let mut best = 0usize;
    let mut best_dist = usize::MAX;
    for (i, g) in line.iter().enumerate() {
        let dist = target_col.abs_diff(col);
        if dist < best_dist {
            best_dist = dist;
            best = i;
        }
        col = col.saturating_add(g.cell_width() as usize);
    }
    let dist = target_col.abs_diff(col);
    if dist < best_dist {
        best = line.len();
    }
    best
}

/// The text of `sel` over `entry_lines` (one rendered-lines block per
/// entry): the selected graphemes, one line per visual line, trailing
/// whitespace trimmed per line, leading and trailing blank lines
/// dropped, joined with newlines and no final newline.
#[must_use]
pub fn extract(entry_lines: &[RenderedLines], sel: &Selection) -> String {
    let s = sel.start;
    let e = sel.end;
    if sel.is_empty()
        || entry_lines.is_empty()
        || s.entry >= entry_lines.len()
        || e.entry >= entry_lines.len()
    {
        return String::new();
    }
    let mut out: Vec<String> = Vec::new();
    for (entry, lines) in entry_lines
        .iter()
        .enumerate()
        .take(e.entry.saturating_add(1))
        .skip(s.entry)
    {
        if lines.is_empty() {
            continue;
        }
        let first = (if entry == s.entry { s.line } else { 0 }).min(lines.len().saturating_sub(1));
        let last = (if entry == e.entry {
            e.line
        } else {
            lines.len().saturating_sub(1)
        })
        .min(lines.len().saturating_sub(1));
        for (line_idx, line) in lines
            .iter()
            .enumerate()
            .take(last.saturating_add(1))
            .skip(first)
        {
            let start_col = if entry == s.entry && line_idx == s.line {
                s.col
            } else {
                0
            };
            let end_col = if entry == e.entry && line_idx == e.line {
                e.col
            } else {
                line.len()
            };
            let start_col = start_col.min(line.len());
            let end_col = end_col.min(line.len());
            if start_col < end_col {
                let piece: String = line[start_col..end_col].concat();
                out.push(piece.trim_end().to_owned());
            }
        }
    }
    // Drop leading and trailing blank lines: the first and one past
    // the last non-empty line.
    let lo = out
        .iter()
        .position(|line| !line.is_empty())
        .unwrap_or(out.len());
    let hi = out
        .iter()
        .rposition(|line| !line.is_empty())
        .map_or(lo, |last| last.saturating_add(1));
    out[lo..hi].join("\n")
}

/// Renders `text` the way the transcript does — wrapped at `width`
/// when `wrap` is `Some(trim)` (ratatui's `Wrap { trim }`), else
/// verbatim (`None`) — into a scratch buffer and reads its visual lines
/// back as grapheme clusters. The read matches what a screen buffer of
/// `width` columns shows, so wide characters and combining clusters
/// stay whole; the blank cells past a line's last rendered grapheme are
/// filler, not text, and are dropped.
#[must_use]
pub fn render_graphemes(text: &Text<'_>, width: u16, wrap: Option<bool>) -> RenderedLines {
    let width = width.max(1);
    let (para, height) = match wrap {
        Some(trim) => {
            let para = Paragraph::new(text.clone()).wrap(Wrap { trim });
            // The wrapped line count at the wrap width, so every
            // wrapped line fits the scratch buffer.
            let height = para.line_count(width);
            (para, height)
        }
        None => (Paragraph::new(text.clone()), text.lines.len().max(1)),
    };
    let height: u16 = u16::try_from(height).unwrap_or(u16::MAX);
    // The scratch buffer is one column wider than the wrap width: a
    // wrapped line can run one cell past the wrap width (a trailing
    // wide grapheme), and `Paragraph` writes that cell through the
    // buffer index unchecked. The margin keeps that write in bounds;
    // the readback below still reads exactly `width` columns, what a
    // real screen buffer of `width` columns would hold.
    let area = Rect::new(0, 0, width, height);
    let mut buf = Buffer::empty(Rect::new(0, 0, width.saturating_add(1), height));
    para.render(area, &mut buf);
    read_graphemes(&buf, width)
}

fn read_graphemes(buf: &Buffer, width: u16) -> RenderedLines {
    let height = buf.area().height;
    (0..height)
        .map(|y| {
            let mut line: Vec<String> = Vec::new();
            let mut x = 0u16;
            let mut prev_wide = false;
            while x < width {
                if prev_wide {
                    // The blanked continuation cell of a wide grapheme.
                    prev_wide = false;
                    x = x.saturating_add(1);
                    continue;
                }
                let cell = &buf[(x, y)];
                let w = cell.cell_width();
                line.push(cell.symbol().to_owned());
                prev_wide = w >= 2;
                x = x.saturating_add(if w >= 2 { 2 } else { 1 });
            }
            // Cells the render never touched hold a blank; they are
            // filler past the line's last grapheme, not text, so drop
            // the trailing run of them.
            while line.last().is_some_and(|grapheme| grapheme == " ") {
                line.pop();
            }
            line
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(entry: usize, line: usize, col: usize) -> DocPos {
        DocPos { entry, line, col }
    }

    #[test]
    fn a_selection_normalizes_to_document_order() {
        let sel = Selection::new(pos(1, 0, 2), pos(0, 3, 1));
        assert_eq!(sel.start, pos(0, 3, 1));
        assert_eq!(sel.end, pos(1, 0, 2));
        assert!(!sel.is_empty());

        let forward = Selection::new(pos(0, 0, 0), pos(0, 0, 4));
        assert_eq!(forward.start, pos(0, 0, 0));
        assert_eq!(forward.end, pos(0, 0, 4));
    }

    #[test]
    fn a_coincident_selection_is_empty() {
        let sel = Selection::new(pos(0, 1, 2), pos(0, 1, 2));
        assert!(sel.is_empty());
    }

    #[test]
    fn line_range_reports_the_selected_subrange_per_line() {
        // Select from (0,0,2) to (0,2,1): line 0 cols 2..=line, line 1
        // whole, line 2 cols ..=1.
        let sel = Selection::new(pos(0, 0, 2), pos(0, 2, 1));
        assert_eq!(sel.line_range(0, 0), Some((2, usize::MAX)));
        assert_eq!(sel.line_range(0, 1), Some((0, usize::MAX)));
        assert_eq!(sel.line_range(0, 2), Some((0, 1)));
        assert_eq!(sel.line_range(0, 3), None);
        assert_eq!(sel.line_range(1, 0), None);
    }

    #[test]
    fn clamp_pulls_an_out_of_range_position_back() {
        // entry 0 has two lines of 4 and 2 graphemes; entry 1 has one of 3.
        let entry_lines = vec![
            vec![
                vec!["a".into(), "b".into(), "c".into(), "d".into()],
                vec!["e".into(), "f".into()],
            ],
            vec![vec!["g".into(), "h".into(), "i".into()]],
        ];
        assert_eq!(clamp(pos(0, 5, 99), &entry_lines), Some(pos(0, 1, 2)));
        assert_eq!(clamp(pos(9, 0, 0), &entry_lines), Some(pos(1, 0, 0)));
        assert_eq!(clamp(pos(0, 0, 3), &entry_lines), Some(pos(0, 0, 3)));
        assert_eq!(clamp(pos(0, 0, 4), &entry_lines), Some(pos(0, 0, 4)));
        assert_eq!(clamp(pos(0, 0, 0), &[]), None);
    }

    #[test]
    fn the_click_threshold_separates_clicks_from_drags() {
        assert!(is_click((5, 3), (5, 3))); // no movement
        assert!(is_click((5, 3), (6, 3))); // one cell over
        assert!(is_click((5, 3), (5, 4))); // one cell down
        assert!(!is_click((5, 3), (7, 3))); // two cells over
        assert!(!is_click((5, 3), (5, 5))); // two cells down
        // One over and one down is Chebyshev 1: still a click.
        assert!(is_click((5, 3), (6, 4)));
        assert!(is_click((5, 3), (4, 2)));
    }

    #[test]
    fn a_click_maps_to_the_entry_text_and_snaps_chrome() {
        // A user entry: text starts two rows down, three columns in.
        let geom = EntryGeometry {
            text_top: 2,
            text_left: 3,
            text_width: 10,
        };
        // Two rendered lines: "hello " (6) and "world" (5).
        let lines: RenderedLines = vec![
            vec![
                "h".into(),
                "e".into(),
                "l".into(),
                "l".into(),
                "o".into(),
                " ".into(),
            ],
            vec!["w".into(), "o".into(), "r".into(), "l".into(), "d".into()],
        ];
        // On the text row, three columns in: the text's first grapheme.
        assert_eq!(map_click(2, 3, &geom, &lines), Some((0, 0)));
        // A little further right: column 6 of the screen is text col 3.
        assert_eq!(map_click(2, 6, &geom, &lines), Some((0, 3)));
        // The second text row.
        assert_eq!(map_click(3, 4, &geom, &lines), Some((1, 1)));
        // On the separator row (above the text): snaps to the first line.
        assert_eq!(map_click(0, 3, &geom, &lines), Some((0, 0)));
        // Below the text: snaps to the last line.
        assert_eq!(map_click(10, 4, &geom, &lines), Some((1, 1)));
        // Left of the text start: clamps to the line's first grapheme.
        assert_eq!(map_click(2, 1, &geom, &lines), Some((0, 0)));
    }

    #[test]
    fn snap_column_keeps_wide_graphemes_whole() {
        // "aあb": graphemes at cols 0 (a, w1), 1 (あ, w2), 3 (b, w1).
        let line: Vec<String> = vec!["a".into(), "あ".into(), "b".into()];
        // Col 0 -> before "a". Col 1 -> the boundary before "あ".
        assert_eq!(snap_column(&line, 0), 0);
        assert_eq!(snap_column(&line, 1), 1);
        // Col 2 is the second half of "あ": snaps to its boundary (col 1
        // or the one after). Nearest boundary is 1 (dist 1) or 3 (dist 1);
        // ties resolve to the earlier, so 1.
        assert!(snap_column(&line, 2) == 1 || snap_column(&line, 2) == 3);
        // Col 3 -> the boundary before "b".
        assert_eq!(snap_column(&line, 3), 2);
        // Col 4 -> the end.
        assert_eq!(snap_column(&line, 4), 3);
        // A far column clamps to the end.
        assert_eq!(snap_column(&line, 50), 3);
    }

    #[test]
    fn extraction_across_a_wrapped_line() {
        // "aaaaaaaaaa" wrapped at 4: lines "aaaa", "aaaa", "aa".
        let text = Text::from("aaaaaaaaaa");
        let lines = render_graphemes(&text, 4, Some(true));
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0].concat(), "aaaa");
        assert_eq!(lines[1].concat(), "aaaa");
        assert_eq!(lines[2].concat(), "aa");

        // Select the last grapheme of line 0 through the first of line 1.
        let sel = Selection::new(pos(0, 0, 3), pos(0, 1, 1));
        let got = extract(&[lines], &sel);
        assert_eq!(got, "a\na");
    }

    #[test]
    fn extraction_drops_leading_and_trailing_blank_lines() {
        // An agent-style block: blank, text, text, blank.
        let lines: RenderedLines = vec![
            vec![],
            vec!["h".into(), "i".into()],
            vec!["t".into(), "h".into(), "e".into(), "r".into(), "e".into()],
            vec![],
        ];
        // Select the whole block.
        let sel = Selection::new(pos(0, 0, 0), pos(0, 3, 0));
        let got = extract(&[lines], &sel);
        assert_eq!(got, "hi\nthere");
    }

    #[test]
    fn extraction_keeps_wide_graphemes_whole() {
        // One line "aあb".
        let lines: RenderedLines = vec![vec!["a".into(), "あ".into(), "b".into()]];
        // Select the middle grapheme (the wide char) only: col 1..=1.
        let sel = Selection::new(pos(0, 0, 1), pos(0, 0, 2));
        let block = [lines];
        let got = extract(&block, &sel);
        assert_eq!(got, "あ");
        // Select from before it to after it: the whole line.
        let sel = Selection::new(pos(0, 0, 0), pos(0, 0, 3));
        assert_eq!(extract(&block, &sel), "aあb");
    }

    #[test]
    fn an_empty_selection_extracts_nothing() {
        let lines: RenderedLines = vec![vec!["a".into(), "b".into()]];
        let sel = Selection::new(pos(0, 0, 1), pos(0, 0, 1));
        assert_eq!(extract(&[lines], &sel), "");
    }

    #[test]
    fn a_trailing_wide_grapheme_matches_the_on_screen_paragraph() {
        // "aaあ" at width 3: ratatui's `WordWrapper` keeps all three
        // graphemes on one wrapped line — the line's visual width (4)
        // runs one cell past the wrap width — and `Paragraph` writes
        // the wide symbol into the last real column (column 2), so the
        // on-screen paragraph shows "aaあ" with the wide grapheme's
        // continuation cell in the margin column. The readback must
        // show exactly that, wide grapheme included.
        let text = Text::from("aaあ");
        let lines = render_graphemes(&text, 3, Some(true));
        let expected: Vec<Vec<String>> = vec![vec!["a".into(), "a".into(), "あ".into()]];
        assert_eq!(lines, expected);

        // "あ" at width 1: the grapheme is wider than the whole wrap
        // width, so `WordWrapper` drops it entirely (the way
        // `Buffer::set_stringn` drops a grapheme that cannot fit) and
        // the screen shows one blank line — no graphemes at all.
        let text = Text::from("あ");
        let lines = render_graphemes(&text, 1, Some(true));
        let expected: Vec<Vec<String>> = vec![Vec::new()];
        assert_eq!(lines, expected);

        // Verbatim (`None`) truncates at `width` the way the unwrapped
        // `Paragraph` does: a wide grapheme that does not fit in the
        // last column is dropped entirely, never split.
        let text = Text::from("aaあ");
        let lines = render_graphemes(&text, 3, None);
        let expected: Vec<Vec<String>> = vec![vec!["a".into(), "a".into()]];
        assert_eq!(lines, expected);
    }

    #[test]
    fn no_wrap_renders_the_text_lines_verbatim() {
        let text = Text::from("short\na longer line\n/tiny");
        let lines = render_graphemes(&text, 6, None);
        let joined: Vec<String> = lines.iter().map(|line| line.concat()).collect();
        assert_eq!(joined, vec!["short", "a long", "/tiny"]);
    }
}
