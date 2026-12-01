//! Shared rendering for `fs_view` and the line-editing tools, so both
//! return the same format.

use std::fmt::Display;

pub(crate) const EDIT_CONTEXT: usize = 3;

/// Panics if `lines` is empty or the range is invalid; callers handle
/// the empty-file case via [`empty_file_notice`] first.
pub(crate) fn render_excerpt(
    header_prefix: &str,
    path: impl Display,
    lines: &[&str],
    start: usize,
    end: usize,
) -> String {
    let mut out = format!("{header_prefix}{path}, lines {start}-{end}:\n");
    for (i, line) in lines[start.checked_sub(1).expect("start is 1-indexed")..end]
        .iter()
        .enumerate()
    {
        out.push_str(&format!(
            "{:6}\t{}\n",
            start
                .checked_add(i)
                .expect("a line number far below usize::MAX"),
            line
        ));
    }
    out
}

pub(crate) fn empty_file_notice(header_prefix: &str, path: impl Display) -> String {
    format!("{header_prefix}{path}: file is empty\n")
}

/// `touched` is how many lines the edit's new content occupies
/// starting at `start`; `0` for a pure removal, so the line now
/// sitting at `start` is shown instead.
pub(crate) fn context_range(start: usize, touched: usize, total_lines: usize) -> (usize, usize) {
    debug_assert!(total_lines > 0, "caller must handle the empty file itself");
    let end = start
        .checked_add(touched.max(1))
        .and_then(|end| end.checked_sub(1))
        .expect("a touched range within the file cannot overflow usize");
    let start = start.saturating_sub(EDIT_CONTEXT).max(1);
    let end = end
        .checked_add(EDIT_CONTEXT)
        .expect("an edit context within the file cannot overflow usize");
    (start, end.min(total_lines))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_header_and_numbered_lines() {
        let lines = ["a", "b", "c"];
        assert_eq!(
            render_excerpt("", "f.txt", &lines, 2, 3),
            "f.txt, lines 2-3:\n     2\tb\n     3\tc\n"
        );
    }

    #[test]
    fn edit_header_prefix_is_prepended() {
        let lines = ["a"];
        assert_eq!(
            render_excerpt("Edited ", "f.txt", &lines, 1, 1),
            "Edited f.txt, lines 1-1:\n     1\ta\n"
        );
    }

    #[test]
    fn context_range_expands_and_clamps_at_start() {
        assert_eq!(context_range(1, 1, 10), (1, 4));
    }

    #[test]
    fn context_range_expands_and_clamps_at_end() {
        assert_eq!(context_range(10, 1, 10), (7, 10));
    }

    #[test]
    fn context_range_covers_multiline_replacement() {
        assert_eq!(context_range(5, 3, 20), (2, 10));
    }

    #[test]
    fn context_range_of_pure_removal_shows_the_line_now_at_start() {
        assert_eq!(context_range(5, 0, 20), (2, 8));
    }
}
