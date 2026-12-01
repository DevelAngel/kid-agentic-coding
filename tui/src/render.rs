//! The styled lines of a transcript entry.
//!
//! The visual language is the TUI's own: agent text as markdown,
//! thoughts collapsed to a word count, the system prompt to its
//! header, tool calls as a plain title carrying the input values worth
//! showing, with the full input behind an expansion — the rows hanging
//! under the header as a tree of connector lines — and stop notices
//! highlighted. The lines are plain text where they wrap at a fixed
//! width (thoughts, tools, notices, the system prompt), so they are
//! pre-wrapped here; markdown entries wrap later in the
//! paragraph.

use acp::ToolKind;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span, Text};
use serde_json::Value;
use std::collections::BTreeSet;
use textwrap::Options;

use super::markdown;
use super::transcript::Status;

/// The icon in front of a thought's summary.
const THOUGHT_ICON: &str = nerdicons_rs::md::RSTHOUGHT_BUBBLE_OUTLINE;
/// The icon in front of a tool call's title.
const TOOL_ICON: &str = nerdicons_rs::md::RSTOOLS;

/// The icon and its color for a tool call status.
fn status_icon(status: Status) -> (&'static str, Color) {
    match status {
        Status::Pending => ("◌", Color::DarkGray),
        Status::Running => ("⧖", Color::Yellow),
        Status::Done => ("✓", Color::Green),
        Status::Failed => ("✗", Color::Red),
    }
}

/// The lines of an agent entry: a blank padding row above the markdown
/// text, and a blank row after it.
#[must_use]
pub fn agent_text(text: &str) -> Text<'static> {
    let mut lines = markdown::render(text);
    lines.lines.insert(0, Line::default());
    lines.lines.push(Line::default());
    lines
}

/// The lines of a thought entry: a blank padding row above, then one
/// summary line with the word count — the thought's text itself stays
/// out of the display. The summary wraps at the width like any other
/// plain text, so a narrow screen can push the count onto its own row.
#[must_use]
pub fn thought_text(text: &str, width: u16) -> Text<'static> {
    let style = Style::default()
        .fg(Color::DarkGray)
        .add_modifier(Modifier::ITALIC);

    let count = text.split_whitespace().count();
    let label = match count {
        0 => format!("{THOUGHT_ICON} Thought"),
        1 => format!("{THOUGHT_ICON} Thought · 1 word"),
        count => format!("{THOUGHT_ICON} Thought · {count} words"),
    };
    let filled = textwrap::fill(
        &label,
        Options::new(width.max(1) as usize).subsequent_indent("   "),
    );
    let lines: Vec<Line> = filled
        .lines()
        .map(|wrapped| Line::from(Span::styled(wrapped.to_owned(), style)))
        .collect();

    Text::from(lines)
}

/// The tree connectors of the rows hanging under a tool entry's
/// header, in the style of the first app: a branch while rows follow,
/// a corner on the last. A wrapped row keeps the stem on its left
/// while its branch continues below it; the last row's wrapped rows
/// close the branch and carry a blank stem.
const BRANCH: &str = "├── ";
const CORNER: &str = "╰── ";
const STEM: &str = "│   ";
const BLANK_STEM: &str = "    ";

/// The lines of a tool entry: a short header — icon, the tool's name,
/// the status icon — with the call's important details hanging on rows
/// below, each named by its parameter, open before any expansion: the
/// identifying value — for an MCP call, the server and tool its
/// envelope names — and every tool's `path` and `cwd`, at the top
/// level or inside an MCP call's `args` envelope. Expanded, the
/// rest of the input joins them
/// on the tree connectors; the detail rows are not repeated. The
/// output stays out of the display; the record keeps it.
#[must_use]
#[allow(
    clippy::too_many_arguments,
    reason = "the tool entry's render inputs, each carried by the entry itself"
)]
pub fn tool_text(
    kind: ToolKind,
    title: &str,
    status: Status,
    parameters: Option<&str>,
    result: Option<&str>,
    expanded: bool,
    highlighted: bool,
    width: u16,
) -> Text<'static> {
    use super::widgets::theme::QUESTION;

    let (icon, icon_color) = status_icon(status);
    // A highlighted call carries the question color: its elicitation
    // waits for the user's answer.
    let title_style = if highlighted {
        Style::default().fg(QUESTION)
    } else {
        Style::default()
            .fg(Color::DarkGray)
            .add_modifier(Modifier::ITALIC)
    };
    let body_style = Style::default().fg(Color::DarkGray);

    let mut header = format!("{TOOL_ICON} {}", tool_header(kind, title));
    if kind == ToolKind::Read
        && let Some(result) = result
    {
        match result.lines().count() {
            0 => {}
            1 => header.push_str(" · 1 line"),
            lines => header.push_str(&format!(" · {lines} lines")),
        }
    }

    // The status icon is appended to the last wrapped row; the wrap
    // reserves its two columns (a space and the icon) so the row stays
    // within the width.
    let filled = textwrap::fill(
        &header,
        Options::new((width.max(1) as usize).saturating_sub(2).max(1)).subsequent_indent("   "),
    );
    let mut lines: Vec<Line> = filled
        .lines()
        .map(|line| Line::from(Span::styled(line.to_owned(), title_style)))
        .collect();

    let last = lines
        .last_mut()
        .expect("a tool entry always has a header row");
    last.spans.push(Span::raw(" "));
    last.spans
        .push(Span::styled(icon, Style::default().fg(icon_color)));

    // The rows hanging under the header: the call's important details —
    // visible before the entry is expanded — first, then, expanded, the
    // rest of the input. The rows hang as a tree: `├── ` while rows
    // follow, `╰── ` on the last; a wrapped row keeps the `│   ` stem
    // while its branch continues below it, and the last row's wrapped
    // rows close the branch with a blank stem. A value that itself
    // carries JSON hangs its entries as a listing one level deeper.
    let details = tool_details(kind, parameters);
    let covered: Vec<String> = details
        .iter()
        .flat_map(|(_, keys)| keys.iter().cloned())
        .collect();
    let mut children: Vec<(Detail, Style)> = details
        .into_iter()
        .map(|(detail, _)| (Detail::Leaf(detail), title_style))
        .collect();
    if expanded {
        children.extend(
            input_rows(parameters, &covered)
                .into_iter()
                .map(|row| (row, body_style)),
        );
    }
    render_tree(&children, "", width, &mut lines);

    Text::from(lines)
}

/// One row of a tool entry's expanded tree: a plain value, or a value
/// that itself carries JSON — the JSON's entries hang under the row as
/// their own listing.
#[derive(Debug)]
enum Detail {
    Leaf(String),
    Listing { row: String, entries: Vec<Detail> },
}

/// Renders the rows hanging under a tool entry as a tree, one `Line`
/// per rendered row: `├── ` while rows follow, `╰── ` on the last. A
/// wrapped row keeps the stem on its left while its branch continues
/// below it — to its children or its following siblings — and the last
/// row's wrapped rows close the branch with a blank stem. A listing's
/// entries hang under their row one level deeper, on the same rule.
fn render_tree(nodes: &[(Detail, Style)], trunk: &str, width: u16, lines: &mut Vec<Line<'static>>) {
    let last = nodes.len().saturating_sub(1);
    for (index, (node, style)) in nodes.iter().enumerate() {
        render_node(node, index == last, trunk, *style, width, lines);
    }
}

/// Renders one tree node and, for a listing, its entries one level
/// deeper: `├── ` while rows follow, `╰── ` on the last. A wrapped row
/// keeps the stem on its left while its branch continues below it — to
/// its children or its following siblings — and the last row's wrapped
/// rows close the branch with a blank stem.
fn render_node(
    node: &Detail,
    is_last: bool,
    trunk: &str,
    style: Style,
    width: u16,
    lines: &mut Vec<Line<'static>>,
) {
    let branch = if is_last { CORNER } else { BRANCH };
    let below = format!("{trunk}{}", if is_last { BLANK_STEM } else { STEM });
    match node {
        Detail::Leaf(row) => {
            push_wrapped(
                row,
                &format!("{trunk}{branch}"),
                &below,
                style,
                width,
                lines,
            );
        }
        Detail::Listing { row, entries } => {
            push_wrapped(
                row,
                &format!("{trunk}{branch}"),
                &below,
                style,
                width,
                lines,
            );
            let last = entries.len().saturating_sub(1);
            for (index, entry) in entries.iter().enumerate() {
                render_node(entry, index == last, &below, style, width, lines);
            }
        }
    }
}

/// Wraps one logical row at the width and pushes its rendered lines:
/// the row's first piece carries the `initial` prefix, every wrapped or
/// following piece the `subsequent` one.
fn push_wrapped(
    row: &str,
    initial: &str,
    subsequent: &str,
    style: Style,
    width: u16,
    lines: &mut Vec<Line<'static>>,
) {
    for (position, line) in row.lines().enumerate() {
        let (initial, subsequent) = if position == 0 {
            (initial, subsequent)
        } else {
            (subsequent, subsequent)
        };
        let filled = textwrap::fill(
            line,
            Options::new(width.max(1) as usize)
                .initial_indent(initial)
                .subsequent_indent(subsequent),
        );
        lines.extend(
            filled
                .lines()
                .map(|wrapped| Line::from(Span::styled(wrapped.to_owned(), style))),
        );
    }
}

/// The short label a tool entry's header carries: the tool's kind for
/// an execute call — its command is too long to name the tool by — and
/// otherwise the title the agent announced the call under.
#[must_use]
pub(crate) fn tool_header(kind: ToolKind, title: &str) -> String {
    match kind {
        ToolKind::Execute => "execute".to_owned(),
        _ => title.to_owned(),
    }
}

/// The important details a tool entry hangs on their own rows under
/// the header, visible before the entry is expanded — every row named
/// by its parameter: the value that identifies the call (the file a
/// read, edit or write acts on, the command an execute runs, the
/// pattern a search looks for, the URL a fetch retrieves, the files a
/// patch's text touches, an MCP call's server and tool, whose title
/// names neither) and, for every tool, the input's `path` and `cwd`
/// values — at the input's top level, or, wrapped in an MCP call's
/// `args` envelope, inside it. The keys of a row are the input paths
/// it covers — a nested one as `args.key`: the expanded details do not
/// repeat them.
fn tool_details(kind: ToolKind, parameters: Option<&str>) -> Vec<(String, Vec<String>)> {
    let Some(input) = parameters
        .and_then(|parameters| serde_json::from_str::<Value>(parameters).ok())
        .and_then(|value| value.as_object().cloned())
    else {
        return Vec::new();
    };
    let mut rows = kind_details(kind, &input);
    for key in ["path", "cwd"] {
        let covered = rows.iter().any(|(_, keys)| {
            keys.iter()
                .any(|path| path.as_str() == key || *path == args_path(key))
        });
        if covered {
            continue;
        }
        if let Some((key, value)) = string_entry(&input, &[key]) {
            rows.push((format!("{key}: {value}"), vec![key.to_owned()]));
        } else if let Some((key, value)) = args_entry(&input, &[key]) {
            rows.push((format!("{key}: {value}"), vec![args_path(key)]));
        }
    }
    rows
}

/// The covered path of a value an MCP call wraps in its `args`
/// envelope.
fn args_path(key: &str) -> String {
    format!("args.{key}")
}

/// The first `(key, value)` pair among the `args` envelope's `keys`:
/// the location values an MCP call carries one level deeper.
fn args_entry<'a>(
    input: &'a serde_json::Map<String, Value>,
    keys: &[&'static str],
) -> Option<(&'static str, &'a str)> {
    let args = input.get("args")?.as_object()?;
    string_entry(args, keys)
}

/// The kind's own identifying values, if its input carries them yet:
/// one named `key: value` row per value.
fn kind_details(
    kind: ToolKind,
    input: &serde_json::Map<String, Value>,
) -> Vec<(String, Vec<String>)> {
    let named =
        |(key, value): (&'static str, &str)| (format!("{key}: {value}"), vec![key.to_owned()]);
    match kind {
        ToolKind::Execute => string_entry(input, &["command"])
            .map(named)
            .into_iter()
            .collect(),
        ToolKind::Read => string_entry(input, &["path", "filePath"])
            .map(named)
            .into_iter()
            .collect(),
        ToolKind::Edit => {
            if let Some(files) = patch_files(input) {
                return vec![(format!("patchText: {files}"), vec!["patchText".to_owned()])];
            }
            string_entry(input, &["path", "filePath"])
                .map(named)
                .into_iter()
                .collect()
        }
        ToolKind::Search => {
            let mut rows = Vec::new();
            if let Some((key, value)) = string_entry(input, &["pattern"]) {
                rows.push((format!("{key}: \"{value}\""), vec![key.to_owned()]));
            }
            if let Some((key, value)) = string_entry(input, &["path"]) {
                rows.push(named((key, value)));
            }
            rows
        }
        ToolKind::Fetch => string_entry(input, &["url"])
            .map(named)
            .into_iter()
            .collect(),
        // An MCP call arrives under a generic title ("MCP: tool"): the
        // envelope's values name the server and the tool it addresses.
        ToolKind::Other => ["providerIdentifier", "toolName"]
            .into_iter()
            .filter_map(|key| string_entry(input, &[key]).map(named))
            .collect(),
        _ => Vec::new(),
    }
}

/// The files a patch's patch text touches, as its detail row: the
/// single file's path, or the count over several.
fn patch_files(input: &serde_json::Map<String, Value>) -> Option<String> {
    let text = input.get("patchText").and_then(|value| value.as_str())?;
    let files = text
        .lines()
        .filter_map(|line| {
            line.strip_prefix("*** ")
                .and_then(|rest| rest.split_once(": "))
                .filter(|(change, _)| matches!(*change, "Add File" | "Delete File" | "Update File"))
                .map(|(_, path)| path)
        })
        .collect::<BTreeSet<_>>();
    match files.len() {
        0 => None,
        1 => Some(files.first().expect("one file").to_string()),
        files => Some(format!("{files} files")),
    }
}

/// The first `(key, value)` pair among the input's `keys`.
fn string_entry<'a>(
    input: &'a serde_json::Map<String, Value>,
    keys: &[&'static str],
) -> Option<(&'static str, &'a str)> {
    keys.iter().find_map(|key| {
        let value = input.get(*key)?.as_str()?;
        (!value.is_empty()).then_some((*key, value))
    })
}

/// The rows of an expanded tool entry's tree: one per input value not
/// already covered by the detail rows. A value that itself carries JSON
/// — an object or array, or a string whose content parses as one —
/// becomes a listing whose entries hang under its row. The output
/// stays in the record; the details carry the input only.
fn input_rows(parameters: Option<&str>, covered: &[String]) -> Vec<Detail> {
    let mut rows = Vec::new();
    if let Some(input) = parameters
        .and_then(|parameters| serde_json::from_str::<Value>(parameters).ok())
        .and_then(|value| value.as_object().cloned())
    {
        for (key, value) in input {
            if covered.contains(&key) {
                // The detail row already shows this value.
                continue;
            }
            if value.is_null() {
                // A null says nothing; it stays out of the display.
                continue;
            }
            rows.push(detail_row(&key, &value, &key, covered));
        }
    }
    rows
}

/// One tree row for an input value: a plain `key: value` row, or — for
/// a value that carries JSON — a `key: N entries` row with the JSON's
/// entries hanging under it. The `path` names the entry within the
/// input; the listing leaves out the entries a detail row already
/// shows.
fn detail_row(key: &str, value: &Value, path: &str, covered: &[String]) -> Detail {
    if let Some(entries) = listing_of(value, path, covered) {
        let count = entries.len();
        return Detail::Listing {
            row: format!(
                "{key}: {count} {}",
                if count == 1 { "entry" } else { "entries" }
            ),
            entries,
        };
    }
    Detail::Leaf(format!(
        "{key}: {}",
        match value {
            Value::String(text) => text.clone(),
            value => value.to_string(),
        }
    ))
}

/// The JSON listing a value carries: an object or array directly, or a
/// string whose content parses as one. The `path` names the value
/// within the input; its entries' paths hang under it.
fn listing_of(value: &Value, path: &str, covered: &[String]) -> Option<Vec<Detail>> {
    match value {
        Value::Object(_) | Value::Array(_) => Some(listing_entries(value, path, covered)),
        Value::String(text) => {
            let parsed = serde_json::from_str::<Value>(text).ok()?;
            match parsed {
                Value::Object(_) | Value::Array(_) => Some(listing_entries(&parsed, path, covered)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The entries of a JSON listing: an object's `key: value` rows, an
/// array's indexed rows. Nested values follow the same rule again. An
/// entry whose path a detail row already covers stays out, and so does
/// a null value — it says nothing.
fn listing_entries(value: &Value, path: &str, covered: &[String]) -> Vec<Detail> {
    match value {
        Value::Object(map) => map
            .iter()
            .filter(|(key, _)| {
                !covered
                    .iter()
                    .any(|covered| *covered == format!("{path}.{key}"))
            })
            .filter(|(_, value)| !value.is_null())
            .map(|(key, value)| detail_row(key, value, &format!("{path}.{key}"), covered))
            .collect(),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .filter(|(_, item)| !item.is_null())
            .map(|(index, item)| {
                detail_row(
                    &index.to_string(),
                    item,
                    &format!("{path}.{index}"),
                    covered,
                )
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// The lines of a notice entry: a blank padding row above, the stop notice,
/// highlighted.
#[must_use]
pub fn notice_text(text: &str, width: u16) -> Text<'static> {
    let style = Style::default().fg(Color::Yellow);
    let filled = textwrap::fill(text, Options::new(width.max(1) as usize));
    let mut lines: Vec<Line> = filled
        .lines()
        .map(|line| Line::from(Span::styled(line.to_owned(), style)))
        .collect();
    lines.insert(0, Line::default());

    Text::from(lines)
}

/// The icon in front of the system prompt's header.
const SYSTEM_ICON: &str = nerdicons_rs::fa::RSSCROLL;

/// The lines of a system prompt entry: a blank padding row above, a
/// header naming the entry — collapsed, carrying the body's line count
/// as its size hint — then, expanded, the prompt's text, wrapped at the
/// width like any other plain text.
#[must_use]
pub fn system_prompt_text(text: &str, expanded: bool, width: u16) -> Text<'static> {
    let header_style = Style::default()
        .fg(Color::DarkGray)
        .add_modifier(Modifier::ITALIC);
    let mut header = format!("{SYSTEM_ICON} System Prompt");
    if !expanded {
        match text.lines().count() {
            0 => {}
            1 => header.push_str(" · 1 line"),
            lines => header.push_str(&format!(" · {lines} lines")),
        }
    }
    let filled = textwrap::fill(&header, Options::new(width.max(1) as usize));
    let mut lines: Vec<Line> = Vec::new();
    lines.push(Line::default());
    lines.extend(
        filled
            .lines()
            .map(|line| Line::from(Span::styled(line.to_owned(), header_style))),
    );
    if expanded {
        let body_style = Style::default().fg(Color::DarkGray);
        let body = textwrap::fill(text, Options::new(width.max(1) as usize));
        lines.extend(
            body.lines()
                .map(|line| Line::from(Span::styled(line.to_owned(), body_style))),
        );
    }

    Text::from(lines)
}

mod run_opening;

pub use run_opening::opening_text;

#[cfg(test)]
mod tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    fn line_text(line: &Line) -> String {
        line.iter().map(|span| span.content.as_ref()).collect()
    }

    #[test]
    fn the_agent_text_is_framed_by_blank_rows() {
        let lines = agent_text("hi");

        assert!(lines.iter().next().expect("a row").iter().count() == 0);
        assert_eq!(line_text(lines.iter().nth(1).expect("the text row")), "hi");
        assert!(
            lines
                .iter()
                .nth(2)
                .expect("the trailing row")
                .iter()
                .count()
                == 0
        );
    }

    #[test]
    fn the_thought_and_tool_entries_have_no_blank_row() {
        assert!(
            thought_text("think", 80)
                .iter()
                .next()
                .expect("a row")
                .iter()
                .count()
                > 0
        );
        assert!(
            tool_text(
                ToolKind::Other,
                "read",
                Status::Done,
                None,
                None,
                false,
                false,
                80
            )
            .iter()
            .next()
            .expect("a row")
            .iter()
            .count()
                > 0
        );
    }

    #[test]
    fn the_notice_and_system_prompt_entries_start_with_a_blank_row() {
        for lines in [
            notice_text("stopped", 80),
            system_prompt_text("commit the changes", true, 80),
        ] {
            assert!(lines.iter().next().expect("a row").iter().count() == 0);
        }
    }

    #[test]
    fn the_expanded_system_prompt_entry_carries_its_header_and_text() {
        let lines = system_prompt_text("commit the changes", true, 80);

        assert_eq!(
            line_text(lines.iter().nth(1).expect("the header row")),
            format!("{SYSTEM_ICON} System Prompt")
        );
        assert_eq!(
            line_text(lines.iter().nth(2).expect("the text row")),
            "commit the changes"
        );
    }

    #[test]
    fn the_collapsed_system_prompt_entry_shows_only_a_header_with_the_line_count() {
        let lines = system_prompt_text("commit the changes\nand push", false, 80);

        assert_eq!(
            line_text(lines.iter().nth(1).expect("the header row")),
            format!("{SYSTEM_ICON} System Prompt · 2 lines")
        );
        assert_eq!(lines.iter().count(), 2, "the padding and header rows only");
    }

    #[test]
    fn a_one_line_system_prompt_reads_one_line() {
        let lines = system_prompt_text("commit the changes", false, 80);

        assert_eq!(
            line_text(lines.iter().nth(1).expect("the header row")),
            format!("{SYSTEM_ICON} System Prompt · 1 line")
        );
    }

    #[test]
    fn the_tool_header_is_the_title_with_the_status_icon() {
        for (status, icon) in [
            (Status::Pending, "◌"),
            (Status::Running, "⧖"),
            (Status::Done, "✓"),
            (Status::Failed, "✗"),
        ] {
            let lines = tool_text(
                ToolKind::Other,
                "read",
                status,
                None,
                None,
                false,
                false,
                80,
            );
            let header = line_text(lines.iter().next().expect("header"));
            assert!(header.ends_with(icon), "{header} should end with {icon}");
            assert!(
                header.starts_with(&format!("{TOOL_ICON} read")),
                "{header} carries the tool icon, no tree prefix"
            );
        }
    }

    #[test]
    fn the_thought_text_collapses_to_a_word_count() {
        let lines = thought_text("let me think\nmore", 80);

        assert_eq!(
            line_text(lines.iter().next().expect("first")),
            format!("{THOUGHT_ICON} Thought · 4 words")
        );
        assert_eq!(lines.iter().count(), 1, "the summary row only");
    }

    #[test]
    fn a_single_word_gets_a_singular_count() {
        let lines = thought_text("hmm", 80);

        assert_eq!(
            line_text(lines.iter().next().expect("first")),
            format!("{THOUGHT_ICON} Thought · 1 word")
        );
    }

    #[test]
    fn the_summary_wraps_on_a_narrow_width() {
        let lines = thought_text("one two three four five six", 14);

        assert!(lines.iter().count() > 1, "the summary wraps");
        assert!(lines.iter().all(|line| line.width() <= 14));
    }

    #[test]
    fn a_read_entry_hangs_its_path_below_the_header() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Running,
            Some(r#"{"filePath": "src/main.rs", "offset": 10, "limit": 50}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} read ⧖"),
                "╰── filePath: src/main.rs".to_owned(),
            ]
        );
    }

    #[test]
    fn a_read_detail_prefers_the_v1_path_field() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Running,
            Some(r#"{"path": "src/lib.rs"}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} read ⧖"),
                "╰── path: src/lib.rs".to_owned(),
            ]
        );
    }

    #[test]
    fn a_done_read_header_carries_the_line_count() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Done,
            Some(r#"{"filePath": "src/main.rs"}"#),
            Some("a\nb\nc"),
            false,
            false,
            80,
        );

        let header = line_text(lines.iter().next().expect("header"));
        assert!(header.contains(" · 3 lines "), "{header}");
    }

    #[test]
    fn a_singular_read_count_reads_one_line() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Done,
            Some(r#"{"filePath": "src/main.rs"}"#),
            Some("a"),
            false,
            false,
            80,
        );

        let header = line_text(lines.iter().next().expect("header"));
        assert!(header.contains(" · 1 line "), "{header}");
    }

    #[test]
    fn an_execute_entry_hangs_its_command_and_cwd_below() {
        let lines = tool_text(
            ToolKind::Execute,
            "cargo test",
            Status::Running,
            Some(r#"{"command": "cargo test", "cwd": "/repo"}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} execute ⧖"),
                "├── command: cargo test".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn an_execute_entry_orders_command_path_and_cwd() {
        let lines = tool_text(
            ToolKind::Execute,
            "ls",
            Status::Running,
            Some(r#"{"command": "ls", "path": "b.txt", "cwd": "/repo"}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} execute ⧖"),
                "├── command: ls".to_owned(),
                "├── path: b.txt".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn an_execute_entry_without_input_yet_shows_no_command_row() {
        let lines = tool_text(
            ToolKind::Execute,
            "cargo test",
            Status::Pending,
            None,
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(rows, vec![format!("{TOOL_ICON} execute ◌")]);
    }

    #[test]
    fn a_long_execute_command_wraps_under_the_header() {
        let command = format!("cargo test --features {}", "x".repeat(100));
        let lines = tool_text(
            ToolKind::Execute,
            command.as_str(),
            Status::Running,
            Some(&format!(r#"{{"command": "{command}"}}"#)),
            None,
            false,
            false,
            40,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert!(rows.len() > 2, "the command wraps: {rows:?}");
        assert_eq!(rows[0], format!("{TOOL_ICON} execute ⧖"));
        assert!(
            rows[1].starts_with(CORNER),
            "the command hangs on the corner: {rows:?}"
        );
        assert!(
            rows[2..].iter().all(|row| row.starts_with(BLANK_STEM)),
            "the command's wrapped rows close the branch: {rows:?}"
        );
        assert!(rows.iter().all(|row| row.width() <= 40));
    }

    #[test]
    fn an_edit_entry_hangs_its_path_below_the_header() {
        let lines = tool_text(
            ToolKind::Edit,
            "edit",
            Status::Running,
            Some(r#"{"filePath": "src/lib.rs", "oldString": "a", "newString": "b"}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} edit ⧖"),
                "╰── filePath: src/lib.rs".to_owned(),
            ]
        );
    }

    #[test]
    fn a_patch_entry_counts_the_files_its_text_touches() {
        let lines = tool_text(
            ToolKind::Edit,
            "patch",
            Status::Running,
            Some(
                r#"{"patchText": "*** Update File: a.rs\n@@\n*** Add File: b.rs\n+ hi\n*** Delete File: c.rs\n"}"#,
            ),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} patch ⧖"),
                "╰── patchText: 3 files".to_owned(),
            ]
        );
    }

    #[test]
    fn a_search_entry_hangs_its_pattern_below_the_header() {
        let lines = tool_text(
            ToolKind::Search,
            "grep",
            Status::Running,
            Some(r#"{"pattern": "foo", "path": "src"}"#),
            None,
            false,
            false,
            80,
        );

        // Collapsed and expanded show the same rows: the pattern and
        // path hang openly already, the details do not repeat them.
        let collapsed: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            collapsed,
            vec![
                format!("{TOOL_ICON} grep ⧖"),
                "├── pattern: \"foo\"".to_owned(),
                "╰── path: src".to_owned(),
            ]
        );
        let expanded = tool_text(
            ToolKind::Search,
            "grep",
            Status::Running,
            Some(r#"{"pattern": "foo", "path": "src"}"#),
            None,
            true,
            false,
            80,
        );
        let rows: Vec<String> = expanded.iter().map(line_text).collect();
        assert_eq!(rows, collapsed);
    }

    #[test]
    fn an_entry_without_worthwhile_input_keeps_its_title() {
        let lines = tool_text(
            ToolKind::Think,
            "think",
            Status::Running,
            Some(r#"{"nested": {"deep": true}}"#),
            None,
            false,
            false,
            80,
        );

        let header = line_text(lines.iter().next().expect("header"));
        assert!(
            header.starts_with(&format!("{TOOL_ICON} think")),
            "{header}"
        );
    }

    #[test]
    fn a_collapsed_entry_hangs_only_its_detail() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Done,
            Some(r#"{"filePath": "src/main.rs"}"#),
            Some("a\nb"),
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} read · 2 lines ✓"),
                "╰── filePath: src/main.rs".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_entry_hangs_its_input_under_the_header() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Done,
            Some(r#"{"filePath": "src/main.rs"}"#),
            Some("line one\nline two"),
            true,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} read · 2 lines ✓"),
                "╰── filePath: src/main.rs".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_read_repeats_not_its_path() {
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Done,
            Some(r#"{"filePath": "src/main.rs", "offset": 10, "limit": 50}"#),
            Some("a\nb"),
            true,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} read · 2 lines ✓"),
                "├── filePath: src/main.rs".to_owned(),
                "├── offset: 10".to_owned(),
                "╰── limit: 50".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_execute_entry_repeats_not_its_important_rows() {
        let lines = tool_text(
            ToolKind::Execute,
            "cargo test",
            Status::Done,
            Some(r#"{"command": "cargo test", "cwd": "/repo"}"#),
            Some("ok"),
            true,
            false,
            80,
        );

        // The command and the cwd hang openly already; expanding adds
        // nothing.
        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} execute ✓"),
                "├── command: cargo test".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn an_mcp_entry_hangs_its_server_and_tool_below_the_header() {
        let lines = tool_text(
            ToolKind::Other,
            "MCP: tool",
            Status::Running,
            Some(
                r#"{"providerIdentifier": "kid", "toolName": "cargo_test", "args": {"cwd": "/repo"}}"#,
            ),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} MCP: tool ⧖"),
                "├── providerIdentifier: kid".to_owned(),
                "├── toolName: cargo_test".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn an_mcp_entry_carries_its_cwd_out_of_the_args_envelope() {
        let lines = tool_text(
            ToolKind::Other,
            "MCP: tool",
            Status::Running,
            Some(r#"{"toolName": "cargo_test", "args": {"cwd": "/repo"}}"#),
            None,
            false,
            false,
            80,
        );

        // The envelope's cwd hangs openly, named by its parameter like
        // a top-level one.
        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} MCP: tool ⧖"),
                "├── toolName: cargo_test".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_mcp_entry_repeats_not_its_important_rows() {
        let lines = tool_text(
            ToolKind::Other,
            "MCP: tool",
            Status::Done,
            Some(
                r#"{"providerIdentifier": "kid", "toolName": "cargo_test", "args": {"cwd": "/repo", "test_name": "explore_workflow"}}"#,
            ),
            None,
            true,
            false,
            80,
        );

        // The envelope's names and the args' cwd hang openly already;
        // the expanded args listing shows the rest of the args only.
        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} MCP: tool ✓"),
                "├── providerIdentifier: kid".to_owned(),
                "├── toolName: cargo_test".to_owned(),
                "├── cwd: /repo".to_owned(),
                "╰── args: 1 entry".to_owned(),
                "    ╰── test_name: explore_workflow".to_owned(),
            ]
        );
    }

    #[test]
    fn a_null_value_stays_out_of_the_expanded_input() {
        let lines = tool_text(
            ToolKind::Other,
            "MCP: tool",
            Status::Done,
            Some(
                r#"{"providerIdentifier": "kid", "toolName": "cargo_test", "path": null, "args": {"cwd": null, "operation": "check"}}"#,
            ),
            None,
            true,
            false,
            80,
        );

        // A null says nothing: the path and the args' cwd carry no
        // detail row, and the expanded listing leaves both out.
        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} MCP: tool ✓"),
                "├── providerIdentifier: kid".to_owned(),
                "├── toolName: cargo_test".to_owned(),
                "╰── args: 1 entry".to_owned(),
                "    ╰── operation: check".to_owned(),
            ]
        );
    }

    #[test]
    fn a_generic_tool_hangs_its_path_and_cwd_below_the_header() {
        let lines = tool_text(
            ToolKind::Other,
            "git_status",
            Status::Running,
            Some(r#"{"cwd": "/repo", "path": "src"}"#),
            None,
            false,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} git_status ⧖"),
                "├── path: src".to_owned(),
                "╰── cwd: /repo".to_owned(),
            ]
        );
    }

    #[test]
    fn a_generic_tool_shows_the_rest_of_its_input_only_expanded() {
        let lines = tool_text(
            ToolKind::Other,
            "remove",
            Status::Done,
            Some(r#"{"path": "a.txt", "force": true}"#),
            None,
            false,
            false,
            80,
        );
        let collapsed: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            collapsed,
            vec![
                format!("{TOOL_ICON} remove ✓"),
                "╰── path: a.txt".to_owned(),
            ]
        );

        let expanded = tool_text(
            ToolKind::Other,
            "remove",
            Status::Done,
            Some(r#"{"path": "a.txt", "force": true}"#),
            None,
            true,
            false,
            80,
        );
        let rows: Vec<String> = expanded.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} remove ✓"),
                "├── path: a.txt".to_owned(),
                "╰── force: true".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_row_wraps_and_keeps_the_tree_lines() {
        let long = "x".repeat(100);
        let lines = tool_text(
            ToolKind::Read,
            "read",
            Status::Running,
            Some(&format!(r#"{{"filePath": "{long}", "limit": 50}}"#)),
            None,
            true,
            false,
            40,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert!(rows.len() > 3, "the value wraps: {rows:?}");
        // The header's own wrap rows keep the plain indent. The tree
        // rows carry a branch or corner; a wrapped row keeps the stem
        // while its branch continues, and the last row's wrapped rows
        // close the branch with a blank stem.
        let tree = rows
            .iter()
            .position(|row| row.starts_with(BRANCH) || row.starts_with(CORNER))
            .expect("the expanded block follows the header");
        assert!(
            rows[tree..].iter().all(|row| row.starts_with(BRANCH)
                || row.starts_with(CORNER)
                || row.starts_with(STEM)
                || row.starts_with(BLANK_STEM)),
            "every tree row keeps its connector: {rows:?}"
        );
        assert!(
            rows[tree..].iter().any(|row| row.starts_with(STEM)),
            "a wrapping branch keeps the stem below it: {rows:?}"
        );
        assert!(
            rows[tree..]
                .iter()
                .any(|row| row.starts_with(CORNER)
                    && row.chars().skip(4).any(|c| !c.is_whitespace())),
            "the last row hangs on the corner: {rows:?}"
        );
        assert!(
            rows.iter().all(|row| row.width() <= 40),
            "rows exceed the width: {rows:?}"
        );
    }

    #[test]
    fn an_expanded_entry_without_input_adds_no_rows() {
        let lines = tool_text(
            ToolKind::Other,
            "git_commit",
            Status::Done,
            None,
            Some("committed"),
            true,
            false,
            80,
        );

        assert_eq!(lines.iter().count(), 1, "the header row only");
    }

    #[test]
    fn an_expanded_json_string_value_becomes_a_listing() {
        let lines = tool_text(
            ToolKind::Other,
            "set_env",
            Status::Done,
            Some(
                r#"{"env": "{\"HOME\": \"/root\", \"PATH\": \"/usr/bin\"}", "note": "sets the environment"}"#,
            ),
            None,
            true,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} set_env ✓"),
                "├── env: 2 entries".to_owned(),
                "│   ├── HOME: /root".to_owned(),
                "│   ╰── PATH: /usr/bin".to_owned(),
                "╰── note: sets the environment".to_owned(),
            ]
        );
    }

    #[test]
    fn a_direct_json_object_value_becomes_a_listing_too() {
        let lines = tool_text(
            ToolKind::Other,
            "set_env",
            Status::Done,
            Some(r#"{"env": {"PATH": "/usr/bin"}}"#),
            None,
            true,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} set_env ✓"),
                "╰── env: 1 entry".to_owned(),
                "    ╰── PATH: /usr/bin".to_owned(),
            ]
        );
    }

    #[test]
    fn an_expanded_json_array_string_lists_its_items_indexed() {
        let lines = tool_text(
            ToolKind::Other,
            "tag",
            Status::Done,
            Some(r#"{"tags": "[\"a\", \"b\"]"}"#),
            None,
            true,
            false,
            80,
        );

        let rows: Vec<String> = lines.iter().map(line_text).collect();
        assert_eq!(
            rows,
            vec![
                format!("{TOOL_ICON} tag ✓"),
                "╰── tags: 2 entries".to_owned(),
                "    ├── 0: a".to_owned(),
                "    ╰── 1: b".to_owned(),
            ]
        );
    }
}
