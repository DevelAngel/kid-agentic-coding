//! Pure layout computation for the flat transcript: the rect of each entry
//! in content space, the scroll offset, and the viewport clipping. No
//! terminal or I/O access.

use std::collections::HashSet;

use ratatui::layout::Rect;
use ratatui::text::Text;
use ratatui::widgets::{Paragraph, Wrap};

use super::markdown;
use super::render;
use super::transcript::Entry;

/// Which of one tab's tool and system prompt entries stand expanded.
///
/// Expansion is view state, not record state: the transcript keeps the
/// full input and output of every call, and this set only says whose
/// rows the display currently carries.
#[derive(Debug, Default, Clone)]
pub struct Expanded {
    expanded: HashSet<usize>,
}

impl Expanded {
    /// Toggles the entry at `index`: expanded becomes collapsed and
    /// the other way round.
    pub fn toggle(&mut self, index: usize) {
        if !self.expanded.remove(&index) {
            self.expanded.insert(index);
        }
    }

    /// Whether the entry at `index` stands expanded.
    #[must_use]
    pub fn contains(&self, index: usize) -> bool {
        self.expanded.contains(&index)
    }
}

/// Computes the entry rects and scroll bounds of a transcript rendered into
/// a viewport of a given width and height.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranscriptLayout {
    rects: Vec<Rect>,
    total_height: u16,
    viewport_height: u16,
    scroll_offset: u16,
}

impl TranscriptLayout {
    /// Computes the layout of `entries` for a viewport of `width` x
    /// `height`, where the tool and system prompt entries `expanded`
    /// marks carry their full text.
    ///
    /// The entries tile the content space continuously from row 0: the user
    /// entry carries a separator row above its accent panel and a blank row
    /// at the panel's bottom, and every other entry a blank padding row
    /// above its text.
    pub fn new(entries: &[Entry], width: u16, height: u16, expanded: &Expanded) -> Self {
        let mut rects = Vec::with_capacity(entries.len());
        let mut y: u16 = 0;

        for (index, entry) in entries.iter().enumerate() {
            let height = match entry {
                Entry::User(text) | Entry::Auto(text) => {
                    // separator row + icon row + markdown text + blank
                    // panel row + a blank row below the panel
                    line_count(&markdown::render(text), width.saturating_sub(3)).saturating_add(4)
                }
                Entry::Agent { text, .. } => line_count(&render::agent_text(text), width),
                Entry::Thought(text) => line_count(&render::thought_text(text, width), width),
                Entry::Tool {
                    kind,
                    title,
                    status,
                    parameters,
                    result,
                    highlighted,
                } => line_count(
                    &render::tool_text(
                        *kind,
                        title,
                        *status,
                        parameters.as_deref(),
                        result.as_deref(),
                        expanded.contains(index),
                        *highlighted,
                        width,
                    ),
                    width,
                ),
                Entry::Notice(text) => line_count(&render::notice_text(text, width), width),
                Entry::System(text) => line_count(
                    &render::system_prompt_text(text, expanded.contains(index), width),
                    width,
                ),
                Entry::Opening {
                    session,
                    model,
                    directory,
                    workspace_root,
                    separated,
                } => line_count(
                    &render::opening_text(
                        session,
                        model.as_deref(),
                        directory.as_deref(),
                        *workspace_root,
                        *separated,
                        width,
                    ),
                    width,
                ),
            };

            let height = height.max(1);
            rects.push(Rect::new(0, y, width, height));
            y = y.saturating_add(height);
        }

        Self {
            rects,
            total_height: y,
            viewport_height: height,
            scroll_offset: 0,
        }
    }

    /// The rect of each entry in content space, in entry order.
    #[must_use]
    pub fn entry_rects(&self) -> &[Rect] {
        &self.rects
    }

    /// The total height in rows of the transcript content.
    #[must_use]
    pub fn total_height(&self) -> u16 {
        self.total_height
    }

    /// The scroll offset in rows from the top of the content.
    #[must_use]
    pub fn scroll_offset(&self) -> u16 {
        self.scroll_offset
    }

    /// Sets the scroll offset, clamped to the content.
    pub fn set_scroll_offset(&mut self, offset: u16) {
        let max_offset = self.total_height.saturating_sub(self.viewport_height);
        self.scroll_offset = offset.min(max_offset);
    }

    /// The visible slice of each entry at the current scroll offset, one
    /// slot per entry in [`entry_rects`](Self::entry_rects) order
    /// (`None` where an entry is scrolled fully out of view).
    ///
    /// The rect is relative to the top-left of the viewport.
    /// `text_line_skip` is how many of the entry's own rows are hidden
    /// above the visible window, for use with `Paragraph::scroll`.
    #[must_use]
    pub fn visible(&self) -> Vec<Option<VisibleRect>> {
        let viewport_bottom = self.scroll_offset.saturating_add(self.viewport_height);
        self.rects
            .iter()
            .map(|rect| {
                let top = rect.y;
                let bottom = top.saturating_add(rect.height);
                let visible_top = top.max(self.scroll_offset);
                let visible_bottom = bottom.min(viewport_bottom);
                (visible_top < visible_bottom).then(|| VisibleRect {
                    rect: Rect::new(
                        0,
                        visible_top.saturating_sub(self.scroll_offset),
                        rect.width,
                        visible_bottom.saturating_sub(visible_top),
                    ),
                    text_line_skip: visible_top.saturating_sub(top),
                })
            })
            .collect()
    }
}

/// The visible slice of an entry at the current scroll offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisibleRect {
    /// The visible part of the entry, relative to the viewport.
    pub rect: Rect,
    /// How many of the entry's rows are hidden above the visible window.
    pub text_line_skip: u16,
}

/// The rendered row count of the text at the given width: exactly what a
/// wrapped paragraph would produce.
fn line_count(text: &Text<'_>, width: u16) -> u16 {
    Paragraph::new(text.clone())
        .wrap(Wrap { trim: true })
        .line_count(width.max(1)) as u16
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transcript::Transcript;
    use acp::{Observation, SessionId};

    fn session() -> SessionId {
        SessionId::from("main")
    }

    fn layout_of(transcript: &Transcript, width: u16, height: u16) -> TranscriptLayout {
        TranscriptLayout::new(transcript.entries(), width, height, &Expanded::default())
    }

    #[test]
    fn an_empty_transcript_opens_with_its_seeded_opening_block() {
        let transcript = Transcript::new("programming");

        let layout = layout_of(&transcript, 80, 24);
        // The seeded opening block: 1 blank row + the session
        // placeholder row.
        assert_eq!(layout.total_height(), 2);
    }

    #[test]
    fn the_main_session_adoption_never_shifts_the_entries() {
        let mut transcript = Transcript::new("programming");
        transcript.main_model("qwen");
        transcript.system("the contract");
        let before = layout_of(&transcript, 80, 24).total_height();

        // The adoption fills in the seeded opening block's session id
        // without changing the block's height.
        transcript.open(&session(), "main");

        let after = layout_of(&transcript, 80, 24).total_height();
        assert_eq!(after, before, "the adoption fills in the seeded block");
    }

    #[test]
    fn the_user_entry_carries_separator_icon_and_padding_rows() {
        let mut transcript = Transcript::new("programming");
        transcript.user("hi");

        let layout = layout_of(&transcript, 80, 24);
        // The seeded opening block (2 rows), then 1 separator +
        // 1 icon row + 1 text row + 1 padding row inside the panel +
        // 1 blank row below the panel
        assert_eq!(layout.total_height(), 7);
    }

    #[test]
    fn the_agent_entry_carries_a_padding_row() {
        let mut transcript = Transcript::new("programming");
        transcript.apply(&session(), Observation::AgentChunk("hi".into()));

        let layout = layout_of(&transcript, 80, 24);
        // The adoption's opening block: 1 blank row + 1 session row;
        // then 1 padding row + 1 text row + 1 trailing blank row.
        assert_eq!(layout.total_height(), 5);
    }

    #[test]
    fn the_entries_tile_the_content_space() {
        let mut transcript = Transcript::new("programming");
        transcript.user("hi");
        transcript.apply(&session(), Observation::AgentChunk("hello".into()));

        let layout = layout_of(&transcript, 80, 24);
        let rects = layout.entry_rects();

        assert_eq!(rects[0].y, 0);
        assert_eq!(rects[1].y, rects[0].height);
        assert_eq!(rects[2].y, rects[1].y + rects[1].height);
        assert_eq!(layout.total_height(), rects[2].y + rects[2].height);
    }

    #[test]
    fn a_tool_result_grows_the_entry() {
        let mut transcript = Transcript::new("programming");
        transcript.apply(
            &session(),
            Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Done,
                parameters: None,
            },
        );
        transcript.apply(
            &session(),
            Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: None,
                parameters: None,
                result: Some("a\nb".into()),
            },
        );

        let layout = layout_of(&transcript, 80, 24);
        // The adoption's opening block (2 rows), then 1 tool header row;
        // the tool entry carries no padding row.
        assert_eq!(layout.total_height(), 3);
    }

    #[test]
    fn an_expanded_tool_grows_and_collapsing_shrinks_it_back() {
        let mut transcript = Transcript::new("programming");
        transcript.apply(
            &session(),
            Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Done,
                parameters: Some(r#"{"filePath": "a.txt", "offset": 1, "limit": 10}"#.into()),
            },
        );
        transcript.apply(
            &session(),
            Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: None,
                parameters: None,
                result: Some("a\nb".into()),
            },
        );

        // The tool entry is the second entry (index 1), behind the
        // adoption's opening block.
        let collapsed = layout_of(&transcript, 80, 24);
        let mut expanded = Expanded::default();
        expanded.toggle(1);
        let open = TranscriptLayout::new(transcript.entries(), 80, 24, &expanded);

        assert!(
            open.total_height() > collapsed.total_height(),
            "the expanded input and output add rows"
        );
        expanded.toggle(1);
        assert_eq!(
            TranscriptLayout::new(transcript.entries(), 80, 24, &expanded).total_height(),
            collapsed.total_height(),
            "collapsing shrinks the entry back"
        );
    }

    #[test]
    fn a_system_prompt_entry_stays_collapsed_until_expanded() {
        let mut transcript = Transcript::new("programming");
        transcript.system("line one\nline two\nline three");

        // The system entry sits behind the adoption's opening block,
        // at index 1.
        let collapsed = layout_of(&transcript, 80, 24);
        let mut expanded = Expanded::default();
        expanded.toggle(1);
        let open = TranscriptLayout::new(transcript.entries(), 80, 24, &expanded);

        assert!(
            open.total_height() > collapsed.total_height(),
            "the expanded prompt adds rows"
        );
        expanded.toggle(1);
        assert_eq!(
            TranscriptLayout::new(transcript.entries(), 80, 24, &expanded).total_height(),
            collapsed.total_height(),
            "collapsing shrinks the entry back"
        );
    }

    #[test]
    fn the_scroll_offset_clamps_to_the_content() {
        let mut transcript = Transcript::new("programming");
        for i in 0..30 {
            transcript.apply(&session(), Observation::AgentChunk(format!("line {i}\n")));
        }

        let mut layout = layout_of(&transcript, 80, 24);
        layout.set_scroll_offset(u16::MAX);
        assert_eq!(layout.scroll_offset(), layout.total_height() - 24);
    }

    #[test]
    fn the_visible_rect_clips_entries_at_the_viewport_edges() {
        let mut transcript = Transcript::new("programming");
        transcript.user("hi");
        transcript.apply(
            &session(),
            Observation::AgentChunk("line 0\nline 1\n".into()),
        );

        // opening block: rows 0..2, user entry: rows 2..7, agent entry:
        // rows 7..11
        let mut layout = layout_of(&transcript, 80, 2);
        assert_eq!(layout.total_height(), 11);

        // Scrolled past the user entry: the agent entry shows, top-clipped.
        layout.set_scroll_offset(8);
        let visible = layout.visible();
        assert!(visible[..2].iter().all(|slot| slot.is_none()));
        let agent = visible[2].expect("partially visible");
        assert_eq!(agent.rect, Rect::new(0, 0, 80, 2));
        assert_eq!(agent.text_line_skip, 1);

        // Scrolled to the seam: the user entry shows, bottom-clipped.
        layout.set_scroll_offset(5);
        let visible = layout.visible();
        assert!(visible[0].is_none(), "the opening block is scrolled out");
        let user = visible[1].expect("partially visible");
        assert_eq!(user.rect, Rect::new(0, 0, 80, 2));
        assert_eq!(user.text_line_skip, 3);
        assert_eq!(visible[2], None);
    }
}
