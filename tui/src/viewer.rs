//! The terminal presentation of a chat session.
//!
//! [`run`] takes over the terminal (raw mode, alternate screen), sends the
//! initial prompt as the first turn, renders the transcript live while
//! observations stream in, and lets the user continue the conversation in
//! the prompt area at the bottom. The terminal is restored when the user
//! quits.
//!
//! The viewer does not talk to the session itself: submitted prompts go
//! out over a channel to whatever drives the turns, and each turn reports
//! back as a [`TurnReport`]. When the run ends (for example because the
//! workflow completed), the input locks and only Ctrl+C quits.
//!
//! The transcript is presented in the TUI's visual language: the
//! user's prompts in an accent panel with an icon, the agent's text as
//! markdown, thoughts collapsed to a word count, and tool calls as a
//! short row naming the tool, with the call's identifying detail
//! hanging on a row below and the rest of the input behind a click.
//! The output lives behind the status icon: a click on it opens a
//! popup in the panel language.
//! Every delegated workflow run opens its tab
//! with an opening block — the run's session id and repository; on a
//! reused tab it sits behind a full-width accent rule that separates
//! the runs.
//!
//! ## Tabs
//!
//! One tab per workflow run; the tab bar's titles carry the turn
//! state. A delegated workflow's tab is keyed by its [`RepoPath`] (the
//! repository, relative to the workspace root): when its session
//! closes, the tab stays as a struck-through record that no longer
//! accepts prompts, and the next run of the same workflow in the same
//! repository reopens it — the viewer switches to it, resets its turn
//! state, and the two runs are separated by the new opening block. The
//! main tab is never reused. A run that reports a key whose tab is
//! still open is a protocol violation (the runner should have rejected
//! the second fix at the entry tool); the viewer warns and gives the
//! run its own tab rather than resolving the collision silently.
//!
//! The prompt area mirrors the user panel and locks while a turn is in
//! flight. Permission requests are auto-approved with the yolo policy.

use std::collections::HashMap;
use std::error::Error;
use std::io::{self, Stdout};
use std::time::Duration;

use acp::{AgentEvent, SessionId, StopKind, ToolKind, TurnOutcome, yolo_permission};
use log_buffer::LogBuffer;
use paths::Directory;
use ratatui::backend::CrosstermBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::cursor::SetCursorStyle;
use ratatui::crossterm::event::{
    self, DisableMouseCapture, EnableMouseCapture, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::crossterm::execute;
use ratatui::crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::Color;
use ratatui::{Frame, Terminal};
use ratatui_textarea::TextArea;
use tokio::sync::mpsc;
use tokio::task;
use unicode_width::UnicodeWidthStr;

use super::layout::{Expanded, TranscriptLayout};
use super::markdown;
use super::question::{PendingQuestion, QuestionKey};
use super::render;
use super::transcript::{Entry, StartedTab, Status, Transcript};
use super::widgets::agent_entry::AgentEntry;
use super::widgets::confetti::Confetti;
use super::widgets::plain_entry::PlainEntry;
use super::widgets::popup::PopupPanel;
use super::widgets::prompt::{self, Prompt};
use super::widgets::question_bar::QuestionBar;
use super::widgets::tab_bar::{TabBar, TabTitle};
use super::widgets::theme::SELECT_BG;
use super::widgets::user_panel::UserPanel;
use crate::clipboard::{ClipboardWriter, Osc52Writer};
use crate::repo::RepoPath;
use crate::selection::{self, DocPos, EntryGeometry, RenderedLines, Selection};

/// The icon in front of the user's prompts.
const USER_ICON: &str = nerdicons_rs::fa::RSUSER;
/// The icon in front of a prompt a workflow sent automatically.
const AUTO_ICON: &str = nerdicons_rs::fa::RSWAND_SPARKLES;

/// Rows the view moves per PageUp/PageDown press.
const SCROLL_STEP: u16 = 10;
/// Rows the view moves per mouse wheel notch.
const MOUSE_WHEEL_STEP: u16 = 1;
/// Milliseconds per frame of the confetti animation.
const CONFETTI_TICK_MS: u64 = 50;

/// What the runner reports back to the viewer.
#[derive(Debug)]
pub enum TurnReport {
    /// A workflow session opened its tab; the viewer switches to it.
    Started {
        /// The session behind the tab.
        session: SessionId,
        /// The workflow's name, the tab's title.
        workflow: String,
        /// The directory the workflow runs in, relative to the
        /// workspace root, when it is a delegated workflow. A closed
        /// tab of the same workflow in the same directory is reused
        /// for the new run.
        repo: Option<RepoPath>,
        /// The model the agent reported for the session, if any; the
        /// run's opening block shows it.
        model: Option<String>,
        /// The initial prompt the workflow sent to the session.
        prompt: String,
        /// The system prompt the session was opened with, recorded as
        /// its own entry above the initial prompt — also when the agent
        /// lacked the `systemPrompt` capability and the contract
        /// traveled inside the initial prompt instead.
        system_prompt: Option<String>,
    },
    /// A session's turn has ended with its outcome or a failure message.
    Finished {
        /// The session whose turn ended.
        session: SessionId,
        /// The turn's outcome, or a failure message.
        result: Result<TurnOutcome, String>,
    },
    /// A delegated workflow's session has been closed; its tab no
    /// longer accepts prompts.
    Closed {
        /// The closed session.
        session: SessionId,
    },
    /// A workflow's entry call gave up without its task — a blocking
    /// client's tool-call timeout, most commonly — and the runner
    /// stopped the workflow: the session stays alive and awaits the
    /// resume the next entry call brings. The text is a notice on the
    /// workflow's tab.
    Notice {
        /// The workflow session the notice names.
        session: SessionId,
        /// The notice's text.
        text: String,
    },
    /// The run has ended (for example the workflow completed); the input
    /// is locked and the text is a notice for the main tab.
    Ended(String),
}

/// The channel ends the viewer runs on.
pub struct ViewerChannels {
    /// The user's prompts go to whatever drives the turns.
    pub prompts: mpsc::Sender<(Option<SessionId>, String)>,
    /// The turns' reports arrive here.
    pub reports: mpsc::Receiver<TurnReport>,
    /// The agent's events.
    pub events: mpsc::Receiver<AgentEvent>,
    /// The session ids whose running turns the user wants stopped.
    pub interrupts: mpsc::Sender<SessionId>,
}

/// Presents a chat session live in the terminal.
///
/// The transcript starts with the `system_prompt` as the main tab's
/// first entry — the contract the session was opened with — followed by
/// the initial `prompt`, which is sent as the first turn; with an empty
/// `prompt` the viewer opens with an empty prompt area. The main tab
/// gains its opening block — session, model, workspace — when the main
/// session adopts it. `workflow` names the workflow driving the turns,
/// shown as the first tab. The viewer exits when the user types `:q` /
/// `:quit` or presses Ctrl+C.
pub async fn run(
    workflow: impl Into<String>,
    workspace: Option<Directory>,
    model: Option<String>,
    system_prompt: impl Into<String>,
    prompt: impl Into<String>,
    channels: ViewerChannels,
    logs: LogBuffer,
) -> Result<(), Box<dyn Error>> {
    let mut terminal = setup_terminal()?;
    let term_events = spawn_terminal_events();
    let mut state = State::new(workflow, workspace, model, logs);
    let system_prompt = system_prompt.into();
    if !system_prompt.trim().is_empty() {
        state.transcript.system(system_prompt);
    }

    let result = run_app(
        &mut terminal,
        &mut state,
        channels,
        term_events,
        prompt.into(),
    )
    .await;
    restore_terminal(&mut terminal)?;
    result
}

/// What the viewer shows and how it reacts to keys.
struct State {
    /// The transcript of the conversation so far, one tab per session.
    transcript: Transcript,
    /// The user's prompt input, one per tab, indexed like the
    /// transcript's tabs.
    prompts: Vec<TextArea<'static>>,
    /// The scroll state of each tab's view, indexed like the transcript's
    /// tabs.
    scrolls: Vec<Scroll>,
    /// Which tab has a turn in flight, indexed like the transcript's
    /// tabs.
    acting: Vec<bool>,
    /// Which tab's last turn ended abnormally (cancelled, refused,
    /// limits reached, or the prompt failed), indexed like the
    /// transcript's tabs.
    stopped: Vec<bool>,
    /// The run has ended (for example the workflow completed); the input
    /// is locked and only Ctrl+C quits.
    ended: bool,
    /// Set when the user asks to quit.
    quit: bool,
    /// The running confetti celebration, if any.
    confetti: Option<Confetti>,
    /// The in-memory log lines, shown in a popup on demand.
    logs: LogBuffer,
    /// The log popup is open.
    log_popup: bool,
    /// Rows the log popup is scrolled from its top.
    log_popup_scroll: u16,
    /// The tool output popup is open, showing the output of the entry
    /// at (tab, entry index).
    output_popup: Option<(usize, usize)>,
    /// Rows the output popup is scrolled from its top.
    output_popup_scroll: u16,
    /// The tab bar's screen area, noted by the last draw so a mouse
    /// click can be mapped onto a tab.
    tab_area: Option<Rect>,
    /// The transcript's top screen row and last drawn layout, noted by
    /// the last draw so a mouse click can be mapped onto an entry.
    hit: Option<(u16, TranscriptLayout)>,
    /// Which tool and system prompt entries stand expanded, one set per
    /// tab, indexed like the transcript's tabs.
    expanded: Vec<Expanded>,
    /// The agent's questions waiting for the user's answer, by the
    /// session that asked.
    questions: HashMap<SessionId, PendingQuestion>,
    /// The active text selection over the shown tab's transcript, if
    /// any. Cleared whenever the shown tab changes or a new press
    /// begins.
    selection: Option<Selection>,
    /// The screen position of the left-button press the current drag
    /// started from, if any.
    drag_press: Option<(u16, u16)>,
    /// The document position the current drag started from, if the
    /// press landed on transcript text.
    drag_anchor: Option<DocPos>,
    /// Where the log popup's body text sat the last time it was drawn,
    /// and the grapheme lines it showed: the mapping a selection over
    /// the popup reads its positions from.
    log_popup_hit: Option<LogPopupHit>,
}

/// The log popup's body text geometry and rendered lines.
#[derive(Debug, Clone)]
struct LogPopupHit {
    /// The rect the body's text renders into on screen.
    area: Rect,
    /// The body's rendered lines, one list of graphemes per line, as
    /// the screen shows them.
    lines: selection::RenderedLines,
}

/// The scroll state of a tab's view onto its transcript.
///
/// The view is a window onto the session's transcript buffer: `offset`
/// is the absolute row the window's top sits at in the buffer, so the
/// window stays pinned while the buffer keeps growing. `follow` marks
/// the window glued to the bottom of the buffer — the default until the
/// user scrolls up.
#[derive(Debug, Clone, Copy)]
struct Scroll {
    /// The buffer row at the top of the view.
    offset: u16,
    /// The view sticks to the bottom of the buffer.
    follow: bool,
}

impl Default for Scroll {
    fn default() -> Self {
        Self {
            offset: 0,
            follow: true,
        }
    }
}

/// What a key press asks the event loop to do.
enum KeyOutcome {
    /// Nothing to do.
    Stay,
    /// Send the text as the next turn of the shown tab's session.
    Submit(SessionId, String),
    /// Interrupt the running turn of the shown tab.
    Interrupt,
    /// Quit the viewer.
    Quit,
}

impl State {
    fn new(
        workflow: impl Into<String>,
        workspace: Option<Directory>,
        model: Option<String>,
        logs: LogBuffer,
    ) -> Self {
        let workflow = workflow.into();
        let mut transcript = Transcript::new(workflow);
        if let Some(workspace) = workspace {
            transcript.main_workspace(workspace);
        }
        if let Some(model) = model {
            transcript.main_model(model);
        }
        Self {
            transcript,
            prompts: vec![prompt::new_prompt_textarea()],
            scrolls: vec![Scroll::default()],
            acting: vec![false],
            stopped: vec![false],
            ended: false,
            quit: false,
            confetti: None,
            logs,
            log_popup: false,
            log_popup_scroll: 0,
            output_popup: None,
            output_popup_scroll: 0,
            tab_area: None,
            hit: None,
            expanded: vec![Expanded::default()],
            questions: HashMap::new(),
            selection: None,
            drag_press: None,
            drag_anchor: None,
            log_popup_hit: None,
        }
    }

    /// Whether any tab has a turn in flight; used by the tests to
    /// assert the per-tab acting state.
    #[cfg(test)]
    fn acting(&self) -> bool {
        self.acting.iter().any(|acting| *acting)
    }

    /// Whether the shown tab's turn is in flight.
    fn shown_is_acting(&self) -> bool {
        self.acting[self.transcript.active()]
    }

    /// Whether the terminal cursor must be hidden: it only belongs to
    /// the prompt input, and a locked prompt (the shown tab's turn in
    /// flight, or its session has closed) has none. A free-text answer
    /// keeps the cursor: the user types it into the answer bar's
    /// input.
    fn hide_cursor(&self) -> bool {
        let active = self.transcript.active();
        if self
            .questions
            .get(self.transcript.active_session())
            .is_some_and(|question| question.is_free_text())
        {
            return false;
        }
        self.shown_is_acting() || self.transcript.closed(active)
    }

    /// Makes sure the transcript's tabs and the viewer's per-tab state
    /// agree, returning the session's tab index.
    fn ensure_tab(&mut self, session: &SessionId) -> usize {
        match self.transcript.tab_of(session) {
            Some(index) => index,
            None => {
                self.transcript.open(session, "session");
                self.scrolls.push(Scroll::default());
                self.acting.push(false);
                self.stopped.push(false);
                self.prompts.push(prompt::new_prompt_textarea());
                self.expanded.push(Expanded::default());
                self.transcript.tab_count().saturating_sub(1)
            }
        }
    }

    /// Pushes the per-tab state of a freshly opened tab.
    fn push_tab_state(&mut self) {
        self.scrolls.push(Scroll::default());
        self.acting.push(false);
        self.stopped.push(false);
        self.prompts.push(prompt::new_prompt_textarea());
        self.expanded.push(Expanded::default());
    }

    fn handle_key(&mut self, key: KeyEvent) -> KeyOutcome {
        // The output popup swallows every key while it is open; Esc
        // closes it, the scroll keys scroll it.
        if self.output_popup.is_some() {
            return match key.code {
                KeyCode::Esc => {
                    self.output_popup = None;
                    self.output_popup_scroll = 0;
                    KeyOutcome::Stay
                }
                KeyCode::Up => {
                    self.output_popup_scroll = self.output_popup_scroll.saturating_sub(1);
                    KeyOutcome::Stay
                }
                KeyCode::Down => {
                    self.output_popup_scroll = self.output_popup_scroll.saturating_add(1);
                    KeyOutcome::Stay
                }
                KeyCode::PageUp => {
                    self.output_popup_scroll = self.output_popup_scroll.saturating_sub(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                KeyCode::PageDown => {
                    self.output_popup_scroll = self.output_popup_scroll.saturating_add(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                _ => KeyOutcome::Stay,
            };
        }
        // The log popup swallows every key while it is open; Ctrl+L
        // toggles it even while a turn is in flight — errors surface
        // exactly then.
        if self.log_popup {
            return match key.code {
                KeyCode::Esc => {
                    self.log_popup = false;
                    self.log_popup_scroll = 0;
                    self.selection = None;
                    KeyOutcome::Stay
                }
                KeyCode::Char('l') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.log_popup = false;
                    self.log_popup_scroll = 0;
                    self.selection = None;
                    KeyOutcome::Stay
                }
                KeyCode::Up => {
                    self.log_popup_scroll = self.log_popup_scroll.saturating_sub(1);
                    KeyOutcome::Stay
                }
                KeyCode::Down => {
                    self.log_popup_scroll = self.log_popup_scroll.saturating_add(1);
                    KeyOutcome::Stay
                }
                KeyCode::PageUp => {
                    self.log_popup_scroll = self.log_popup_scroll.saturating_sub(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                KeyCode::PageDown => {
                    self.log_popup_scroll = self.log_popup_scroll.saturating_add(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                _ => KeyOutcome::Stay,
            };
        }
        if matches!(
            key.code,
            KeyCode::Char('l') if key.modifiers.contains(KeyModifiers::CONTROL)
        ) {
            self.log_popup = true;
            self.log_popup_scroll = 0;
            self.selection = None;
            return KeyOutcome::Stay;
        }
        // The tabs cycle even while a turn is in flight: watching the
        // other workflow must stay possible.
        let count = self.transcript.tab_count();
        let active = self.transcript.active();
        if count > 1 {
            match key.code {
                KeyCode::Tab if key.modifiers.contains(KeyModifiers::SHIFT) => {
                    self.transcript.activate_index(
                        (active.saturating_add(count).saturating_sub(1)).rem_euclid(count),
                    );
                    self.selection = None;
                    return KeyOutcome::Stay;
                }
                KeyCode::Tab => {
                    self.transcript
                        .activate_index(active.saturating_add(1).rem_euclid(count));
                    self.selection = None;
                    return KeyOutcome::Stay;
                }
                _ => {}
            }
        }
        // The shown tab's pending question takes the keys first: the
        // turn it belongs to is blocked until the user answers. The
        // viewer's own keys stay the viewer's: Ctrl+C quits, the
        // PageUp/PageDown keys scroll, Tab has already cycled the tabs.
        let active_session = self.transcript.active_session().clone();
        if self.questions.contains_key(&active_session) {
            return match key.code {
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    KeyOutcome::Quit
                }
                KeyCode::PageUp => {
                    self.scroll_up(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                KeyCode::PageDown => {
                    self.scroll_down(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                _ => {
                    let active = self.transcript.active();
                    // The quit command works even while a typed answer
                    // is open: an answer of ":q" must not travel to
                    // the agent.
                    let typed = self.prompts[active].lines().join("\n");
                    if key.code == KeyCode::Enter && matches!(typed.trim(), ":q" | ":quit") {
                        return KeyOutcome::Quit;
                    }
                    let mut question = self
                        .questions
                        .remove(&active_session)
                        .expect("checked above");
                    match question.handle(key, &mut self.prompts[active]) {
                        QuestionKey::Pending | QuestionKey::StepAnswered(_) => {
                            self.questions.insert(active_session, question);
                        }
                        QuestionKey::Answered(_) | QuestionKey::Declined => {
                            // The question was UI state, not chat
                            // content: the answer travels to the agent,
                            // and the highlighted call returns to its
                            // own color.
                            if let Some(id) = question.tool_call_id() {
                                self.transcript
                                    .highlight_tool_call(&active_session, id, false);
                            }
                            self.scrolls[active] = Scroll::default();
                        }
                    }
                    KeyOutcome::Stay
                }
            };
        }
        // While the shown tab's turn is in flight, the run has ended,
        // or the shown tab's session has closed, the shown tab's input
        // is locked; the interrupt and Ctrl+C get through. Other tabs
        // stay promptable: a cancelled fix must be intervenable while
        // the main conversation keeps running.
        let shown_is_acting = self.shown_is_acting();
        if shown_is_acting || self.ended || self.transcript.closed(active) {
            return match key.code {
                // No overlay is open here: Esc interrupts the shown
                // tab's turn. Without a turn in flight it does nothing.
                KeyCode::Esc if shown_is_acting => KeyOutcome::Interrupt,
                // Scrolling stays possible while the transcript streams.
                KeyCode::PageUp => {
                    self.scroll_up(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                KeyCode::PageDown => {
                    self.scroll_down(SCROLL_STEP);
                    KeyOutcome::Stay
                }
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    KeyOutcome::Quit
                }
                _ => KeyOutcome::Stay,
            };
        }

        match key.code {
            KeyCode::Enter => self.submit(),
            KeyCode::PageUp => {
                self.scroll_up(SCROLL_STEP);
                KeyOutcome::Stay
            }
            KeyCode::PageDown => {
                self.scroll_down(SCROLL_STEP);
                KeyOutcome::Stay
            }
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => KeyOutcome::Quit,
            _ => {
                let active = self.transcript.active();
                self.prompts[active].input(key);
                KeyOutcome::Stay
            }
        }
    }

    /// Scrolls the active tab's view up into the buffer, leaving
    /// follow mode.
    fn scroll_up(&mut self, rows: u16) {
        let scroll = &mut self.scrolls[self.transcript.active()];
        scroll.offset = scroll.offset.saturating_sub(rows);
        scroll.follow = false;
    }

    /// Scrolls the active tab's view down towards the buffer's bottom;
    /// follow mode returns once the bottom is reached again.
    fn scroll_down(&mut self, rows: u16) {
        let scroll = &mut self.scrolls[self.transcript.active()];
        scroll.offset = scroll.offset.saturating_add(rows);
    }

    /// Clamps the active tab's scroll offset to the buffer and re-engages
    /// follow mode once the window has scrolled back to the bottom.
    fn settle_scroll(&mut self, max_offset: u16) {
        let scroll = &mut self.scrolls[self.transcript.active()];
        if scroll.follow || scroll.offset >= max_offset {
            scroll.offset = max_offset;
            scroll.follow = true;
        }
    }

    /// Sends the active tab's input as its next turn, or handles a command.
    fn submit(&mut self) -> KeyOutcome {
        let active = self.transcript.active();
        let text = self.prompts[active].lines().join("\n").trim().to_owned();
        if text.is_empty() {
            return KeyOutcome::Stay;
        }
        if matches!(text.as_str(), ":q" | ":quit") {
            return KeyOutcome::Quit;
        }
        self.transcript.user(text.clone());
        // The prompt stays on, and drives, the shown tab's session.
        let session = self.transcript.active_session().clone();
        self.acting[active] = true;
        self.stopped[active] = false;
        self.scrolls[active] = Scroll::default();
        self.prompts[active].clear();
        KeyOutcome::Submit(session, text)
    }

    /// Applies a mouse event to the view's state: a press on the tab
    /// bar switches tabs, a drag over the transcript selects its text,
    /// and a release copies a drag's selection to the clipboard — a
    /// release that stayed a click opens a tool entry's output popup
    /// or toggles a tool or system prompt entry's expansion, as a
    /// click did before. The wheel scrolls.
    ///
    /// Returns the text a finished drag copied, if any; the caller
    /// writes it out as the OSC 52 clipboard sequence.
    fn handle_mouse(&mut self, mouse: MouseEvent) -> Option<String> {
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if self.log_popup {
                    self.begin_log_drag(mouse.column, mouse.row);
                } else if self.output_popup.is_none() {
                    self.activate_tab_at(mouse.column, mouse.row);
                    self.begin_drag(mouse.column, mouse.row);
                }
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                if self.log_popup {
                    self.extend_log_drag(mouse.column, mouse.row);
                } else if self.output_popup.is_none() {
                    self.extend_drag(mouse.column, mouse.row);
                }
            }
            MouseEventKind::Up(MouseButton::Left) => {
                let press = self.drag_press.take()?;
                if self.output_popup.is_some() {
                    return None;
                }
                if self.log_popup {
                    if selection::is_click(press, (mouse.column, mouse.row)) {
                        // A click selects nothing: the popup's body has
                        // no click actions of its own.
                        self.selection = None;
                        return None;
                    }
                    return self.copy_selection();
                }
                if selection::is_click(press, (mouse.column, mouse.row)) {
                    self.click_on_transcript(mouse.column, mouse.row);
                } else {
                    return self.copy_selection();
                }
            }
            MouseEventKind::ScrollUp if self.output_popup.is_some() => {
                self.output_popup_scroll =
                    self.output_popup_scroll.saturating_sub(MOUSE_WHEEL_STEP);
            }
            MouseEventKind::ScrollDown if self.output_popup.is_some() => {
                self.output_popup_scroll =
                    self.output_popup_scroll.saturating_add(MOUSE_WHEEL_STEP);
            }
            MouseEventKind::ScrollUp if self.log_popup => {
                self.log_popup_scroll = self.log_popup_scroll.saturating_sub(MOUSE_WHEEL_STEP);
            }
            MouseEventKind::ScrollDown if self.log_popup => {
                self.log_popup_scroll = self.log_popup_scroll.saturating_add(MOUSE_WHEEL_STEP);
            }
            MouseEventKind::ScrollUp => self.scroll_up(MOUSE_WHEEL_STEP),
            MouseEventKind::ScrollDown => self.scroll_down(MOUSE_WHEEL_STEP),
            _ => {}
        }
        None
    }

    /// Starts a drag at a left-button press: the press's position
    /// becomes the anchor, and any earlier selection is dropped — a
    /// fresh press always starts fresh.
    fn begin_drag(&mut self, column: u16, row: u16) {
        self.drag_press = Some((column, row));
        self.selection = None;
        self.drag_anchor = self.map_screen_to_pos(column, row).map(|(pos, _)| pos);
    }

    /// Extends the drag's selection to the cursor's current position.
    /// A press that landed outside the transcript text drags nothing.
    fn extend_drag(&mut self, column: u16, row: u16) {
        let Some(anchor) = self.drag_anchor else {
            return;
        };
        if let Some((pos, _)) = self.map_screen_to_pos(column, row) {
            self.selection = Some(Selection::new(anchor, pos));
        }
    }

    /// Starts a drag at a left-button press inside the log popup: the
    /// press's position becomes the anchor, and any earlier selection
    /// is dropped — a fresh press always starts fresh.
    fn begin_log_drag(&mut self, column: u16, row: u16) {
        self.drag_press = Some((column, row));
        self.selection = None;
        self.drag_anchor = self.map_screen_to_log_pos(column, row);
    }

    /// Extends the log popup's drag selection to the cursor's current
    /// position. A press that landed outside the popup's text drags
    /// nothing.
    fn extend_log_drag(&mut self, column: u16, row: u16) {
        let Some(anchor) = self.drag_anchor else {
            return;
        };
        if let Some(pos) = self.map_screen_to_log_pos(column, row) {
            self.selection = Some(Selection::new(anchor, pos));
        }
    }

    /// Copies the log popup's active selection's text, extracting it
    /// from the popup's rendered lines as they are shown right now.
    fn copy_log_selection(&self) -> Option<String> {
        let sel = self.selection?;
        if sel.is_empty() {
            return None;
        }
        let hit = self.log_popup_hit.as_ref()?;
        let text = selection::extract(
            std::slice::from_ref(&hit.lines),
            &Selection::new(
                DocPos {
                    entry: 0,
                    ..sel.start
                },
                DocPos {
                    entry: 0,
                    ..sel.end
                },
            ),
        );
        (!text.is_empty()).then_some(text)
    }

    /// Maps a screen position onto the log popup's body text: the
    /// document position of the grapheme the position names. `None`
    /// where the position is outside the popup's text.
    fn map_screen_to_log_pos(&self, column: u16, row: u16) -> Option<DocPos> {
        let hit = self.log_popup_hit.as_ref()?;
        if column < hit.area.x || row < hit.area.y {
            return None;
        }
        let line = row.saturating_sub(hit.area.y) as usize;
        let line = line.min(hit.lines.len().saturating_sub(1));
        let target_col = column.saturating_sub(hit.area.x) as usize;
        let col = selection::snap_column(&hit.lines[line], target_col);
        Some(DocPos {
            entry: 0,
            line,
            col,
        })
    }

    /// Paints the active selection's highlight over the log popup's
    /// body text: the selected grapheme range of every visible line,
    /// wide graphemes kept whole. Painted over the drawn popup, so the
    /// panel's look stays.
    fn paint_log_selection(&self, buf: &mut Buffer, hit: &LogPopupHit) {
        let Some(sel) = self.selection.filter(|sel| !sel.is_empty()) else {
            return;
        };
        let viewport_bottom = self.log_popup_scroll.saturating_add(hit.area.height);
        for (line_index, line) in hit.lines.iter().enumerate() {
            let Some((a, b)) = sel.line_range(0, line_index) else {
                continue;
            };
            let a = a.min(line.len());
            let b = b.min(line.len());
            if a >= b || line.is_empty() {
                continue;
            }
            // A line the selection runs through highlights to the
            // row's end; the selection's last line stops at its last
            // selected grapheme.
            let start_x = hit
                .area
                .x
                .saturating_add(prefix_width(line, a).min(hit.area.width));
            let end_x = if b == line.len() {
                hit.area.x.saturating_add(hit.area.width)
            } else {
                hit.area
                    .x
                    .saturating_add(prefix_width(line, b).min(hit.area.width))
            };
            let content_row = u16::try_from(line_index).unwrap_or(u16::MAX);
            if content_row < self.log_popup_scroll || content_row >= viewport_bottom {
                continue;
            }
            let y = hit
                .area
                .y
                .saturating_add(content_row.saturating_sub(self.log_popup_scroll));
            for x in start_x..end_x {
                if let Some(cell) = buf.cell_mut((x, y)) {
                    cell.set_bg(SELECT_BG);
                }
            }
        }
    }

    /// Copies the active selection's text, extracting it from the
    /// entries it spans as they are rendered right now — or, while the
    /// log popup is open, from the popup's body text.
    fn copy_selection(&mut self) -> Option<String> {
        if self.log_popup {
            return self.copy_log_selection();
        }
        let sel = self.selection?;
        if sel.is_empty() {
            return None;
        }
        let active = self.transcript.active();
        let width = self
            .hit
            .as_ref()?
            .1
            .entry_rects()
            .first()
            .map(|rect| rect.width)?;
        let mut lines: Vec<RenderedLines> = Vec::new();
        for index in sel.start.entry..=sel.end.entry {
            let entry = self.transcript.entries().get(index)?;
            let (text, geom, wrap) = entry_render(entry, index, &self.expanded[active], width);
            lines.push(selection::render_graphemes(&text, geom.text_width, wrap));
        }
        // The slice carries only the selected entries: the selection is
        // re-indexed onto it and clamped to what was actually rendered.
        let shifted = Selection::new(
            DocPos {
                entry: 0,
                ..sel.start
            },
            DocPos {
                entry: lines.len().saturating_sub(1),
                ..sel.end
            },
        );
        let start = selection::clamp(shifted.start, &lines)?;
        let end = selection::clamp(shifted.end, &lines)?;
        let text = selection::extract(&lines, &Selection::new(start, end));
        (!text.is_empty()).then_some(text)
    }

    /// Maps a screen position onto the transcript: the document
    /// position of the grapheme the position names, plus the rendered
    /// grapheme lines of the entry it landed on. `None` where the
    /// position is outside the transcript or off any entry's text.
    fn map_screen_to_pos(&self, column: u16, row: u16) -> Option<(DocPos, RenderedLines)> {
        let (top, layout) = self.hit.as_ref()?;
        if row < *top {
            return None;
        }
        let width = layout.entry_rects().first().map(|rect| rect.width)?;
        let content_row = layout
            .scroll_offset()
            .saturating_add(row.saturating_sub(*top));
        let (index, rect) = layout
            .entry_rects()
            .iter()
            .enumerate()
            .find(|(_, rect)| {
                content_row >= rect.y && content_row < rect.y.saturating_add(rect.height)
            })
            .map(|(index, rect)| (index, *rect))?;
        let entry = self.transcript.entries().get(index)?;
        let (text, geom, wrap) = entry_render(
            entry,
            index,
            &self.expanded[self.transcript.active()],
            width,
        );
        let lines = selection::render_graphemes(&text, geom.text_width, wrap);
        let row_in_entry = content_row.saturating_sub(rect.y);
        let (line, col) = selection::map_click(row_in_entry, column, &geom, &lines)?;
        Some((
            DocPos {
                entry: index,
                line,
                col,
            },
            lines,
        ))
    }

    /// Paints the active selection's highlight over the transcript:
    /// the selected grapheme range of every selected entry's visible
    /// line, wide graphemes kept whole. Painted over the drawn
    /// entries, so the panel and markdown styles stay.
    fn paint_selection(
        &self,
        buf: &mut Buffer,
        layout: &TranscriptLayout,
        viewport: Rect,
        scroll: u16,
    ) {
        let Some(sel) = self.selection.filter(|sel| !sel.is_empty()) else {
            return;
        };
        let active = self.transcript.active();
        let viewport_bottom = scroll.saturating_add(viewport.height);
        for index in sel.start.entry..=sel.end.entry {
            let Some(rect) = layout.entry_rects().get(index) else {
                continue;
            };
            let Some(entry) = self.transcript.entries().get(index) else {
                continue;
            };
            let (text, geom, wrap) =
                entry_render(entry, index, &self.expanded[active], viewport.width);
            let lines = selection::render_graphemes(&text, geom.text_width, wrap);
            for (line_index, line) in lines.iter().enumerate() {
                let Some((a, b)) = sel.line_range(index, line_index) else {
                    continue;
                };
                let a = a.min(line.len());
                let b = b.min(line.len());
                if a >= b || line.is_empty() {
                    continue;
                }
                // A line the selection runs through highlights to the
                // row's end; the selection's last line stops at its
                // last selected grapheme.
                let start_x = geom.text_left.saturating_add(prefix_width(line, a));
                let end_x = if b == line.len() {
                    viewport.width
                } else {
                    geom.text_left.saturating_add(prefix_width(line, b))
                };
                let content_row = rect
                    .y
                    .saturating_add(geom.text_top)
                    .saturating_add(u16::try_from(line_index).unwrap_or(u16::MAX));
                if content_row < scroll || content_row >= viewport_bottom {
                    continue;
                }
                let y = viewport
                    .y
                    .saturating_add(content_row.saturating_sub(scroll));
                for x in start_x..end_x {
                    if let Some(cell) = buf.cell_mut((viewport.x.saturating_add(x), y)) {
                        cell.set_bg(SELECT_BG);
                    }
                }
            }
        }
    }

    /// Handles a click inside the transcript area: on a tool entry's
    /// status icon it opens the output popup, on a tool or system
    /// prompt entry it toggles the entry's expansion, elsewhere it does
    /// nothing.
    ///
    /// The click's row maps onto the transcript's content through the
    /// last drawn layout: the row below the transcript's top, plus the
    /// scroll offset, is the content row; the entry whose rect contains
    /// it is the target. A click on the tab bar's row maps to no entry.
    fn click_on_transcript(&mut self, column: u16, row: u16) {
        let Some((top, layout)) = self.hit.as_ref() else {
            return;
        };
        if row < *top {
            return;
        }
        let content_row = layout
            .scroll_offset()
            .saturating_add(row.saturating_sub(*top));
        let target = layout
            .entry_rects()
            .iter()
            .enumerate()
            .find(|(_, rect)| {
                content_row >= rect.y && content_row < rect.y.saturating_add(rect.height)
            })
            .map(|(index, rect)| (index, *rect));
        let Some((index, rect)) = target else {
            return;
        };
        let Some(entry) = self.transcript.entries().get(index) else {
            return;
        };
        match entry {
            Entry::Tool {
                kind,
                title,
                status,
                parameters,
                result,
                ..
            } => {
                let expanded = self.expanded[self.transcript.active()].contains(index);
                if self.click_hits_status_icon(
                    column,
                    content_row.saturating_sub(rect.y),
                    *kind,
                    title,
                    *status,
                    parameters.as_deref(),
                    result.as_deref(),
                    expanded,
                    rect.width,
                ) {
                    self.output_popup = Some((self.transcript.active(), index));
                    self.output_popup_scroll = 0;
                    return;
                }
                if parameters.is_some() {
                    let active = self.transcript.active();
                    self.expanded[active].toggle(index);
                }
            }
            Entry::System(_) => {
                let active = self.transcript.active();
                self.expanded[active].toggle(index);
            }
            _ => {}
        }
    }

    /// Whether a click at `column` on the entry's rendered row at
    /// `row_in_entry` landed on the status icon: the header's last
    /// glyph, on the row that ends with it.
    #[expect(
        clippy::too_many_arguments,
        reason = "the click carries the render inputs of the entry it landed on"
    )]
    fn click_hits_status_icon(
        &self,
        column: u16,
        row_in_entry: u16,
        kind: ToolKind,
        title: &str,
        status: Status,
        parameters: Option<&str>,
        result: Option<&str>,
        expanded: bool,
        width: u16,
    ) -> bool {
        let rendered = render::tool_text(
            kind, title, status, parameters, result, expanded, false, width,
        );
        let Some(line) = rendered.iter().nth(row_in_entry as usize) else {
            return false;
        };
        let text: String = line.iter().map(|span| span.content.as_ref()).collect();
        column == u16::try_from(text.width().saturating_sub(1)).unwrap_or(u16::MAX)
            && text.ends_with(['◌', '⧖', '✓', '✗'])
    }

    /// The tab titles in tab order, with each tab's turn state.
    fn tab_titles(&self) -> Vec<TabTitle> {
        let active_turn_states = |index: usize| {
            if self.acting.get(index).copied().unwrap_or(false) {
                Color::Yellow
            } else if self.stopped.get(index).copied().unwrap_or(false) {
                Color::Red
            } else {
                Color::Green
            }
        };
        self.transcript
            .tab_names()
            .iter()
            .enumerate()
            .map(|(index, name)| TabTitle {
                name: (*name).to_owned(),
                dot: active_turn_states(index),
                closed: self.transcript.closed(index),
            })
            .collect()
    }

    /// Activates the tab whose title sits at `column` on the tab bar's
    /// row, using the tab bar widget's own hit test.
    fn activate_tab_at(&mut self, column: u16, row: u16) {
        let Some(area) = self.tab_area else {
            return;
        };
        if let Some(index) = TabBar::hit_test(&self.tab_titles(), area, column, row) {
            self.transcript.activate_index(index);
            self.selection = None;
        }
    }

    /// Applies a runtime event to the view's state.
    fn apply_event(&mut self, event: AgentEvent) {
        match event {
            AgentEvent::Observation {
                session,
                observation,
            } => {
                self.ensure_tab(&session);
                self.transcript.apply(&session, observation);
            }
            AgentEvent::PermissionRequested { request, reply, .. } => {
                let _ = reply.send(yolo_permission(&request.options));
            }
            AgentEvent::QuestionRequested {
                session,
                request,
                reply,
            } => {
                let index = self.ensure_tab(&session);
                // The raw request lands in the log: an unsupported
                // shape is diagnosable without a wire tap.
                match serde_json::to_string(&request) {
                    Ok(question) => {
                        tracing::debug!(session = %session.0, %question, "elicitation request");
                    }
                    Err(error) => {
                        tracing::debug!(session = %session.0, %error, "elicitation request")
                    }
                }
                match PendingQuestion::from_request(request, reply) {
                    Ok(question) => {
                        // The call the question belongs to carries the
                        // question color while the question waits.
                        if let Some(id) = question.tool_call_id() {
                            self.transcript.highlight_tool_call(&session, id, true);
                        }
                        if question.is_free_text() {
                            // A leftover prompt text would end up in the
                            // answer: the answer starts empty.
                            self.prompts[index] = prompt::new_prompt_textarea();
                        }
                        self.questions.insert(session.clone(), question);
                    }
                    Err(unsupported) => {
                        // The viewer cannot answer this question's
                        // shape: it declines it right away, so the
                        // agent's turn ends. The unsupported shapes are
                        // named in the notice.
                        self.transcript.notice_on(
                            &session,
                            format!(
                                "The question's form is not supported yet ({}); it was declined.",
                                unsupported.detail()
                            ),
                        );
                        unsupported.decline();
                    }
                }
                self.transcript.activate(&session);
                self.selection = None;
                self.scrolls[index] = Scroll::default();
            }
            AgentEvent::Confetti => self.confetti = Some(Confetti::new()),
        }
    }

    /// Applies a turn report to the view's state.
    fn apply_report(&mut self, report: TurnReport) {
        match report {
            TurnReport::Started {
                session,
                workflow,
                repo,
                model,
                prompt,
                system_prompt,
            } => {
                let started = self.transcript.start(&session, &workflow, repo, model);
                if !matches!(started, StartedTab::Reused(_)) {
                    self.push_tab_state();
                }
                let index = match started {
                    StartedTab::Reused(index) | StartedTab::Fresh(index) => index,
                    StartedTab::Collided(index) => {
                        // The runner should have rejected a second fix
                        // for one repository at the entry tool.
                        tracing::warn!(
                            workflow,
                            "a workflow run started while a tab of the same workflow and \
                             repository is open"
                        );
                        self.transcript.notice(
                            "Bug: a workflow run started for a repository whose tab is \
                                     still open; it is shown in a new tab.",
                        );
                        index
                    }
                };
                // The system prompt sits above the auto prompt: the
                // contract the session opened under, then its first
                // task.
                if let Some(system_prompt) = system_prompt {
                    self.transcript.system_on(&session, system_prompt);
                }
                self.transcript.auto_on(&session, prompt);
                self.acting[index] = true;
                self.stopped[index] = false;
                self.scrolls[index] = Scroll::default();
                self.transcript.activate(&session);
                self.selection = None;
            }
            TurnReport::Finished { session, result } => {
                let index = self.ensure_tab(&session);
                self.acting[index] = false;
                self.stopped[index] =
                    !matches!(&result, Ok(outcome) if outcome.stop_reason == StopKind::EndTurn);
                self.scrolls[index] = Scroll::default();
                match result {
                    Ok(outcome) => self.transcript.finish(&session, outcome.stop_reason),
                    Err(message) => {
                        self.transcript
                            .notice_on(&session, format!("Prompt failed: {message}"));
                    }
                }
            }
            TurnReport::Closed { session } => {
                let index = self.ensure_tab(&session);
                // A question left pending on the closed session is
                // cancelled with the turn it blocked.
                self.questions.remove(&session);
                self.transcript.close(index);
                // A closed delegated workflow, such as the commit fix,
                // returns the view to the main conversation.
                if index != 0 && self.transcript.active() == index {
                    self.transcript.activate_index(0);
                    self.selection = None;
                }
            }
            TurnReport::Notice { session, text } => {
                let index = self.ensure_tab(&session);
                self.scrolls[index] = Scroll::default();
                self.transcript.notice_on(&session, text);
            }
            TurnReport::Ended(text) => {
                self.acting.fill(false);
                self.ended = true;
                self.scrolls.fill(Scroll::default());
                self.transcript.notice(text);
            }
        }
    }
}

/// The event loop: draw, then wait for the next observation, key or turn
/// report.
async fn run_app(
    terminal: &mut Terminal<CrosstermBackend<Stdout>>,
    state: &mut State,
    channels: ViewerChannels,
    mut term_events: mpsc::UnboundedReceiver<Event>,
    initial_prompt: String,
) -> Result<(), Box<dyn Error>> {
    let ViewerChannels {
        prompts,
        mut reports,
        mut events,
        interrupts,
    } = channels;
    terminal.hide_cursor()?;

    if !initial_prompt.trim().is_empty() {
        state.transcript.user(initial_prompt.clone());
        state.acting[0] = true;
        let _ = prompts.try_send((None, initial_prompt));
    }

    let mut events_open = true;
    let mut confetti_tick = tokio::time::interval(Duration::from_millis(CONFETTI_TICK_MS));
    confetti_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        terminal.draw(|frame| draw(frame, state))?;
        if state.hide_cursor() {
            // No input is possible: the acting placeholder and the
            // closed placeholder both show no cursor.
            terminal.hide_cursor()?;
        } else {
            terminal.show_cursor()?;
        }

        tokio::select! {
            event = events.recv(), if events_open => match event {
                Some(event) => state.apply_event(event),
                // The connection task is gone; expected once the run has
                // ended, and no notice then.
                None => {
                    events_open = false;
                    if !state.ended {
                        state.transcript.notice("Connection to the agent closed.");
                    }
                }
            },
            term_event = term_events.recv() => {
                let Some(term_event) = term_event else {
                    // The terminal event reader is gone.
                    break;
                };
                match term_event {
                    Event::Key(key) if key.kind == KeyEventKind::Press => {
                        match state.handle_key(key) {
                            KeyOutcome::Stay => {}
                            KeyOutcome::Quit => state.quit = true,
                            KeyOutcome::Submit(session, text) => {
                                let _ = prompts.try_send((Some(session), text));
                            }
                            KeyOutcome::Interrupt => {
                                // The runner ignores an interrupt for a
                                // tab without a turn in flight.
                                let _ = interrupts
                                    .try_send(state.transcript.active_session().clone());
                            }
                        }
                    }
                    Event::Mouse(mouse) => {
                        if let Some(text) = state.handle_mouse(mouse) {
                            let mut stdout = io::stdout();
                            // A failed clipboard write leaves the
                            // selection on screen; nothing to report.
                            let _ = Osc52Writer::new(&mut stdout).write_clipboard(&text);
                        }
                    }
                    _ => {}
                }
            }
            report = reports.recv() => {
                let Some(report) = report else {
                    // The runner is gone without reporting an end.
                    if !state.ended {
                        state.apply_report(TurnReport::Ended(
                            "The workflow runner stopped.".to_owned(),
                        ));
                    }
                    continue;
                };
                state.apply_report(report);
            }
            // The confetti animation; skipped while no celebration runs.
            _ = confetti_tick.tick(), if state.confetti.is_some() => {
                if let Some(confetti) = state.confetti.as_mut() && !confetti.tick() {
                    state.confetti = None;
                }
            }
        }
        if state.quit {
            break;
        }
    }
    Ok(())
}

/// The whole screen: a tab bar at the top edge, the transcript, a blank
/// row, and the prompt area.
fn draw(frame: &mut Frame, state: &mut State) {
    let active = state.transcript.active();
    // The shown tab's pending question turns the prompt panel into the
    // answer bar: the question, the options, and — for a typed answer
    // — the input row all live there.
    let question_view = state
        .questions
        .get(state.transcript.active_session())
        .map(|question| question.bar_view(frame.area().width));
    let height = if let Some((rows, takes_input, _)) = &question_view {
        let input_rows = if *takes_input {
            prompt::prompt_height(&state.prompts[active], frame.area().width.saturating_sub(3))
        } else {
            0
        };
        QuestionBar::height(rows.len(), input_rows)
    } else {
        prompt::prompt_height(&state.prompts[active], frame.area().width)
    };
    // The tab bar sits at the top edge of the screen, above the
    // transcript, so the tabs are visible from the start.
    let tab_bar_height = 1;
    let [tab_area, log_area, _blank_area, prompt_area] = Layout::vertical([
        Constraint::Length(tab_bar_height),
        Constraint::Min(0),
        Constraint::Length(1),
        Constraint::Length(height),
    ])
    .areas(frame.area());
    state.tab_area = Some(tab_area);

    let mut layout = TranscriptLayout::new(
        state.transcript.entries(),
        log_area.width,
        log_area.height,
        &state.expanded[active],
    );
    let max_offset = layout.total_height().saturating_sub(log_area.height);
    state.settle_scroll(max_offset);
    let scroll = state.scrolls[active].offset;
    layout.set_scroll_offset(scroll);
    let entries = state.transcript.entries();
    let viewport_bottom = scroll.saturating_add(log_area.height);

    let visible = layout.visible();

    for (index, ((entry, entry_rect), vis)) in entries
        .iter()
        .zip(layout.entry_rects())
        .zip(visible.iter())
        .enumerate()
    {
        let Some(vis) = vis else {
            continue;
        };
        match entry {
            Entry::User(text) | Entry::Auto(text) => {
                let icon = match entry {
                    Entry::User(_) => USER_ICON,
                    _ => AUTO_ICON,
                };
                let panel = UserPanel::new(markdown::render(text), icon).placed_in(
                    log_area,
                    scroll,
                    viewport_bottom,
                    *entry_rect,
                );
                frame.render_widget(panel, log_area);
            }
            Entry::Agent { text, .. } => {
                frame.render_widget(AgentEntry::at(log_area, vis, text), log_area);
            }
            Entry::Thought(text) => {
                frame.render_widget(
                    PlainEntry::at(log_area, vis, render::thought_text(text, log_area.width)),
                    log_area,
                );
            }
            Entry::Tool {
                kind,
                title,
                status,
                parameters,
                result,
                highlighted,
            } => {
                frame.render_widget(
                    PlainEntry::at(
                        log_area,
                        vis,
                        render::tool_text(
                            *kind,
                            title,
                            *status,
                            parameters.as_deref(),
                            result.as_deref(),
                            state.expanded[active].contains(index),
                            *highlighted,
                            log_area.width,
                        ),
                    ),
                    log_area,
                );
            }
            Entry::Notice(text) => {
                frame.render_widget(
                    PlainEntry::at(log_area, vis, render::notice_text(text, log_area.width)),
                    log_area,
                );
            }
            Entry::System(text) => {
                frame.render_widget(
                    PlainEntry::at(
                        log_area,
                        vis,
                        render::system_prompt_text(
                            text,
                            state.expanded[active].contains(index),
                            log_area.width,
                        ),
                    ),
                    log_area,
                );
            }
            Entry::Opening {
                session,
                model,
                directory,
                workspace_root,
                separated,
            } => {
                frame.render_widget(
                    PlainEntry::at(
                        log_area,
                        vis,
                        render::opening_text(
                            session,
                            model.as_deref(),
                            directory.as_deref(),
                            *workspace_root,
                            *separated,
                            log_area.width,
                        ),
                    ),
                    log_area,
                );
            }
        }
    }

    // The selection's highlight paints over the drawn entries. While
    // the log popup is open, the selection lives over the popup's
    // text, not the transcript's.
    if !state.log_popup && state.selection.is_some_and(|sel| !sel.is_empty()) {
        state.paint_selection(frame.buffer_mut(), &layout, log_area, scroll);
    }

    // The last drawn layout feeds the click-to-toggle hit test.
    state.hit = Some((log_area.y, layout));

    // The prompt panel: locked while the shown tab's turn is in flight
    // or its session has closed; the placeholder tells which. While the
    // shown tab's question waits for an answer, the panel is the
    // answer bar — with the typed answer's input inside it.
    let locked = state.hide_cursor();
    if let Some((rows, takes_input, hint)) = &question_view {
        let input = takes_input.then_some(&state.prompts[active]);
        frame.render_widget(QuestionBar::new(rows, input, hint), prompt_area);
        if let Some(position) = QuestionBar::new(rows, input, hint).cursor_position(prompt_area) {
            frame.set_cursor_position(position);
        }
    } else {
        let placeholder = if state.shown_is_acting() {
            prompt::ACTING_PLACEHOLDER
        } else if state.transcript.closed(active) {
            prompt::CLOSED_PLACEHOLDER
        } else if state.ended {
            prompt::ENDED_PLACEHOLDER
        } else {
            prompt::PLACEHOLDER
        };
        let prompt = Prompt::new(&state.prompts[active], placeholder, locked);
        let position = prompt.cursor_position(prompt_area);
        frame.render_widget(prompt, prompt_area);
        if let Some(position) = position {
            frame.set_cursor_position(position);
        }
    }

    frame.render_widget(TabBar::new(state.tab_titles(), active), tab_area);

    if let Some(confetti) = state.confetti.as_ref() {
        frame.render_widget(confetti, frame.area());
    }
    if state.log_popup {
        let logs = state.logs.lines();
        let lines: Vec<&str> = logs.iter().map(String::as_str).collect();
        // The last drawn popup body feeds the selection's hit test and
        // highlight: the geometry and lines the screen actually shows.
        let area = PopupPanel::body_rect(frame.area());
        let hit = LogPopupHit {
            area,
            lines: selection::render_graphemes(
                &PopupPanel::body_text(&lines, "No log output yet."),
                area.width,
                Some(false),
            ),
        };
        frame.render_widget(
            PopupPanel::new(
                "Logs",
                "Esc or Ctrl+L to close",
                lines,
                "No log output yet.",
                state.log_popup_scroll,
            ),
            frame.area(),
        );
        state.log_popup_hit = Some(hit);
        if let Some(hit) = state.log_popup_hit.as_ref() {
            state.paint_log_selection(frame.buffer_mut(), hit);
        }
    } else {
        state.log_popup_hit = None;
    }
    if let Some((tab, index)) = state.output_popup
        && tab == active
        && let Some(Entry::Tool {
            kind,
            title,
            result,
            ..
        }) = state.transcript.entries().get(index)
    {
        let lines: Vec<&str> = match result {
            Some(result) if !result.is_empty() => result.lines().collect(),
            _ => Vec::new(),
        };
        frame.render_widget(
            PopupPanel::new(
                format!("Tool Output · {}", render::tool_header(*kind, title)),
                "Esc to close",
                lines,
                "No output yet.",
                state.output_popup_scroll,
            ),
            frame.area(),
        );
    }
}

/// The rendered text of a transcript entry at `width`, the geometry its
/// text sits at within the entry's rect, and the wrap mode the widget
/// renders it with. Mirrors exactly what the entry's widget draws —
/// the selection reads back the same lines the screen shows.
fn entry_render(
    entry: &Entry,
    index: usize,
    expanded: &Expanded,
    width: u16,
) -> (ratatui::text::Text<'static>, EntryGeometry, Option<bool>) {
    let plain = EntryGeometry {
        text_top: 0,
        text_left: 0,
        text_width: width,
    };
    match entry {
        Entry::User(text) | Entry::Auto(text) => (
            markdown::render(text),
            EntryGeometry {
                text_top: 2,
                text_left: 3,
                text_width: width.saturating_sub(3),
            },
            Some(true),
        ),
        Entry::Agent { text, .. } => (render::agent_text(text), plain, Some(true)),
        Entry::Thought(text) => (render::thought_text(text, width), plain, None),
        Entry::Tool {
            kind,
            title,
            status,
            parameters,
            result,
            highlighted,
        } => (
            render::tool_text(
                *kind,
                title,
                *status,
                parameters.as_deref(),
                result.as_deref(),
                expanded.contains(index),
                *highlighted,
                width,
            ),
            plain,
            None,
        ),
        Entry::Notice(text) => (render::notice_text(text, width), plain, None),
        Entry::System(text) => (
            render::system_prompt_text(text, expanded.contains(index), width),
            plain,
            None,
        ),
        Entry::Opening {
            session,
            model,
            directory,
            workspace_root,
            separated,
        } => (
            render::opening_text(
                session,
                model.as_deref(),
                directory.as_deref(),
                *workspace_root,
                *separated,
                width,
            ),
            plain,
            None,
        ),
    }
}

/// The display width of `line`'s first `upto` graphemes.
fn prefix_width(line: &[String], upto: usize) -> u16 {
    line[..upto]
        .iter()
        .map(|grapheme| grapheme.width() as u16)
        .sum()
}

/// Reads terminal events on a blocking thread, mirroring the async loop.
fn spawn_terminal_events() -> mpsc::UnboundedReceiver<Event> {
    let (tx, rx) = mpsc::unbounded_channel();
    task::spawn_blocking(move || {
        while let Ok(event) = event::read() {
            if tx.send(event).is_err() {
                break;
            }
        }
    });
    rx
}

fn setup_terminal() -> io::Result<Terminal<CrosstermBackend<Stdout>>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(
        stdout,
        EnterAlternateScreen,
        EnableMouseCapture,
        SetCursorStyle::BlinkingBlock
    )?;
    Terminal::new(CrosstermBackend::new(stdout))
}

fn restore_terminal(terminal: &mut Terminal<CrosstermBackend<Stdout>>) -> io::Result<()> {
    terminal.show_cursor()?;
    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        SetCursorStyle::DefaultUserShape,
        DisableMouseCapture,
        LeaveAlternateScreen
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp::Observation;
    use ratatui::crossterm::event::MouseButton;
    use std::collections::BTreeMap;
    use tokio::sync::oneshot;

    /// A mouse event at `column`/`row`, for the tab-click tests.
    fn mouse(kind: MouseEventKind, column: u16, row: u16) -> MouseEvent {
        MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        }
    }

    fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
        KeyEvent::new(code, modifiers)
    }

    #[test]
    fn the_main_tab_opens_with_the_system_prompt_above_the_first_prompt() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.transcript.system("Do not use the shell tool.");
        state.transcript.user("Fix the parser");

        // The system prompt sits above the user's first prompt, on
        // the main tab — behind the seeded opening block.
        assert!(matches!(
            &state.transcript.entries()[1],
            Entry::System(text) if text == "Do not use the shell tool."
        ));
        assert!(matches!(
            &state.transcript.entries()[2],
            Entry::User(text) if text == "Fix the parser"
        ));
    }

    #[test]
    fn the_tab_titles_carry_the_turn_state_dot() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.transcript.open(&SessionId::from("fix"), "commit-fix");
        assert_eq!(state.transcript.tab_count(), 2);

        // A turn in flight turns the tab's dot yellow.
        state.acting[0] = true;
        let titles = state.tab_titles();
        assert_eq!(titles[0].dot, Color::Yellow);
        assert_eq!(titles[1].dot, Color::Green);

        // An abnormally ended turn turns the dot red; a new turn on the
        // tab resets the state to in flight.
        state.acting[0] = false;
        state.stopped[0] = true;
        assert_eq!(state.tab_titles()[0].dot, Color::Red);
        state.stopped[0] = false;
        state.acting[0] = true;
        assert_eq!(state.tab_titles()[0].dot, Color::Yellow);
    }

    #[test]
    fn an_ended_report_locks_the_input_and_notices() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;
        state.apply_report(TurnReport::Ended(
            "Workflow 'programming' completed: tool `git_commit` succeeded".to_owned(),
        ));

        assert!(state.ended);
        assert!(!state.acting());
        assert!(matches!(
            state.transcript.entries().last(),
            Some(Entry::Notice(_))
        ));
        // The input is locked; only Ctrl+C gets through.
        assert!(matches!(
            state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE)),
            KeyOutcome::Stay
        ));
        assert!(matches!(
            state.handle_key(key(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            KeyOutcome::Quit
        ));
    }

    #[test]
    fn a_finished_report_releases_the_input() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;
        state.apply_report(TurnReport::Finished {
            session: SessionId::from("main"),
            result: Ok(TurnOutcome {
                stop_reason: acp::StopKind::EndTurn,
            }),
        });

        assert!(!state.acting());
        assert!(!state.ended);
    }

    #[test]
    fn a_notice_report_notices_the_session() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Notice {
            session: SessionId::from("verify-1"),
            text: "The entry call gave up".to_owned(),
        });

        // The notice lands on the workflow's tab, not the main tab.
        let index = state
            .transcript
            .tab_of(&SessionId::from("verify-1"))
            .expect("the notice opened the workflow's tab");
        state.transcript.activate_index(index);
        let Some(Entry::Notice(notice)) = state.transcript.entries().last() else {
            panic!("the notice shows on the workflow's tab");
        };
        assert_eq!(notice, "The entry call gave up");
    }

    fn state_with_fix_tab() -> State {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        // The main session adopted its tab in a live run.
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state
    }

    #[test]
    fn a_started_report_records_the_reported_model_in_its_opening_block() {
        let mut state = state_with_fix_tab();

        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: Some("qwen".to_owned()),
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });

        assert!(matches!(
            &state.transcript.entries()[0],
            Entry::Opening {
                model: Some(model),
                ..
            } if model == "qwen"
        ));
    }

    #[test]
    fn a_started_report_opens_a_tab_and_switches_to_it() {
        let mut state = state_with_fix_tab();

        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });

        assert_eq!(state.transcript.tab_count(), 2);
        assert_eq!(
            state.transcript.tab_names(),
            vec!["programming", "commit-fix"]
        );
        assert_eq!(state.transcript.active(), 1);
        assert!(state.acting());
        // The main tab's acting state is untouched.
        assert!(!state.acting[0]);
    }

    #[test]
    fn a_started_report_records_the_workflow_s_initial_prompt() {
        let mut state = state_with_fix_tab();

        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "Fix the failing tests.".to_owned(),
        });
        // The auto prompt lives on the fix tab, below its opening
        // block, not on the main one.
        assert!(matches!(
            &state.transcript.entries()[0],
            Entry::Opening { .. }
        ));
        assert!(matches!(
            &state.transcript.entries()[1],
            Entry::Auto(text) if text == "Fix the failing tests."
        ));

        state.transcript.activate_index(0);
        // The main tab carries only its adoption's opening block.
        assert_eq!(state.transcript.entries().len(), 1);
        assert!(matches!(
            &state.transcript.entries()[0],
            Entry::Opening { .. }
        ));
    }

    #[test]
    fn a_started_report_records_the_system_prompt_above_the_auto_prompt() {
        let mut state = state_with_fix_tab();

        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: Some("Finish by calling `git_commit`.".to_owned()),
            prompt: "Commit the changes in /repo.".to_owned(),
        });

        // The system prompt sits between the opening block and the
        // auto prompt, on the fix tab.
        assert!(matches!(
            &state.transcript.entries()[0],
            Entry::Opening { .. }
        ));
        assert!(matches!(
            &state.transcript.entries()[1],
            Entry::System(text) if text == "Finish by calling `git_commit`."
        ));
        assert!(matches!(
            &state.transcript.entries()[2],
            Entry::Auto(text) if text == "Commit the changes in /repo."
        ));
    }

    #[test]
    fn a_finished_fix_report_releases_only_the_fix_tab() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        state.acting[0] = true;

        state.apply_report(TurnReport::Finished {
            session: SessionId::from("fix"),
            result: Ok(TurnOutcome {
                stop_reason: acp::StopKind::EndTurn,
            }),
        });

        assert!(state.acting[0], "the main turn is still in flight");
        assert!(!state.acting[1], "the fix turn has ended");
        // The turn's end alone does not move the view: an ended turn
        // without the completion tool is an intervention point, and
        // the fix tab stays in view.
        assert_eq!(state.transcript.active(), 1);
    }

    #[test]
    fn a_finished_fix_report_keeps_the_main_tab_in_view() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        // The user switched back to the main tab while the fix ran.
        state.transcript.activate_index(0);

        state.apply_report(TurnReport::Finished {
            session: SessionId::from("fix"),
            result: Ok(TurnOutcome {
                stop_reason: acp::StopKind::EndTurn,
            }),
        });

        assert_eq!(state.transcript.active(), 0);
    }

    #[test]
    fn tab_keys_cycle_the_tabs() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        assert_eq!(state.transcript.active(), 1);

        state.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
        assert_eq!(state.transcript.active(), 0);
        state.handle_key(key(KeyCode::Tab, KeyModifiers::NONE));
        assert_eq!(state.transcript.active(), 1);
        state.handle_key(key(KeyCode::Tab, KeyModifiers::SHIFT));
        assert_eq!(state.transcript.active(), 0);
    }

    #[test]
    fn a_submit_in_the_fix_tab_targets_the_fix_session() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        // The fix tab is shown; typing there drives the fix session.
        assert_eq!(state.transcript.active(), 1);
        // The fix's auto turn has ended; the input is usable again.
        state.acting[1] = false;
        state.prompts[1].insert_char('h');
        state.prompts[1].insert_char('i');

        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(matches!(
            outcome,
            KeyOutcome::Submit(session, _) if session == SessionId::from("fix")
        ));
        // The prompt stays on the fix tab and the view does not jump back.
        assert_eq!(state.transcript.active(), 1);
        assert!(matches!(
            state.transcript.entries()[2],
            Entry::User(ref text) if text == "hi"
        ));
    }

    #[test]
    fn every_tab_keeps_its_own_prompt_input() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        assert_eq!(state.transcript.active(), 1);

        // The fix's auto turn has ended; the input is usable again.
        state.acting[1] = false;

        // Typed text stays on the tab it was typed on.
        state.prompts[1].insert_char('f');
        state.transcript.activate_index(0);
        assert!(
            state.prompts[0].is_empty(),
            "the main tab's input is untouched"
        );
        state.prompts[0].insert_char('m');

        // Each tab submits from, and clears, its own input.
        state.transcript.activate_index(1);
        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(matches!(
            outcome,
            KeyOutcome::Submit(session, text) if session == SessionId::from("fix") && text == "f"
        ));
        assert!(state.prompts[1].is_empty());
        assert!(matches!(state.prompts[0].lines().join("\n").as_str(), "m"));
    }

    #[test]
    fn a_cancelled_fix_tab_still_accepts_prompts() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        // The fix's turn ends cancelled; the session stays alive for
        // the user to intervene.
        state.apply_report(TurnReport::Finished {
            session: SessionId::from("fix"),
            result: Err("cancelled".to_owned()),
        });
        assert!(
            !state.transcript.closed(1),
            "the fix tab's session is still alive"
        );

        // A prompt in the still-open tab continues the fix session.
        state.transcript.activate_index(1);
        state.prompts[1].insert_char('h');
        state.prompts[1].insert_char('i');
        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(matches!(
            outcome,
            KeyOutcome::Submit(session, _) if session == SessionId::from("fix")
        ));
        assert!(state.prompts[1].is_empty());
    }

    #[test]
    fn a_cancelled_fix_keeps_the_view_and_stays_promptable() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: None,
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        // The main conversation has a turn in flight while the fix ran.
        state.acting[0] = true;

        // The user interrupted the fix turn with Esc; the view stays on
        // the fix tab, the intervention point.
        state.apply_report(TurnReport::Finished {
            session: SessionId::from("fix"),
            result: Err("cancelled".to_owned()),
        });
        assert_eq!(state.transcript.active(), 1);
        assert!(state.stopped[1], "the cancelled turn is flagged");

        // The fix tab is promptable even though the main turn is still
        // in flight.
        state.prompts[1].insert_char('h');
        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(matches!(
            outcome,
            KeyOutcome::Submit(session, _) if session == SessionId::from("fix")
        ));
        // The submitted prompt starts a new fix turn on that tab.
        assert!(state.shown_is_acting());
    }

    #[test]
    fn a_closed_fix_returns_the_view_to_the_main_tab() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        assert_eq!(state.transcript.active(), 1);

        // The workflow completed; the runner closed the fix session.
        state.apply_report(TurnReport::Closed {
            session: SessionId::from("fix"),
        });

        assert_eq!(state.transcript.active(), 0);
    }

    #[test]
    fn a_closed_tab_ignores_prompts() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        // The fix workflow completed; the runner closed its session.
        state.apply_report(TurnReport::Closed {
            session: SessionId::from("fix"),
        });
        assert!(
            state.transcript.closed(1),
            "the fix tab's session has ended"
        );

        // The closed tab's input is locked: typed keys are swallowed,
        // and Enter submits nothing.
        state.acting[1] = false;
        state.transcript.activate_index(1);
        let outcome = state.handle_key(key(KeyCode::Char('h'), KeyModifiers::NONE));
        assert!(matches!(outcome, KeyOutcome::Stay));
        assert!(state.prompts[1].is_empty(), "typing is locked");
        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));
        assert!(matches!(outcome, KeyOutcome::Stay));
        assert!(!state.acting(), "nothing was submitted");
        assert!(state.hide_cursor(), "the closed tab hides the cursor");
    }

    #[test]
    fn a_closed_tab_marks_its_title_closed() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        state.apply_report(TurnReport::Closed {
            session: SessionId::from("fix"),
        });

        assert!(state.tab_titles()[1].closed);
        assert!(!state.tab_titles()[0].closed);
    }

    #[test]
    fn a_new_run_of_the_same_fix_reuses_its_closed_tab() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        state.apply_report(TurnReport::Closed {
            session: SessionId::from("fix"),
        });

        // The next fix in the same repository reopens the same tab.
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix-2"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build again".to_owned(),
        });

        assert_eq!(state.transcript.tab_count(), 2);
        assert_eq!(state.transcript.active(), 1);
        assert!(!state.transcript.closed(1), "the reused tab is open again");
        assert!(!state.tab_titles()[1].closed);

        // The two runs are separated visually: the reused run opens
        // with its opening block behind the accent rule, its prompt
        // follows below it.
        let entries = state.transcript.entries();
        assert!(matches!(
            entries.iter().rev().find_map(|entry| match entry {
                Entry::Opening {
                    session,
                    separated: true,
                    ..
                } => Some(session.as_str()),
                _ => None,
            }),
            Some("fix-2")
        ));
        assert!(matches!(
            entries.last(),
            Some(Entry::Auto(text)) if text == "fix the build again"
        ));
    }

    #[test]
    fn a_fix_in_another_directory_gets_its_own_tab() {
        let mut state = state_with_fix_tab();
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/repo")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });
        state.apply_report(TurnReport::Closed {
            session: SessionId::from("fix"),
        });

        // A fix in another repository runs in parallel: its own tab.
        state.apply_report(TurnReport::Started {
            session: SessionId::from("fix-2"),
            workflow: "commit-fix".to_owned(),
            repo: Some(RepoPath::for_tests("/other")),
            model: None,
            system_prompt: None,
            prompt: "fix the build".to_owned(),
        });

        assert_eq!(state.transcript.tab_count(), 3);
        assert_eq!(state.transcript.active(), 2);
        assert!(
            state.transcript.closed(1),
            "the first fix's tab stays closed"
        );
        assert!(!state.transcript.closed(2));
    }

    #[test]
    fn a_submit_starts_a_turn_and_locks_input() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.prompts[0].insert_char('h');
        state.prompts[0].insert_char('i');

        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(matches!(outcome, KeyOutcome::Submit(_, text) if text == "hi"));
        assert!(state.acting());
        assert!(matches!(
            state.transcript.entries()[1],
            Entry::User(ref text) if text == "hi"
        ));
        assert!(state.prompts[0].is_empty());

        // Input is locked while the turn is in flight; Ctrl+C still quits.
        state.handle_key(key(KeyCode::Char('x'), KeyModifiers::NONE));
        assert!(state.prompts[0].is_empty());
        assert!(matches!(
            state.handle_key(key(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            KeyOutcome::Quit
        ));
    }

    #[test]
    fn the_quit_command_closes_the_viewer_without_a_turn() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        for ch in ":q".chars() {
            state.prompts[0].insert_char(ch);
        }

        assert!(matches!(
            state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE)),
            KeyOutcome::Quit
        ));
        assert!(!state.acting());
        assert!(matches!(
            state.transcript.entries(),
            [Entry::Opening { .. }]
        ));
    }

    #[test]
    fn an_empty_prompt_is_not_sent() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        assert!(matches!(
            state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE)),
            KeyOutcome::Stay
        ));
        assert!(!state.acting());
        assert!(matches!(
            state.transcript.entries(),
            [Entry::Opening { .. }]
        ));
    }

    #[test]
    fn esc_interrupts_while_a_turn_is_in_flight() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;

        assert!(matches!(
            state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE)),
            KeyOutcome::Interrupt
        ));
    }

    #[test]
    fn esc_does_nothing_without_a_turn_in_flight() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        assert!(matches!(
            state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE)),
            KeyOutcome::Stay
        ));
    }

    #[test]
    fn esc_closes_the_overlay_before_it_interrupts() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;
        state.log_popup = true;

        assert!(matches!(
            state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE)),
            KeyOutcome::Stay
        ));
        assert!(!state.log_popup);

        // The second Esc interrupts.
        assert!(matches!(
            state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE)),
            KeyOutcome::Interrupt
        ));
    }

    #[test]
    fn ctrl_l_opens_the_log_popup_and_esc_closes_it() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        state.handle_key(key(KeyCode::Char('l'), KeyModifiers::CONTROL));
        assert!(state.log_popup);

        state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE));
        assert!(!state.log_popup);
        assert_eq!(state.log_popup_scroll, 0);
    }

    #[test]
    fn ctrl_l_toggles_the_log_popup() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        state.handle_key(key(KeyCode::Char('l'), KeyModifiers::CONTROL));
        state.handle_key(key(KeyCode::Char('l'), KeyModifiers::CONTROL));

        assert!(!state.log_popup);
    }

    #[test]
    fn the_log_popup_opens_while_a_turn_is_in_flight() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;

        state.handle_key(key(KeyCode::Char('l'), KeyModifiers::CONTROL));

        assert!(state.log_popup);
    }

    #[test]
    fn page_up_scrolls_even_while_a_turn_is_in_flight() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;
        // A buffer grown to 100 rows beyond the viewport.
        state.scrolls[0].offset = 100;

        state.handle_key(key(KeyCode::PageUp, KeyModifiers::NONE));

        assert_eq!(state.scrolls[0].offset, 100 - SCROLL_STEP);
        assert!(!state.scrolls[0].follow);

        state.handle_key(key(KeyCode::PageDown, KeyModifiers::NONE));
        assert_eq!(state.scrolls[0].offset, 100);
    }

    #[test]
    fn a_scrolled_view_pins_its_offset_while_the_buffer_grows() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.scrolls[0].offset = 200;
        state.handle_key(key(KeyCode::PageUp, KeyModifiers::NONE));
        state.handle_key(key(KeyCode::PageUp, KeyModifiers::NONE));
        assert_eq!(state.scrolls[0].offset, 200 - 2 * SCROLL_STEP);

        // New content arrives; the pinned view must not drift.
        state.settle_scroll(1000);
        assert_eq!(state.scrolls[0].offset, 200 - 2 * SCROLL_STEP);
        assert!(!state.scrolls[0].follow);

        // Scrolling back to the bottom re-engages follow mode.
        state.settle_scroll(200 - 2 * SCROLL_STEP);
        assert!(state.scrolls[0].follow);
    }

    #[test]
    fn page_up_from_the_bottom_moves_into_the_buffer() {
        // The reported bug: PageUp while following the bottom was clamped
        // straight back and the view never moved.
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.settle_scroll(500);
        assert!(state.scrolls[0].follow);

        state.handle_key(key(KeyCode::PageUp, KeyModifiers::NONE));
        state.settle_scroll(500);

        assert_eq!(state.scrolls[0].offset, 500 - SCROLL_STEP);
        assert!(!state.scrolls[0].follow);
    }

    #[test]
    fn a_following_view_tracks_the_buffer_bottom() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        state.settle_scroll(50);
        assert_eq!(state.scrolls[0].offset, 50);
        assert!(state.scrolls[0].follow);
    }

    #[test]
    fn a_submit_returns_the_view_to_the_buffer_bottom() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.prompts[0].insert_char('h');
        state.handle_key(key(KeyCode::PageUp, KeyModifiers::NONE));

        state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(state.scrolls[0].follow);
    }

    #[test]
    fn the_mouse_wheel_scrolls_the_transcript() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.scrolls[0].offset = 50;

        state.handle_mouse(mouse(MouseEventKind::ScrollUp, 0, 0));
        assert_eq!(state.scrolls[0].offset, 50 - MOUSE_WHEEL_STEP);
        assert!(!state.scrolls[0].follow);

        state.handle_mouse(mouse(MouseEventKind::ScrollDown, 0, 0));
        assert_eq!(state.scrolls[0].offset, 50);
        // Back at the bottom, the next draw re-engages follow mode.
        state.settle_scroll(50);
        assert!(state.scrolls[0].follow);

        // Unrelated mouse events touch nothing.
        state.handle_mouse(mouse(MouseEventKind::Moved, 0, 0));
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 0, 0));
        assert_eq!(state.scrolls[0].offset, 50);
        assert!(state.scrolls[0].follow);
    }

    #[test]
    fn a_click_on_the_tab_bar_switches_tabs() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.transcript.open(&SessionId::from("fix"), "commit-fix");
        assert_eq!(state.transcript.tab_count(), 2);
        state.tab_area = Some(Rect::new(0, 0, 80, 1));

        // The rendered title is " ● programming " spanning columns
        // 0..16, then the divider, then " ● commit-fix " from 17.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 1, 0));
        assert_eq!(state.transcript.active(), 0);

        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 18, 0));
        assert_eq!(state.transcript.active(), 1);

        // A click on the divider, another row, or elsewhere changes nothing.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 16, 0));
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 1, 2));
        state.handle_mouse(mouse(MouseEventKind::Moved, 18, 0));
        assert_eq!(state.transcript.active(), 1);
    }

    /// Notes the hit map a draw would leave: the transcript's top row
    /// and the layout of the shown tab's entries.
    fn note_hit(state: &mut State) {
        let layout = TranscriptLayout::new(
            state.transcript.entries(),
            80,
            24,
            &state.expanded[state.transcript.active()],
        );
        state.hit = Some((1, layout));
    }

    #[test]
    fn a_click_on_a_tool_entry_toggles_its_expansion() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Done,
                parameters: Some(r#"{"filePath": "a.txt"}"#.into()),
            },
        });
        note_hit(&mut state);

        // The adoption's opening block occupies content rows 0..2, the
        // tool entry content row 2 — the screen's third transcript row.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 5, 3));
        assert!(
            state.expanded[0].contains(1),
            "the click expanded the tool entry"
        );

        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 5, 3));
        assert!(
            !state.expanded[0].contains(1),
            "the second click collapsed it again"
        );
    }

    #[test]
    fn a_click_outside_a_tool_entry_toggles_nothing() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::AgentChunk("hello".into()),
        });
        note_hit(&mut state);

        // The agent entry sits on content row 2.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        assert!(!state.expanded[0].contains(0));
    }

    #[test]
    fn a_drag_selects_and_copies_the_dragged_text() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::AgentChunk("hello".into()),
        });
        note_hit(&mut state);

        // The agent entry: content row 2 is its padding row, content
        // row 3 the text row — "hello" spanning the screen's columns
        // 0..5.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 0, 4));
        state.handle_mouse(mouse(MouseEventKind::Drag(MouseButton::Left), 9, 4));
        let Some(selection) = state.selection else {
            panic!("the drag left a selection");
        };
        assert_eq!(
            selection.start,
            DocPos {
                entry: 1,
                line: 1,
                col: 0
            }
        );
        assert_eq!(
            selection.end,
            DocPos {
                entry: 1,
                line: 1,
                col: 5
            }
        );

        // The release copies the selection's text out.
        let copied = state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 9, 4));
        assert_eq!(copied.as_deref(), Some("hello"));
    }

    #[test]
    fn a_release_that_stayed_a_click_selects_nothing() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::AgentChunk("hello".into()),
        });
        note_hit(&mut state);

        // A press and release within the click threshold: no
        // selection, no copy — the click's own actions run instead.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 4));
        let copied = state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 5, 4));
        assert_eq!(copied, None);
        assert!(state.selection.is_none());
    }

    /// Notes the hit map a draw of the open log popup would leave: the
    /// popup body's on-screen rect and the grapheme lines it shows.
    fn note_log_popup_hit(state: &mut State) {
        let logs = state.logs.lines();
        let lines: Vec<&str> = logs.iter().map(String::as_str).collect();
        let area = PopupPanel::body_rect(Rect::new(0, 0, 80, 24));
        state.log_popup_hit = Some(LogPopupHit {
            area,
            lines: selection::render_graphemes(
                &PopupPanel::body_text(&lines, "No log output yet."),
                area.width,
                Some(false),
            ),
        });
    }

    #[test]
    fn a_drag_over_the_log_popup_selects_and_copies_its_text() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.logs.push_lines("first log\nsecond log\n");
        state.log_popup = true;
        state.log_popup_scroll = 0;
        note_log_popup_hit(&mut state);

        // The popup body's first two text rows: a drag from the first
        // line's start to three graphemes into the second.
        let body = state.log_popup_hit.as_ref().expect("the popup body").area;
        state.handle_mouse(mouse(
            MouseEventKind::Down(MouseButton::Left),
            body.x,
            body.y,
        ));
        state.handle_mouse(mouse(
            MouseEventKind::Drag(MouseButton::Left),
            body.x + 3,
            body.y + 1,
        ));
        let Some(selection) = state.selection else {
            panic!("the drag left a selection");
        };
        assert_eq!(
            selection.start,
            DocPos {
                entry: 0,
                line: 0,
                col: 0
            }
        );
        assert_eq!(
            selection.end,
            DocPos {
                entry: 0,
                line: 1,
                col: 3
            }
        );

        // The release copies the selection's text out.
        let copied = state.handle_mouse(mouse(
            MouseEventKind::Up(MouseButton::Left),
            body.x + 3,
            body.y + 1,
        ));
        assert_eq!(copied.as_deref(), Some("first log\nsec"));
    }

    #[test]
    fn a_click_inside_the_log_popup_selects_nothing() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.logs.push_lines("a log line\n");
        state.log_popup = true;
        note_log_popup_hit(&mut state);

        // A press and release within the click threshold: no
        // selection, no copy — the popup's body has no click actions.
        let body = state.log_popup_hit.as_ref().expect("the popup body").area;
        state.handle_mouse(mouse(
            MouseEventKind::Down(MouseButton::Left),
            body.x,
            body.y,
        ));
        let copied =
            state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), body.x, body.y));
        assert_eq!(copied, None);
        assert!(state.selection.is_none());
    }

    #[test]
    fn the_selection_paints_its_cells_over_the_drawn_entry() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::AgentChunk("hello".into()),
        });
        note_hit(&mut state);

        // The selection covers "ell" — graphemes 1..3 of the text row.
        state.selection = Some(Selection::new(
            DocPos {
                entry: 1,
                line: 1,
                col: 1,
            },
            DocPos {
                entry: 1,
                line: 1,
                col: 3,
            },
        ));
        let (_, layout) = state.hit.as_ref().expect("the hit map was noted");
        let mut buf = Buffer::empty(Rect::new(0, 0, 80, 24));
        // The transcript's top sits at screen row 1, as the hit map says.
        state.paint_selection(&mut buf, layout, Rect::new(0, 1, 80, 24), 0);

        // The text row is content row 3, so screen row 4; the selected
        // graphemes e and l sit at columns 1 and 2.
        assert_eq!(buf.cell((1, 4)).expect("cell").bg, SELECT_BG);
        assert_eq!(buf.cell((2, 4)).expect("cell").bg, SELECT_BG);
        assert_eq!(buf.cell((0, 4)).expect("cell").bg, Color::Reset);
        assert_eq!(buf.cell((3, 4)).expect("cell").bg, Color::Reset);
    }

    #[test]
    fn a_tool_entry_without_input_does_not_expand() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Running,
                parameters: None,
            },
        });
        note_hit(&mut state);

        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        assert!(
            !state.expanded[0].contains(1),
            "no input, nothing to expand"
        );
    }

    #[test]
    fn a_click_on_a_system_prompt_entry_toggles_its_expansion() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.transcript.system("the contract");
        note_hit(&mut state);

        // The adoption's opening block occupies content rows 0..2, the
        // system prompt entry content row 2 — the screen's third
        // transcript row.
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 5, 3));
        assert!(
            state.expanded[0].contains(1),
            "the click expanded the system prompt entry"
        );

        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), 5, 3));
        state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), 5, 3));
        assert!(
            !state.expanded[0].contains(1),
            "the second click collapsed it again"
        );
    }

    #[test]
    fn the_mouse_wheel_scrolls_even_while_a_turn_is_in_flight() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.acting[0] = true;
        state.scrolls[0].offset = 50;

        state.handle_mouse(mouse(MouseEventKind::ScrollUp, 0, 0));

        assert_eq!(state.scrolls[0].offset, 50 - MOUSE_WHEEL_STEP);
        assert!(!state.scrolls[0].follow);
    }

    #[test]
    fn the_mouse_wheel_scrolls_the_open_log_popup() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.log_popup = true;

        state.handle_mouse(mouse(MouseEventKind::ScrollDown, 0, 0));
        assert_eq!(state.log_popup_scroll, MOUSE_WHEEL_STEP);
        // The popup scroll must not leak into the transcript.
        assert_eq!(state.scrolls[0].offset, 0);

        state.handle_mouse(mouse(MouseEventKind::ScrollUp, 0, 0));
        assert_eq!(state.log_popup_scroll, 0);
    }

    #[test]
    fn page_down_scrolls_the_log_popup_only_while_it_is_open() {
        let mut state = State::new("programming", None, None, LogBuffer::default());

        state.handle_key(key(KeyCode::PageDown, KeyModifiers::NONE));
        assert_eq!(state.log_popup_scroll, 0);

        state.log_popup = true;
        state.handle_key(key(KeyCode::PageDown, KeyModifiers::NONE));
        assert_eq!(state.log_popup_scroll, SCROLL_STEP);
    }

    #[test]
    fn the_log_popup_swallows_prompt_keys_while_it_is_open() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.log_popup = true;

        assert!(matches!(
            state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE)),
            KeyOutcome::Stay
        ));
        assert!(state.log_popup);
        assert!(matches!(
            state.transcript.entries(),
            [Entry::Opening { .. }]
        ));
    }

    /// The column of a tool entry header's status icon: the line's
    /// width, minus one for the zero-based column of the last glyph.
    fn status_icon_column(
        kind: ToolKind,
        title: &str,
        parameters: &str,
        result: Option<&str>,
    ) -> u16 {
        use unicode_width::UnicodeWidthStr;
        let lines = render::tool_text(
            kind,
            title,
            Status::Done,
            Some(parameters),
            result,
            false,
            false,
            80,
        );
        let line = lines.iter().next().expect("the header row");
        let width: usize = line.iter().map(|span| span.content.width()).sum();
        u16::try_from(width).unwrap_or(u16::MAX).saturating_sub(1)
    }

    #[test]
    fn a_click_on_the_status_icon_opens_the_output_popup() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Done,
                parameters: Some(r#"{"filePath": "a.txt"}"#.into()),
            },
        });
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: None,
                parameters: None,
                result: Some("a\nb".into()),
            },
        });
        note_hit(&mut state);

        // The tool entry hangs at content row 2, its header carries the
        // status icon on the last column.
        let column = status_icon_column(
            acp::ToolKind::Read,
            "read",
            r#"{"filePath": "a.txt"}"#,
            Some("a\nb"),
        );
        state.handle_mouse(mouse(MouseEventKind::Down(MouseButton::Left), column, 3));
        state.handle_mouse(mouse(MouseEventKind::Up(MouseButton::Left), column, 3));

        assert_eq!(state.output_popup, Some((0, 1)), "the popup opened");
        assert_eq!(state.output_popup_scroll, 0);

        // The popup swallows every key; Esc closes it.
        state.handle_key(key(KeyCode::Char('x'), KeyModifiers::NONE));
        assert!(state.prompts[0].is_empty(), "typing is swallowed");
        state.handle_key(key(KeyCode::PageDown, KeyModifiers::NONE));
        assert_eq!(state.output_popup_scroll, SCROLL_STEP);
        state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE));
        assert!(state.output_popup.is_none());
        assert_eq!(state.output_popup_scroll, 0);
    }

    #[test]
    fn a_click_next_to_the_status_icon_toggles_the_input_not_the_popup() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCall {
                id: "call-1".into(),
                title: "read".into(),
                kind: acp::ToolKind::Read,
                status: acp::ToolStatus::Done,
                parameters: Some(r#"{"filePath": "a.txt"}"#.into()),
            },
        });
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCallUpdate {
                id: "call-1".into(),
                kind: None,
                status: None,
                parameters: None,
                result: Some("a\nb".into()),
            },
        });
        note_hit(&mut state);

        let icon_column = status_icon_column(
            acp::ToolKind::Read,
            "read",
            r#"{"filePath": "a.txt"}"#,
            Some("a\nb"),
        );
        state.handle_mouse(mouse(
            MouseEventKind::Down(MouseButton::Left),
            icon_column - 1,
            3,
        ));
        state.handle_mouse(mouse(
            MouseEventKind::Up(MouseButton::Left),
            icon_column - 1,
            3,
        ));

        assert!(state.output_popup.is_none(), "the popup stayed closed");
        assert!(state.expanded[0].contains(1), "the input toggled");
    }

    #[test]
    fn the_mouse_wheel_scrolls_the_open_output_popup() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state.output_popup = Some((0, 1));

        state.handle_mouse(mouse(MouseEventKind::ScrollDown, 0, 0));
        assert_eq!(state.output_popup_scroll, MOUSE_WHEEL_STEP);
        // The popup scroll must not leak into the transcript.
        assert_eq!(state.scrolls[0].offset, 0);

        state.handle_mouse(mouse(MouseEventKind::ScrollUp, 0, 0));
        assert_eq!(state.output_popup_scroll, 0);
    }

    #[test]
    fn a_confetti_event_starts_the_animation() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        assert!(state.confetti.is_none());

        state.apply_event(AgentEvent::Confetti);

        assert!(state.confetti.is_some(), "the celebration starts");
    }

    /// A one-property form question with two titled options, tied to
    /// the tool call that asked it: the shape an agent's "which one?"
    /// question takes.
    fn option_request() -> acp::CreateElicitationRequest {
        use acp::{
            CreateElicitationRequest, ElicitationFormMode, ElicitationSchema,
            ElicitationSessionScope, EnumOption, StringPropertySchema, ToolCallId,
        };
        let scope = ElicitationSessionScope::new(SessionId::from("main"))
            .tool_call_id(ToolCallId::new("call-1"));
        let schema = ElicitationSchema::new().property(
            "choice",
            StringPropertySchema::new().one_of(Some(vec![
                EnumOption::new("a", "Option A"),
                EnumOption::new("b", "Option B"),
            ])),
            true,
        );
        CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Which one?")
    }

    #[test]
    fn the_agent_s_question_highlights_its_tool_call_and_releases_it() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        // The tool call the question belongs to is announced first.
        state.apply_event(AgentEvent::Observation {
            session: SessionId::from("main"),
            observation: Observation::ToolCall {
                id: "call-1".into(),
                title: "question".into(),
                kind: acp::ToolKind::Other,
                status: acp::ToolStatus::Running,
                parameters: None,
            },
        });
        let (reply, mut reply_rx) = oneshot::channel();

        state.apply_event(AgentEvent::QuestionRequested {
            session: SessionId::from("main"),
            request: option_request(),
            reply,
        });

        assert!(
            state.questions.contains_key(&SessionId::from("main")),
            "the question waits"
        );
        let entries = state.transcript.entries();
        assert!(
            matches!(
                entries,
                [
                    Entry::Opening { .. },
                    Entry::Tool {
                        highlighted: true,
                        ..
                    }
                ]
            ),
            "the asking tool call carries the question color"
        );
        assert!(reply_rx.try_recv().is_err(), "nothing was answered yet");

        // The digit 2 highlights the second option; Enter answers it.
        state.handle_key(key(KeyCode::Char('2'), KeyModifiers::NONE));
        state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(state.questions.is_empty(), "the question was answered");
        let entries = state.transcript.entries();
        assert!(
            matches!(
                entries,
                [
                    Entry::Opening { .. },
                    Entry::Tool {
                        highlighted: false,
                        ..
                    }
                ]
            ),
            "the answer releases the highlight"
        );
        let response = reply_rx.try_recv().expect("the answer was sent");
        assert!(
            matches!(response.action, acp::ElicitationAction::Accept(_)),
            "the answer accepts"
        );
    }

    #[test]
    fn esc_declines_the_agent_s_question() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        let (reply, mut reply_rx) = oneshot::channel();

        state.apply_event(AgentEvent::QuestionRequested {
            session: SessionId::from("main"),
            request: option_request(),
            reply,
        });
        state.handle_key(key(KeyCode::Esc, KeyModifiers::NONE));

        assert!(state.questions.is_empty(), "the question was declined");
        let response = reply_rx.try_recv().expect("the answer was sent");
        assert!(matches!(response.action, acp::ElicitationAction::Decline));
    }

    #[test]
    fn ctrl_c_quits_while_a_question_waits() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        let (reply, mut reply_rx) = oneshot::channel();

        state.apply_event(AgentEvent::QuestionRequested {
            session: SessionId::from("main"),
            request: option_request(),
            reply,
        });
        let outcome = state.handle_key(key(KeyCode::Char('c'), KeyModifiers::CONTROL));

        assert!(matches!(outcome, KeyOutcome::Quit));
        assert!(
            state.questions.contains_key(&SessionId::from("main")),
            "quitting does not answer the question"
        );
        assert!(reply_rx.try_recv().is_err());
    }

    #[test]
    fn the_quit_command_wins_over_a_typed_answer() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        use acp::{
            CreateElicitationRequest, ElicitationFormMode, ElicitationPropertySchema,
            ElicitationSchema, ElicitationSessionScope, StringPropertySchema,
        };
        let scope = ElicitationSessionScope::new(SessionId::from("main"));
        let schema = ElicitationSchema::new().property(
            "q0_custom",
            ElicitationPropertySchema::String(StringPropertySchema::new()),
            false,
        );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Questions");
        let (reply, mut reply_rx) = oneshot::channel();

        state.apply_event(AgentEvent::QuestionRequested {
            session: SessionId::from("main"),
            request,
            reply,
        });
        state.handle_key(key(KeyCode::Char(':'), KeyModifiers::NONE));
        state.handle_key(key(KeyCode::Char('q'), KeyModifiers::NONE));
        let outcome = state.handle_key(key(KeyCode::Enter, KeyModifiers::NONE));

        assert!(matches!(outcome, KeyOutcome::Quit));
        assert!(
            reply_rx.try_recv().is_err(),
            "the quit command must not travel as the answer"
        );
    }

    #[test]
    fn an_unsupported_question_shows_and_declines_right_away() {
        let mut state = State::new("programming", None, None, LogBuffer::default());
        state
            .transcript
            .open(&SessionId::from("main"), "programming");
        use acp::{
            CreateElicitationRequest, ElicitationFormMode, ElicitationPropertySchema,
            ElicitationSchema, ElicitationSessionScope, OtherElicitationPropertySchema,
        };
        let scope = ElicitationSessionScope::new(SessionId::from("main"));
        let schema = ElicitationSchema::new().property(
            "custom",
            ElicitationPropertySchema::Other(OtherElicitationPropertySchema::new(
                "_custom",
                BTreeMap::new(),
            )),
            true,
        );
        let request =
            CreateElicitationRequest::new(ElicitationFormMode::new(scope, schema), "Fill the form");
        let (reply, mut reply_rx) = oneshot::channel();

        state.apply_event(AgentEvent::QuestionRequested {
            session: SessionId::from("main"),
            request,
            reply,
        });

        assert!(state.questions.is_empty(), "nothing waits");
        let Some(Entry::Notice(notice)) = state.transcript.entries().get(1) else {
            panic!("the decline notice shows");
        };
        assert!(
            notice.contains("custom"),
            "the notice names the unsupported property: {notice}"
        );
        let response = reply_rx.try_recv().expect("the decline was sent");
        assert!(matches!(response.action, acp::ElicitationAction::Decline));
    }
}
