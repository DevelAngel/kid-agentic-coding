//! The custom widgets of the TUI.
//!
//! Each visual element of the viewer is its own widget with an
//! implementation of ratatui's [`Widget`] trait, in its own module:
//! the tab bar, the prompt input, the transcript entries, the popup
//! panel, the confetti celebration, and the context bar. The shared
//! colors and the panel look live in [`theme`].
//!
//! The widgets are dumb renderers: they draw what they are given and
//! carry no event loop or channel knowledge. The viewer owns the state
//! and feeds the widgets per draw.

pub(crate) mod agent_entry;
pub(crate) mod confetti;
pub(crate) mod context_bar;
pub(crate) mod plain_entry;
pub(crate) mod popup;
pub(crate) mod prompt;
pub(crate) mod question_bar;
pub(crate) mod tab_bar;
pub(crate) mod theme;
pub(crate) mod user_panel;
