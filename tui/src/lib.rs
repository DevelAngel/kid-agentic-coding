//! The presentation of a chat session, rethought for app3.
//!
//! A [`Transcript`] is an append-only record of what happened in the
//! conversation, fed with the adapter's neutral observations. [`run`]
//! presents the transcript live in the terminal: it takes over the screen
//! for the conversation — the initial prompt, the streamed observations,
//! and interactive follow-up prompts — and restores it when the user quits.

pub(crate) mod clipboard;
mod layout;
mod markdown;
mod question;
mod render;
mod repo;
pub(crate) mod selection;
mod transcript;
mod viewer;
mod widgets;

pub use repo::RepoPath;
pub use transcript::{Entry, StartedTab, Status, Transcript};
pub use viewer::{TurnReport, ViewerChannels, run};
