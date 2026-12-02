//! The session half of the state machine.
//!
//! A [`Session`] is created by [`Client::new_session`](crate::Client) and
//! carries the [`Active`] state while its configuration is still open.
//! Only [`Active::configured`] — which applies the requested model and
//! session options — yields a [`Configured`] session, and only a
//! configured session can be prompted: a session cannot run before its
//! configuration has been applied.
//!
//! A prompted
//! session stays configured: further prompts continue the same session.
//!
//! The session lifecycle mirrors the protocol:
//! [`close`](Configured::close) sends the `session/close` request to
//! the agent and yields a [`Closed`] session, and [`delete`](Closed::delete)
//! sends `session/delete` — rejected when the agent did not advertise
//! support — and yields the terminal [`Deleted`] state.

use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::RwLock;

use agent_client_protocol::Error;
use agent_client_protocol::v1::schema::{PromptResponse, SessionId};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::McpServers;
use super::TurnOutcome;
use super::client::{
    Client, Connected, NewSessionCommand, NewSessionReply, SessionCommand, request,
};
use super::observation::{ConfigOption, ModelSelection, stop_kind};

/// Session state: the session exists, but its configuration has not
/// been applied yet.
///
/// The session cannot be prompted in this state: only
/// [`configured`](Active::configured) — which selects the requested
/// model and session options — moves it on.
pub struct Active;

/// Session state: the session's model and configuration options have
/// been applied, and the session can be prompted.
///
/// A prompted session stays configured: further prompts continue the
/// same session.
pub struct Configured;

/// Session state: the agent has acknowledged `session/close`.
///
/// No further prompts are possible, but the session can still be
/// [`deleted`](Closed::delete) when the agent supports it.
pub struct Closed;

/// Session state: the agent has acknowledged `session/delete`.
///
/// Terminal: the session no longer exists on the agent side.
pub struct Deleted;

/// A session in a given state.
///
/// Every `Session` holds a sender into the connection's new-session
/// channel: a live session keeps the connection open, and the connection
/// shuts down once the client and all sessions are gone.
pub struct Session<S> {
    id: SessionId,
    /// The model selection the agent reported for the session, if any;
    /// a successful [`set_model`](Active::set_model) updates it. The
    /// lock keeps `set_model` on `&self`: sessions live behind `Arc`s.
    model: RwLock<Option<ModelSelection>>,
    /// The session's other configuration options, as reported with the
    /// session. They are not expected to change during a run.
    config_options: RwLock<Vec<ConfigOption>>,
    commands: mpsc::Sender<SessionCommand>,
    keepalive: mpsc::Sender<NewSessionCommand>,
    task: JoinHandle<Result<(), Error>>,
    state: PhantomData<S>,
}

impl<S> Session<S> {
    /// The protocol session id.
    #[must_use]
    pub fn id(&self) -> &SessionId {
        &self.id
    }

    /// The model the agent reported as the session's current one, if
    /// any.
    #[must_use]
    pub fn model(&self) -> Option<String> {
        let guard = self.model.read().ok()?;
        let selection = guard.as_ref()?;
        selection.current().map(str::to_owned)
    }

    /// The model selection the agent reported for the session, if any:
    /// the config option to set the model through, and the values it
    /// accepts.
    ///
    /// # Panics
    /// Panics when the selection lock is poisoned.
    #[must_use]
    pub fn model_selection(&self) -> Option<ModelSelection> {
        self.model.read().expect("the model lock is sound").clone()
    }

    /// Moves the handle into the next lifecycle state.
    fn into_state<T>(self) -> Session<T> {
        Session {
            id: self.id,
            model: self.model,
            config_options: self.config_options,
            commands: self.commands,
            keepalive: self.keepalive,
            task: self.task,
            state: PhantomData,
        }
    }
}

impl Client<Connected> {
    /// Creates a session for the given working directory, attaching the
    /// given MCP servers to it.
    ///
    /// A connection serves any number of sessions; every call adds one
    /// more. The client stays usable, and each session keeps the
    /// connection open on its own.
    pub async fn new_session(
        &self,
        cwd: PathBuf,
        servers: McpServers,
        system_prompt: Option<super::SystemPrompt>,
    ) -> Result<Session<Active>, Error> {
        let new_session_tx = self.state.new_session_tx.clone();
        let NewSessionReply {
            id,
            model,
            config_options,
            commands,
            task,
        } = request(&new_session_tx, |reply| NewSessionCommand {
            cwd,
            servers,
            system_prompt,
            reply,
        })
        .await?;
        Ok(Session {
            id,
            model: RwLock::new(model),
            config_options: RwLock::new(config_options),
            commands,
            keepalive: new_session_tx,
            task,
            state: PhantomData,
        })
    }
}

impl Session<Active> {
    /// The session's configuration options other than the model
    /// selection, in the order the agent reported them.
    ///
    /// # Panics
    /// Panics when the options lock is poisoned.
    #[must_use]
    pub fn config_options(&self) -> Vec<ConfigOption> {
        self.config_options
            .read()
            .expect("the options lock is sound")
            .clone()
    }
}

/// Why a session could not be configured as requested.
///
/// The variants carry the menu the agent reported, so the caller can
/// say what *is* offered, not only what failed.
#[derive(Debug)]
pub enum ConfigureError {
    /// The agent reports no model selection to configure.
    NoModelSelection,
    /// The agent's model menu does not offer the model.
    ModelNotOffered {
        /// The model ids the agent offers.
        offered: Vec<String>,
    },
    /// The agent rejected the model selection.
    ModelRejected(Error),
    /// The agent reports no option with the key.
    UnknownOption {
        /// The requested key.
        key: String,
        /// The option names the agent reports.
        offered: Vec<String>,
    },
    /// The option's menu does not offer the value.
    ValueNotOffered {
        /// The requested key.
        key: String,
        /// The requested value.
        value: String,
        /// The values the option offers.
        offered: Vec<String>,
    },
    /// The agent rejected the option selection.
    Rejected {
        /// The requested key.
        key: String,
        /// The requested value.
        value: String,
        /// The agent's rejection.
        error: Error,
    },
}

/// Joins the offered values, or names their absence.
fn offered_list(offered: &[String], none: &str) -> String {
    if offered.is_empty() {
        none.to_owned()
    } else {
        offered.join(", ")
    }
}

impl fmt::Display for ConfigureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoModelSelection => write!(
                formatter,
                "the agent does not offer a model selection, so no model can be selected"
            ),
            Self::ModelNotOffered { offered } => write!(
                formatter,
                "the agent offers the models [{}], not the requested one",
                offered_list(offered, "no known values")
            ),
            Self::ModelRejected(error) => {
                write!(formatter, "the agent rejected the model: {error}")
            }
            Self::UnknownOption { key, offered } => write!(
                formatter,
                "the agent reports the options [{offered}], not `{key}`",
                offered = offered_list(offered, "none")
            ),
            Self::ValueNotOffered {
                key,
                value,
                offered,
            } => write!(
                formatter,
                "the option `{key}` offers the values [{}], not `{value}`",
                offered_list(offered, "no known values")
            ),
            Self::Rejected { key, value, error } => {
                write!(formatter, "the agent rejected `{key}={value}`: {error}")
            }
        }
    }
}

impl std::error::Error for ConfigureError {}

impl Session<Active> {
    /// Applies the session's requested configuration — the model and
    /// the configuration options — and yields the session as
    /// [`Configured`], the only state that can be prompted.
    ///
    /// A requested model must be in the selection the agent reported,
    /// and each option key must match a reported option's id or name
    /// with an offered value; otherwise the request is rejected without
    /// touching the wire. A set the agent rejects is an error, too —
    /// the session stays unconfigured and is dropped.
    ///
    /// # Errors
    /// Errors with [`ConfigureError`] when the model or an option is
    /// not offered, or when the agent rejects a set.
    #[allow(
        clippy::result_large_err,
        reason = "the error carries the agent's protocol error inline; configuration runs once per session, off the hot path"
    )]
    pub async fn configured(
        self,
        model: Option<&str>,
        options: &[(String, String)],
    ) -> Result<Session<Configured>, ConfigureError> {
        if let Some(model) = model {
            let Some(selection) = self.model_selection() else {
                return Err(ConfigureError::NoModelSelection);
            };
            if !selection.contains(model) {
                return Err(ConfigureError::ModelNotOffered {
                    offered: selection.values().map(str::to_owned).collect(),
                });
            }
            self.set_model(model)
                .await
                .map_err(ConfigureError::ModelRejected)?;
        }
        for (key, value) in options {
            let reported = self.config_options();
            let Some(option) = reported
                .iter()
                .find(|option| option.id == *key || option.name == *key)
                .cloned()
            else {
                return Err(ConfigureError::UnknownOption {
                    key: key.clone(),
                    offered: reported
                        .iter()
                        .map(|option| option.name.as_str().to_owned())
                        .collect(),
                });
            };
            if !option
                .values
                .iter()
                .any(|(candidate, _)| candidate == value)
            {
                return Err(ConfigureError::ValueNotOffered {
                    key: key.clone(),
                    value: value.clone(),
                    offered: option
                        .values
                        .iter()
                        .map(|(candidate, _)| candidate.clone())
                        .collect(),
                });
            }
            self.set_config_option(key, value)
                .await
                .map_err(|error| ConfigureError::Rejected {
                    key: key.clone(),
                    value: value.clone(),
                    error,
                })?;
        }
        Ok(self.into_state())
    }
}

impl Session<Configured> {
    /// Sends a prompt and waits for the turn to complete.
    ///
    /// The session stays configured: further prompts may follow on the
    /// same session.
    pub async fn prompt(&self, text: String) -> Result<TurnOutcome, Error> {
        let response: PromptResponse = request(&self.commands, |reply| SessionCommand::Prompt {
            text,
            reply,
        })
        .await?;
        Ok(TurnOutcome {
            stop_reason: stop_kind(response.stop_reason),
        })
    }

    /// Asks the agent to cancel the session's running turn.
    ///
    /// The cancel is a request, not a kill switch: the agent ends the
    /// turn with its cancelled stop, which surfaces through the
    /// running prompt's result like any other stop. A turn that never
    /// stops cannot be stopped by this; the connection's shutdown can.
    pub async fn cancel(&self) -> Result<(), Error> {
        request(&self.commands, |reply| SessionCommand::Cancel { reply }).await
    }

    /// Sends the `session/close` request to the agent and waits for the
    /// acknowledgment.
    ///
    /// The session becomes [`Closed`]: no further prompts can be sent,
    /// but a closed session can still be deleted. The connection stays
    /// open for the other sessions.
    pub async fn close(self) -> Result<Session<Closed>, Error> {
        request(&self.commands, |reply| SessionCommand::Close { reply }).await?;
        Ok(self.into_state())
    }
}

impl Session<Active> {
    /// Selects the session's model through the config option the agent
    /// reported with the session.
    ///
    /// The reply is the model the agent reports as current after the
    /// change; the session's own model is reconciled to it. An agent
    /// that reported no model option, or that rejects the value,
    /// returns an error.
    pub async fn set_model(&self, value: &str) -> Result<String, Error> {
        let current = request(&self.commands, |reply| SessionCommand::SetModel {
            value: value.to_owned(),
            reply,
        })
        .await?;
        let Some(current) = current else {
            return Err(
                Error::internal_error().data("the agent reported no model after the change")
            );
        };
        if let Some(selection) = self
            .model
            .write()
            .expect("the model lock is sound")
            .as_mut()
        {
            // The agent's answer is authoritative; the selection's
            // option id and values stay as reported at creation.
            selection.current = current.clone().into();
        }
        Ok(current)
    }

    /// Selects a session configuration option by its id or its name —
    /// whichever matches an option the agent reported with the session.
    ///
    /// The reply is the option's current value as the agent reports it
    /// after the change. An unknown option, or a value the agent
    /// rejects, returns an error.
    ///
    /// # Errors
    /// Errors when no reported option matches `key`, or when the agent
    /// rejects the set.
    pub async fn set_config_option(&self, key: &str, value: &str) -> Result<String, Error> {
        let Some(option) = self
            .config_options()
            .iter()
            .find(|option| option.id == key || option.name == key)
            .cloned()
        else {
            return Err(Error::invalid_params().data(format!(
                "the session reports no configuration option `{key}`"
            )));
        };
        let config_id = option.id.clone();
        let current = request(&self.commands, |reply| SessionCommand::SetConfigOption {
            config_id: config_id.clone(),
            value: value.to_owned(),
            reply,
        })
        .await?;
        if let Some(current) = &current
            && let Some(option) = self
                .config_options
                .write()
                .expect("the options lock is sound")
                .iter_mut()
                .find(|option| option.id == config_id)
        {
            option.current = current.clone();
        }
        current.ok_or_else(|| {
            Error::internal_error()
                .data("the agent reported no value for the option after the change")
        })
    }

    /// Sends the `session/close` request to the agent and waits for the
    /// acknowledgment.
    ///
    /// The session becomes [`Closed`]: no further prompts can be sent,
    /// but a closed session can still be deleted. The connection stays
    /// open for the other sessions.
    pub async fn close(self) -> Result<Session<Closed>, Error> {
        request(&self.commands, |reply| SessionCommand::Close { reply }).await?;
        Ok(self.into_state())
    }
}

impl Session<Closed> {
    /// Sends the `session/delete` request to the agent and waits for the
    /// acknowledgment.
    ///
    /// When the agent did not advertise session deletion support during
    /// initialization, the request is rejected with
    /// [`Error::method_not_found`] without touching the wire. A deleted
    /// session is terminal.
    pub async fn delete(self) -> Result<Session<Deleted>, Error> {
        request(&self.commands, |reply| SessionCommand::Delete { reply }).await?;
        Ok(self.into_state())
    }
}
