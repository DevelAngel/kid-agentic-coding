//! The workflow runner: the runtime coordinator between the TUI and the
//! ACP session.
//!
//! The runner composes the user's prompts through the programming
//! workflow's prompt policy, sends them to the main session, and observes
//! the tool results as they stream in. A `git_commit_with_fix` entry
//! request diverts the run into a delegated commit-fix session: the
//! runner opens a second ACP session with the workspace tools attached,
//! lets it commit, and resumes the programming workflow — or gives up on
//! the fix — when the fix session's turn ends. A successful `git_commit`
//! is the fix's completion fact, the fix agent's `commit_fix_abort` its
//! abort fact, both observed in-process through the git
//! tools' channel. The entry request's verdict is answered only once
//! the fix workflow reaches its finite state, so the entry tool stays
//! pending for the whole fix session.
//!
//! The agent chooses the Git repository the fix runs in via the entry
//! request's directory. The fix session's MCP servers start only when
//! the workflow begins, bound to that repository, and are dropped when
//! the fix ends — a workspace holding several Git repositories spawns
//! its tooling per repo, and only on demand.
//!
//! The adapter's events are fanned out by [`spawn_event_fanout`]: the raw
//! events go to the presentation, the finished tool facts to the runner.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use agent_client_protocol::Error as AcpError;
use kid_agentic_coding_acp::{
    AgentEvent, Client, Connected, HttpServer, McpServers, Observation, ServerUrl, SessionId,
    ToolOutcome, TurnOutcome,
    session::{Active, Session},
};
use kid_agentic_coding_commit_fix_open_mcp::{CommitFixRequest, CommitFixVerdict};
use kid_agentic_coding_git_tools_mcp::ToolFinished;
use kid_agentic_coding_paths::Directory;
use kid_agentic_coding_rust_tools_mcp as rust_tools;
use kid_agentic_coding_tui::{RepoPath, TurnReport};
use kid_agentic_coding_workflow::{
    CommitFix, Completed, Defined, Programming, Running, SessionContract, Started, Tool, ToolEvent,
    ToolResult, Workflow, WorkflowCompletionReason, WorkflowName, WorkflowPromptProvider,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{self, JoinError, JoinHandle};

use crate::AgentOptions;

/// The result of a prompt turn on an ACP session.
type TurnResult = Result<TurnOutcome, AcpError>;

/// A prompt turn in flight: the wrapper task reports the inner turn's
/// result, tagged with its session, to the run loop.
type Turn = JoinHandle<()>;

/// A polled turn: the turn's result, or a task failure.
type TurnJoin = Result<TurnResult, JoinError>;

/// Drives the programming workflow with a delegated commit-fix.
pub struct Runner {
    workflow: Workflow<Programming, Defined>,
    client: Arc<Client<Connected>>,
    cwd: Directory,
    /// The channel the lazily started fix-session git tools report to.
    git_events: mpsc::Sender<ToolFinished>,
    /// The agent the commit-fix sessions run on: its own command and
    /// model, distinct from the main session's.
    commit_fix: AgentOptions,
}

impl Runner {
    /// Creates a runner for the programming workflow.
    ///
    /// The commit-fix session's MCP servers are not started here: they
    /// start per fix, bound to the Git repository the agent chose, when
    /// the workflow begins.
    #[must_use]
    pub fn new(
        workflow: Workflow<Programming, Defined>,
        client: Arc<Client<Connected>>,
        cwd: Directory,
        git_events: mpsc::Sender<ToolFinished>,
        commit_fix: AgentOptions,
    ) -> Self {
        Self {
            workflow,
            client,
            cwd,
            git_events,
            commit_fix,
        }
    }

    /// The workflow's name.
    #[must_use]
    pub fn name(&self) -> WorkflowName {
        self.workflow.definition().name()
    }

    /// Runs the drive: sends the composed prompts to `session` and
    /// reports each turn to `reports` until the workflow completes, the
    /// prompt channel closes, or a server channel closes.
    ///
    /// `entry` carries the commit-fix entry requests; `git` carries the
    /// finished git tools of the fix sessions; `interrupts` carries the
    /// session ids whose running turns the user wants stopped.
    pub async fn run(self, session: Arc<Session<Active>>, channels: RunChannels) {
        let RunChannels {
            mut prompts,
            mut tools,
            mut entry,
            mut git,
            mut interrupts,
            reports,
            view,
            tool_facts,
        } = channels;
        let Runner {
            workflow,
            client,
            cwd,
            git_events,
            commit_fix,
        } = self;
        // The main session's system prompt, prepended to the first
        // prompt when the agent lacks the `systemPrompt` capability:
        // the contract reaches the agent one way or the other, and the
        // TUI shows it as the system prompt either way.
        let system_prompt = client
            .supports_system_prompt()
            .then(|| workflow.system_prompt());
        let mut state = State {
            system_prompt,
            main_turn: None,
            running_fixes: HashMap::new(),
            finished_fixes: HashMap::new(),
            fix_sessions: HashMap::new(),
        };
        // The drive lives outside the state, as a loop-local binding:
        // its type state transitions consume it, and rebinding keeps it
        // present at every point of the run — an absent drive is
        // unrepresentable, so a tool result is never silently skipped.
        let mut drive = Drive::First(workflow.start());
        // The turns' results arrive tagged with their session: the
        // main session's and every fix session's turns report through
        // one channel. A sender stays with the loop, so the channel
        // closes only when the run ends.
        let (turns_tx, mut turns) = mpsc::channel(32);
        // The slot a prompt waits in while a turn or a fix is in
        // flight: the channel's capacity of one makes "at most one
        // buffered prompt" structural, and `try_send` refuses a second
        // prompt with a typed `Full` error instead of a convention.
        let (pending_tx, mut pending_rx) = mpsc::channel(1);
        'run: loop {
            let control = tokio::select! {
                // Entry and git events are delivered before the turns'
                // outcomes, so they must be observed first.
                biased;
                request = entry.recv() => Control::Entry(request),
                finished = git.recv() => Control::Git(finished),
                event = tools.recv() => Control::Tool(event),
                interrupt = interrupts.recv() => Control::Interrupt(interrupt),
                settled = turns.recv() => Control::Turn(settled),
                prompt = prompts.recv() => Control::Prompt(prompt),
            };
            match control {
                Control::Interrupt(Some(id)) => {
                    // The interrupt is a request, not a kill switch: the
                    // agent ends the turn with its cancelled stop, which
                    // arrives as this turn's outcome.
                    if session.id() == &id {
                        let _ = session.cancel().await;
                    } else if let Some(fix_session) = fix_session(&state, &id) {
                        let _ = fix_session.cancel().await;
                    }
                }
                Control::Interrupt(None) => {
                    // The viewer is gone; the run is over.
                    break 'run;
                }
                Control::Entry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    if let Some(fix) = open_fix(
                        &cwd,
                        &commit_fix,
                        &drive,
                        &Fixes {
                            running: &state.running_fixes,
                            finished: &state.finished_fixes,
                        },
                        &git_events,
                        &presentation,
                        request,
                    )
                    .await
                    {
                        state.hold_running(fix);
                    }
                }
                Control::Entry(None)
                | Control::Git(None)
                | Control::Tool(None)
                | Control::Prompt(None)
                | Control::Turn(None) => {
                    // A channel the runner depends on closed: the run is
                    // over.
                    break 'run;
                }
                Control::Git(Some(finished)) => {
                    apply_git_fact(&mut state, &finished);
                }
                Control::Tool(Some(event)) => {
                    if let ToolEvent::Result(result) = &event {
                        tracing::debug!(?result, "tool result");
                        // The transition consumes the drive; rebinding
                        // keeps it present for the next iteration.
                        let (completed, updated) = drive.observe(result);
                        let completion_text = updated.completion_text();
                        drive = updated;
                        // The run ends once the workflow completed
                        // and nothing is in flight.
                        if completed && state.main_turn.is_none() && state.fixes_settled() {
                            let text = completion_text.expect("the workflow just completed");
                            if reports.send(TurnReport::Ended(text)).await.is_err() {
                                break 'run;
                            }
                            break 'run;
                        }
                    }
                }
                Control::Turn(Some((id, joined))) => {
                    if session.id() == &id {
                        state.main_turn = None;
                        let outcome = settle(joined);
                        if reports
                            .send(TurnReport::Finished {
                                session: session.id().clone(),
                                result: outcome,
                            })
                            .await
                            .is_err()
                        {
                            break 'run;
                        }
                        if drive.is_completed() {
                            let text = drive
                                .completion_text()
                                .expect("the workflow just completed");
                            if reports.send(TurnReport::Ended(text)).await.is_err() {
                                break 'run;
                            }
                            break 'run;
                        }
                        // A prompt that arrived while the turn ran goes
                        // out now, unless fixes are still active.
                        if let Ok((target, prompt)) = pending_rx.try_recv() {
                            if state.fixes_settled() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            } else {
                                // The slot was just drained, so the
                                // prompt fits back in.
                                let _ = pending_tx.try_send((target, prompt));
                            }
                        }
                    } else if let Some(repo) = state.fix_sessions.get(&id).cloned() {
                        // The fix's last tool results may still be in
                        // flight; drain them before settling, so a final
                        // successful commit completes the workflow. The
                        // other fixes' facts are observed as they arrive.
                        while let Ok(finished) = git.try_recv() {
                            apply_git_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the fix tab right away, whatever
                        // happens next.
                        if reports
                            .send(TurnReport::Finished {
                                session: id.clone(),
                                result: outcome,
                            })
                            .await
                            .is_err()
                        {
                            break 'run;
                        }
                        // The fix is either terminal — its workflow
                        // reached a finite state, in the finished map —
                        // or still running, awaiting intervention.
                        if let Some(mut fix) = state.take_finished(&repo) {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_fix(&fix).await;
                            fix.answer();
                            // The session is closed; the viewer strikes
                            // the tab through and stops prompting it.
                            if reports
                                .send(TurnReport::Closed {
                                    session: id.clone(),
                                })
                                .await
                                .is_err()
                            {
                                break 'run;
                            }
                            // A prompt that arrived while a fix ran goes
                            // out now; the fix session is closed, unless
                            // the workflow has completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(fix) = state.running_fixes.get_mut(&repo) {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the fix session stays alive, and the
                            // next prompt typed into its tab continues it.
                            tracing::info!(
                                "commit-fix turn ended without completion; awaiting intervention"
                            );
                            fix.turn = None;
                        }
                    }
                }
                Control::Prompt(Some((target, prompt))) => {
                    // A prompt typed into a fix tab drives that fix
                    // session; everything else drives the main session.
                    // The viewer locks the input while a turn is in
                    // flight, so the fix's turn has ended; a follow-up
                    // turn continues the fix session — whether its
                    // workflow is still running or already finished.
                    if let Some(id) = &target
                        && park_fix_turn(&mut state, id, &prompt, &turns_tx)
                    {
                        continue 'run;
                    }
                    // The viewer keeps prompting closed workflow tabs,
                    // so a target that matches no live session here is
                    // a bug, not a main-conversation prompt.
                    if let Some(id) = &target
                        && session.id() != id
                    {
                        tracing::warn!(session = %id, "ignoring a prompt for an unknown session");
                        continue 'run;
                    }
                    if state.main_turn.is_some() || !state.fixes_settled() {
                        // The prompt waits for the in-flight turn or fix
                        // to end. A second one is refused by the slot's
                        // capacity: the presentation only buffers one.
                        if let Err(error) = pending_tx.try_send((target, prompt)) {
                            match error {
                                mpsc::error::TrySendError::Full(_) => {
                                    tracing::warn!(
                                        "dropped a prompt that arrived while another was pending"
                                    );
                                }
                                mpsc::error::TrySendError::Closed(_) => break 'run,
                            }
                        }
                    } else {
                        let (updated, notice) =
                            start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                        drive = updated;
                        if let Some(text) = notice {
                            // The workflow has completed; no further prompts.
                            let _ = reports.send(TurnReport::Ended(text)).await;
                            break 'run;
                        }
                    }
                }
            }
        }
    }
}

/// Opens a commit-fix session for `request`, returning it on success.
///
/// The agent's directory decides where the fix runs: a relative path
/// resolves against `cwd`, and the directory must be a Git repository.
/// Only then the fix session's MCP servers start, bound to the
/// repository root, and the session opens with that root as its
/// directory. On failure the verdict is `Ignored` (the drive is not
/// running) or `Rejected` (the request is invalid, the directory is
/// not a Git repository, a fix is already active for the repository,
/// or the session failed), and `None` is returned so the main
/// conversation can continue.
///
/// The presentation ends a fix session reports to and streams through:
/// the fix's turn reports, and the fanout targets its events reuse.
/// The two maps of fixes in flight: the ones whose workflows are
/// still running, and the ones that already reached their finite
/// state, waiting for their turn to end.
struct Fixes<'a> {
    running: &'a HashMap<Directory, Fix<Ongoing>>,
    finished: &'a HashMap<Directory, Fix<Terminal>>,
}

async fn open_fix(
    cwd: &Directory,
    commit_fix: &AgentOptions,
    drive: &Drive<Programming>,
    fixes: &Fixes<'_>,
    git_events: &mpsc::Sender<ToolFinished>,
    presentation: &Presentation<'_>,
    request: CommitFixRequest,
) -> Option<Fix<Ongoing>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(CommitFixVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match kid_agentic_coding_workflow::CommitFixRequest::new(
        &request.directory,
        &request.tldr,
        &request.why,
        &request.what,
        request.amend,
    ) {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the commit-fix request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!(
                    "the fix directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The repository root is where the tools bind; `git` has just
    // resolved it, so wrapping it is the only check left to make.
    let repo = match git_repo_root(directory.as_path()).await {
        Ok(root) => match Directory::new(root) {
            Ok(repo) => repo,
            Err(error) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: format!("the repository root is not a usable directory: {error}"),
                });
                return None;
            }
        },
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!(
                    "the fix directory `{}` is not a Git repository: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The per-repo invariant: one commit-fix workflow per repository.
    // A second request for the same repository is an error the entry
    // tool reports, so the calling agent can react. The maps of fixes
    // make the invariant structural: two fixes per repository cannot
    // be held.
    let active = fixes
        .running
        .get(&repo)
        .map(|fix| &fix.repo)
        .or_else(|| fixes.finished.get(&repo).map(|fix| &fix.repo));
    if let Some(active) = active {
        let _ = request.verdict.send(CommitFixVerdict::Rejected {
            reason: format!(
                "a commit-fix session is already active for the repository {}",
                active.as_path().display()
            ),
        });
        return None;
    }
    // The presentation shows the repository relative to the workspace
    // root; a repository outside it keeps its absolute path.
    let shown = RepoPath::relative_to(repo.as_path(), cwd.as_path());
    let call = CommitFix::entry_call(&entry);
    let started = match running.enter(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the commit-fix request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The fix session's servers start now, bound to the chosen
    // repository, and are dropped when the fix ends.
    let git_server =
        match kid_agentic_coding_git_tools_mcp::serve(git_events.clone(), repo.clone()).await {
            Ok(server) => server,
            Err(error) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: format!("the fix session's git tools could not be started: {error}"),
                });
                return None;
            }
        };
    let mut fix_servers = vec![HttpServer {
        name: kid_agentic_coding_git_tools_mcp::SERVER_NAME.to_owned(),
        url: ServerUrl::new(git_server.url.clone())
            .expect("the bound git tools server advertises a loopback http URL"),
    }];
    // The rust tools attach to a fix session only when the repository
    // holds a Rust project.
    let mut rust_server = None;
    if rust_tools::is_rust_workspace(repo.as_path()) {
        match rust_tools::serve(repo.clone()).await {
            Ok(server) => {
                fix_servers.push(HttpServer {
                    name: rust_tools::SERVER_NAME.to_owned(),
                    url: ServerUrl::new(server.url.clone())
                        .expect("the bound rust tools server advertises a loopback http URL"),
                });
                rust_server = Some(server);
            }
            Err(error) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: format!("the fix session's rust tools could not be started: {error}"),
                });
                return None;
            }
        }
    }
    // The fix runs in its own agent process: OpenCode registers the MCP
    // servers of a session for the whole instance, so a session on the
    // main process would also see the entry tool — and the fix agent
    // might call it instead of committing. The process comes from the
    // commit-fix workflow's own agent options, so the fix can run on a
    // different binary than the main conversation.
    let (fix_events_tx, fix_events_rx) = mpsc::channel(32);
    spawn_event_fanout(
        fix_events_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
    );
    let fix_client = Arc::new(
        match Client::new(commit_fix.command.as_str())
            .connect(fix_events_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: format!("the fix session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The fix session opens with the workflow's contract as its system
    // prompt: which tool ends the session, which aborts it. The entry
    // request's data stays in the first prompt. An agent without the
    // `systemPrompt` capability gets the contract prepended to its
    // first prompt instead; the TUI shows it as the system prompt
    // either way. The contract was validated in the workflow crate;
    // the boundary to the agent protocol re-checks it, and a failure
    // rejects the entry request instead of panicking.
    let supports_system_prompt = fix_client.supports_system_prompt();
    let system_prompt =
        match kid_agentic_coding_acp::SystemPrompt::new(started.system_prompt().as_str()) {
            Ok(system_prompt) => system_prompt,
            Err(_) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: "the commit-fix workflow's contract is empty".to_owned(),
                });
                return None;
            }
        };
    let session = match fix_client
        .new_session(
            repo.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: fix_servers,
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(fix_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session could not be started: {error}"),
            });
            return None;
        }
    };
    // The fix's model was validated at startup; a failure here is the
    // agent drifting from its menu, so the fix runs on the agent's
    // default instead of failing the entry request.
    if let Some(model) = &commit_fix.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the commit-fix model; running on the agent's default");
    }
    for (key, value) in &commit_fix.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the commit-fix option; running on the agent's default");
        }
    }
    let text = started.initial_prompt().into_inner();
    let session = Arc::new(session);
    // The tab exists before the first event of the new session: the
    // viewer switches to it and sees the turn from the start. The
    // system prompt is reported with the start, so the tab shows it
    // above the initial prompt — also when the agent lacked the
    // `systemPrompt` capability and the contract traveled inside the
    // prompt instead.
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: started.definition().name().to_string(),
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: Some(started.system_prompt().as_str().to_owned()),
        })
        .await;
    // Without the capability the contract travels with the data: the
    // system prompt opens the first prompt.
    let text = if supports_system_prompt {
        text
    } else {
        format!("{}\n\n{text}", system_prompt.as_str())
    };
    let turn = spawn_turn(
        &session,
        Prompt(text.clone()),
        session.id().clone(),
        presentation.turns,
    );
    // The entry tool stays pending until the workflow's finite state:
    // the verdict is answered when the fix completes, in the fix-turn
    // handler.
    Some(Fix {
        client: fix_client,
        session,
        repo,
        verdict: Some(request.verdict),
        turn: Some(turn),
        git_server,
        rust_server,
        phase: Ongoing(started.run()),
    })
}

/// The presentation ends a fix session reports to and streams through.
struct Presentation<'a> {
    /// The turn reports for the presentation.
    reports: &'a mpsc::Sender<TurnReport>,
    /// The fanout's presentation target, reused for the fix client's
    /// events.
    view: &'a mpsc::Sender<AgentEvent>,
    /// The fanout's tool-fact target, reused for the fix client's
    /// events.
    tool_facts: &'a mpsc::Sender<ToolEvent>,
    /// The channel the fix's turns report their results to.
    turns: &'a mpsc::Sender<(SessionId, TurnJoin)>,
}

/// Resolves `directory` to the Git repository it belongs to.
///
/// The resolution runs `git rev-parse --show-toplevel` in the
/// directory; its output is the repository root.
async fn git_repo_root(directory: &Path) -> Result<PathBuf, String> {
    let directory = directory.to_path_buf();
    let output = task::spawn_blocking(move || {
        Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .current_dir(&directory)
            .stdin(Stdio::null())
            .output()
    })
    .await
    .map_err(|error| format!("the git probe could not be run: {error}"))?
    .map_err(|error| format!("git could not be executed: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git rev-parse failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let root = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if root.is_empty() {
        return Err("git rev-parse printed no repository root".to_owned());
    }
    Ok(PathBuf::from(root))
}

/// Composes `prompt` through the drive and starts the main session's
/// turn. Takes the drive by value — its type state transition consumes
/// it — and returns the updated drive, plus the completion notice when
/// the workflow has completed and the prompt cannot be composed.
fn start_main_turn(
    state: &mut State,
    drive: Drive<Programming>,
    session: &Arc<Session<Active>>,
    prompt: String,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> (Drive<Programming>, Option<String>) {
    let first = matches!(drive, Drive::First(_));
    let (text, drive) = drive.compose(prompt);
    let completion_text = drive.completion_text();
    let notice = match text {
        Some(text) => {
            // Without the capability the contract travels with the
            // data: the system prompt opens the first prompt.
            let text = carry_system_prompt(&state.system_prompt, first, text);
            state.main_turn = Some(spawn_turn(
                session,
                Prompt(text),
                session.id().clone(),
                turns,
            ));
            None
        }
        None => completion_text,
    };
    (drive, notice)
}

/// Prepends the main session's system prompt to the first prompt when
/// the agent lacks the `systemPrompt` capability: the contract travels
/// with the data one way or the other.
fn carry_system_prompt(
    system_prompt: &Option<SessionContract>,
    first: bool,
    text: String,
) -> String {
    match (system_prompt, first) {
        (Some(system_prompt), true) => format!("{system_prompt}\n\n{text}"),
        _ => text,
    }
}

/// Spawns a prompt turn on the session, reporting its result tagged
/// with `id` to the run loop.
fn spawn_turn(
    session: &Arc<Session<Active>>,
    text: Prompt,
    id: SessionId,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> Turn {
    let session = session.clone();
    let turns = turns.clone();
    task::spawn(async move {
        // The inner task captures a panic as a `JoinError`, so a
        // panicking turn is reported as a failed turn.
        let joined = task::spawn(async move { session.prompt(text.0).await }).await;
        let _ = turns.send((id, joined)).await;
    })
}

/// A prompt the runner sends to an ACP session: the workflow's prompt
/// policy composed it, so it is never raw user input.
#[derive(Clone, Debug)]
struct Prompt(String);

/// Settles a polled turn: the turn's outcome or a failure message.
fn settle(joined: TurnJoin) -> Result<TurnOutcome, String> {
    joined
        .map_err(|_| "the turn task panicked".to_owned())
        .and_then(|turn| turn.map_err(|error| error.to_string()))
}

/// The run's state: the main session's turn in flight, and the
/// commit-fix sessions, one per repository at most.
///
/// The drive is not part of the state: it lives as a loop-local
/// binding in [`Runner::run`], whose type state transitions consume
/// and rebind it, so an absent drive is unrepresentable. A fix no
/// longer holds the workflow that entered it, so fixes for different
/// repositories can be in flight at once.
struct State {
    /// The main session's system prompt, prepended to the first
    /// prompt when the agent lacks the `systemPrompt` capability.
    system_prompt: Option<SessionContract>,
    /// The main session's turn in flight, if any.
    main_turn: Option<Turn>,
    /// The commit-fix sessions whose workflow is still running, at
    /// most one per repository.
    running_fixes: HashMap<Directory, Fix<Ongoing>>,
    /// The commit-fix sessions whose workflow reached its finite
    /// state, waiting for their turn to end.
    finished_fixes: HashMap<Directory, Fix<Terminal>>,
    /// The fix sessions' ids and their repositories: the index the
    /// runner routes by session id with, kept in step with the two
    /// maps of fixes.
    fix_sessions: HashMap<SessionId, Directory>,
}

impl State {
    /// Whether no fix session is in flight.
    fn fixes_settled(&self) -> bool {
        self.running_fixes.is_empty() && self.finished_fixes.is_empty()
    }

    /// Holds the fix in the running map, indexing its session.
    fn hold_running(&mut self, fix: Fix<Ongoing>) {
        self.fix_sessions
            .insert(fix.session.id().clone(), fix.repo.clone());
        self.running_fixes.insert(fix.repo.clone(), fix);
    }

    /// Holds the fix in the finished map, indexing its session.
    fn hold_finished(&mut self, fix: Fix<Terminal>) {
        self.fix_sessions
            .insert(fix.session.id().clone(), fix.repo.clone());
        self.finished_fixes.insert(fix.repo.clone(), fix);
    }

    /// Takes the finished fix for `repo`, dropping its session's index.
    fn take_finished(&mut self, repo: &Directory) -> Option<Fix<Terminal>> {
        let fix = self.finished_fixes.remove(repo)?;
        self.fix_sessions.remove(fix.session.id());
        Some(fix)
    }
}

/// Applies a finished git tool to the running fix it belongs to,
/// parking the fix in the finished map when its workflow reaches a
/// finite state. A fact whose fix is not running — an unknown
/// repository, or a fix that already finished — is stale and dropped.
fn apply_git_fact(state: &mut State, finished: &ToolFinished) {
    let Some(fix) = state.running_fixes.remove(&finished.repo) else {
        return;
    };
    match fix.observe(finished) {
        // The workflow reached its finite state: the fix waits in the
        // finished map for its turn to end.
        Observed::Terminal(fix) => {
            state.hold_finished(fix);
        }
        // The fact did not end the workflow: the fix keeps running.
        Observed::Ongoing(fix) => {
            state.hold_running(fix);
        }
    }
}

/// The session of the fix whose session is `id`, in either phase.
fn fix_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
    let repo = state.fix_sessions.get(id)?;
    if let Some(fix) = state.running_fixes.get(repo) {
        return Some(fix.session.clone());
    }
    state
        .finished_fixes
        .get(repo)
        .map(|fix| fix.session.clone())
}

/// Parks a follow-up turn on the fix whose session is `id`, whether
/// the fix is still running or already finished: the session lives
/// across turns in both phases. Returns whether the fix was found.
fn park_fix_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some((repo, session)) = state
        .fix_sessions
        .get(id)
        .cloned()
        .zip(fix_session(state, id))
    else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the fix
    // sits in exactly one of them.
    if let Some(fix) = state.running_fixes.get_mut(&repo) {
        fix.turn = Some(turn);
        true
    } else if let Some(fix) = state.finished_fixes.get_mut(&repo) {
        fix.turn = Some(turn);
        true
    } else {
        false
    }
}

/// A commit-fix session in flight, in one of two phases.
///
/// The phases are type states: an [`Ongoing`] fix observes git facts
/// and transitions to a [`Terminal`] fix when its workflow reaches its
/// finite state — a successful `git_commit` commits it, the fix
/// agent's `commit_fix_abort` abandons it. A terminal fix has no
/// transitions left, so a fact arriving after the end is
/// unrepresentable and dropped by the routing in [`apply_git_fact`].
struct Fix<Phase> {
    /// The fix's own agent process; shut down when the fix ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Active>>,
    /// The repository the fix runs in: its identity among the fixes
    /// in flight, and the routing key of its git tools' facts.
    repo: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<CommitFixVerdict>>,
    /// The fix session's turn, while one is in flight. The session
    /// lives across turns until the completion tool ends it, so the
    /// slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the fix session's MCP servers alive; dropped with the fix.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the fix session"
    )]
    git_server: kid_agentic_coding_git_tools_mcp::RunningServer,
    #[allow(
        dead_code,
        reason = "the rust tools server lives as long as the fix session"
    )]
    rust_server: Option<rust_tools::RunningServer>,
    /// The fix's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of a fix whose workflow is still running.
struct Ongoing(Workflow<CommitFix, Running>);

/// Phase of a fix whose workflow reached a finite state. Terminal:
/// no transition leaves this phase.
enum Terminal {
    /// The completion tool succeeded.
    Committed(Workflow<CommitFix, Completed>),
    /// The fix agent gave up on the fix.
    Abandoned { reason: String },
}

impl<From> Fix<From> {
    /// Moves the fix into the next phase, keeping the session and
    /// everything the fix carries across its phases.
    fn into_phase<To>(self, phase: To) -> Fix<To> {
        Fix {
            client: self.client,
            session: self.session,
            repo: self.repo,
            verdict: self.verdict,
            turn: self.turn,
            git_server: self.git_server,
            rust_server: self.rust_server,
            phase,
        }
    }
}

impl Fix<Ongoing> {
    /// Observes a finished git tool, transitioning the fix when its
    /// workflow reaches its finite state.
    fn observe(self, finished: &ToolFinished) -> Observed {
        if finished.tool.as_str() == kid_agentic_coding_git_tools_mcp::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the fix agent's `commit_fix_abort` is
    /// the abort fact, and the workflow abandons the fix. An abort
    /// tool call without a reason is not the fact; the fix keeps
    /// running.
    fn observe_abort(self, finished: &ToolFinished) -> Observed {
        let Some(reason) = &finished.abort_reason else {
            return Observed::Ongoing(self);
        };
        tracing::info!(reason, "the fix agent aborted the commit-fix workflow");
        Observed::Terminal(self.into_phase(Terminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes a git tool other than the abort tool: a successful
    /// call to the completion tool ends the workflow, every other
    /// result leaves it running.
    fn observe_completion(self, finished: &ToolFinished) -> Observed {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "fix git tool finished"
        );
        let result = if finished.success {
            ToolResult::success(Tool::new(finished.tool.as_str()))
        } else {
            ToolResult::failure(Tool::new(finished.tool.as_str()))
        };
        let Fix {
            client,
            session,
            repo,
            verdict,
            turn,
            git_server,
            rust_server,
            phase: Ongoing(running),
        } = self;
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("commit-fix workflow completed");
                Observed::Terminal(Fix {
                    client,
                    session,
                    repo,
                    verdict,
                    turn,
                    git_server,
                    rust_server,
                    phase: Terminal::Committed(completed),
                })
            }
            Err(running) => Observed::Ongoing(Fix {
                client,
                session,
                repo,
                verdict,
                turn,
                git_server,
                rust_server,
                phase: Ongoing(running),
            }),
        }
    }
}

/// The outcome of observing a git fact: the fix either keeps running
/// or has reached its finite state.
enum Observed {
    /// The fact did not end the workflow.
    Ongoing(Fix<Ongoing>),
    /// The workflow reached its finite state.
    Terminal(Fix<Terminal>),
}

impl Fix<Terminal> {
    /// Answers the entry request's verdict with the fix's outcome:
    /// the fix agent's reason on abandonment, the completion tool's
    /// success otherwise. The verdict has been pending since the
    /// entry request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            Terminal::Committed(completed) => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "commit-fix workflow completed");
                let detail = match reason {
                    WorkflowCompletionReason::ToolSucceeded { tool } => {
                        format!("the tool `{}` succeeded", tool.name())
                    }
                };
                CommitFixVerdict::Committed { reason: detail }
            }
            Terminal::Abandoned { reason } => {
                tracing::info!(%reason, "commit-fix workflow aborted");
                CommitFixVerdict::Aborted {
                    reason: reason.clone(),
                }
            }
        };
        let _ = verdict.send(response);
    }
}

/// Closes a finished fix's session and shuts its agent process down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_fix<Phase>(fix: &Fix<Phase>) {
    match Arc::try_unwrap(Arc::clone(&fix.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the fix session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the fix session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the fix session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&fix.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the fix client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the fix client");
    }
}

/// A select arm of the run loop: the channel it read and its value.
enum Control {
    /// A commit-fix entry request, or the entry channel closed.
    Entry(Option<CommitFixRequest>),
    /// A finished git tool, or the git channel closed.
    Git(Option<ToolFinished>),
    /// A tool event from the adapter, or the tool channel closed.
    Tool(Option<ToolEvent>),
    /// A session id whose running turn the user wants stopped, or the
    /// interrupt channel closed.
    Interrupt(Option<SessionId>),
    /// A turn settled, tagged with its session's id, or the turn
    /// channel closed.
    Turn(Option<(SessionId, TurnJoin)>),
    /// A user prompt, or the prompt channel closed. The session is the
    /// tab the prompt was typed in; `None` targets the main session.
    Prompt(Option<(Option<SessionId>, String)>),
}

/// The drive state of a workflow run: the first prompt goes through the
/// started-state prompt policy, the following ones through the
/// running-state policy, and a successful completion-tool result ends
/// the drive.
///
/// Every transition consumes the state and yields the next one, so an
/// out-of-order drive is a compile-time error.
enum Drive<K> {
    /// The workflow is started; the first prompt has not been sent yet.
    First(Workflow<K, Started>),
    /// Prompts have been sent and the workflow is running.
    Running(Workflow<K, Running>),
    /// The workflow completed; no further prompts.
    Done(Workflow<K, Completed>),
}

impl<K> Drive<K>
where
    Workflow<K, Started>: WorkflowPromptProvider,
    Workflow<K, Running>: WorkflowPromptProvider,
{
    /// Composes `text` through the current state's prompt policy,
    /// advancing from the started to the running state after the first
    /// prompt. `None` when the workflow has completed.
    fn compose(self, text: String) -> (Option<String>, Self) {
        match self {
            Drive::First(started) => (
                Some(started.prompt(text).into_inner()),
                Drive::Running(started.run()),
            ),
            Drive::Running(running) => (
                Some(running.prompt(text).into_inner()),
                Drive::Running(running),
            ),
            Drive::Done(completed) => (None, Drive::Done(completed)),
        }
    }
}

impl<K> Drive<K> {
    /// Observes a tool result. Returns whether it completed the
    /// workflow.
    fn observe(self, result: &ToolResult) -> (bool, Self) {
        match self {
            Drive::Running(running) => match running.try_complete(result) {
                Ok(completed) => {
                    tracing::info!(reason = ?completed.completion_reason(), "workflow completed");
                    (true, Drive::Done(completed))
                }
                Err(running) => (false, Drive::Running(running)),
            },
            other => (false, other),
        }
    }

    /// The workflow's name.
    fn name(&self) -> WorkflowName {
        match self {
            Drive::First(workflow) => workflow.definition().name(),
            Drive::Running(workflow) => workflow.definition().name(),
            Drive::Done(workflow) => workflow.definition().name(),
        }
    }

    /// Whether the workflow has completed.
    fn is_completed(&self) -> bool {
        matches!(self, Drive::Done(_))
    }

    /// The completion notice for the presentation, when the workflow has
    /// completed.
    fn completion_text(&self) -> Option<String> {
        let Drive::Done(completed) = self else {
            return None;
        };
        let detail = match completed.completion_reason() {
            WorkflowCompletionReason::ToolSucceeded { tool } => {
                format!("tool `{}` succeeded", tool.name())
            }
        };
        Some(format!("Workflow '{}' completed: {detail}", self.name()))
    }
}

/// The channel ends the runner runs on.
pub struct RunChannels {
    /// The user's prompts, for the main session when the session is
    /// `None`, otherwise for the named session.
    pub prompts: mpsc::Receiver<(Option<SessionId>, String)>,
    /// The adapter's finished tool facts.
    pub tools: mpsc::Receiver<ToolEvent>,
    /// The commit-fix entry requests.
    pub entry: mpsc::Receiver<CommitFixRequest>,
    /// The finished git tools of the fix sessions.
    pub git: mpsc::Receiver<ToolFinished>,
    /// The session ids whose running turns the user wants stopped.
    pub interrupts: mpsc::Receiver<SessionId>,
    /// The turn reports for the presentation.
    pub reports: mpsc::Sender<TurnReport>,
    /// The fanout's presentation target, reused for the fix client's
    /// events.
    pub view: mpsc::Sender<AgentEvent>,
    /// The fanout's tool-fact target, reused for the fix client's
    /// events.
    pub tool_facts: mpsc::Sender<ToolEvent>,
}

/// Fans the adapter's events out: the raw events go to the presentation,
/// the finished tool facts to the runner.
pub fn spawn_event_fanout(
    mut events: mpsc::Receiver<AgentEvent>,
    view: mpsc::Sender<AgentEvent>,
    tools: mpsc::Sender<ToolEvent>,
) {
    task::spawn(async move {
        while let Some(event) = events.recv().await {
            let result = if let AgentEvent::Observation {
                observation: Observation::ToolFinished { name, outcome },
                ..
            } = &event
            {
                Some(match outcome {
                    ToolOutcome::Success => ToolResult::success(Tool::new(name)),
                    ToolOutcome::Failure => ToolResult::failure(Tool::new(name)),
                })
            } else {
                None
            };
            if view.send(event).await.is_err() {
                // The presentation is gone; the run is over.
                break;
            }
            if let Some(result) = result
                && tools.send(ToolEvent::Result(result)).await.is_err()
            {
                break;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use kid_agentic_coding_workflow::{InitialWorkflow, Programming, WorkflowDefinition};

    fn initial_drive() -> Drive<Programming> {
        Drive::First(Workflow::<Programming, Defined>::initial().start())
    }

    fn completing_drive() -> Drive<Programming> {
        let definition = WorkflowDefinition::default()
            .named("programming")
            .completes_on_successful_tool(Tool::new("git_commit"));
        Drive::First(Workflow::<Programming, Defined>::from_definition(definition).start())
    }

    #[test]
    fn the_first_prompt_carries_the_workflow_context() {
        let (first, drive) = initial_drive().compose("Fix the parser".to_owned());
        assert_eq!(
            first,
            Some(
                "Handle programming tasks within the Programming workflow.\n\nFix the parser"
                    .to_owned()
            )
        );
        // The drive has advanced to the running state: later prompts are
        // sent bare.
        let (second, _) = drive.compose("second".to_owned());
        assert_eq!(second, Some("second".to_owned()));
    }

    #[test]
    fn the_system_prompt_opens_the_first_prompt_without_the_capability() {
        let system_prompt = Some(
            SessionContract::new("Do not use the shell tool.").expect("the contract is non-empty"),
        );

        assert_eq!(
            carry_system_prompt(&system_prompt, true, "Fix the parser".to_owned()),
            "Do not use the shell tool.\n\nFix the parser"
        );
        // Later prompts are data only.
        assert_eq!(
            carry_system_prompt(&system_prompt, false, "second".to_owned()),
            "second"
        );
    }

    #[test]
    fn the_system_prompt_travels_on_the_session_with_the_capability() {
        // The contract went out on the session request: no prompt
        // carries it.
        assert_eq!(
            carry_system_prompt(&None, true, "Fix the parser".to_owned()),
            "Fix the parser"
        );
    }

    #[test]
    fn a_completed_workflow_composes_no_further_prompts() {
        let drive = completing_drive();
        let (_, drive) = drive.compose("first".to_owned());
        let (_, drive) = drive.observe(&ToolResult::success(Tool::new("git_commit")));

        assert!(drive.is_completed());
        let (prompt, _) = drive.compose("next".to_owned());
        assert_eq!(prompt, None);
    }

    #[test]
    fn a_successful_completion_tool_result_completes_the_workflow() {
        let drive = completing_drive();
        let (_, drive) = drive.compose("first".to_owned());
        let (completed, drive) = drive.observe(&ToolResult::success(Tool::new("git_status")));
        assert!(!completed);
        assert!(!drive.is_completed());
        let (completed, drive) = drive.observe(&ToolResult::success(Tool::new("git_commit")));
        assert!(completed);
        assert!(drive.is_completed());
    }

    #[test]
    fn a_failed_completion_tool_result_keeps_the_workflow_running() {
        let drive = completing_drive();
        let (_, drive) = drive.compose("first".to_owned());

        let (completed, drive) = drive.observe(&ToolResult::failure(Tool::new("git_commit")));
        assert!(!completed);
        assert!(!drive.is_completed());
    }

    #[test]
    fn a_result_before_the_first_prompt_does_not_complete() {
        let drive = completing_drive();
        let (completed, _) = drive.observe(&ToolResult::success(Tool::new("git_commit")));
        assert!(!completed);
    }

    #[test]
    fn the_drive_reports_the_workflow_name() {
        let drive = initial_drive();

        assert_eq!(drive.name().as_str(), "programming");
        assert!(!drive.is_completed());
        assert!(drive.completion_text().is_none());
    }

    #[test]
    fn the_completion_text_names_the_workflow_and_the_tool() {
        let drive = completing_drive();
        let (_, drive) = drive.compose("first".to_owned());
        let (_, drive) = drive.observe(&ToolResult::success(Tool::new("git_commit")));

        assert_eq!(
            drive.completion_text().as_deref(),
            Some("Workflow 'programming' completed: tool `git_commit` succeeded")
        );
    }
}
