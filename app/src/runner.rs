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
//! An `explore_repo` entry request works the same way, read-only: the
//! runner opens a delegated explore session bound to the requested
//! directory, the session's `explore_summary` is its completion fact
//! — its summary text travels back to the caller — and its
//! `explore_abort` the abort fact. Unlike fixes, several explorations
//! can be in flight at once, even for the same directory; the runner
//! keys them by an id it assigns, not by the directory.
//!
//! An `implement_task` entry request works the same way, write-capable:
//! the runner opens a delegated implement session bound to the
//! requested directory, the session's `implement_summary` is its
//! completion fact — its summary of what changed travels back to the
//! caller — and its `implement_abort` the abort fact. Like
//! explorations, several implementations can be in flight at once,
//! even for the same directory; the runner keys them by an id it
//! assigns, not by the directory.
//!
//! A `verify_change` entry request closes the implement loop,
//! read-only: the runner opens a delegated verify session bound to the
//! requested directory, the session's `verify_summary` is its
//! completion fact — the change meets the quality requirements, and
//! its report travels back to the caller — and its `verify_abort` the
//! abort fact, carrying the deficiencies the review found; the caller
//! receives them as the entry tool's error. Like explorations and
//! implementations, several verifications can be in flight at once,
//! even for the same directory; the runner keys them by an id it
//! assigns, not by the directory.
//!
//! A `review_spec` entry request checks a change against the spec,
//! read-only: the runner opens a delegated review session bound to the
//! requested directory, the session's `review_summary` is its
//! completion fact — the change fulfills the requirements the request
//! carries, and its report travels back to the caller — and its
//! `review_abort` the abort fact, carrying the deviations the review
//! found; the caller receives them as the entry tool's error. Like
//! the other keyed workflows, several reviews can be in flight at
//! once, even for the same directory; the runner keys them by an id
//! it assigns, not by the directory.
//!
//! A `specify_task` entry request develops a task's shared
//! understanding, read-only and interactive: the runner opens a
//! delegated specify session bound to the requested directory, the
//! session's `specify_summary` is its completion fact — the spec the
//! interview settled, and it travels back to the caller — and its
//! `specify_abort` the abort fact. The specify workflow is exclusive:
//! only one specification can be in flight at a time — interviewing
//! in several sessions at once would have the user active in several
//! conversations simultaneously — but it can be entered repeatedly,
//! one after another, so tasks in different repositories are specified
//! in sequence; the runner rejects a second entry while one is in
//! flight.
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
use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::task::Poll;

use acp::{
    AgentEvent, Client, Connected, HttpServer, McpServers, Observation, ServerUrl, SessionId,
    StopKind, ToolOutcome, ToolStatus, TurnOutcome,
    session::{Configured, Session},
};
use agent_client_protocol::Error as AcpError;
use commit_fix_open::{CommitFixRequest, CommitFixVerdict};
use explore_open::{ExploreRequest as OpenExploreRequest, ExploreVerdict};
use git_tools::ToolFinished;
use implement_open::{ImplementRequest as OpenImplementRequest, ImplementVerdict};
use paths::Directory;
use review_open::{ReviewRequest as OpenReviewRequest, ReviewVerdict};
use specify_open::{SpecifyRequest as OpenSpecifyRequest, SpecifyVerdict};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{self, JoinError, JoinHandle};
use tui::{RepoPath, TurnReport};
use verify_open::{VerifyRequest as OpenVerifyRequest, VerifyVerdict};
use workflow::{
    CommitFix, Completed, Defined, Explore, Implement, Programming, Review, Running,
    SessionContract, Specify, Started, Tool, ToolEvent, ToolResult, Verify, Workflow,
    WorkflowCompletionReason, WorkflowName, WorkflowPromptProvider,
};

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
    /// The channel the lazily started explore-session tools report to.
    explore_events: mpsc::Sender<explore_tools::ToolFinished>,
    /// The channel the lazily started implement-session tools report to.
    implement_events: mpsc::Sender<implement_tools::ToolFinished>,
    /// The channel the lazily started verify-session tools report to.
    verify_events: mpsc::Sender<verify_tools::ToolFinished>,
    /// The channel the lazily started review-session tools report to.
    review_events: mpsc::Sender<review_tools::ToolFinished>,
    /// The channel the lazily started specify-session tools report to.
    specify_events: mpsc::Sender<specify_tools::ToolFinished>,
    /// The agent the commit-fix sessions run on: its own command and
    /// model, distinct from the main session's.
    commit_fix: AgentOptions,
    /// The agent the explore sessions run on: its own command and
    /// model, distinct from the main session's.
    explore: AgentOptions,
    /// The agent the implement sessions run on: its own command and
    /// model, distinct from the main session's.
    implement: AgentOptions,
    /// The agent the verify sessions run on: its own command and
    /// model, distinct from the main session's.
    verify: AgentOptions,
    /// The agent the review sessions run on: its own command and
    /// model, distinct from the main session's.
    review: AgentOptions,
    /// The agent the specify sessions run on: its own command and
    /// model, distinct from the main session's.
    specify: AgentOptions,
}

impl Runner {
    /// Creates a runner for the programming workflow.
    ///
    /// The delegated sessions' MCP servers are not started here: they
    /// start per entry, bound to the directory the agent chose, when
    /// the workflow begins.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is a distinct dependency the composition root wires once at startup; a parameter struct would only move the list"
    )]
    pub fn new(
        workflow: Workflow<Programming, Defined>,
        client: Arc<Client<Connected>>,
        cwd: Directory,
        git_events: mpsc::Sender<ToolFinished>,
        explore_events: mpsc::Sender<explore_tools::ToolFinished>,
        implement_events: mpsc::Sender<implement_tools::ToolFinished>,
        verify_events: mpsc::Sender<verify_tools::ToolFinished>,
        review_events: mpsc::Sender<review_tools::ToolFinished>,
        specify_events: mpsc::Sender<specify_tools::ToolFinished>,
        commit_fix: AgentOptions,
        explore: AgentOptions,
        implement: AgentOptions,
        verify: AgentOptions,
        review: AgentOptions,
        specify: AgentOptions,
    ) -> Self {
        Self {
            workflow,
            client,
            cwd,
            git_events,
            explore_events,
            implement_events,
            verify_events,
            review_events,
            specify_events,
            commit_fix,
            explore,
            implement,
            verify,
            review,
            specify,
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
    /// finished git tools of the fix sessions; `explore_entry` carries
    /// the explore entry requests; `explore_tools` carries the finished
    /// tools of the explore sessions; `implement_entry` carries the
    /// implement entry requests; `implement_tools` carries the finished
    /// tools of the implement sessions; `interrupts` carries the session
    /// ids whose running turns the user wants stopped.
    pub async fn run(self, session: Arc<Session<Configured>>, channels: RunChannels) {
        let RunChannels {
            mut prompts,
            mut tools,
            mut entry,
            mut git,
            mut explore_entry,
            mut explore_tools,
            mut implement_entry,
            mut implement_tools,
            mut verify_entry,
            mut verify_tools,
            mut review_entry,
            mut review_tools,
            mut specify_entry,
            mut specify_tools,
            mut entry_calls,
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
            explore_events,
            implement_events,
            verify_events,
            review_events,
            specify_events,
            commit_fix,
            explore,
            implement,
            verify,
            review,
            specify,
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
            running_explores: HashMap::new(),
            finished_explores: HashMap::new(),
            explore_sessions: HashMap::new(),
            running_implements: HashMap::new(),
            finished_implements: HashMap::new(),
            implement_sessions: HashMap::new(),
            running_verifies: HashMap::new(),
            finished_verifies: HashMap::new(),
            verify_sessions: HashMap::new(),
            running_reviews: HashMap::new(),
            finished_reviews: HashMap::new(),
            review_sessions: HashMap::new(),
            running_specifies: HashMap::new(),
            finished_specifies: HashMap::new(),
            specify_sessions: HashMap::new(),
            entry_calls: HashMap::new(),
            bound_calls: HashMap::new(),
            main_turn_generation: 0,
            next_exploration_id: 0,
            next_implementation_id: 0,
            next_verification_id: 0,
            next_review_id: 0,
            next_specification_id: 0,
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
            // The entry tasks' cancellation signals, collected per
            // iteration: the workflows in flight change with every
            // event, and a `tasks/cancel` on an entry tool aborts the
            // workflow it started, from outside. A workflow without a
            // watching call — stopped, or between its verdict and its
            // end — collects none.
            let mut cancels: Vec<(Cancel, &mut oneshot::Receiver<()>)> = Vec::new();
            for (repo, fix) in state.running_fixes.iter_mut() {
                if let Some(cancelled) = &mut fix.cancelled {
                    cancels.push((Cancel::Fix(repo.clone()), cancelled));
                }
            }
            for exploration in state.running_explores.values_mut() {
                if let Some(cancelled) = &mut exploration.cancelled {
                    cancels.push((Cancel::Explore(exploration.id), cancelled));
                }
            }
            for implementation in state.running_implements.values_mut() {
                if let Some(cancelled) = &mut implementation.cancelled {
                    cancels.push((Cancel::Implement(implementation.id), cancelled));
                }
            }
            for verification in state.running_verifies.values_mut() {
                if let Some(cancelled) = &mut verification.cancelled {
                    cancels.push((Cancel::Verify(verification.id), cancelled));
                }
            }
            for review in state.running_reviews.values_mut() {
                if let Some(cancelled) = &mut review.cancelled {
                    cancels.push((Cancel::Review(review.id), cancelled));
                }
            }
            for specification in state.running_specifies.values_mut() {
                if let Some(cancelled) = &mut specification.cancelled {
                    cancels.push((Cancel::Specify(specification.id), cancelled));
                }
            }
            let control = tokio::select! {
                // Entry and tool-fact events are delivered before the
                // turns' outcomes, so they must be observed first.
                biased;
                request = entry.recv() => Control::Entry(request),
                finished = git.recv() => Control::Git(finished),
                request = explore_entry.recv() => Control::ExploreEntry(request),
                finished = explore_tools.recv() => Control::ExploreTool(finished),
                request = implement_entry.recv() => Control::ImplementEntry(request),
                finished = implement_tools.recv() => Control::ImplementTool(finished),
                request = verify_entry.recv() => Control::VerifyEntry(request),
                finished = verify_tools.recv() => Control::VerifyTool(finished),
                request = review_entry.recv() => Control::ReviewEntry(request),
                finished = review_tools.recv() => Control::ReviewTool(finished),
                request = specify_entry.recv() => Control::SpecifyEntry(request),
                finished = specify_tools.recv() => Control::SpecifyTool(finished),
                call = entry_calls.recv() => Control::EntryCall(call),
                event = tools.recv() => Control::Tool(event),
                interrupt = interrupts.recv() => Control::Interrupt(interrupt),
                settled = turns.recv() => Control::Turn(settled),
                prompt = prompts.recv() => Control::Prompt(prompt),
                cancelled = any_cancel(&mut cancels) => Control::Cancelled(cancelled),
            };
            drop(cancels);
            match control {
                Control::Interrupt(Some(id)) => {
                    // The interrupt is a request, not a kill switch: the
                    // agent ends the turn with its cancelled stop, which
                    // arrives as this turn's outcome.
                    if session.id() == &id {
                        let _ = session.cancel().await;
                    } else if let Some(fix_session) = fix_session(&state, &id) {
                        let _ = fix_session.cancel().await;
                    } else if let Some(explore_session) = explore_session(&state, &id) {
                        let _ = explore_session.cancel().await;
                    } else if let Some(implement_session) = implement_session(&state, &id) {
                        let _ = implement_session.cancel().await;
                    } else if let Some(verify_session) = verify_session(&state, &id) {
                        let _ = verify_session.cancel().await;
                    } else if let Some(review_session) = review_session(&state, &id) {
                        let _ = review_session.cancel().await;
                    } else if let Some(specify_session) = specify_session(&state, &id) {
                        let _ = specify_session.cancel().await;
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
                    if request.continuation {
                        // The continuation tool: the stopped fix — its
                        // blocking entry call died on a client without
                        // the tasks capability — continues with a bare
                        // prompt, and the call stays pending for its
                        // verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(repo) = continuable_fix(&state)
                        {
                            resume_fix(&mut state, &cwd, &repo, None, request, &presentation).await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(repo) => {
                                state.bind_entry_call(
                                    &Tool::new(commit_fix_open::COMMIT_FIX_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Fix(repo),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                                    reason: "no single stopped commit-fix workflow to \
                                         continue; a workflow stops when its blocking entry \
                                         call was given up on — continue the repository's \
                                         fix with `git_commit_with_fix`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        // The entry resolves before anything runs: the
                        // repository it names decides between resuming
                        // a stopped fix and opening a fresh one.
                        match resolve_fix_entry(&cwd, &request).await {
                            Err(reason) => {
                                let _ = request.verdict.send(CommitFixVerdict::Rejected { reason });
                            }
                            Ok(resolved) => {
                                let fingerprint = request.input();
                                // A stopped fix for the repository —
                                // its blocking entry call died on a
                                // client without the tasks capability —
                                // resumes over this call, and the call
                                // stays pending for its verdict. A
                                // fresh fix opens otherwise.
                                let resumed = if matches!(drive, Drive::Running(_)) {
                                    resume_fix(
                                        &mut state,
                                        &cwd,
                                        &resolved.repo,
                                        Some(&resolved.entry),
                                        request,
                                        &presentation,
                                    )
                                    .await
                                } else {
                                    Err(request)
                                };
                                match resumed {
                                    Ok(repo) => {
                                        state.bind_entry_call(
                                            &Tool::new(commit_fix_open::COMMIT_FIX_TOOL),
                                            &fingerprint,
                                            Cancel::Fix(repo),
                                        );
                                    }
                                    Err(request) => {
                                        if let Some(fix) = open_fix(
                                            &commit_fix,
                                            &drive,
                                            &Fixes {
                                                running: &state.running_fixes,
                                                finished: &state.finished_fixes,
                                            },
                                            &git_events,
                                            &presentation,
                                            request,
                                            resolved,
                                        )
                                        .await
                                        {
                                            state.bind_entry_call(
                                                &Tool::new(commit_fix_open::COMMIT_FIX_TOOL),
                                                &fix.entry,
                                                Cancel::Fix(fix.repo.clone()),
                                            );
                                            state.hold_running(fix);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Control::ExploreEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    if request.continuation {
                        // The continuation tool: the oldest stopped
                        // exploration — its blocking entry call died on
                        // a client without the tasks capability —
                        // continues with a bare prompt, and the call
                        // stays pending for its verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive {
                            resume_explore(&mut state, &cwd, None, None, request, &presentation)
                                .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(explore_open::EXPLORE_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Explore(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(ExploreVerdict::Rejected {
                                    reason: "no stopped explore workflow to continue; a \
                                         workflow stops when its blocking entry call was \
                                         given up on — start one with `explore_repo`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        let fingerprint = request.input();
                        // A stopped exploration in the directory — its
                        // blocking entry call died on a client without
                        // the tasks capability — resumes over this
                        // call, and the call stays pending for its
                        // verdict. A fresh exploration opens otherwise.
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(entry) =
                                workflow::ExploreRequest::new(&request.directory, &request.question)
                            && let Ok(directory) =
                                Directory::new(cwd.as_path().join(&request.directory))
                        {
                            resume_explore(
                                &mut state,
                                &cwd,
                                Some(&directory),
                                Some(&entry),
                                request,
                                &presentation,
                            )
                            .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(explore_open::EXPLORE_TOOL),
                                    &fingerprint,
                                    Cancel::Explore(id),
                                );
                            }
                            Err(request) => {
                                if let Some(exploration) = open_explore(
                                    &cwd,
                                    &explore,
                                    &drive,
                                    &mut state.next_exploration_id,
                                    &explore_events,
                                    &presentation,
                                    request,
                                )
                                .await
                                {
                                    state.bind_entry_call(
                                        &Tool::new(explore_open::EXPLORE_TOOL),
                                        &exploration.entry,
                                        Cancel::Explore(exploration.id),
                                    );
                                    state.hold_explore_running(exploration);
                                }
                            }
                        }
                    }
                }
                Control::ImplementEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    if request.continuation {
                        // The continuation tool: the oldest stopped
                        // implementation — its blocking entry call died
                        // on a client without the tasks capability —
                        // continues with a bare prompt, and the call
                        // stays pending for its verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive {
                            resume_implement(&mut state, &cwd, None, None, request, &presentation)
                                .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(implement_open::IMPLEMENT_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Implement(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(ImplementVerdict::Rejected {
                                    reason: "no stopped implement workflow to continue; a \
                                         workflow stops when its blocking entry call was \
                                         given up on — start one with `implement_task`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        let fingerprint = request.input();
                        // A stopped implementation in the directory —
                        // its blocking entry call died on a client
                        // without the tasks capability — resumes over
                        // this call, and the call stays pending for its
                        // verdict. A fresh implementation opens
                        // otherwise.
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(entry) =
                                workflow::ImplementRequest::new(&request.directory, &request.task)
                            && let Ok(directory) =
                                Directory::new(cwd.as_path().join(&request.directory))
                        {
                            resume_implement(
                                &mut state,
                                &cwd,
                                Some(&directory),
                                Some(&entry),
                                request,
                                &presentation,
                            )
                            .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(implement_open::IMPLEMENT_TOOL),
                                    &fingerprint,
                                    Cancel::Implement(id),
                                );
                            }
                            Err(request) => {
                                if let Some(implementation) = open_implement(
                                    &cwd,
                                    &implement,
                                    &drive,
                                    &mut state.next_implementation_id,
                                    &implement_events,
                                    &presentation,
                                    request,
                                )
                                .await
                                {
                                    state.bind_entry_call(
                                        &Tool::new(implement_open::IMPLEMENT_TOOL),
                                        &implementation.entry,
                                        Cancel::Implement(implementation.id),
                                    );
                                    state.hold_implement_running(implementation);
                                }
                            }
                        }
                    }
                }
                Control::VerifyEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    if request.continuation {
                        // The continuation tool: the oldest stopped
                        // verification — its blocking entry call died
                        // on a client without the tasks capability —
                        // continues with a bare prompt, and the call
                        // stays pending for its verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive {
                            resume_verify(&mut state, &cwd, None, None, request, &presentation)
                                .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(verify_open::VERIFY_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Verify(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(VerifyVerdict::Rejected {
                                    reason: "no stopped verify workflow to continue; a \
                                         workflow stops when its blocking entry call was \
                                         given up on — start one with `verify_change`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        let fingerprint = request.input();
                        // A stopped verification in the directory — its
                        // blocking entry call died on a client without
                        // the tasks capability — resumes over this
                        // call, and the call stays pending for its
                        // verdict. A fresh verification opens
                        // otherwise.
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(entry) = workflow::VerifyRequest::new(
                                &request.directory,
                                &request.tldr,
                                &request.why,
                                &request.what,
                            )
                            && let Ok(directory) =
                                Directory::new(cwd.as_path().join(&request.directory))
                        {
                            resume_verify(
                                &mut state,
                                &cwd,
                                Some(&directory),
                                Some(&entry),
                                request,
                                &presentation,
                            )
                            .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(verify_open::VERIFY_TOOL),
                                    &fingerprint,
                                    Cancel::Verify(id),
                                );
                            }
                            Err(request) => {
                                if let Some(verification) = open_verify(
                                    &cwd,
                                    &verify,
                                    &drive,
                                    &mut state.next_verification_id,
                                    &verify_events,
                                    &presentation,
                                    request,
                                )
                                .await
                                {
                                    state.bind_entry_call(
                                        &Tool::new(verify_open::VERIFY_TOOL),
                                        &verification.entry,
                                        Cancel::Verify(verification.id),
                                    );
                                    state.hold_verify_running(verification);
                                }
                            }
                        }
                    }
                }
                Control::ReviewEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    if request.continuation {
                        // The continuation tool: the oldest stopped
                        // review — its blocking entry call died on a
                        // client without the tasks capability —
                        // continues with a bare prompt, and the call
                        // stays pending for its verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive {
                            resume_review(&mut state, &cwd, None, None, request, &presentation)
                                .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(review_open::REVIEW_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Review(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(ReviewVerdict::Rejected {
                                    reason: "no stopped review workflow to continue; a \
                                         workflow stops when its blocking entry call was \
                                         given up on — start one with `review_spec`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        let fingerprint = request.input();
                        // A stopped review in the directory — its
                        // blocking entry call died on a client without
                        // the tasks capability — resumes over this
                        // call, and the call stays pending for its
                        // verdict. A fresh review opens otherwise.
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(entry) = workflow::ReviewRequest::new(
                                &request.directory,
                                &request.spec,
                                &request.what,
                            )
                            && let Ok(directory) =
                                Directory::new(cwd.as_path().join(&request.directory))
                        {
                            resume_review(
                                &mut state,
                                &cwd,
                                Some(&directory),
                                Some(&entry),
                                request,
                                &presentation,
                            )
                            .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(review_open::REVIEW_TOOL),
                                    &fingerprint,
                                    Cancel::Review(id),
                                );
                            }
                            Err(request) => {
                                if let Some(review) = open_review(
                                    &cwd,
                                    &review,
                                    &drive,
                                    &mut state.next_review_id,
                                    &review_events,
                                    &presentation,
                                    request,
                                )
                                .await
                                {
                                    state.bind_entry_call(
                                        &Tool::new(review_open::REVIEW_TOOL),
                                        &review.entry,
                                        Cancel::Review(review.id),
                                    );
                                    state.hold_review_running(review);
                                }
                            }
                        }
                    }
                }
                Control::SpecifyEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
                    // The specify workflow is exclusive: interviewing
                    // in several sessions at once would have the user
                    // active in several conversations at the same
                    // time. A second entry while one is in flight is
                    // rejected, not queued: the next specification is
                    // entered once this one has ended — sequential
                    // entries, one after another, stay fine.
                    if request.continuation {
                        // The continuation tool: the stopped
                        // specification — its blocking entry call died
                        // on a client without the tasks capability —
                        // continues with a bare prompt, and the call
                        // stays pending for its verdict.
                        let fingerprint = request.input();
                        let resumed = if let Drive::Running(_) = &drive {
                            resume_specify(&mut state, &cwd, None, None, request, &presentation)
                                .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(specify_open::SPECIFY_CONTINUE_TOOL),
                                    &fingerprint,
                                    Cancel::Specify(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(SpecifyVerdict::Rejected {
                                    reason: "no stopped specify workflow to continue; a \
                                         workflow stops when its blocking entry call was \
                                         given up on — start one with `specify_task`"
                                        .to_owned(),
                                });
                            }
                        }
                    } else if !state.specifies_settled() {
                        let fingerprint = request.input();
                        // A stopped specification — its blocking entry
                        // call died on a client without the tasks
                        // capability — resumes over this call instead
                        // of rejecting it, and the call stays pending
                        // for its verdict.
                        let resumed = if let Drive::Running(_) = &drive
                            && let Ok(entry) =
                                workflow::SpecifyRequest::new(&request.directory, &request.task)
                            && let Ok(directory) =
                                Directory::new(cwd.as_path().join(&request.directory))
                        {
                            resume_specify(
                                &mut state,
                                &cwd,
                                Some(&directory),
                                Some(&entry),
                                request,
                                &presentation,
                            )
                            .await
                        } else {
                            Err(request)
                        };
                        match resumed {
                            Ok(id) => {
                                state.bind_entry_call(
                                    &Tool::new(specify_open::SPECIFY_TOOL),
                                    &fingerprint,
                                    Cancel::Specify(id),
                                );
                            }
                            Err(request) => {
                                let _ = request.verdict.send(SpecifyVerdict::Rejected {
                                    reason: "another specify workflow is in flight; specify \
                                         workflows cannot run in parallel"
                                        .to_owned(),
                                });
                            }
                        }
                    } else {
                        if let Some(specification) = open_specify(
                            &cwd,
                            &specify,
                            &drive,
                            &mut state.next_specification_id,
                            &specify_events,
                            &presentation,
                            request,
                        )
                        .await
                        {
                            state.bind_entry_call(
                                &Tool::new(specify_open::SPECIFY_TOOL),
                                &specification.entry,
                                Cancel::Specify(specification.id),
                            );
                            state.hold_specify_running(specification);
                        }
                    }
                }
                Control::Entry(None)
                | Control::Git(None)
                | Control::ExploreEntry(None)
                | Control::ExploreTool(None)
                | Control::ImplementEntry(None)
                | Control::ImplementTool(None)
                | Control::VerifyEntry(None)
                | Control::VerifyTool(None)
                | Control::ReviewEntry(None)
                | Control::ReviewTool(None)
                | Control::SpecifyEntry(None)
                | Control::SpecifyTool(None)
                | Control::EntryCall(None)
                | Control::Tool(None)
                | Control::Prompt(None)
                | Control::Turn(None) => {
                    // A channel the runner depends on closed: the run is
                    // over.
                    break 'run;
                }
                Control::ExploreTool(Some(finished)) => {
                    apply_explore_fact(&mut state, &finished);
                }
                Control::ImplementTool(Some(finished)) => {
                    apply_implement_fact(&mut state, &finished);
                }
                Control::VerifyTool(Some(finished)) => {
                    apply_verify_fact(&mut state, &finished);
                }
                Control::ReviewTool(Some(finished)) => {
                    apply_review_fact(&mut state, &finished);
                }
                Control::SpecifyTool(Some(finished)) => {
                    apply_specify_fact(&mut state, &finished);
                }
                Control::EntryCall(Some(EntryCall::Announced { call, tool, input })) => {
                    let generation = state.main_turn_generation;
                    state.announce_entry_call(call, tool, input, generation);
                }
                Control::EntryCall(Some(EntryCall::Ended { call, failed })) => {
                    state.entry_calls.remove(&call);
                    if failed {
                        // The entry call died — interrupted, failed —
                        // while its workflow still runs: the workflow
                        // is settled from outside. A call no running
                        // workflow is bound to releases its binding.
                        match state.cancel_target_of_call(&call) {
                            Some(cancelled) => {
                                settle_dead_call(&mut state, cancelled, &reports).await;
                            }
                            None => {
                                state.bound_calls.remove(&call);
                            }
                        }
                    }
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
                        if completed
                            && state.main_turn.is_none()
                            && state.fixes_settled()
                            && state.explores_settled()
                            && state.implements_settled()
                            && state.verifies_settled()
                            && state.reviews_settled()
                            && state.specifies_settled()
                        {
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
                        // A cancelled main turn orphans the entry tool
                        // calls it carried when the agent abandons them
                        // without reporting their end: the workflows
                        // they started are swept from outside.
                        if outcome
                            .as_ref()
                            .is_ok_and(|outcome| outcome.stop_reason == StopKind::Cancelled)
                        {
                            let turn_generation = state.main_turn_generation;
                            sweep_cancelled_calls(&mut state, turn_generation, &reports).await;
                        }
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
                        // out now, unless fix work is still in flight.
                        if let Ok((target, prompt)) = pending_rx.try_recv() {
                            if !state.fixes_busy() {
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
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if fix.resume_owed && fix.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::CommitFixRequest>(
                                    fix.entry.clone(),
                                ) {
                                    Ok(entry) => {
                                        Workflow::<CommitFix, Running>::resume_prompt(&entry)
                                            .into_inner()
                                    }
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                fix.resume_owed = false;
                                fix.turn = Some(spawn_turn(
                                    &fix.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
                        }
                    } else if let Some(exploration_id) = state.explore_sessions.get(&id).copied() {
                        // The exploration's last tool results may still
                        // be in flight; drain them before settling, so a
                        // final successful summary completes the
                        // workflow. The other explorations' facts are
                        // observed as they arrive.
                        while let Ok(finished) = explore_tools.try_recv() {
                            apply_explore_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the explore tab right away,
                        // whatever happens next.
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
                        // The exploration is either terminal — its
                        // workflow reached a finite state, in the
                        // finished map — or still running, awaiting
                        // intervention.
                        if let Some(mut exploration) = state.take_explore_finished(&exploration_id)
                        {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_exploration(&exploration).await;
                            exploration.answer();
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
                            // A prompt that arrived while an exploration
                            // ran goes out now; the explore session is
                            // closed, unless the workflow has completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(exploration) =
                            state.running_explores.get_mut(&exploration_id)
                        {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the explore session stays alive, and
                            // the next prompt typed into its tab
                            // continues it.
                            tracing::info!(
                                "explore turn ended without completion; awaiting intervention"
                            );
                            exploration.turn = None;
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if exploration.resume_owed && exploration.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::ExploreRequest>(
                                    exploration.entry.clone(),
                                ) {
                                    Ok(entry) => {
                                        Workflow::<Explore, Running>::resume_prompt(&entry)
                                            .into_inner()
                                    }
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                exploration.resume_owed = false;
                                exploration.turn = Some(spawn_turn(
                                    &exploration.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
                        }
                    } else if let Some(implementation_id) =
                        state.implement_sessions.get(&id).copied()
                    {
                        // The implementation's last tool results may
                        // still be in flight; drain them before
                        // settling, so a final successful summary
                        // completes the workflow. The other
                        // implementations' facts are observed as they
                        // arrive.
                        while let Ok(finished) = implement_tools.try_recv() {
                            apply_implement_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the implement tab right away,
                        // whatever happens next.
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
                        // The implementation is either terminal — its
                        // workflow reached a finite state, in the
                        // finished map — or still running, awaiting
                        // intervention.
                        if let Some(mut implementation) =
                            state.take_implement_finished(&implementation_id)
                        {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_implementation(&implementation).await;
                            implementation.answer();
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
                            // A prompt that arrived while an
                            // implementation ran goes out now; the
                            // implement session is closed, unless the
                            // workflow has completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(implementation) =
                            state.running_implements.get_mut(&implementation_id)
                        {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the implement session stays alive, and
                            // the next prompt typed into its tab
                            // continues it.
                            tracing::info!(
                                "implement turn ended without completion; awaiting intervention"
                            );
                            implementation.turn = None;
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if implementation.resume_owed && implementation.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::ImplementRequest>(
                                    implementation.entry.clone(),
                                ) {
                                    Ok(entry) => {
                                        Workflow::<Implement, Running>::resume_prompt(&entry)
                                            .into_inner()
                                    }
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                implementation.resume_owed = false;
                                implementation.turn = Some(spawn_turn(
                                    &implementation.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
                        }
                    } else if let Some(verification_id) = state.verify_sessions.get(&id).copied() {
                        // The verification's last tool results may still
                        // be in flight; drain them before settling, so a
                        // final successful report completes the
                        // workflow. The other verifications' facts are
                        // observed as they arrive.
                        while let Ok(finished) = verify_tools.try_recv() {
                            apply_verify_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the verify tab right away,
                        // whatever happens next.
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
                        // The verification is either terminal — its
                        // workflow reached a finite state, in the
                        // finished map — or still running, awaiting
                        // intervention.
                        if let Some(mut verification) = state.take_verify_finished(&verification_id)
                        {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_verification(&verification).await;
                            verification.answer();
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
                            // A prompt that arrived while a
                            // verification ran goes out now; the verify
                            // session is closed, unless the workflow has
                            // completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(verification) =
                            state.running_verifies.get_mut(&verification_id)
                        {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the verify session stays alive, and
                            // the next prompt typed into its tab
                            // continues it.
                            tracing::info!(
                                "verify turn ended without completion; awaiting intervention"
                            );
                            verification.turn = None;
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if verification.resume_owed && verification.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::VerifyRequest>(
                                    verification.entry.clone(),
                                ) {
                                    Ok(entry) => Workflow::<Verify, Running>::resume_prompt(&entry)
                                        .into_inner(),
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                verification.resume_owed = false;
                                verification.turn = Some(spawn_turn(
                                    &verification.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
                        }
                    } else if let Some(review_id) = state.review_sessions.get(&id).copied() {
                        // The review's last tool results may still be in
                        // flight; drain them before settling, so a final
                        // successful report completes the workflow. The
                        // other reviews' facts are observed as they
                        // arrive.
                        while let Ok(finished) = review_tools.try_recv() {
                            apply_review_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the review tab right away,
                        // whatever happens next.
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
                        // The review is either terminal — its workflow
                        // reached a finite state, in the finished map —
                        // or still running, awaiting intervention.
                        if let Some(mut review) = state.take_review_finished(&review_id) {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_review(&review).await;
                            review.answer();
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
                            // A prompt that arrived while a review ran
                            // goes out now; the review session is
                            // closed, unless the workflow has completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(review) = state.running_reviews.get_mut(&review_id) {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the review session stays alive, and
                            // the next prompt typed into its tab
                            // continues it.
                            tracing::info!(
                                "review turn ended without completion; awaiting intervention"
                            );
                            review.turn = None;
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if review.resume_owed && review.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::ReviewRequest>(
                                    review.entry.clone(),
                                ) {
                                    Ok(entry) => Workflow::<Review, Running>::resume_prompt(&entry)
                                        .into_inner(),
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                review.resume_owed = false;
                                review.turn = Some(spawn_turn(
                                    &review.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
                        }
                    } else if let Some(specification_id) = state.specify_sessions.get(&id).copied()
                    {
                        // The specification's last tool results may
                        // still be in flight; drain them before
                        // settling, so a final successful spec
                        // completes the workflow. The other
                        // specifications' facts are observed as they
                        // arrive.
                        while let Ok(finished) = specify_tools.try_recv() {
                            apply_specify_fact(&mut state, &finished);
                        }
                        let outcome = settle(joined);
                        // Report the turn's end before any teardown: the
                        // viewer releases the specify tab right away,
                        // whatever happens next.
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
                        // The specification is either terminal — its
                        // workflow reached a finite state, in the
                        // finished map — or still running, awaiting
                        // intervention.
                        if let Some(mut specification) =
                            state.take_specify_finished(&specification_id)
                        {
                            // The workflow reached its finite state. The
                            // turn has ended, so the runner's handle is
                            // now the last one: close the session, then
                            // delete it best-effort.
                            shutdown_specification(&specification).await;
                            specification.answer();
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
                            // A prompt that arrived while a
                            // specification ran goes out now; the
                            // specify session is closed, unless the
                            // workflow has completed.
                            if let Ok((_, prompt)) = pending_rx.try_recv() {
                                let (updated, notice) =
                                    start_main_turn(&mut state, drive, &session, prompt, &turns_tx);
                                drive = updated;
                                if let Some(text) = notice {
                                    let _ = reports.send(TurnReport::Ended(text)).await;
                                    break 'run;
                                }
                            }
                        } else if let Some(specification) =
                            state.running_specifies.get_mut(&specification_id)
                        {
                            // The turn ended without the completion tool:
                            // cancelled, refused, or out of limits. That
                            // is an intervention point, not the workflow's
                            // end: the specify session stays alive, and
                            // the next prompt typed into its tab
                            // continues it — it is how the interview's
                            // rounds travel.
                            tracing::info!(
                                "specify turn ended without completion; awaiting intervention"
                            );
                            specification.turn = None;
                            // The stop's interruption ended: a workflow
                            // that stopped for its dead blocking entry
                            // call owes its continuation — and when the
                            // entry call that resumes it re-attached
                            // while the interruption was still settling,
                            // it is waiting now: the session is prompted
                            // to continue. Without a re-attached call the
                            // workflow stays parked for the next entry
                            // call, which prompts the continuation
                            // itself.
                            if specification.resume_owed && specification.verdict.is_some() {
                                // A continuation call's fingerprint is
                                // the empty object: the session's
                                // history holds the task, so the
                                // continuation prompts bare.
                                let text = match serde_json::from_value::<workflow::SpecifyRequest>(
                                    specification.entry.clone(),
                                ) {
                                    Ok(entry) => {
                                        Workflow::<Specify, Running>::resume_prompt(&entry)
                                            .into_inner()
                                    }
                                    Err(_) => workflow::continuation_prompt().into_inner(),
                                };
                                specification.resume_owed = false;
                                specification.turn = Some(spawn_turn(
                                    &specification.session,
                                    Prompt(text),
                                    id.clone(),
                                    &turns_tx,
                                ));
                            }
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
                    if let Some(id) = &target
                        && park_explore_turn(&mut state, id, &prompt, &turns_tx)
                    {
                        continue 'run;
                    }
                    if let Some(id) = &target
                        && park_implement_turn(&mut state, id, &prompt, &turns_tx)
                    {
                        continue 'run;
                    }
                    if let Some(id) = &target
                        && park_verify_turn(&mut state, id, &prompt, &turns_tx)
                    {
                        continue 'run;
                    }
                    if let Some(id) = &target
                        && park_review_turn(&mut state, id, &prompt, &turns_tx)
                    {
                        continue 'run;
                    }
                    if let Some(id) = &target
                        && park_specify_turn(&mut state, id, &prompt, &turns_tx)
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
                    if state.main_turn.is_some() || state.fixes_busy() {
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
                Control::Cancelled(cancelled) => {
                    settle_dead_call(&mut state, cancelled, &reports).await;
                }
            }
        }
    }
}

/// The commit-fix entry resolved: the request validated, its
/// repository rooted, the repository's presentation path set. The
/// resolution is shared by a fresh fix and the resume of a stopped
/// one — both validate the same way.
struct FixResolution {
    /// The request as the workflow crate validated it.
    entry: workflow::CommitFixRequest,
    /// The repository the fix runs in, at its root.
    repo: Directory,
    /// The repository relative to the workspace root, for the
    /// presentation; a repository outside it keeps its absolute path.
    shown: RepoPath,
}

/// Validates the fix entry request and resolves its repository, or
/// returns the rejection reason the verdict reports.
async fn resolve_fix_entry(
    cwd: &Directory,
    request: &CommitFixRequest,
) -> Result<FixResolution, String> {
    let entry = workflow::CommitFixRequest::new(
        &request.directory,
        &request.tldr,
        &request.why,
        &request.what,
        request.amend,
    )
    .map_err(|error| format!("the commit-fix request was invalid: {error}"))?;
    let directory = Directory::new(cwd.as_path().join(&request.directory)).map_err(|error| {
        format!(
            "the fix directory `{}` is not a usable directory: {error}",
            request.directory
        )
    })?;
    // The repository root is where the tools bind; `git` has just
    // resolved it, so wrapping it is the only check left to make.
    let repo = match git_repo_root(directory.as_path()).await {
        Ok(root) => Directory::new(root)
            .map_err(|error| format!("the repository root is not a usable directory: {error}"))?,
        Err(error) => {
            return Err(format!(
                "the fix directory `{}` is not a Git repository: {error}",
                request.directory
            ));
        }
    };
    // The presentation shows the repository relative to the workspace
    // root; a repository outside it keeps its absolute path.
    let shown = RepoPath::relative_to(repo.as_path(), cwd.as_path());
    Ok(FixResolution { entry, repo, shown })
}

/// The two maps of fixes in flight: the ones whose workflows are
/// still running, and the ones that already reached their finite
/// state, waiting for their turn to end.
struct Fixes<'a> {
    running: &'a HashMap<Directory, Fix<Ongoing>>,
    finished: &'a HashMap<Directory, Fix<Terminal>>,
}

/// Opens a commit-fix session for `request`, returning it on success.
///
/// The resolved entry (`resolved`) carries the request as the workflow
/// crate validated it and the repository the fix runs in: the
/// directory must be a Git repository, and the fix session's MCP
/// servers start bound to the repository root, with that root as the
/// session's directory. On failure the verdict is `Ignored` (the drive
/// is not running) or `Rejected` (a fix is already active for the
/// repository, or the session failed), and `None` is returned so the
/// main conversation can continue.
///
/// The presentation ends a fix session reports to and streams through:
/// the fix's turn reports, and the fanout targets its events reuse.
async fn open_fix(
    commit_fix: &AgentOptions,
    drive: &Drive<Programming>,
    fixes: &Fixes<'_>,
    git_events: &mpsc::Sender<ToolFinished>,
    presentation: &Presentation<'_>,
    request: CommitFixRequest,
    resolved: FixResolution,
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
    let FixResolution { entry, repo, shown } = resolved;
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
    let git_server = match git_tools::serve(git_events.clone(), repo.clone()).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session's git tools could not be started: {error}"),
            });
            return None;
        }
    };
    let mut fix_servers = vec![HttpServer {
        name: git_tools::SERVER_NAME.to_owned(),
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
    // The fix session's file tools start now, bound to the chosen
    // repository: reading is nothing to approve; the writes are — the
    // fix is one of the sessions a human approved for writes.
    let fs_workspace =
        match fs_tools::Workspace::new(repo.clone(), fs_tools::Workspace::ignore_for(&repo)) {
            Ok(workspace) => workspace,
            Err(error) => {
                let _ = request.verdict.send(CommitFixVerdict::Rejected {
                    reason: format!(
                        "the fix session's file tools could not be bound to the repository: {error}"
                    ),
                });
                return None;
            }
        };
    let fs_read_server = match fs_tools::read::serve(fs_workspace.clone()).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    fix_servers.push(HttpServer {
        name: fs_tools::read::SERVER_NAME.to_owned(),
        url: ServerUrl::new(fs_read_server.url.clone())
            .expect("the bound fs read tools server advertises a loopback http URL"),
    });
    let fs_write_server = match fs_tools::write::serve(fs_workspace).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    fix_servers.push(HttpServer {
        name: fs_tools::write::SERVER_NAME.to_owned(),
        url: ServerUrl::new(fs_write_server.url.clone())
            .expect("the bound fs write tools server advertises a loopback http URL"),
    });
    // The fix session's question tool starts with it: the agent can
    // ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session's question tool could not be started: {error}"),
            });
            return None;
        }
    };
    fix_servers.push(question.http());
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
        None,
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
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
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
    // agent drifting from its menu, so the entry request is rejected:
    // an unconfigured session cannot be prompted.
    let session = match session
        .configured(commit_fix.model.as_deref(), &commit_fix.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(fix_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(CommitFixVerdict::Rejected {
                reason: format!("the fix session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(Fix {
        entry: request.input(),
        client: fix_client,
        session: session.clone(),
        repo,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        git_server,
        fs_read_server,
        rust_server,
        fs_write_server,
        question_server,
        phase: Ongoing(started.run()),
    })
}

/// Resumes a stopped fix for `repo`, if there is one.
///
/// A stopped fix is one whose blocking entry call died — a client
/// without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume re-attaches
/// the call's verdict and watch, takes the call's arguments as the
/// fix's entry, and — no turn in flight — continues the session with
/// the call's prompt: the entry request's data when the call carries
/// it, a bare continuation otherwise. A turn still in flight is the
/// stop's interruption still settling; the turn's end prompts the
/// continuation.
///
/// `Ok` carries the repository of the fix the call now watches, for
/// the announced call's binding. `Err` hands the request back, and a
/// fresh fix opens for it.
async fn resume_fix(
    state: &mut State,
    cwd: &Directory,
    repo: &Directory,
    entry: Option<&workflow::CommitFixRequest>,
    request: CommitFixRequest,
    presentation: &Presentation<'_>,
) -> Result<Directory, CommitFixRequest> {
    let stopped = |fix: &Fix<Ongoing>| !fix.task_capable && fix.verdict.is_none();
    if !state.running_fixes.get(repo).is_some_and(stopped) {
        return Err(request);
    }
    let Some(fix) = state.running_fixes.get_mut(repo) else {
        return Err(request);
    };
    fix.entry = request.input();
    fix.task_capable = request.task_capable;
    fix.verdict = Some(request.verdict);
    fix.cancelled = Some(request.cancelled);
    let session = fix.session.clone();
    let workflow_name = fix.phase.0.definition().name().to_string();
    if fix.turn.is_some() {
        // The stop's interruption is still settling: the cancelled
        // turn's outcome prompts the continuation.
        return Ok(repo.clone());
    }
    fix.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<CommitFix, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(RepoPath::relative_to(repo.as_path(), cwd.as_path())),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(fix) = state.running_fixes.get_mut(repo) {
        fix.turn = Some(turn);
    }
    Ok(repo.clone())
}

/// The stopped fix a continuation continues: the only one in flight,
/// when exactly one runs stopped. Several can have stopped — one per
/// repository — and a bare continuation cannot pick among them.
fn continuable_fix(state: &State) -> Result<Directory, Vec<Directory>> {
    let stopped: Vec<Directory> = state
        .running_fixes
        .iter()
        .filter(|(_, fix)| !fix.task_capable && fix.verdict.is_none())
        .map(|(repo, _)| repo.clone())
        .collect();
    match stopped.as_slice() {
        [repo] => Ok(repo.clone()),
        [] => Err(Vec::new()),
        repos => Err(repos.to_vec()),
    }
}

/// Opens an explore session for `request`, returning it on success.
///
/// The agent's directory decides where the exploration runs: a relative
/// path resolves against `cwd`. Unlike a fix, the directory need not be
/// a Git repository, and several explorations can run at once, even for
/// the same directory — each carries the unique `id` the runner
/// assigned, by which its tools' facts are routed. On failure the
/// verdict is `Ignored` (the drive is not running) or `Rejected` (the
/// request is invalid, the directory is not usable, or the session
/// failed), and `None` is returned so the main conversation can
/// continue.
///
/// The presentation ends an explore session reports to and streams
/// through: the exploration's turn reports, and the fanout targets its
/// events reuse.
async fn open_explore(
    cwd: &Directory,
    explore: &AgentOptions,
    drive: &Drive<Programming>,
    next_exploration_id: &mut u64,
    explore_events: &mpsc::Sender<explore_tools::ToolFinished>,
    presentation: &Presentation<'_>,
    request: OpenExploreRequest,
) -> Option<Exploration<Exploring>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(ExploreVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match workflow::ExploreRequest::new(&request.directory, &request.question) {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!("the explore request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!(
                    "the explore directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The exploration's unique id: two explorations of the same
    // directory can be in flight, so the directory alone cannot route
    // their tools' facts.
    let exploration_id = *next_exploration_id;
    // The id space is the session's lifetime: the ids wrap long after
    // any session has ended.
    *next_exploration_id = next_exploration_id.wrapping_add(1);
    let call = Explore::entry_call(&entry);
    let started = match running.enter_explore(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!("the explore request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The exploration session's tools server starts now, bound to the
    // chosen directory, and is dropped when the exploration ends.
    let explore_server =
        match explore_tools::serve(explore_events.clone(), exploration_id, directory.clone()).await
        {
            Ok(server) => server,
            Err(error) => {
                let _ = request.verdict.send(ExploreVerdict::Rejected {
                    reason: format!("the explore session's tools could not be started: {error}"),
                });
                return None;
            }
        };
    // The exploration session's file-read tools start now, bound to
    // the chosen directory: reading is nothing to approve.
    let fs_workspace = match fs_tools::Workspace::new(
        directory.clone(),
        fs_tools::Workspace::ignore_for(&directory),
    ) {
        Ok(workspace) => workspace,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!(
                    "the explore session's file tools could not be bound to the directory: {error}"
                ),
            });
            return None;
        }
    };
    let fs_read_server = match fs_tools::read::serve(fs_workspace).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!("the explore session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    // The exploration session's question tool starts with it: the
    // agent can ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!(
                    "the explore session's question tool could not be started: {error}"
                ),
            });
            return None;
        }
    };
    // The exploration runs in its own agent process: OpenCode registers
    // the MCP servers of a session for the whole instance, so a session
    // on the main process would also see the entry tools — and the
    // explore agent might call one instead of exploring. The process
    // comes from the explore workflow's own agent options, so the
    // exploration can run on a different binary than the main
    // conversation.
    let (explore_event_tx, explore_event_rx) = mpsc::channel(32);
    spawn_event_fanout(
        explore_event_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
        None,
    );
    let explore_client = Arc::new(
        match Client::new(explore.command.as_str())
            .connect(explore_event_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(ExploreVerdict::Rejected {
                    reason: format!("the explore session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The explore session opens with the workflow's contract as its
    // system prompt: the read-only rules, which tool ends the session,
    // which aborts it. The entry request's data stays in the first
    // prompt. An agent without the `systemPrompt` capability gets the
    // contract prepended to its first prompt instead; the TUI shows it
    // as the system prompt either way. The contract was validated in
    // the workflow crate; the boundary to the agent protocol re-checks
    // it, and a failure rejects the entry request instead of panicking.
    let supports_system_prompt = explore_client.supports_system_prompt();
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
        Ok(system_prompt) => system_prompt,
        Err(_) => {
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: "the explore workflow's contract is empty".to_owned(),
            });
            return None;
        }
    };
    let session = match explore_client
        .new_session(
            directory.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: vec![
                    HttpServer {
                        name: explore_tools::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(explore_server.url.clone()).expect(
                            "the bound explore tools server advertises a loopback http URL",
                        ),
                    },
                    HttpServer {
                        name: fs_tools::read::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(fs_read_server.url.clone()).expect(
                            "the bound fs read tools server advertises a loopback http URL",
                        ),
                    },
                    question.http(),
                ],
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(explore_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!("the explore session could not be started: {error}"),
            });
            return None;
        }
    };
    // The exploration's model was validated at startup; a failure here
    // is the agent drifting from its menu, so the entry request is
    // rejected: an unconfigured session cannot be prompted.
    let session = match session
        .configured(explore.model.as_deref(), &explore.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(explore_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ExploreVerdict::Rejected {
                reason: format!("the explore session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
            repo: Some(RepoPath::relative_to(directory.as_path(), cwd.as_path())),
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
    // The question tool forwards its questions as this session's own
    // elicitation request; the server lives as long as the
    // exploration.
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    // The entry tool stays pending until the workflow's finite state:
    // the verdict is answered when the exploration completes, in the
    // explore-turn handler.
    Some(Exploration {
        entry: request.input(),
        client: explore_client,
        session,
        id: exploration_id,
        directory,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        explore_server,
        fs_read_server,
        question_server,
        phase: Exploring(started.run()),
    })
}

/// Resumes a stopped exploration over the entry or continuation call,
/// if there is one.
///
/// A stopped exploration is one whose blocking entry call died — a
/// client without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume picks the
/// oldest stopped exploration — in the call's directory when the call
/// names one, anywhere otherwise — re-attaches the call's verdict and
/// watch, takes the call's arguments as the exploration's entry, and —
/// no turn in flight — continues the session with the call's prompt:
/// the entry request's data when the call carries it, a bare
/// continuation otherwise. A turn still in flight is the stop's
/// interruption still settling; the turn's end prompts the
/// continuation.
///
/// `Ok` carries the exploration id the call now watches, for the
/// announced call's binding. `Err` hands the request back, and a
/// fresh exploration opens for it.
async fn resume_explore(
    state: &mut State,
    cwd: &Directory,
    directory: Option<&Directory>,
    entry: Option<&workflow::ExploreRequest>,
    request: OpenExploreRequest,
    presentation: &Presentation<'_>,
) -> Result<u64, OpenExploreRequest> {
    // The oldest stopped exploration: the first one started is the
    // first one owed its continuation.
    let Some(id) = state
        .running_explores
        .iter()
        .filter(|(_, exploration)| {
            !exploration.task_capable
                && exploration.verdict.is_none()
                && directory.is_none_or(|named| &exploration.directory == named)
        })
        .map(|(id, _)| *id)
        .min()
    else {
        return Err(request);
    };
    let Some(exploration) = state.running_explores.get_mut(&id) else {
        return Err(request);
    };
    exploration.entry = request.input();
    exploration.task_capable = request.task_capable;
    exploration.verdict = Some(request.verdict);
    exploration.cancelled = Some(request.cancelled);
    let session = exploration.session.clone();
    let workflow_name = exploration.phase.0.definition().name().to_string();
    let shown = RepoPath::relative_to(exploration.directory.as_path(), cwd.as_path());
    if exploration.turn.is_some() {
        // The stop's interruption is still settling: the turn's end
        // prompts the continuation.
        return Ok(id);
    }
    exploration.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<Explore, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(exploration) = state.running_explores.get_mut(&id) {
        exploration.turn = Some(turn);
    }
    Ok(id)
}

/// Opens an implement session for `request`, returning it on success.
///
/// The agent's directory decides where the task runs: a relative path
/// resolves against `cwd`. The directory need not be a Git repository,
/// and several implementations can run at once, even for the same
/// directory — each carries the unique `id` the runner assigned, by
/// which its tools' facts are routed. On failure the verdict is
/// `Ignored` (the drive is not running) or `Rejected` (the request is
/// invalid, the directory is not usable, or the session failed), and
/// `None` is returned so the main conversation can continue.
///
/// The presentation ends an implement session reports to and streams
/// through: the implementation's turn reports, and the fanout targets
/// its events reuse.
async fn open_implement(
    cwd: &Directory,
    implement: &AgentOptions,
    drive: &Drive<Programming>,
    next_implementation_id: &mut u64,
    implement_events: &mpsc::Sender<implement_tools::ToolFinished>,
    presentation: &Presentation<'_>,
    request: OpenImplementRequest,
) -> Option<Implementation<Implementing>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(ImplementVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match workflow::ImplementRequest::new(&request.directory, &request.task) {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!(
                    "the implement directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The implementation's unique id: two implementations in the same
    // directory can be in flight, so the directory alone cannot route
    // their tools' facts.
    let implementation_id = *next_implementation_id;
    // The id space is the session's lifetime: the ids wrap long after
    // any session has ended.
    *next_implementation_id = next_implementation_id.wrapping_add(1);
    let call = Implement::entry_call(&entry);
    let started = match running.enter_implement(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The implementation session's tools server starts now, bound to
    // the chosen directory, and is dropped when the task ends.
    let implement_server = match implement_tools::serve(
        implement_events.clone(),
        implementation_id,
        directory.clone(),
    )
    .await
    {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement session's tools could not be started: {error}"),
            });
            return None;
        }
    };
    let mut servers = vec![HttpServer {
        name: implement_tools::SERVER_NAME.to_owned(),
        url: ServerUrl::new(implement_server.url.clone())
            .expect("the bound implement tools server advertises a loopback http URL"),
    }];
    // The implement session's question tool starts with it: the agent
    // can ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!(
                    "the implement session's question tool could not be started: {error}"
                ),
            });
            return None;
        }
    };
    servers.push(question.http());
    // The rust tools attach to an implement session only when the
    // directory holds a Rust project.
    let mut rust_server = None;
    if rust_tools::is_rust_workspace(directory.as_path()) {
        match rust_tools::serve(directory.clone()).await {
            Ok(server) => {
                servers.push(HttpServer {
                    name: rust_tools::SERVER_NAME.to_owned(),
                    url: ServerUrl::new(server.url.clone())
                        .expect("the bound rust tools server advertises a loopback http URL"),
                });
                rust_server = Some(server);
            }
            Err(error) => {
                let _ = request.verdict.send(ImplementVerdict::Rejected {
                    reason: format!(
                        "the implement session's rust tools could not be started: {error}"
                    ),
                });
                return None;
            }
        }
    }
    // The task session's file tools start now, bound to the chosen
    // directory: reading is nothing to approve; the writes are — the
    // task is one of the sessions a human approved for writes.
    let fs_workspace = match fs_tools::Workspace::new(
        directory.clone(),
        fs_tools::Workspace::ignore_for(&directory),
    ) {
        Ok(workspace) => workspace,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!(
                    "the implement session's file tools could not be bound to the directory: {error}"
                ),
            });
            return None;
        }
    };
    let fs_read_server = match fs_tools::read::serve(fs_workspace.clone()).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    servers.push(HttpServer {
        name: fs_tools::read::SERVER_NAME.to_owned(),
        url: ServerUrl::new(fs_read_server.url.clone())
            .expect("the bound fs read tools server advertises a loopback http URL"),
    });
    let fs_write_server = match fs_tools::write::serve(fs_workspace).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    servers.push(HttpServer {
        name: fs_tools::write::SERVER_NAME.to_owned(),
        url: ServerUrl::new(fs_write_server.url.clone())
            .expect("the bound fs write tools server advertises a loopback http URL"),
    });
    // The task runs in its own agent process: OpenCode registers the
    // MCP servers of a session for the whole instance, so a session on
    // the main process would also see the entry tools — and the
    // implement agent might call one instead of implementing. The
    // process comes from the implement workflow's own agent options, so
    // the task can run on a different binary than the main
    // conversation.
    let (implement_event_tx, implement_event_rx) = mpsc::channel(32);
    spawn_event_fanout(
        implement_event_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
        None,
    );
    let implement_client = Arc::new(
        match Client::new(implement.command.as_str())
            .connect(implement_event_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(ImplementVerdict::Rejected {
                    reason: format!("the implement session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The implement session opens with the workflow's contract as its
    // system prompt: the write rules, which tool ends the session,
    // which aborts it. The entry request's data stays in the first
    // prompt. An agent without the `systemPrompt` capability gets the
    // contract prepended to its first prompt instead; the TUI shows it
    // as the system prompt either way. The contract was validated in
    // the workflow crate; the boundary to the agent protocol re-checks
    // it, and a failure rejects the entry request instead of panicking.
    let supports_system_prompt = implement_client.supports_system_prompt();
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
        Ok(system_prompt) => system_prompt,
        Err(_) => {
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: "the implement workflow's contract is empty".to_owned(),
            });
            return None;
        }
    };
    let session = match implement_client
        .new_session(
            directory.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: servers,
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(implement_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement session could not be started: {error}"),
            });
            return None;
        }
    };
    // The implementation's model was validated at startup; a failure
    // here is the agent drifting from its menu, so the entry request is
    // rejected: an unconfigured session cannot be prompted.
    let session = match session
        .configured(implement.model.as_deref(), &implement.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(implement_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ImplementVerdict::Rejected {
                reason: format!("the implement session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
            repo: Some(RepoPath::relative_to(directory.as_path(), cwd.as_path())),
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
    // the verdict is answered when the task completes, in the
    // implement-turn handler.
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(Implementation {
        entry: request.input(),
        client: implement_client,
        session,
        id: implementation_id,
        directory,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        implement_server,
        fs_read_server,
        rust_server,
        fs_write_server,
        question_server,
        phase: Implementing(started.run()),
    })
}

/// Resumes a stopped implementation over the entry or continuation
/// call, if there is one.
///
/// A stopped implementation is one whose blocking entry call died — a
/// client without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume picks the
/// oldest stopped implementation — in the call's directory when the
/// call names one, anywhere otherwise — re-attaches the call's verdict
/// and watch, takes the call's arguments as the implementation's
/// entry, and — no turn in flight — continues the session with the
/// call's prompt: the entry request's data when the call carries it, a
/// bare continuation otherwise. A turn still in flight is the stop's
/// interruption still settling; the turn's end prompts the
/// continuation.
///
/// `Ok` carries the implementation id the call now watches, for the
/// announced call's binding. `Err` hands the request back, and a
/// fresh implementation opens for it.
async fn resume_implement(
    state: &mut State,
    cwd: &Directory,
    directory: Option<&Directory>,
    entry: Option<&workflow::ImplementRequest>,
    request: OpenImplementRequest,
    presentation: &Presentation<'_>,
) -> Result<u64, OpenImplementRequest> {
    // The oldest stopped implementation: the first one started is the
    // first one owed its continuation.
    let Some(id) = state
        .running_implements
        .iter()
        .filter(|(_, implementation)| {
            !implementation.task_capable
                && implementation.verdict.is_none()
                && directory.is_none_or(|named| &implementation.directory == named)
        })
        .map(|(id, _)| *id)
        .min()
    else {
        return Err(request);
    };
    let Some(implementation) = state.running_implements.get_mut(&id) else {
        return Err(request);
    };
    implementation.entry = request.input();
    implementation.task_capable = request.task_capable;
    implementation.verdict = Some(request.verdict);
    implementation.cancelled = Some(request.cancelled);
    let session = implementation.session.clone();
    let workflow_name = implementation.phase.0.definition().name().to_string();
    let shown = RepoPath::relative_to(implementation.directory.as_path(), cwd.as_path());
    if implementation.turn.is_some() {
        // The stop's interruption is still settling: the turn's end
        // prompts the continuation.
        return Ok(id);
    }
    implementation.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<Implement, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(implementation) = state.running_implements.get_mut(&id) {
        implementation.turn = Some(turn);
    }
    Ok(id)
}

/// Opens a verify session for `request`, returning it on success.
///
/// The agent's directory decides where the review runs: a relative
/// path resolves against `cwd`. The directory need not be a Git
/// repository, and several verifications can run at once, even for the
/// same directory — each carries the unique `id` the runner assigned,
/// by which its tools' facts are routed. On failure the verdict is
/// `Ignored` (the drive is not running) or `Rejected` (the request is
/// invalid, the directory is not usable, or the session failed), and
/// `None` is returned so the main conversation can continue.
///
/// The presentation ends a verify session reports to and streams
/// through: the verification's turn reports, and the fanout targets
/// its events reuse.
async fn open_verify(
    cwd: &Directory,
    verify: &AgentOptions,
    drive: &Drive<Programming>,
    next_verification_id: &mut u64,
    verify_events: &mpsc::Sender<verify_tools::ToolFinished>,
    presentation: &Presentation<'_>,
    request: OpenVerifyRequest,
) -> Option<Verification<Verifying>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(VerifyVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match workflow::VerifyRequest::new(
        &request.directory,
        &request.tldr,
        &request.why,
        &request.what,
    ) {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!(
                    "the verify directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The verification's unique id: two verifications in the same
    // directory can be in flight, so the directory alone cannot route
    // their tools' facts.
    let verification_id = *next_verification_id;
    // The id space is the session's lifetime: the ids wrap long after
    // any session has ended.
    *next_verification_id = next_verification_id.wrapping_add(1);
    let call = Verify::entry_call(&entry);
    let started = match running.enter_verify(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The verification session's tools server starts now, bound to
    // the chosen directory, and is dropped when the review ends.
    let verify_server = match verify_tools::serve(
        verify_events.clone(),
        verification_id,
        directory.clone(),
    )
    .await
    {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify session's tools could not be started: {error}"),
            });
            return None;
        }
    };
    let mut servers = vec![HttpServer {
        name: verify_tools::SERVER_NAME.to_owned(),
        url: ServerUrl::new(verify_server.url.clone())
            .expect("the bound verify tools server advertises a loopback http URL"),
    }];
    // The verification session's file-read tools start now, bound to
    // the chosen directory: reading is nothing to approve.
    let fs_workspace = match fs_tools::Workspace::new(
        directory.clone(),
        fs_tools::Workspace::ignore_for(&directory),
    ) {
        Ok(workspace) => workspace,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!(
                    "the verify session's file tools could not be bound to the directory: {error}"
                ),
            });
            return None;
        }
    };
    let fs_read_server = match fs_tools::read::serve(fs_workspace).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    servers.push(HttpServer {
        name: fs_tools::read::SERVER_NAME.to_owned(),
        url: ServerUrl::new(fs_read_server.url.clone())
            .expect("the bound fs read tools server advertises a loopback http URL"),
    });
    // The verify session's question tool starts with it: the agent can
    // ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify session's question tool could not be started: {error}"),
            });
            return None;
        }
    };
    servers.push(question.http());
    // The rust tools attach to a verify session only when the
    // directory holds a Rust project: they inform the review with
    // builds and tests, the review itself stays read-only.
    let mut rust_server = None;
    if rust_tools::is_rust_workspace(directory.as_path()) {
        match rust_tools::serve(directory.clone()).await {
            Ok(server) => {
                servers.push(HttpServer {
                    name: rust_tools::SERVER_NAME.to_owned(),
                    url: ServerUrl::new(server.url.clone())
                        .expect("the bound rust tools server advertises a loopback http URL"),
                });
                rust_server = Some(server);
            }
            Err(error) => {
                let _ = request.verdict.send(VerifyVerdict::Rejected {
                    reason: format!(
                        "the verify session's rust tools could not be started: {error}"
                    ),
                });
                return None;
            }
        }
    }
    // The review runs in its own agent process: OpenCode registers
    // the MCP servers of a session for the whole instance, so a session
    // on the main process would also see the entry tools — and the
    // verify agent might call one instead of verifying. The process
    // comes from the verify workflow's own agent options, so the
    // review can run on a different binary than the main conversation.
    let (verify_event_tx, verify_event_rx) = mpsc::channel(32);
    spawn_event_fanout(
        verify_event_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
        None,
    );
    let verify_client = Arc::new(
        match Client::new(verify.command.as_str())
            .connect(verify_event_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(VerifyVerdict::Rejected {
                    reason: format!("the verify session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The verify session opens with the workflow's contract as its
    // system prompt: the read-only rules, the quality requirements,
    // which tool ends the session, and which aborts it. The entry
    // request's data stays in the first prompt. An agent without the
    // `systemPrompt` capability gets the contract prepended to its
    // first prompt instead; the TUI shows it as the system prompt
    // either way. The contract was validated in the workflow crate;
    // the boundary to the agent protocol re-checks it, and a failure
    // rejects the entry request instead of panicking.
    let supports_system_prompt = verify_client.supports_system_prompt();
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
        Ok(system_prompt) => system_prompt,
        Err(_) => {
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: "the verify workflow's contract is empty".to_owned(),
            });
            return None;
        }
    };
    let session = match verify_client
        .new_session(
            directory.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: servers,
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(verify_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify session could not be started: {error}"),
            });
            return None;
        }
    };
    // The verification's model was validated at startup; a failure
    // here is the agent drifting from its menu, so the entry request is
    // rejected: an unconfigured session cannot be prompted.
    let session = match session
        .configured(verify.model.as_deref(), &verify.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(verify_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(VerifyVerdict::Rejected {
                reason: format!("the verify session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
            repo: Some(RepoPath::relative_to(directory.as_path(), cwd.as_path())),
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
    // the verdict is answered when the review completes, in the
    // verify-turn handler.
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(Verification {
        entry: request.input(),
        client: verify_client,
        session,
        id: verification_id,
        directory,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        verify_server,
        fs_read_server,
        rust_server,
        question_server,
        phase: Verifying(started.run()),
    })
}

/// Resumes a stopped verification over the entry or continuation
/// call, if there is one.
///
/// A stopped verification is one whose blocking entry call died — a
/// client without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume picks the
/// oldest stopped verification — in the call's directory when the
/// call names one, anywhere otherwise — re-attaches the call's verdict
/// and watch, takes the call's arguments as the verification's entry,
/// and — no turn in flight — continues the session with the call's
/// prompt: the entry request's data when the call carries it, a bare
/// continuation otherwise. A turn still in flight is the stop's
/// interruption still settling; the turn's end prompts the
/// continuation.
///
/// `Ok` carries the verification id the call now watches, for the
/// announced call's binding. `Err` hands the request back, and a
/// fresh verification opens for it.
async fn resume_verify(
    state: &mut State,
    cwd: &Directory,
    directory: Option<&Directory>,
    entry: Option<&workflow::VerifyRequest>,
    request: OpenVerifyRequest,
    presentation: &Presentation<'_>,
) -> Result<u64, OpenVerifyRequest> {
    // The oldest stopped verification: the first one started is the
    // first one owed its continuation.
    let Some(id) = state
        .running_verifies
        .iter()
        .filter(|(_, verification)| {
            !verification.task_capable
                && verification.verdict.is_none()
                && directory.is_none_or(|named| &verification.directory == named)
        })
        .map(|(id, _)| *id)
        .min()
    else {
        return Err(request);
    };
    let Some(verification) = state.running_verifies.get_mut(&id) else {
        return Err(request);
    };
    verification.entry = request.input();
    verification.task_capable = request.task_capable;
    verification.verdict = Some(request.verdict);
    verification.cancelled = Some(request.cancelled);
    let session = verification.session.clone();
    let workflow_name = verification.phase.0.definition().name().to_string();
    let shown = RepoPath::relative_to(verification.directory.as_path(), cwd.as_path());
    if verification.turn.is_some() {
        // The stop's interruption is still settling: the turn's end
        // prompts the continuation.
        return Ok(id);
    }
    verification.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<Verify, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(verification) = state.running_verifies.get_mut(&id) {
        verification.turn = Some(turn);
    }
    Ok(id)
}

/// Opens a review session for `request`, returning it on success.
///
/// The agent's directory decides where the review runs: a relative
/// path resolves against `cwd`. The directory need not be a Git
/// repository, and several reviews can run at once, even for the same
/// directory — each carries the unique `id` the runner assigned, by
/// which its tools' facts are routed. On failure the verdict is
/// `Ignored` (the drive is not running) or `Rejected` (the request is
/// invalid, the directory is not usable, or the session failed), and
/// `None` is returned so the main conversation can continue.
///
/// The presentation ends a review session reports to and streams
/// through: the review's turn reports, and the fanout targets its
/// events reuse.
async fn open_review(
    cwd: &Directory,
    review: &AgentOptions,
    drive: &Drive<Programming>,
    next_review_id: &mut u64,
    review_events: &mpsc::Sender<review_tools::ToolFinished>,
    presentation: &Presentation<'_>,
    request: OpenReviewRequest,
) -> Option<SpecReview<Reviewing>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(ReviewVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match workflow::ReviewRequest::new(&request.directory, &request.spec, &request.what)
    {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!(
                    "the review directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The review's unique id: two reviews in the same directory can be
    // in flight, so the directory alone cannot route their tools'
    // facts.
    let review_id = *next_review_id;
    // The id space is the session's lifetime: the ids wrap long after
    // any session has ended.
    *next_review_id = next_review_id.wrapping_add(1);
    let call = Review::entry_call(&entry);
    let started = match running.enter_review(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The review session's tools server starts now, bound to the
    // chosen directory, and is dropped when the review ends.
    let review_server =
        match review_tools::serve(review_events.clone(), review_id, directory.clone()).await {
            Ok(server) => server,
            Err(error) => {
                let _ = request.verdict.send(ReviewVerdict::Rejected {
                    reason: format!("the review session's tools could not be started: {error}"),
                });
                return None;
            }
        };
    // The review session's file-read tools start now, bound to the
    // chosen directory: reading is nothing to approve.
    let fs_workspace = match fs_tools::Workspace::new(
        directory.clone(),
        fs_tools::Workspace::ignore_for(&directory),
    ) {
        Ok(workspace) => workspace,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!(
                    "the review session's file tools could not be bound to the directory: {error}"
                ),
            });
            return None;
        }
    };
    let fs_read_server = match fs_tools::read::serve(fs_workspace).await {
        Ok(server) => server,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review session's file tools could not be started: {error}"),
            });
            return None;
        }
    };
    // The spec check reads and judges; it builds and runs nothing,
    // so no rust tools attach here — the review stays purely read-only.
    // The review session's question tool starts with it: the agent can
    // ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review session's question tool could not be started: {error}"),
            });
            return None;
        }
    };
    // The review runs in its own agent process: OpenCode registers
    // the MCP servers of a session for the whole instance, so a session
    // on the main process would also see the entry tools — and the
    // review agent might call one instead of reviewing. The process
    // comes from the review workflow's own agent options, so the
    // review can run on a different binary than the main conversation.
    let (review_event_tx, review_event_rx) = mpsc::channel(32);
    spawn_event_fanout(
        review_event_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
        None,
    );
    let review_client = Arc::new(
        match Client::new(review.command.as_str())
            .connect(review_event_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(ReviewVerdict::Rejected {
                    reason: format!("the review session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The review session opens with the workflow's contract as its
    // system prompt: the read-only rules, what a check against the
    // spec judges,
    // which tool ends the session, and which aborts it. The entry
    // request's data stays in the first prompt. An agent without the
    // `systemPrompt` capability gets the contract prepended to its
    // first prompt instead; the TUI shows it as the system prompt
    // either way. The contract was validated in the workflow crate;
    // the boundary to the agent protocol re-checks it, and a failure
    // rejects the entry request instead of panicking.
    let supports_system_prompt = review_client.supports_system_prompt();
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
        Ok(system_prompt) => system_prompt,
        Err(_) => {
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: "the review workflow's contract is empty".to_owned(),
            });
            return None;
        }
    };
    let session = match review_client
        .new_session(
            directory.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: vec![
                    HttpServer {
                        name: review_tools::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(review_server.url.clone())
                            .expect("the bound review tools server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: fs_tools::read::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(fs_read_server.url.clone()).expect(
                            "the bound fs read tools server advertises a loopback http URL",
                        ),
                    },
                    question.http(),
                ],
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(review_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review session could not be started: {error}"),
            });
            return None;
        }
    };
    // The review's model was validated at startup; a failure here is
    // the agent drifting from its menu, so the entry request is
    // rejected: an unconfigured session cannot be prompted.
    let session = match session
        .configured(review.model.as_deref(), &review.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(review_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(ReviewVerdict::Rejected {
                reason: format!("the review session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
            repo: Some(RepoPath::relative_to(directory.as_path(), cwd.as_path())),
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
    // the verdict is answered when the review completes, in the
    // review-turn handler.
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(SpecReview {
        entry: request.input(),
        client: review_client,
        session,
        id: review_id,
        directory,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        review_server,
        fs_read_server,
        question_server,
        phase: Reviewing(started.run()),
    })
}

/// Resumes a stopped review over the entry or continuation call, if
/// there is one.
///
/// A stopped review is one whose blocking entry call died — a client
/// without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume picks the
/// oldest stopped review — in the call's directory when the call
/// names one, anywhere otherwise — re-attaches the call's verdict and
/// watch, takes the call's arguments as the review's entry, and — no
/// turn in flight — continues the session with the call's prompt: the
/// entry request's data when the call carries it, a bare continuation
/// otherwise. A turn still in flight is the stop's interruption still
/// settling; the turn's end prompts the continuation.
///
/// `Ok` carries the review id the call now watches, for the announced
/// call's binding. `Err` hands the request back, and a fresh review
/// opens for it.
async fn resume_review(
    state: &mut State,
    cwd: &Directory,
    directory: Option<&Directory>,
    entry: Option<&workflow::ReviewRequest>,
    request: OpenReviewRequest,
    presentation: &Presentation<'_>,
) -> Result<u64, OpenReviewRequest> {
    // The oldest stopped review: the first one started is the first
    // one owed its continuation.
    let Some(id) = state
        .running_reviews
        .iter()
        .filter(|(_, review)| {
            !review.task_capable
                && review.verdict.is_none()
                && directory.is_none_or(|named| &review.directory == named)
        })
        .map(|(id, _)| *id)
        .min()
    else {
        return Err(request);
    };
    let Some(review) = state.running_reviews.get_mut(&id) else {
        return Err(request);
    };
    review.entry = request.input();
    review.task_capable = request.task_capable;
    review.verdict = Some(request.verdict);
    review.cancelled = Some(request.cancelled);
    let session = review.session.clone();
    let workflow_name = review.phase.0.definition().name().to_string();
    let shown = RepoPath::relative_to(review.directory.as_path(), cwd.as_path());
    if review.turn.is_some() {
        // The stop's interruption is still settling: the turn's end
        // prompts the continuation.
        return Ok(id);
    }
    review.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<Review, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(review) = state.running_reviews.get_mut(&id) {
        review.turn = Some(turn);
    }
    Ok(id)
}

/// Opens a specify session for `request`, returning it on success.
///
/// The agent's directory decides where the specification runs: a
/// relative path resolves against `cwd`. The directory need not be a
/// Git repository, and several specifications can run at once, even
/// for the same directory — each carries the unique `id` the runner
/// assigned, by which its tools' facts are routed. On failure the
/// verdict is `Ignored` (the drive is not running) or `Rejected` (the
/// request is invalid, the directory is not usable, or the session
/// failed), and `None` is returned so the main conversation can
/// continue.
///
/// The presentation ends a specify session reports to and streams
/// through: the specification's turn reports, and the fanout targets
/// its events reuse.
async fn open_specify(
    cwd: &Directory,
    specify: &AgentOptions,
    drive: &Drive<Programming>,
    next_specification_id: &mut u64,
    specify_events: &mpsc::Sender<specify_tools::ToolFinished>,
    presentation: &Presentation<'_>,
    request: OpenSpecifyRequest,
) -> Option<Specification<Specifying>> {
    let running = match drive {
        Drive::Running(running) => running,
        _ => {
            let _ = request.verdict.send(SpecifyVerdict::Ignored {
                reason: "the programming workflow is not running".to_owned(),
            });
            return None;
        }
    };
    let entry = match workflow::SpecifyRequest::new(&request.directory, &request.task) {
        Ok(entry) => entry,
        Err(error) => {
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!("the specify request was invalid: {error}"),
            });
            return None;
        }
    };
    let directory = match Directory::new(cwd.as_path().join(&request.directory)) {
        Ok(directory) => directory,
        Err(error) => {
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!(
                    "the specify directory `{}` is not a usable directory: {error}",
                    request.directory
                ),
            });
            return None;
        }
    };
    // The specification's unique id: two specifications in the same
    // directory can be in flight, so the directory alone cannot route
    // their tools' facts.
    let specification_id = *next_specification_id;
    // The id space is the session's lifetime: the ids wrap long after
    // any session has ended.
    *next_specification_id = next_specification_id.wrapping_add(1);
    let call = Specify::entry_call(&entry);
    let started = match running.enter_specify(&call) {
        Ok(started) => started,
        Err(error) => {
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!("the specify request was rejected: {error:?}"),
            });
            return None;
        }
    };
    // The specify session's tools server starts now, bound to the
    // chosen directory, and is dropped when the specification ends.
    let specify_server =
        match specify_tools::serve(specify_events.clone(), specification_id, directory.clone())
            .await
        {
            Ok(server) => server,
            Err(error) => {
                let _ = request.verdict.send(SpecifyVerdict::Rejected {
                    reason: format!("the specify session's tools could not be started: {error}"),
                });
                return None;
            }
        };
    // The interview reads and asks; it builds and runs nothing,
    // so no rust tools attach here — the specification stays purely
    // read-only. The specification session's question tool starts with
    // it: the agent can ask the user questions whatever workflow runs.
    let question = match QuestionTools::start().await {
        Ok(question) => question,
        Err(error) => {
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!(
                    "the specify session's question tool could not be started: {error}"
                ),
            });
            return None;
        }
    };
    // The specification runs in its own agent process:
    // OpenCode registers the MCP servers of a session for the whole
    // instance, so a session on the main process would also see the
    // entry tools — and the specify agent might call one instead of
    // specifying. The process comes from the specify workflow's own
    // agent options, so the specify can run on a different binary
    // than the main conversation.
    let (specify_event_tx, specify_event_rx) = mpsc::channel(32);
    spawn_event_fanout(
        specify_event_rx,
        presentation.view.clone(),
        presentation.tool_facts.clone(),
        None,
    );
    let specify_client = Arc::new(
        match Client::new(specify.command.as_str())
            .connect(specify_event_tx)
            .await
        {
            Ok(client) => client,
            Err(error) => {
                let _ = request.verdict.send(SpecifyVerdict::Rejected {
                    reason: format!("the specify session's agent could not be started: {error}"),
                });
                return None;
            }
        },
    );
    // The specify session opens with the workflow's contract as its
    // system prompt: the read-only rules, the interview the shared
    // understanding is developed with, which tool ends the session,
    // and which aborts it. The entry request's data stays in the
    // first prompt. An agent without the `systemPrompt` capability
    // gets the contract prepended to its first prompt instead; the
    // TUI shows it as the system prompt either way. The contract was
    // validated in the workflow crate; the boundary to the agent
    // protocol re-checks it, and a failure rejects the entry request
    // instead of panicking.
    let supports_system_prompt = specify_client.supports_system_prompt();
    let system_prompt = match acp::SystemPrompt::new(started.system_prompt().as_str()) {
        Ok(system_prompt) => system_prompt,
        Err(_) => {
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: "the specify workflow's contract is empty".to_owned(),
            });
            return None;
        }
    };
    let session = match specify_client
        .new_session(
            directory.as_path().to_owned(),
            McpServers {
                confetti: false,
                http: vec![
                    HttpServer {
                        name: specify_tools::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(specify_server.url.clone()).expect(
                            "the bound specify tools server advertises a loopback http URL",
                        ),
                    },
                    question.http(),
                ],
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(specify_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!("the specify session could not be started: {error}"),
            });
            return None;
        }
    };
    // The specification's model was validated at startup; a failure
    // here is the agent drifting from its menu, so the entry request is
    // rejected: an unconfigured session cannot be prompted.
    let session = match session
        .configured(specify.model.as_deref(), &specify.options)
        .await
    {
        Ok(session) => Arc::new(session),
        Err(error) => {
            if let Ok(client) = Arc::try_unwrap(specify_client) {
                let _ = client.disconnect().await;
            }
            let _ = request.verdict.send(SpecifyVerdict::Rejected {
                reason: format!("the specify session could not be configured: {error}"),
            });
            return None;
        }
    };
    let text = started.initial_prompt().into_inner();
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
            repo: Some(RepoPath::relative_to(directory.as_path(), cwd.as_path())),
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
    // the verdict is answered when the specification completes, in the
    // specify-turn handler.
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(Specification {
        entry: request.input(),
        client: specify_client,
        session,
        id: specification_id,
        directory,
        verdict: Some(request.verdict),
        cancelled: Some(request.cancelled),
        task_capable: request.task_capable,
        resume_owed: false,
        turn: Some(turn),
        specify_server,
        question_server,
        phase: Specifying(started.run()),
    })
}

/// Resumes a stopped specification over the entry or continuation
/// call, if there is one.
///
/// A stopped specification is one whose blocking entry call died — a
/// client without the tasks capability gave up on it, most commonly a
/// tool-call timeout — so the workflow stopped instead of ending: its
/// session stays alive, awaiting intervention. The resume picks the
/// oldest stopped specification — in the call's directory when the
/// call names one, anywhere otherwise — re-attaches the call's verdict
/// and watch, takes the call's arguments as the specification's
/// entry, and — no turn in flight — continues the session with the
/// call's prompt: the entry request's data when the call carries it, a
/// bare continuation otherwise. A turn still in flight is the stop's
/// interruption still settling; the turn's end prompts the
/// continuation.
///
/// `Ok` carries the specification id the call now watches, for the
/// announced call's binding. `Err` hands the request back, and a
/// fresh specification opens for it.
async fn resume_specify(
    state: &mut State,
    cwd: &Directory,
    directory: Option<&Directory>,
    entry: Option<&workflow::SpecifyRequest>,
    request: OpenSpecifyRequest,
    presentation: &Presentation<'_>,
) -> Result<u64, OpenSpecifyRequest> {
    let Some(id) = state
        .running_specifies
        .iter()
        .filter(|(_, specification)| {
            !specification.task_capable
                && specification.verdict.is_none()
                && directory.is_none_or(|named| &specification.directory == named)
        })
        .map(|(id, _)| *id)
        .min()
    else {
        return Err(request);
    };
    let Some(specification) = state.running_specifies.get_mut(&id) else {
        return Err(request);
    };
    specification.entry = request.input();
    specification.task_capable = request.task_capable;
    specification.verdict = Some(request.verdict);
    specification.cancelled = Some(request.cancelled);
    let session = specification.session.clone();
    let workflow_name = specification.phase.0.definition().name().to_string();
    let shown = RepoPath::relative_to(specification.directory.as_path(), cwd.as_path());
    if specification.turn.is_some() {
        // The stop's interruption is still settling: the turn's end
        // prompts the continuation.
        return Ok(id);
    }
    specification.resume_owed = false;
    let text = match entry {
        Some(entry) => Workflow::<Specify, Running>::resume_prompt(entry).into_inner(),
        // The continuation carries no entry data: the session's
        // history holds the task and the progress.
        None => workflow::continuation_prompt().into_inner(),
    };
    let _ = presentation
        .reports
        .send(TurnReport::Started {
            session: session.id().clone(),
            workflow: workflow_name,
            repo: Some(shown),
            model: session.model(),
            prompt: text.clone(),
            system_prompt: None,
        })
        .await;
    let turn = spawn_turn(
        &session,
        Prompt(text),
        session.id().clone(),
        presentation.turns,
    );
    if let Some(specification) = state.running_specifies.get_mut(&id) {
        specification.turn = Some(turn);
    }
    Ok(id)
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
    session: &Arc<Session<Configured>>,
    prompt: String,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> (Drive<Programming>, Option<String>) {
    let first = matches!(drive, Drive::First(_));
    let (text, drive) = drive.compose(prompt);
    let completion_text = drive.completion_text();
    let notice = match text {
        Some(text) => {
            // The turn's generation: the tag the workflow-entry tool
            // calls announced during this turn carry, so a cancelled
            // turn sweeps only the calls it carried. The id space is
            // the run's lifetime: it wraps long before a run ends.
            state.main_turn_generation = state.main_turn_generation.wrapping_add(1);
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
///
/// The task drops its session handle before it reports the result: the
/// report wakes the run loop, which tears a finished workflow's session
/// down on the strength of being its last handle — a handle the task
/// still held would make that teardown skip the session's close.
fn spawn_turn(
    session: &Arc<Session<Configured>>,
    text: Prompt,
    id: SessionId,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> Turn {
    let session = session.clone();
    let turns = turns.clone();
    task::spawn(async move {
        // The inner task captures a panic as a `JoinError`, so a
        // panicking turn is reported as a failed turn. The inner task
        // owns its own handle: the outer one is dropped below, before
        // the result is reported.
        let joined = {
            let session = session.clone();
            task::spawn(async move { session.prompt(text.0).await }).await
        };
        drop(session);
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
    /// The explorations whose workflow is still running, keyed by the
    /// unique id the runner assigned to each: several can be in
    /// flight at once, even for the same directory.
    running_explores: HashMap<u64, Exploration<Exploring>>,
    /// The explorations whose workflow reached its finite state,
    /// waiting for their turn to end.
    finished_explores: HashMap<u64, Exploration<ExploredTerminal>>,
    /// The explore sessions' ids and their exploration ids: the index
    /// the runner routes by session id with, kept in step with the two
    /// maps of explorations.
    explore_sessions: HashMap<SessionId, u64>,
    /// The implementations whose workflow is still running, keyed by
    /// the unique id the runner assigned to each: several can be in
    /// flight at once, even for the same directory.
    running_implements: HashMap<u64, Implementation<Implementing>>,
    /// The implementations whose workflow reached its finite state,
    /// waiting for their turn to end.
    finished_implements: HashMap<u64, Implementation<ImplementedTerminal>>,
    /// The implement sessions' ids and their implementation ids: the
    /// index the runner routes by session id with, kept in step with
    /// the two maps of implementations.
    implement_sessions: HashMap<SessionId, u64>,
    /// The verifications whose workflow is still running, keyed by
    /// the unique id the runner assigned to each: several can be in
    /// flight at once, even for the same directory.
    running_verifies: HashMap<u64, Verification<Verifying>>,
    /// The verifications whose workflow reached its finite state,
    /// waiting for their turn to end.
    finished_verifies: HashMap<u64, Verification<VerifiedTerminal>>,
    /// The verify sessions' ids and their verification ids: the index
    /// the runner routes by session id with, kept in step with the
    /// two maps of verifications.
    verify_sessions: HashMap<SessionId, u64>,
    /// The reviews whose workflow is still running, keyed by the
    /// unique id the runner assigned to each: several can be in
    /// flight at once, even for the same directory.
    running_reviews: HashMap<u64, SpecReview<Reviewing>>,
    /// The reviews whose workflow reached its finite state, waiting
    /// for their turn to end.
    finished_reviews: HashMap<u64, SpecReview<ReviewedTerminal>>,
    /// The review sessions' ids and their review ids: the index the
    /// runner routes by session id with, kept in step with the two
    /// maps of reviews.
    review_sessions: HashMap<SessionId, u64>,
    /// The specifications whose workflow is still running, keyed by
    /// the unique id the runner assigned to each: several can be in
    /// flight at once, even for the same directory.
    running_specifies: HashMap<u64, Specification<Specifying>>,
    /// The specifications whose workflow reached its finite state,
    /// waiting for their turn to end.
    finished_specifies: HashMap<u64, Specification<SpecifiedTerminal>>,
    /// The specify sessions' ids and their specification ids: the
    /// index the runner routes by session id with, kept in step with
    /// the two maps of specifications.
    specify_sessions: HashMap<SessionId, u64>,
    /// The workflow-entry tool calls the main session announced,
    /// pending their binding to the workflow they started: call id ->
    /// entry tool, the arguments the call was announced with if the
    /// agent reported them, and the main turn's generation the
    /// announcement happened in.
    entry_calls: HashMap<String, (Tool, Option<serde_json::Value>, u64)>,
    /// The entry tool calls bound to the workflow they started:
    /// call id -> the workflow a dead call abandons, and the main
    /// turn's generation the call was announced in.
    bound_calls: HashMap<String, (Cancel, u64)>,
    /// The generation of the main session's turn in flight, or of the
    /// last one: the tag entry tool calls carry, so a cancelled main
    /// turn sweeps only the calls it carried.
    main_turn_generation: u64,
    /// The id the next exploration receives.
    next_exploration_id: u64,
    /// The id the next implementation receives.
    next_implementation_id: u64,
    /// The id the next verification receives.
    next_verification_id: u64,
    /// The id the next review receives.
    next_review_id: u64,
    /// The id the next specification receives.
    next_specification_id: u64,
}

impl State {
    /// Whether no fix session is in flight.
    fn fixes_settled(&self) -> bool {
        self.running_fixes.is_empty() && self.finished_fixes.is_empty()
    }

    /// Whether fix work is in flight: a fix has a turn running, or a
    /// fix reached its finite state and waits for its turn's end. A
    /// stopped fix — its blocking entry call died, and it awaits the
    /// entry call that resumes it — holds no work, so a main prompt
    /// may go out while one exists; the run still owes the fix, so
    /// [`State::fixes_settled`] keeps counting it.
    fn fixes_busy(&self) -> bool {
        !self.finished_fixes.is_empty() || self.running_fixes.values().any(|fix| fix.turn.is_some())
    }

    /// Whether no exploration is in flight.
    fn explores_settled(&self) -> bool {
        self.running_explores.is_empty() && self.finished_explores.is_empty()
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
        self.release_bound(&Cancel::Fix(repo.clone()));
        Some(fix)
    }

    /// Holds the exploration in the running map, indexing its session.
    fn hold_explore_running(&mut self, exploration: Exploration<Exploring>) {
        self.explore_sessions
            .insert(exploration.session.id().clone(), exploration.id);
        self.running_explores.insert(exploration.id, exploration);
    }

    /// Holds the exploration in the finished map, indexing its session.
    fn hold_explore_finished(&mut self, exploration: Exploration<ExploredTerminal>) {
        self.explore_sessions
            .insert(exploration.session.id().clone(), exploration.id);
        self.finished_explores.insert(exploration.id, exploration);
    }

    /// Takes the finished exploration for `id`, dropping its session's
    /// index.
    fn take_explore_finished(&mut self, id: &u64) -> Option<Exploration<ExploredTerminal>> {
        let exploration = self.finished_explores.remove(id)?;
        self.explore_sessions.remove(exploration.session.id());
        self.release_bound(&Cancel::Explore(*id));
        Some(exploration)
    }

    /// Whether no implement session is in flight.
    fn implements_settled(&self) -> bool {
        self.running_implements.is_empty() && self.finished_implements.is_empty()
    }

    /// Holds the implementation in the running map, indexing its
    /// session.
    fn hold_implement_running(&mut self, implementation: Implementation<Implementing>) {
        self.implement_sessions
            .insert(implementation.session.id().clone(), implementation.id);
        self.running_implements
            .insert(implementation.id, implementation);
    }

    /// Holds the implementation in the finished map, indexing its
    /// session.
    fn hold_implement_finished(&mut self, implementation: Implementation<ImplementedTerminal>) {
        self.implement_sessions
            .insert(implementation.session.id().clone(), implementation.id);
        self.finished_implements
            .insert(implementation.id, implementation);
    }

    /// Takes the finished implementation for `id`, dropping its
    /// session's index.
    fn take_implement_finished(&mut self, id: &u64) -> Option<Implementation<ImplementedTerminal>> {
        let implementation = self.finished_implements.remove(id)?;
        self.implement_sessions.remove(implementation.session.id());
        self.release_bound(&Cancel::Implement(*id));
        Some(implementation)
    }

    /// Whether no verify session is in flight.
    fn verifies_settled(&self) -> bool {
        self.running_verifies.is_empty() && self.finished_verifies.is_empty()
    }

    /// Holds the verification in the running map, indexing its
    /// session.
    fn hold_verify_running(&mut self, verification: Verification<Verifying>) {
        self.verify_sessions
            .insert(verification.session.id().clone(), verification.id);
        self.running_verifies.insert(verification.id, verification);
    }

    /// Holds the verification in the finished map, indexing its
    /// session.
    fn hold_verify_finished(&mut self, verification: Verification<VerifiedTerminal>) {
        self.verify_sessions
            .insert(verification.session.id().clone(), verification.id);
        self.finished_verifies.insert(verification.id, verification);
    }

    /// Takes the finished verification for `id`, dropping its session's
    /// index.
    fn take_verify_finished(&mut self, id: &u64) -> Option<Verification<VerifiedTerminal>> {
        let verification = self.finished_verifies.remove(id)?;
        self.verify_sessions.remove(verification.session.id());
        self.release_bound(&Cancel::Verify(*id));
        Some(verification)
    }

    /// Whether no review session is in flight.
    fn reviews_settled(&self) -> bool {
        self.running_reviews.is_empty() && self.finished_reviews.is_empty()
    }

    /// Holds the review in the running map, indexing its session.
    fn hold_review_running(&mut self, review: SpecReview<Reviewing>) {
        self.review_sessions
            .insert(review.session.id().clone(), review.id);
        self.running_reviews.insert(review.id, review);
    }

    /// Holds the review in the finished map, indexing its session.
    fn hold_review_finished(&mut self, review: SpecReview<ReviewedTerminal>) {
        self.review_sessions
            .insert(review.session.id().clone(), review.id);
        self.finished_reviews.insert(review.id, review);
    }

    /// Takes the finished review for `id`, dropping its session's
    /// index.
    fn take_review_finished(&mut self, id: &u64) -> Option<SpecReview<ReviewedTerminal>> {
        let review = self.finished_reviews.remove(id)?;
        self.review_sessions.remove(review.session.id());
        self.release_bound(&Cancel::Review(*id));
        Some(review)
    }

    /// Whether no specify session is in flight.
    fn specifies_settled(&self) -> bool {
        self.running_specifies.is_empty() && self.finished_specifies.is_empty()
    }

    /// Holds the specification in the running map, indexing its
    /// session.
    fn hold_specify_running(&mut self, specification: Specification<Specifying>) {
        self.specify_sessions
            .insert(specification.session.id().clone(), specification.id);
        self.running_specifies
            .insert(specification.id, specification);
    }

    /// Holds the specification in the finished map, indexing its
    /// session.
    fn hold_specify_finished(&mut self, specification: Specification<SpecifiedTerminal>) {
        self.specify_sessions
            .insert(specification.session.id().clone(), specification.id);
        self.finished_specifies
            .insert(specification.id, specification);
    }

    /// Takes the finished specification for `id`, dropping its
    /// session's index.
    fn take_specify_finished(&mut self, id: &u64) -> Option<Specification<SpecifiedTerminal>> {
        let specification = self.finished_specifies.remove(id)?;
        self.specify_sessions.remove(specification.session.id());
        self.release_bound(&Cancel::Specify(*id));
        Some(specification)
    }

    /// Records a workflow-entry tool call the main session announced
    /// and binds it to the workflow it started, when one can be told
    /// apart: the running workflow of the tool's kind whose arguments
    /// match the announcement's, else — when only one is unbound —
    /// that one. A call whose workflow has not started yet waits in
    /// `entry_calls` for the entry request to bind it.
    fn announce_entry_call(
        &mut self,
        call: String,
        tool: Tool,
        input: Option<serde_json::Value>,
        generation: u64,
    ) {
        if self.bound_calls.contains_key(&call) {
            // The call is bound already: a re-announcement carries no
            // new information, and must not shadow another workflow's
            // binding.
            return;
        }
        if let Some(target) = self.match_unbound_running(&tool, input.as_ref()) {
            self.bound_calls.insert(call, (target, generation));
            return;
        }
        self.entry_calls.insert(call, (tool, input, generation));
    }

    /// The running workflow of `tool`'s kind whose entry call is still
    /// unbound: the one whose fingerprint matches `input`, or — when
    /// `input` tells nothing apart and only one is unbound — that one.
    fn match_unbound_running(
        &self,
        tool: &Tool,
        input: Option<&serde_json::Value>,
    ) -> Option<Cancel> {
        let unbound: Vec<(Cancel, &serde_json::Value)> = match tool.name() {
            commit_fix_open::COMMIT_FIX_TOOL => self
                .running_fixes
                .iter()
                .filter(|(repo, _)| self.is_unbound(&Cancel::Fix((*repo).clone())))
                .map(|(repo, fix)| (Cancel::Fix(repo.clone()), &fix.entry))
                .collect(),
            explore_open::EXPLORE_TOOL => self
                .running_explores
                .iter()
                .filter(|(id, _)| self.is_unbound(&Cancel::Explore(**id)))
                .map(|(id, exploration)| (Cancel::Explore(*id), &exploration.entry))
                .collect(),
            implement_open::IMPLEMENT_TOOL => self
                .running_implements
                .iter()
                .filter(|(id, _)| self.is_unbound(&Cancel::Implement(**id)))
                .map(|(id, implementation)| (Cancel::Implement(*id), &implementation.entry))
                .collect(),
            verify_open::VERIFY_TOOL => self
                .running_verifies
                .iter()
                .filter(|(id, _)| self.is_unbound(&Cancel::Verify(**id)))
                .map(|(id, verification)| (Cancel::Verify(*id), &verification.entry))
                .collect(),
            review_open::REVIEW_TOOL => self
                .running_reviews
                .iter()
                .filter(|(id, _)| self.is_unbound(&Cancel::Review(**id)))
                .map(|(id, review)| (Cancel::Review(*id), &review.entry))
                .collect(),
            specify_open::SPECIFY_TOOL => self
                .running_specifies
                .iter()
                .filter(|(id, _)| self.is_unbound(&Cancel::Specify(**id)))
                .map(|(id, specification)| (Cancel::Specify(*id), &specification.entry))
                .collect(),
            _ => Vec::new(),
        };
        if unbound.len() == 1 {
            return unbound.into_iter().next().map(|(target, _)| target);
        }
        let input = input?;
        let mut matching = unbound
            .into_iter()
            .filter(|(_, fingerprint)| entry_input_matches(input, fingerprint));
        let (target, _) = matching.next()?;
        matching.next().is_none().then_some(target)
    }

    /// Whether no entry tool call is bound to the workflow `target`.
    fn is_unbound(&self, target: &Cancel) -> bool {
        !self.bound_calls.values().any(|(bound, _)| bound == target)
    }

    /// Binds the announced entry call to the workflow `target` it
    /// started: the call whose arguments match the fingerprint, else —
    /// when only one call of the tool's kind is announced — that one.
    /// A call the request outran binds when its announcement arrives.
    fn bind_entry_call(&mut self, tool: &Tool, fingerprint: &serde_json::Value, target: Cancel) {
        let candidates: Vec<(String, u64)> = self
            .entry_calls
            .iter()
            .filter(|(_, (call_tool, _, _))| call_tool == tool)
            .map(|(call, (_, _, generation))| (call.clone(), *generation))
            .collect();
        if candidates.len() > 1 {
            // Several candidates: only an argument match tells the
            // workflow's call apart.
            let mut matching: Vec<(String, u64)> = candidates
                .into_iter()
                .filter(|(call, _)| {
                    self.entry_calls.get(call).is_some_and(|(_, input, _)| {
                        input
                            .as_ref()
                            .is_some_and(|input| entry_input_matches(input, fingerprint))
                    })
                })
                .collect();
            let Some(candidate) = matching.pop() else {
                return;
            };
            if !matching.is_empty() {
                return;
            }
            self.bind(candidate, target);
            return;
        }
        if let Some(candidate) = candidates.into_iter().next() {
            self.bind(candidate, target);
        }
    }

    /// Moves the announced call into the binding of `target`.
    fn bind(&mut self, candidate: (String, u64), target: Cancel) {
        self.entry_calls.remove(&candidate.0);
        self.bound_calls.insert(candidate.0, (target, candidate.1));
    }

    /// Releases the binding of the workflows that reached their finite
    /// state: their entry call is of no interest anymore, whatever the
    /// agent reports about it.
    fn release_bound(&mut self, target: &Cancel) {
        self.bound_calls.retain(|_, (bound, _)| bound != target);
    }

    /// The running workflow the entry tool call `call` was bound to.
    fn cancel_target_of_call(&self, call: &str) -> Option<Cancel> {
        self.bound_calls
            .get(call)
            .map(|(target, _)| target.clone())
            .filter(|target| self.is_running(target))
    }

    /// The running workflows whose entry calls were announced in the
    /// main turn's `generation`: what a cancelled turn orphans.
    fn cancel_targets_of_generation(&self, generation: u64) -> Vec<Cancel> {
        self.bound_calls
            .values()
            .filter(|(target, bound_generation)| {
                *bound_generation == generation && self.is_running(target)
            })
            .map(|(target, _)| target.clone())
            .collect()
    }

    /// Whether the workflow `target` is still running.
    fn is_running(&self, target: &Cancel) -> bool {
        match target {
            Cancel::Fix(repo) => self.running_fixes.contains_key(repo),
            Cancel::Explore(id) => self.running_explores.contains_key(id),
            Cancel::Implement(id) => self.running_implements.contains_key(id),
            Cancel::Verify(id) => self.running_verifies.contains_key(id),
            Cancel::Review(id) => self.running_reviews.contains_key(id),
            Cancel::Specify(id) => self.running_specifies.contains_key(id),
        }
    }

    /// Whether the running workflow `target`'s entry call declared the
    /// tasks extension capability; `None` when it is not running.
    fn task_capable(&self, target: &Cancel) -> Option<bool> {
        match target {
            Cancel::Fix(repo) => self.running_fixes.get(repo).map(|fix| fix.task_capable),
            Cancel::Explore(id) => self
                .running_explores
                .get(id)
                .map(|exploration| exploration.task_capable),
            Cancel::Implement(id) => self
                .running_implements
                .get(id)
                .map(|implementation| implementation.task_capable),
            Cancel::Verify(id) => self
                .running_verifies
                .get(id)
                .map(|verification| verification.task_capable),
            Cancel::Review(id) => self
                .running_reviews
                .get(id)
                .map(|review| review.task_capable),
            Cancel::Specify(id) => self
                .running_specifies
                .get(id)
                .map(|specification| specification.task_capable),
        }
    }
}

/// Applies a finished git tool to the running fix it belongs to,
/// parking the fix in the finished map when its workflow reaches a
/// finite state. A fact whose fix is not running — an unknown
/// repository, or a fix that already finished — is stale and dropped.
fn apply_git_fact(state: &mut State, finished: &ToolFinished) {
    let Some(fix) = state.running_fixes.remove(&finished.repo) else {
        // A dropped inspection fact — `git_status`, `git_diff` — is
        // the normal race with the fix's end: observational only. A
        // dropped completion fact ends no workflow, though the agent
        // saw its call succeed — warn, so it stays diagnosable.
        if finished.tool.as_str() == git_tools::COMMIT_TOOL
            || finished.tool.as_str() == git_tools::ABORT_TOOL
        {
            tracing::warn!(
                repo = %finished.repo,
                tool = %finished.tool,
                "a finished git tool arrived for a fix that is not \
                 running; the fact is dropped and the workflow cannot \
                 complete or abort through it"
            );
        }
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

/// Applies a finished explore tool to the running exploration it
/// belongs to, parking the exploration in the finished map when its
/// workflow reaches a finite state. A fact whose exploration is not
/// running — an unknown id, or an exploration that already finished —
/// is stale and dropped.
fn apply_explore_fact(state: &mut State, finished: &explore_tools::ToolFinished) {
    let Some(exploration) = state.running_explores.remove(&finished.id) else {
        // The fact is dropped: the agent saw its tool call succeed,
        // yet the workflow never learns the outcome — warn, so the
        // dropped completion is diagnosable from the log.
        tracing::warn!(
            id = finished.id,
            tool = %finished.tool,
            "a finished explore tool arrived for an exploration that \
             is not running; the fact is dropped and the workflow \
             cannot complete or abort through it"
        );
        return;
    };
    match exploration.observe(finished) {
        // The workflow reached its finite state: the exploration waits
        // in the finished map for its turn to end.
        ExploreObserved::Terminal(exploration) => {
            state.hold_explore_finished(exploration);
        }
        // The fact did not end the workflow: the exploration keeps
        // running.
        ExploreObserved::Ongoing(exploration) => {
            state.hold_explore_running(exploration);
        }
    }
}

/// Applies a finished implement tool to the running implementation it
/// belongs to, parking the implementation in the finished map when its
/// workflow reaches a finite state. A fact whose implementation is not
/// running — an unknown id, or an implementation that already finished —
/// is stale and dropped.
fn apply_implement_fact(state: &mut State, finished: &implement_tools::ToolFinished) {
    let Some(implementation) = state.running_implements.remove(&finished.id) else {
        // The fact is dropped: the agent saw its tool call succeed,
        // yet the workflow never learns the outcome — warn, so the
        // dropped completion is diagnosable from the log.
        tracing::warn!(
            id = finished.id,
            tool = %finished.tool,
            "a finished implement tool arrived for an implementation \
             that is not running; the fact is dropped and the workflow \
             cannot complete or abort through it"
        );
        return;
    };
    match implementation.observe(finished) {
        // The workflow reached its finite state: the implementation
        // waits in the finished map for its turn to end.
        ImplementObserved::Terminal(implementation) => {
            state.hold_implement_finished(implementation);
        }
        // The fact did not end the workflow: the implementation keeps
        // running.
        ImplementObserved::Ongoing(implementation) => {
            state.hold_implement_running(implementation);
        }
    }
}

/// Applies a finished verify tool to the running verification it
/// belongs to, parking the verification in the finished map when its
/// workflow reaches a finite state. A fact whose verification is not
/// running — an unknown id, or a verification that already finished —
/// is stale and dropped.
fn apply_verify_fact(state: &mut State, finished: &verify_tools::ToolFinished) {
    let Some(verification) = state.running_verifies.remove(&finished.id) else {
        // The fact is dropped: the agent saw its tool call succeed,
        // yet the workflow never learns the outcome — warn, so the
        // dropped completion is diagnosable from the log.
        tracing::warn!(
            id = finished.id,
            tool = %finished.tool,
            "a finished verify tool arrived for a verification that \
             is not running; the fact is dropped and the workflow \
             cannot complete or abort through it"
        );
        return;
    };
    match verification.observe(finished) {
        // The workflow reached its finite state: the verification
        // waits in the finished map for its turn to end.
        VerifyObserved::Terminal(verification) => {
            state.hold_verify_finished(verification);
        }
        // The fact did not end the workflow: the verification keeps
        // running.
        VerifyObserved::Ongoing(verification) => {
            state.hold_verify_running(verification);
        }
    }
}

/// Applies a finished review tool to the running review it belongs to,
/// parking the review in the finished map when its workflow reaches a
/// finite state. A fact whose review is not running — an unknown id,
/// or a review that already finished — is stale and dropped.
fn apply_review_fact(state: &mut State, finished: &review_tools::ToolFinished) {
    let Some(review) = state.running_reviews.remove(&finished.id) else {
        // The fact is dropped: the agent saw its tool call succeed,
        // yet the workflow never learns the outcome — warn, so the
        // dropped completion is diagnosable from the log.
        tracing::warn!(
            id = finished.id,
            tool = %finished.tool,
            "a finished review tool arrived for a review that is not \
             running; the fact is dropped and the workflow cannot \
             complete or abort through it"
        );
        return;
    };
    match review.observe(finished) {
        // The workflow reached its finite state: the review waits in
        // the finished map for its turn to end.
        ReviewObserved::Terminal(review) => {
            state.hold_review_finished(review);
        }
        // The fact did not end the workflow: the review keeps running.
        ReviewObserved::Ongoing(review) => {
            state.hold_review_running(review);
        }
    }
}

/// Applies a finished specify tool to the running specification it
/// belongs to, parking the specification in the finished map when its
/// workflow reaches a finite state. A fact whose specification is not
/// running — an unknown id, or a specification that already finished —
/// is stale and dropped.
fn apply_specify_fact(state: &mut State, finished: &specify_tools::ToolFinished) {
    let Some(specification) = state.running_specifies.remove(&finished.id) else {
        // The fact is dropped: the agent saw its tool call succeed,
        // yet the workflow never learns the outcome — warn, so the
        // dropped completion is diagnosable from the log.
        tracing::warn!(
            id = finished.id,
            tool = %finished.tool,
            "a finished specify tool arrived for a specification that \
             is not running; the fact is dropped and the workflow \
             cannot complete or abort through it"
        );
        return;
    };
    match specification.observe(finished) {
        // The workflow reached its finite state: the specification
        // waits in the finished map for its turn to end.
        SpecifyObserved::Terminal(specification) => {
            state.hold_specify_finished(specification);
        }
        // The fact did not end the workflow: the specification keeps
        // running.
        SpecifyObserved::Ongoing(specification) => {
            state.hold_specify_running(specification);
        }
    }
}

/// The session of the fix whose session is `id`, in either phase.
fn fix_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let repo = state.fix_sessions.get(id)?;
    if let Some(fix) = state.running_fixes.get(repo) {
        return Some(fix.session.clone());
    }
    state
        .finished_fixes
        .get(repo)
        .map(|fix| fix.session.clone())
}

/// The session of the exploration whose session is `id`, in either
/// phase.
fn explore_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let exploration_id = state.explore_sessions.get(id)?;
    if let Some(exploration) = state.running_explores.get(exploration_id) {
        return Some(exploration.session.clone());
    }
    state
        .finished_explores
        .get(exploration_id)
        .map(|exploration| exploration.session.clone())
}

/// The session of the implementation whose session is `id`, in either
/// phase.
fn implement_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let implementation_id = state.implement_sessions.get(id)?;
    if let Some(implementation) = state.running_implements.get(implementation_id) {
        return Some(implementation.session.clone());
    }
    state
        .finished_implements
        .get(implementation_id)
        .map(|implementation| implementation.session.clone())
}

/// The session of the verification whose session is `id`, in either
/// phase.
fn verify_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let verification_id = state.verify_sessions.get(id)?;
    if let Some(verification) = state.running_verifies.get(verification_id) {
        return Some(verification.session.clone());
    }
    state
        .finished_verifies
        .get(verification_id)
        .map(|verification| verification.session.clone())
}

/// The session of the review whose session is `id`, in either phase.
fn review_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let review_id = state.review_sessions.get(id)?;
    if let Some(review) = state.running_reviews.get(review_id) {
        return Some(review.session.clone());
    }
    state
        .finished_reviews
        .get(review_id)
        .map(|review| review.session.clone())
}

/// The session of the specification whose session is `id`, in either
/// phase.
fn specify_session(state: &State, id: &SessionId) -> Option<Arc<Session<Configured>>> {
    let specification_id = state.specify_sessions.get(id)?;
    if let Some(specification) = state.running_specifies.get(specification_id) {
        return Some(specification.session.clone());
    }
    state
        .finished_specifies
        .get(specification_id)
        .map(|specification| specification.session.clone())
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

/// Parks a follow-up turn on the exploration whose session is `id`,
/// whether the exploration is still running or already finished: the
/// session lives across turns in both phases. Returns whether the
/// exploration was found.
fn park_explore_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some(exploration_id) = state.explore_sessions.get(id).copied() else {
        return false;
    };
    let Some(session) = explore_session(state, id) else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the
    // exploration sits in exactly one of them.
    if let Some(exploration) = state.running_explores.get_mut(&exploration_id) {
        exploration.turn = Some(turn);
        true
    } else if let Some(exploration) = state.finished_explores.get_mut(&exploration_id) {
        exploration.turn = Some(turn);
        true
    } else {
        false
    }
}

/// Parks a follow-up turn on the implementation whose session is `id`,
/// whether the implementation is still running or already finished: the
/// session lives across turns in both phases. Returns whether the
/// implementation was found.
fn park_implement_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some(implementation_id) = state.implement_sessions.get(id).copied() else {
        return false;
    };
    let Some(session) = implement_session(state, id) else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the
    // implementation sits in exactly one of them.
    if let Some(implementation) = state.running_implements.get_mut(&implementation_id) {
        implementation.turn = Some(turn);
        true
    } else if let Some(implementation) = state.finished_implements.get_mut(&implementation_id) {
        implementation.turn = Some(turn);
        true
    } else {
        false
    }
}

/// Parks a follow-up turn on the verification whose session is `id`,
/// whether the verification is still running or already finished: the
/// session lives across turns in both phases. Returns whether the
/// verification was found.
fn park_verify_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some(verification_id) = state.verify_sessions.get(id).copied() else {
        return false;
    };
    let Some(session) = verify_session(state, id) else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the
    // verification sits in exactly one of them.
    if let Some(verification) = state.running_verifies.get_mut(&verification_id) {
        verification.turn = Some(turn);
        true
    } else if let Some(verification) = state.finished_verifies.get_mut(&verification_id) {
        verification.turn = Some(turn);
        true
    } else {
        false
    }
}

/// Parks a follow-up turn on the review whose session is `id`, whether
/// the review is still running or already finished: the session lives
/// across turns in both phases. Returns whether the review was found.
fn park_review_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some(review_id) = state.review_sessions.get(id).copied() else {
        return false;
    };
    let Some(session) = review_session(state, id) else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the
    // review sits in exactly one of them.
    if let Some(review) = state.running_reviews.get_mut(&review_id) {
        review.turn = Some(turn);
        true
    } else if let Some(review) = state.finished_reviews.get_mut(&review_id) {
        review.turn = Some(turn);
        true
    } else {
        false
    }
}

/// Parks a follow-up turn on the specification whose session is `id`,
/// whether the specification is still running or already finished: the
/// session lives across turns in both phases. Returns whether the
/// specification was found.
fn park_specify_turn(
    state: &mut State,
    id: &SessionId,
    text: &str,
    turns: &mpsc::Sender<(SessionId, TurnJoin)>,
) -> bool {
    let Some(specification_id) = state.specify_sessions.get(id).copied() else {
        return false;
    };
    let Some(session) = specify_session(state, id) else {
        return false;
    };
    let turn = spawn_turn(&session, Prompt(text.to_owned()), id.clone(), turns);
    // The session's index and the maps are kept in step, so the
    // specification sits in exactly one of them.
    if let Some(specification) = state.running_specifies.get_mut(&specification_id) {
        specification.turn = Some(turn);
        true
    } else if let Some(specification) = state.finished_specifies.get_mut(&specification_id) {
        specification.turn = Some(turn);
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
    session: Arc<Session<Configured>>,
    /// The repository the fix runs in: its identity among the fixes
    /// in flight, and the routing key of its git tools' facts.
    repo: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<CommitFixVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the fix stops and waits
    /// for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The fix session's turn, while one is in flight. The session
    /// lives across turns until the completion tool ends it, so the
    /// slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the fix session's MCP servers alive; dropped with the fix.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the fix session"
    )]
    git_server: git_tools::RunningServer,
    /// Keeps the fix session's file-read tools alive; dropped with
    /// the fix.
    #[allow(
        dead_code,
        reason = "the fs read tools server lives as long as the fix session"
    )]
    fs_read_server: fs_tools::RunningServer,
    #[allow(
        dead_code,
        reason = "the rust tools server lives as long as the fix session"
    )]
    rust_server: Option<rust_tools::RunningServer>,
    /// Keeps the fix session's file-write tools alive; dropped with
    /// the fix.
    #[allow(
        dead_code,
        reason = "the fs write tools server lives as long as the fix session"
    )]
    fs_write_server: fs_tools::RunningServer,
    /// Keeps the fix session's question tool alive; dropped with the
    /// fix.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the fix session"
    )]
    question_server: question_tools::RunningServer,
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
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            git_server: self.git_server,
            fs_read_server: self.fs_read_server,
            rust_server: self.rust_server,
            fs_write_server: self.fs_write_server,
            question_server: self.question_server,
            phase,
        }
    }
}

impl Fix<Ongoing> {
    /// Observes a finished git tool, transitioning the fix when its
    /// workflow reaches its finite state.
    fn observe(self, finished: &ToolFinished) -> Observed {
        if finished.tool.as_str() == git_tools::ABORT_TOOL {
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
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            git_server,
            fs_read_server,
            rust_server,
            fs_write_server,
            question_server,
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
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    git_server,
                    fs_read_server,
                    rust_server,
                    fs_write_server,
                    question_server,
                    phase: Terminal::Committed(completed),
                })
            }
            Err(running) => Observed::Ongoing(Fix {
                client,
                session,
                repo,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                git_server,
                fs_read_server,
                rust_server,
                fs_write_server,
                question_server,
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

/// An explore session in flight, in one of two phases.
///
/// The phases are type states: an [`Exploring`] exploration observes
/// the explore tools' facts and transitions to an [`ExploredTerminal`]
/// exploration when its workflow reaches its finite state — a
/// successful `explore_summary` completes it with the summary, the
/// explore agent's `explore_abort` abandons it. A terminal exploration
/// has no transitions left, so a fact arriving after the end is
/// unrepresentable and dropped by the routing in
/// [`apply_explore_fact`].
struct Exploration<Phase> {
    /// The exploration's own agent process; shut down when the
    /// exploration ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Configured>>,
    /// The id the runner assigned to the exploration: its identity
    /// among the explorations in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the exploration runs in, for logs and
    /// presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<ExploreVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the exploration stops
    /// and waits for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The explore session's turn, while one is in flight. The session
    /// lives across turns until the completion tool ends it, so the
    /// slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the explore session's MCP tools server alive; dropped
    /// with the exploration.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the explore session"
    )]
    explore_server: explore_tools::RunningServer,
    /// Keeps the exploration session's file-read tools alive; dropped
    /// with the exploration.
    #[allow(
        dead_code,
        reason = "the fs read tools server lives as long as the exploration"
    )]
    fs_read_server: fs_tools::RunningServer,
    /// Keeps the explore session's question tool alive; dropped with
    /// the exploration.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the explore session"
    )]
    question_server: question_tools::RunningServer,
    /// The exploration's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of an exploration whose workflow is still running.
struct Exploring(Workflow<Explore, Running>);

/// Phase of an exploration whose workflow reached a finite state.
/// Terminal: no transition leaves this phase.
enum ExploredTerminal {
    /// The completion tool succeeded; the summary is the answer.
    Answered {
        completed: Workflow<Explore, Completed>,
        summary: String,
    },
    /// The explore agent gave up on the question.
    Abandoned { reason: String },
}

impl<From> Exploration<From> {
    /// Moves the exploration into the next phase, keeping the session
    /// and everything the exploration carries across its phases.
    fn into_phase<To>(self, phase: To) -> Exploration<To> {
        Exploration {
            client: self.client,
            session: self.session,
            id: self.id,
            directory: self.directory,
            verdict: self.verdict,
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            explore_server: self.explore_server,
            fs_read_server: self.fs_read_server,
            question_server: self.question_server,
            phase,
        }
    }
}

impl Exploration<Exploring> {
    /// Observes a finished explore tool, transitioning the exploration
    /// when its workflow reaches its finite state.
    fn observe(self, finished: &explore_tools::ToolFinished) -> ExploreObserved {
        if finished.tool == explore_tools::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the explore agent's `explore_abort` is
    /// the abort fact, and the workflow abandons the exploration. An
    /// abort tool call without a reason is not the fact; the
    /// exploration keeps running.
    fn observe_abort(self, finished: &explore_tools::ToolFinished) -> ExploreObserved {
        let Some(reason) = &finished.abort_reason else {
            return ExploreObserved::Ongoing(self);
        };
        tracing::info!(reason, "the explore agent aborted the explore workflow");
        ExploreObserved::Terminal(self.into_phase(ExploredTerminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes an explore tool other than the abort tool: a
    /// successful call to the completion tool ends the workflow with
    /// the summary it carried, every other result leaves it running.
    fn observe_completion(self, finished: &explore_tools::ToolFinished) -> ExploreObserved {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "explore tool finished"
        );
        if !(finished.success && finished.tool == explore_tools::SUMMARY_TOOL) {
            return ExploreObserved::Ongoing(self);
        }
        let Some(summary) = finished.summary.clone() else {
            // A summary success without summary text is not the fact;
            // the exploration keeps running.
            return ExploreObserved::Ongoing(self);
        };
        let Exploration {
            client,
            session,
            id,
            directory,
            verdict,
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            explore_server,
            fs_read_server,
            question_server,
            phase: Exploring(running),
        } = self;
        let result = ToolResult::success(Tool::new(finished.tool.as_str()));
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("explore workflow completed");
                ExploreObserved::Terminal(Exploration {
                    client,
                    session,
                    id,
                    directory,
                    verdict,
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    explore_server,
                    fs_read_server,
                    question_server,
                    phase: ExploredTerminal::Answered { completed, summary },
                })
            }
            Err(running) => ExploreObserved::Ongoing(Exploration {
                client,
                session,
                id,
                directory,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                explore_server,
                fs_read_server,
                question_server,
                phase: Exploring(running),
            }),
        }
    }
}

/// The outcome of observing an explore fact: the exploration either
/// keeps running or has reached its finite state.
enum ExploreObserved {
    /// The fact did not end the workflow.
    Ongoing(Exploration<Exploring>),
    /// The workflow reached its finite state.
    Terminal(Exploration<ExploredTerminal>),
}

impl Exploration<ExploredTerminal> {
    /// Answers the entry request's verdict with the exploration's
    /// outcome: the summary on completion, the explore agent's reason
    /// on abandonment. The verdict has been pending since the entry
    /// request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            ExploredTerminal::Answered { completed, summary } => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "explore workflow completed");
                ExploreVerdict::Explored {
                    summary: summary.clone(),
                }
            }
            ExploredTerminal::Abandoned { reason } => {
                tracing::info!(%reason, "explore workflow aborted");
                ExploreVerdict::Aborted {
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

/// Closes a finished exploration's session and shuts its agent process
/// down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_exploration<Phase>(exploration: &Exploration<Phase>) {
    match Arc::try_unwrap(Arc::clone(&exploration.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the explore session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the explore session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the explore session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&exploration.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the explore client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the explore client");
    }
}

/// An implement session in flight, in one of two phases.
///
/// The phases are type states: an [`Implementing`] implementation
/// observes the implement tools' facts and transitions to an
/// [`ImplementedTerminal`] implementation when its workflow reaches
/// its finite state — a successful `implement_summary` completes it
/// with the summary, the implement agent's `implement_abort` abandons
/// it. A terminal implementation has no transitions left, so a fact
/// arriving after the end is unrepresentable and dropped by the
/// routing in [`apply_implement_fact`].
struct Implementation<Phase> {
    /// The implementation's own agent process; shut down when the
    /// implementation ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Configured>>,
    /// The id the runner assigned to the implementation: its identity
    /// among the implementations in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the task runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<ImplementVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the implementation stops
    /// and waits for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The implement session's turn, while one is in flight. The
    /// session lives across turns until the completion tool ends it,
    /// so the slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the implement session's MCP tools server alive; dropped
    /// with the implementation.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the implement session"
    )]
    implement_server: implement_tools::RunningServer,
    /// Keeps the implementation session's file-read tools alive;
    /// dropped with the implementation.
    #[allow(
        dead_code,
        reason = "the fs read tools server lives as long as the implement session"
    )]
    fs_read_server: fs_tools::RunningServer,
    /// Keeps the implement session's rust tools alive, when the
    /// directory holds a Rust project; dropped with the
    /// implementation.
    #[allow(
        dead_code,
        reason = "the rust tools server lives as long as the implement session"
    )]
    rust_server: Option<rust_tools::RunningServer>,
    /// Keeps the implementation session's file-write tools alive;
    /// dropped with the implementation.
    #[allow(
        dead_code,
        reason = "the fs write tools server lives as long as the implement session"
    )]
    fs_write_server: fs_tools::RunningServer,
    /// Keeps the implement session's question tool alive; dropped with
    /// the implementation.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the implement session"
    )]
    question_server: question_tools::RunningServer,
    /// The implementation's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of an implementation whose workflow is still running.
struct Implementing(Workflow<Implement, Running>);

/// Phase of an implementation whose workflow reached a finite state.
/// Terminal: no transition leaves this phase.
enum ImplementedTerminal {
    /// The completion tool succeeded; the summary is what changed.
    Implemented {
        completed: Workflow<Implement, Completed>,
        summary: String,
    },
    /// The implement agent gave up on the task.
    Abandoned { reason: String },
}

impl<From> Implementation<From> {
    /// Moves the implementation into the next phase, keeping the
    /// session and everything the implementation carries across its
    /// phases.
    fn into_phase<To>(self, phase: To) -> Implementation<To> {
        Implementation {
            client: self.client,
            session: self.session,
            id: self.id,
            directory: self.directory,
            verdict: self.verdict,
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            implement_server: self.implement_server,
            fs_read_server: self.fs_read_server,
            question_server: self.question_server,
            rust_server: self.rust_server,
            fs_write_server: self.fs_write_server,
            phase,
        }
    }
}

impl Implementation<Implementing> {
    /// Observes a finished implement tool, transitioning the
    /// implementation when its workflow reaches its finite state.
    fn observe(self, finished: &implement_tools::ToolFinished) -> ImplementObserved {
        if finished.tool == implement_tools::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the implement agent's
    /// `implement_abort` is the abort fact, and the workflow abandons
    /// the implementation. An abort tool call without a reason is not
    /// the fact; the implementation keeps running.
    fn observe_abort(self, finished: &implement_tools::ToolFinished) -> ImplementObserved {
        let Some(reason) = &finished.abort_reason else {
            return ImplementObserved::Ongoing(self);
        };
        tracing::info!(reason, "the implement agent aborted the implement workflow");
        ImplementObserved::Terminal(self.into_phase(ImplementedTerminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes an implement tool other than the abort tool: a
    /// successful call to the completion tool ends the workflow with
    /// the summary it carried, every other result leaves it running.
    fn observe_completion(self, finished: &implement_tools::ToolFinished) -> ImplementObserved {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "implement tool finished"
        );
        if !(finished.success && finished.tool == implement_tools::SUMMARY_TOOL) {
            return ImplementObserved::Ongoing(self);
        }
        let Some(summary) = finished.summary.clone() else {
            // A summary success without summary text is not the fact;
            // the implementation keeps running.
            return ImplementObserved::Ongoing(self);
        };
        let Implementation {
            client,
            session,
            id,
            directory,
            verdict,
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            implement_server,
            fs_read_server,
            rust_server,
            fs_write_server,
            question_server,
            phase: Implementing(running),
        } = self;
        let result = ToolResult::success(Tool::new(finished.tool.as_str()));
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("implement workflow completed");
                ImplementObserved::Terminal(Implementation {
                    client,
                    session,
                    id,
                    directory,
                    verdict,
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    implement_server,
                    fs_read_server,
                    rust_server,
                    fs_write_server,
                    question_server,
                    phase: ImplementedTerminal::Implemented { completed, summary },
                })
            }
            Err(running) => ImplementObserved::Ongoing(Implementation {
                client,
                session,
                id,
                directory,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                implement_server,
                fs_read_server,
                rust_server,
                fs_write_server,
                question_server,
                phase: Implementing(running),
            }),
        }
    }
}

/// The outcome of observing an implement fact: the implementation
/// either keeps running or has reached its finite state.
enum ImplementObserved {
    /// The fact did not end the workflow.
    Ongoing(Implementation<Implementing>),
    /// The workflow reached its finite state.
    Terminal(Implementation<ImplementedTerminal>),
}

impl Implementation<ImplementedTerminal> {
    /// Answers the entry request's verdict with the implementation's
    /// outcome: the summary on completion, the implement agent's
    /// reason on abandonment. The verdict has been pending since the
    /// entry request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            ImplementedTerminal::Implemented { completed, summary } => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "implement workflow completed");
                ImplementVerdict::Implemented {
                    summary: summary.clone(),
                }
            }
            ImplementedTerminal::Abandoned { reason } => {
                tracing::info!(%reason, "implement workflow aborted");
                ImplementVerdict::Aborted {
                    reason: reason.clone(),
                }
            }
        };
        let _ = verdict.send(response);
    }
}

/// Closes a finished implementation's session and shuts its agent
/// process down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_implementation<Phase>(implementation: &Implementation<Phase>) {
    match Arc::try_unwrap(Arc::clone(&implementation.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the implement session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the implement session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the implement session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&implementation.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the implement client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the implement client");
    }
}

/// A verify session in flight, in one of two phases.
///
/// The phases are type states: a [`Verifying`] verification observes
/// the verify tools' facts and transitions to a [`VerifiedTerminal`]
/// verification when its workflow reaches its finite state — a
/// successful `verify_summary` completes it with the report, the
/// verify agent's `verify_abort` abandons it with the deficiencies it
/// found. A terminal verification has no transitions left, so a fact
/// arriving after the end is unrepresentable and dropped by the
/// routing in [`apply_verify_fact`].
struct Verification<Phase> {
    /// The verification's own agent process; shut down when the
    /// verification ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Configured>>,
    /// The id the runner assigned to the verification: its identity
    /// among the verifications in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the review runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<VerifyVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the verification stops
    /// and waits for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The verify session's turn, while one is in flight. The session
    /// lives across turns until the completion tool ends it, so the
    /// slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the verify session's MCP tools server alive; dropped
    /// with the verification.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the verify session"
    )]
    verify_server: verify_tools::RunningServer,
    /// Keeps the verification session's file-read tools alive; dropped
    /// with the verification.
    #[allow(
        dead_code,
        reason = "the fs read tools server lives as long as the verify session"
    )]
    fs_read_server: fs_tools::RunningServer,
    /// Keeps the verification's rust tools alive, when the directory
    /// holds a Rust project; dropped with the verification.
    #[allow(
        dead_code,
        reason = "the rust tools server lives as long as the verify session"
    )]
    rust_server: Option<rust_tools::RunningServer>,
    /// Keeps the verify session's question tool alive; dropped with
    /// the verification.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the verify session"
    )]
    question_server: question_tools::RunningServer,
    /// The verification's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of a verification whose workflow is still running.
struct Verifying(Workflow<Verify, Running>);

/// Phase of a verification whose workflow reached a finite state.
/// Terminal: no transition leaves this phase.
// The completed workflow rides in the variant only until the verdict
// is answered; boxing it would add indirection no reader benefits
// from.
#[expect(
    clippy::large_enum_variant,
    reason = "the completed workflow rides in the variant only until the verdict is answered; boxing it would add indirection no reader benefits from"
)]
enum VerifiedTerminal {
    /// The completion tool succeeded; the change meets the quality
    /// requirements, and the report is the verdict.
    Verified {
        completed: Workflow<Verify, Completed>,
        report: String,
    },
    /// The verify agent gave up on the review: the deficiencies it
    /// found, or why the change could not be reviewed at all.
    Abandoned { reason: String },
}

impl<From> Verification<From> {
    /// Moves the verification into the next phase, keeping the
    /// session and everything the verification carries across its
    /// phases.
    fn into_phase<To>(self, phase: To) -> Verification<To> {
        Verification {
            client: self.client,
            session: self.session,
            id: self.id,
            directory: self.directory,
            verdict: self.verdict,
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            verify_server: self.verify_server,
            fs_read_server: self.fs_read_server,
            question_server: self.question_server,
            rust_server: self.rust_server,
            phase,
        }
    }
}

impl Verification<Verifying> {
    /// Observes a finished verify tool, transitioning the
    /// verification when its workflow reaches its finite state.
    fn observe(self, finished: &verify_tools::ToolFinished) -> VerifyObserved {
        if finished.tool == verify_tools::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the verify agent's `verify_abort` is
    /// the abort fact, and the workflow abandons the verification. An
    /// abort tool call without a reason is not the fact; the
    /// verification keeps running.
    fn observe_abort(self, finished: &verify_tools::ToolFinished) -> VerifyObserved {
        let Some(reason) = &finished.abort_reason else {
            return VerifyObserved::Ongoing(self);
        };
        tracing::info!(reason, "the verify agent aborted the verify workflow");
        VerifyObserved::Terminal(self.into_phase(VerifiedTerminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes a verify tool other than the abort tool: a successful
    /// call to the completion tool ends the workflow with the report
    /// it carried, every other result leaves it running.
    fn observe_completion(self, finished: &verify_tools::ToolFinished) -> VerifyObserved {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "verify tool finished"
        );
        if !(finished.success && finished.tool == verify_tools::SUMMARY_TOOL) {
            return VerifyObserved::Ongoing(self);
        }
        let Some(report) = finished.summary.clone() else {
            // A report success without report text is not the fact;
            // the verification keeps running.
            return VerifyObserved::Ongoing(self);
        };
        let Verification {
            client,
            session,
            id,
            directory,
            verdict,
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            verify_server,
            fs_read_server,
            rust_server,
            question_server,
            phase: Verifying(running),
        } = self;
        let result = ToolResult::success(Tool::new(finished.tool.as_str()));
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("verify workflow completed");
                VerifyObserved::Terminal(Verification {
                    client,
                    session,
                    id,
                    directory,
                    verdict,
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    verify_server,
                    fs_read_server,
                    rust_server,
                    question_server,
                    phase: VerifiedTerminal::Verified { completed, report },
                })
            }
            Err(running) => VerifyObserved::Ongoing(Verification {
                client,
                session,
                id,
                directory,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                verify_server,
                fs_read_server,
                rust_server,
                question_server,
                phase: Verifying(running),
            }),
        }
    }
}

/// The outcome of observing a verify fact: the verification either
/// keeps running or has reached its finite state.
enum VerifyObserved {
    /// The fact did not end the workflow.
    Ongoing(Verification<Verifying>),
    /// The workflow reached its finite state.
    Terminal(Verification<VerifiedTerminal>),
}

impl Verification<VerifiedTerminal> {
    /// Answers the entry request's verdict with the verification's
    /// outcome: the report on completion, the verify agent's reason —
    /// the deficiencies it found, or why the review was impossible —
    /// on abandonment. The verdict has been pending since the entry
    /// request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            VerifiedTerminal::Verified { completed, report } => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "verify workflow completed");
                VerifyVerdict::Verified {
                    summary: report.clone(),
                }
            }
            VerifiedTerminal::Abandoned { reason } => {
                tracing::info!(%reason, "verify workflow aborted");
                VerifyVerdict::Aborted {
                    reason: reason.clone(),
                }
            }
        };
        let _ = verdict.send(response);
    }
}

/// Closes a finished verification's session and shuts its agent
/// process down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_verification<Phase>(verification: &Verification<Phase>) {
    match Arc::try_unwrap(Arc::clone(&verification.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the verify session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the verify session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the verify session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&verification.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the verify client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the verify client");
    }
}

/// A review session in flight, in one of two phases.
///
/// The phases are type states: a [`Reviewing`] review observes the
/// review tools' facts and transitions to a [`ReviewedTerminal`] review
/// when its workflow reaches its finite state — a successful
/// `review_summary` completes it with the report, the review agent's
/// `review_abort` abandons it with the deviations it found. A terminal
/// review has no transitions left, so a fact arriving after the end is
/// unrepresentable and dropped by the routing in
/// [`apply_review_fact`].
struct SpecReview<Phase> {
    /// The review's own agent process; shut down when the review ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Configured>>,
    /// The id the runner assigned to the review: its identity among
    /// the reviews in flight, and the routing key of its tools'
    /// facts.
    id: u64,
    /// The directory the review runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<ReviewVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the review stops
    /// and waits for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The review session's turn, while one is in flight. The session
    /// lives across turns until the completion tool ends it, so the
    /// slot parks between turns.
    turn: Option<Turn>,
    /// Keeps the review session's MCP tools server alive; dropped
    /// with the review.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the review session"
    )]
    review_server: review_tools::RunningServer,
    /// Keeps the review session's file-read tools alive; dropped with
    /// the review.
    #[allow(
        dead_code,
        reason = "the fs read tools server lives as long as the review session"
    )]
    fs_read_server: fs_tools::RunningServer,
    /// Keeps the review session's question tool alive; dropped with
    /// the review.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the review session"
    )]
    question_server: question_tools::RunningServer,
    /// The review's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of a review whose workflow is still running.
struct Reviewing(Workflow<Review, Running>);

/// Phase of a review whose workflow reached a finite state. Terminal:
/// no transition leaves this phase.
enum ReviewedTerminal {
    /// The completion tool succeeded; the change fulfills the
    /// requirements, and the report is the verdict.
    Reviewed {
        completed: Workflow<Review, Completed>,
        report: String,
    },
    /// The review agent gave up on the review: the deviations it
    /// found, or why the change could not be reviewed at all.
    Abandoned { reason: String },
}

impl<From> SpecReview<From> {
    /// Moves the review into the next phase, keeping the session and
    /// everything the review carries across its phases.
    fn into_phase<To>(self, phase: To) -> SpecReview<To> {
        SpecReview {
            client: self.client,
            session: self.session,
            id: self.id,
            directory: self.directory,
            verdict: self.verdict,
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            review_server: self.review_server,
            fs_read_server: self.fs_read_server,
            question_server: self.question_server,
            phase,
        }
    }
}

impl SpecReview<Reviewing> {
    /// Observes a finished review tool, transitioning the review when
    /// its workflow reaches its finite state.
    fn observe(self, finished: &review_tools::ToolFinished) -> ReviewObserved {
        if finished.tool == review_tools::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the review agent's `review_abort` is
    /// the abort fact, and the workflow abandons the review. An abort
    /// tool call without a reason is not the fact; the review keeps
    /// running.
    fn observe_abort(self, finished: &review_tools::ToolFinished) -> ReviewObserved {
        let Some(reason) = &finished.abort_reason else {
            return ReviewObserved::Ongoing(self);
        };
        tracing::info!(reason, "the review agent aborted the review workflow");
        ReviewObserved::Terminal(self.into_phase(ReviewedTerminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes a review tool other than the abort tool: a successful
    /// call to the completion tool ends the workflow with the report
    /// it carried, every other result leaves it running.
    fn observe_completion(self, finished: &review_tools::ToolFinished) -> ReviewObserved {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "review tool finished"
        );
        if !(finished.success && finished.tool == review_tools::SUMMARY_TOOL) {
            return ReviewObserved::Ongoing(self);
        }
        let Some(report) = finished.summary.clone() else {
            // A report success without report text is not the fact;
            // the review keeps running.
            return ReviewObserved::Ongoing(self);
        };
        let SpecReview {
            client,
            session,
            id,
            directory,
            verdict,
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            review_server,
            fs_read_server,
            question_server,
            phase: Reviewing(running),
        } = self;
        let result = ToolResult::success(Tool::new(finished.tool.as_str()));
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("review workflow completed");
                ReviewObserved::Terminal(SpecReview {
                    client,
                    session,
                    id,
                    directory,
                    verdict,
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    review_server,
                    fs_read_server,
                    question_server,
                    phase: ReviewedTerminal::Reviewed { completed, report },
                })
            }
            Err(running) => ReviewObserved::Ongoing(SpecReview {
                client,
                session,
                id,
                directory,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                review_server,
                fs_read_server,
                question_server,
                phase: Reviewing(running),
            }),
        }
    }
}

/// The outcome of observing a review fact: the review either keeps
/// running or has reached its finite state.
enum ReviewObserved {
    /// The fact did not end the workflow.
    Ongoing(SpecReview<Reviewing>),
    /// The workflow reached its finite state.
    Terminal(SpecReview<ReviewedTerminal>),
}

impl SpecReview<ReviewedTerminal> {
    /// Answers the entry request's verdict with the review's outcome:
    /// the report on completion, the review agent's reason — the
    /// deviations it found, or why the review was impossible — on
    /// abandonment. The verdict has been pending since the entry
    /// request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            ReviewedTerminal::Reviewed { completed, report } => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "review workflow completed");
                ReviewVerdict::Reviewed {
                    report: report.clone(),
                }
            }
            ReviewedTerminal::Abandoned { reason } => {
                tracing::info!(%reason, "review workflow aborted");
                ReviewVerdict::Aborted {
                    reason: reason.clone(),
                }
            }
        };
        let _ = verdict.send(response);
    }
}

/// Closes a finished review's session and shuts its agent process
/// down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_review<Phase>(review: &SpecReview<Phase>) {
    match Arc::try_unwrap(Arc::clone(&review.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the review session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the review session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the review session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&review.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the review client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the review client");
    }
}

/// A specify session in flight, in one of two phases.
///
/// The phases are type states: a [`Specifying`] specification observes
/// the specify tools' facts and transitions to a
/// [`SpecifiedTerminal`] specification when its workflow reaches its
/// finite state — a successful `specify_summary` completes it with the
/// spec, the specify agent's `specify_abort` abandons it. A terminal
/// specification has no transitions left, so a fact arriving after the
/// end is unrepresentable and dropped by the routing in
/// [`apply_specify_fact`].
struct Specification<Phase> {
    /// The specification's own agent process; shut down when the
    /// specification ends.
    client: Arc<Client<Connected>>,
    session: Arc<Session<Configured>>,
    /// The id the runner assigned to the specification: its identity
    /// among the specifications in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the specification runs in, for logs and
    /// presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered, and once the
    /// workflow stopped for its dead blocking entry call — nobody is
    /// listening anymore; the entry call that resumes it brings a new
    /// one.
    verdict: Option<oneshot::Sender<SpecifyVerdict>>,
    /// The entry call's watch: fires once the call's client cancelled
    /// the workflow — the workflow is abandoned and its session
    /// stopped — and closes without a signal when the call ends any
    /// other way. `None` while no call watches: after the workflow's
    /// verdict was answered, and after a client without the task
    /// capability gave up on its blocking call and the workflow
    /// stopped, waiting for the entry call that resumes it.
    cancelled: Option<oneshot::Receiver<()>>,
    /// Whether the entry call's client declared the tasks extension
    /// capability. A client without it runs the entry call as a
    /// blocking fallback, so the call's end — a client timeout, a
    /// give-up — is not a cancel of the work: the specification stops
    /// and waits for the entry call that resumes it with a new prompt.
    task_capable: bool,
    /// Set when the workflow stopped because its blocking entry call
    /// died: the stop's turn interruption is still in flight, and the
    /// turn's end prompts the session's continuation.
    resume_owed: bool,
    /// The entry tool's arguments the request carried: the
    /// fingerprint the announced tool call is bound to the workflow
    /// with, so the call's death settles the workflow it started: a
    /// task-capable client's dead call abandons it, a blocking
    /// client's dead call stops it for its resume.
    entry: serde_json::Value,
    /// The specify session's turn, while one is in flight. The
    /// session lives across turns until the completion tool ends it,
    /// so the slot parks between turns — the interview's rounds are
    /// the turns between them.
    turn: Option<Turn>,
    /// Keeps the specify session's MCP tools server alive; dropped
    /// with the specification.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the specify session"
    )]
    specify_server: specify_tools::RunningServer,
    /// Keeps the specify session's question tool alive; dropped with
    /// the specification.
    #[allow(
        dead_code,
        reason = "the running server must outlive the turn to keep serving the specify session"
    )]
    question_server: question_tools::RunningServer,
    /// The specification's phase; carries the workflow while it runs.
    phase: Phase,
}

/// Phase of a specification whose workflow is still running.
struct Specifying(Workflow<Specify, Running>);

/// Phase of a specification whose workflow reached a finite state.
/// Terminal: no transition leaves this phase.
enum SpecifiedTerminal {
    /// The completion tool succeeded; the shared understanding is
    /// settled, and the spec is the verdict.
    Specified {
        completed: Workflow<Specify, Completed>,
        spec: String,
    },
    /// The specify agent gave up on the task.
    Abandoned { reason: String },
}

impl<From> Specification<From> {
    /// Moves the specification into the next phase, keeping the
    /// session and everything the specification carries across its
    /// phases.
    fn into_phase<To>(self, phase: To) -> Specification<To> {
        Specification {
            client: self.client,
            session: self.session,
            id: self.id,
            directory: self.directory,
            verdict: self.verdict,
            cancelled: self.cancelled,
            task_capable: self.task_capable,
            resume_owed: self.resume_owed,
            entry: self.entry,
            turn: self.turn,
            specify_server: self.specify_server,
            question_server: self.question_server,
            phase,
        }
    }
}

impl Specification<Specifying> {
    /// Observes a finished specify tool, transitioning the
    /// specification when its workflow reaches its finite state.
    fn observe(self, finished: &specify_tools::ToolFinished) -> SpecifyObserved {
        if finished.tool == specify_tools::ABORT_TOOL {
            return self.observe_abort(finished);
        }
        self.observe_completion(finished)
    }

    /// Observes the abort tool: the specify agent's `specify_abort` is
    /// the abort fact, and the workflow abandons the specification. An
    /// abort tool call without a reason is not the fact; the
    /// specification keeps running.
    fn observe_abort(self, finished: &specify_tools::ToolFinished) -> SpecifyObserved {
        let Some(reason) = &finished.abort_reason else {
            return SpecifyObserved::Ongoing(self);
        };
        tracing::info!(reason, "the specify agent aborted the specify workflow");
        SpecifyObserved::Terminal(self.into_phase(SpecifiedTerminal::Abandoned {
            reason: reason.clone(),
        }))
    }

    /// Observes a specify tool other than the abort tool: a
    /// successful call to the completion tool ends the workflow with
    /// the spec it carried, every other result leaves it running.
    fn observe_completion(self, finished: &specify_tools::ToolFinished) -> SpecifyObserved {
        tracing::debug!(
            tool = %finished.tool,
            success = finished.success,
            "specify tool finished"
        );
        if !(finished.success && finished.tool == specify_tools::SUMMARY_TOOL) {
            return SpecifyObserved::Ongoing(self);
        }
        let Some(spec) = finished.summary.clone() else {
            // A spec success without spec text is not the fact;
            // the specification keeps running.
            return SpecifyObserved::Ongoing(self);
        };
        let Specification {
            client,
            session,
            id,
            directory,
            verdict,
            cancelled,
            task_capable,
            resume_owed,
            entry,
            turn,
            specify_server,
            question_server,
            phase: Specifying(running),
        } = self;
        let result = ToolResult::success(Tool::new(finished.tool.as_str()));
        match running.try_complete(&result) {
            Ok(completed) => {
                tracing::info!("specify workflow completed");
                SpecifyObserved::Terminal(Specification {
                    client,
                    session,
                    id,
                    directory,
                    verdict,
                    cancelled,
                    task_capable,
                    resume_owed,
                    entry,
                    turn,
                    specify_server,
                    question_server,
                    phase: SpecifiedTerminal::Specified { completed, spec },
                })
            }
            Err(running) => SpecifyObserved::Ongoing(Specification {
                client,
                session,
                id,
                directory,
                verdict,
                cancelled,
                task_capable,
                resume_owed,
                entry,
                turn,
                specify_server,
                question_server,
                phase: Specifying(running),
            }),
        }
    }
}

/// The outcome of observing a specify fact: the specification either
/// keeps running or has reached its finite state.
enum SpecifyObserved {
    /// The fact did not end the workflow.
    Ongoing(Specification<Specifying>),
    /// The workflow reached its finite state.
    Terminal(Specification<SpecifiedTerminal>),
}

impl Specification<SpecifiedTerminal> {
    /// Answers the entry request's verdict with the specification's
    /// outcome: the spec on completion, the specify agent's reason on
    /// abandonment. The verdict has been pending since the entry
    /// request.
    fn answer(&mut self) {
        let Some(verdict) = self.verdict.take() else {
            return;
        };
        let response = match &self.phase {
            SpecifiedTerminal::Specified { completed, spec } => {
                let reason = completed.completion_reason();
                tracing::info!(reason = ?reason, "specify workflow completed");
                SpecifyVerdict::Specified { spec: spec.clone() }
            }
            SpecifiedTerminal::Abandoned { reason } => {
                tracing::info!(%reason, "specify workflow aborted");
                SpecifyVerdict::Aborted {
                    reason: reason.clone(),
                }
            }
        };
        let _ = verdict.send(response);
    }
}

/// Closes a finished specification's session and shuts its agent
/// process down.
///
/// The turn has ended, so the runner's handles are the last ones. The
/// session closes and is deleted best-effort; the process disconnects
/// in the background, so a slow shutdown never holds up the resumed
/// main conversation.
async fn shutdown_specification<Phase>(specification: &Specification<Phase>) {
    match Arc::try_unwrap(Arc::clone(&specification.session)) {
        Ok(session) => match session.close().await {
            Ok(closed) => {
                if let Err(error) = closed.delete().await {
                    tracing::warn!(%error, "could not delete the specify session");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "could not close the specify session");
            }
        },
        Err(_session) => {
            tracing::warn!("could not take the last handle to the specify session");
        }
    }
    if let Ok(client) = Arc::try_unwrap(Arc::clone(&specification.client)) {
        task::spawn(async move {
            if let Err(error) = client.disconnect().await {
                tracing::warn!(%error, "could not disconnect the specify client");
            }
        });
    } else {
        tracing::warn!("could not take the last handle to the specify client");
    }
}

/// A select arm of the run loop: the channel it read and its value.
enum Control {
    /// A commit-fix entry request, or the entry channel closed.
    Entry(Option<CommitFixRequest>),
    /// A finished git tool, or the git channel closed.
    Git(Option<ToolFinished>),
    /// An explore entry request, or the entry channel closed.
    ExploreEntry(Option<OpenExploreRequest>),
    /// A finished explore tool, or the explore tools channel closed.
    ExploreTool(Option<explore_tools::ToolFinished>),
    /// An implement entry request, or the entry channel closed.
    ImplementEntry(Option<OpenImplementRequest>),
    /// A finished implement tool, or the implement tools channel
    /// closed.
    ImplementTool(Option<implement_tools::ToolFinished>),
    /// A verify entry request, or the entry channel closed.
    VerifyEntry(Option<OpenVerifyRequest>),
    /// A finished verify tool, or the verify tools channel closed.
    VerifyTool(Option<verify_tools::ToolFinished>),
    /// A review entry request, or the entry channel closed.
    ReviewEntry(Option<OpenReviewRequest>),
    /// A finished review tool, or the review tools channel closed.
    ReviewTool(Option<review_tools::ToolFinished>),
    /// A specify entry request, or the entry channel closed.
    SpecifyEntry(Option<OpenSpecifyRequest>),
    /// A finished specify tool, or the specify tools channel closed.
    SpecifyTool(Option<specify_tools::ToolFinished>),
    /// A workflow-entry tool call's lifecycle event from the main
    /// session, or the entry-call channel closed.
    EntryCall(Option<EntryCall>),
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
    /// An entry task's `tasks/cancel` fired: the named workflow is
    /// aborted from outside.
    Cancelled(Cancel),
}

/// The workflow an entry task's cancellation names: the fix by its
/// repository, the keyed workflows by the id the runner assigned.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Cancel {
    Fix(Directory),
    Explore(u64),
    Implement(u64),
    Verify(u64),
    Review(u64),
    Specify(u64),
}

/// The lifecycle of a workflow-entry tool call the main session runs,
/// as its observations report it: the correlation an agent that gives
/// up on its entry call without `tasks/cancel` — interrupted, failed
/// — needs, so the workflow it started is abandoned from outside all
/// the same.
#[derive(Debug)]
pub enum EntryCall {
    /// The call was announced while still running; `input` carries the
    /// arguments it was announced with — the fingerprint the runner
    /// binds it to the workflow it started with, when the agent
    /// reported them at all.
    Announced {
        call: String,
        tool: Tool,
        input: Option<serde_json::Value>,
    },
    /// The call reached a terminal status and is over, whatever the
    /// workflow it started is still doing.
    Ended { call: String, failed: bool },
}

/// The workflow-entry or continuation tool a main session's tool call
/// announced, if the call is one of the twelve.
fn entry_tool(name: &str) -> Option<Tool> {
    const ENTRY_TOOLS: &[&str] = &[
        commit_fix_open::COMMIT_FIX_TOOL,
        commit_fix_open::COMMIT_FIX_CONTINUE_TOOL,
        explore_open::EXPLORE_TOOL,
        explore_open::EXPLORE_CONTINUE_TOOL,
        implement_open::IMPLEMENT_TOOL,
        implement_open::IMPLEMENT_CONTINUE_TOOL,
        verify_open::VERIFY_TOOL,
        verify_open::VERIFY_CONTINUE_TOOL,
        review_open::REVIEW_TOOL,
        review_open::REVIEW_CONTINUE_TOOL,
        specify_open::SPECIFY_TOOL,
        specify_open::SPECIFY_CONTINUE_TOOL,
    ];
    ENTRY_TOOLS.contains(&name).then(|| Tool::new(name))
}

/// The entry tool call lifecycle one adapter observation carries, if
/// any. Only entry tool calls are tracked, and only those announced
/// under a name the adapter knows: a terminal update is recognized by
/// the call's id, which the finished fact alone does not carry.
fn entry_call(event: &AgentEvent, pending: &mut HashMap<String, Tool>) -> Option<EntryCall> {
    let AgentEvent::Observation { observation, .. } = event else {
        return None;
    };
    match observation {
        Observation::ToolCall {
            id,
            title,
            status,
            parameters,
            ..
        } => {
            let tool = entry_tool(title)?;
            match status {
                ToolStatus::Done | ToolStatus::Failed => {
                    pending.remove(id);
                    Some(EntryCall::Ended {
                        call: id.clone(),
                        failed: *status == ToolStatus::Failed,
                    })
                }
                ToolStatus::Pending | ToolStatus::Running => {
                    pending.insert(id.clone(), tool.clone());
                    Some(EntryCall::Announced {
                        call: id.clone(),
                        tool,
                        input: parameters
                            .as_deref()
                            .and_then(|input| serde_json::from_str(input).ok()),
                    })
                }
            }
        }
        Observation::ToolCallUpdate {
            id,
            status,
            parameters,
            ..
        } => {
            let tool = pending.get(id).cloned()?;
            match status {
                Some(ToolStatus::Done | ToolStatus::Failed) => {
                    pending.remove(id);
                    Some(EntryCall::Ended {
                        call: id.clone(),
                        failed: *status == Some(ToolStatus::Failed),
                    })
                }
                _ => Some(EntryCall::Announced {
                    call: id.clone(),
                    tool,
                    input: parameters
                        .as_deref()
                        .and_then(|input| serde_json::from_str(input).ok()),
                }),
            }
        }
        Observation::ToolFinished { .. } => None,
        _ => None,
    }
}

/// Whether a call's arguments carry every field the entry request's
/// fingerprint holds, with equal values: agents may send fields the
/// entry schema ignores, and a fingerprint never does.
fn entry_input_matches(call: &serde_json::Value, fingerprint: &serde_json::Value) -> bool {
    let (Some(call), Some(fingerprint)) = (call.as_object(), fingerprint.as_object()) else {
        return false;
    };
    fingerprint
        .iter()
        .all(|(key, value)| call.get(key) == Some(value))
}

/// Resolves with the cancelled workflow as soon as one of the entry
/// tasks' cancellation signals fires. A signal that closed instead —
/// the entry tool call ended without sending one — resolves too: the
/// entry task is gone either way, so the workflow it watched has
/// nothing left to answer to.
///
/// With an empty `cancels` the future never resolves: nothing is in
/// flight to cancel.
async fn any_cancel(cancels: &mut [(Cancel, &mut oneshot::Receiver<()>)]) -> Cancel {
    poll_fn(|cx| {
        for (cancelled, receiver) in cancels.iter_mut() {
            if Pin::new(&mut **receiver).poll(cx).is_ready() {
                return Poll::Ready(cancelled.clone());
            }
        }
        Poll::Pending
    })
    .await
}

/// Cancels the workflows whose entry tool calls were announced in the
/// main turn that just ended cancelled: an agent that abandons its
/// pending entry calls with the turn — without `tasks/cancel`, and
/// without reporting the calls' end — leaves the workflows they
/// started orphaned, with nobody left to collect their verdicts.
async fn sweep_cancelled_calls(
    state: &mut State,
    turn_generation: u64,
    reports: &mpsc::Sender<TurnReport>,
) {
    for target in state.cancel_targets_of_generation(turn_generation) {
        tracing::info!("the cancelled main turn orphaned a workflow's entry call");
        state.release_bound(&target);
        settle_dead_call(state, target, reports).await;
    }
}

/// Aborts the workflow the cancelled entry task started: the
/// workflow's session is interrupted, the workflow is abandoned, and
/// the session is closed — now when no turn is in flight, otherwise
/// when the interrupted turn ends, reusing the turn-end teardown.
async fn cancel_running(state: &mut State, cancelled: Cancel, reports: &mpsc::Sender<TurnReport>) {
    const REASON: &str = "the main session cancelled the workflow";
    state.release_bound(&cancelled);
    match cancelled {
        Cancel::Fix(repo) => {
            let Some(mut fix) = state.running_fixes.remove(&repo) else {
                return;
            };
            let _ = fix.session.cancel().await;
            let turn = fix.turn.take();
            let fix = fix.into_phase(Terminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                // The interrupted turn ends soon: the run loop's
                // turn-end path takes the fix from the finished map
                // and tears it down, dropping its session's index with
                // it.
                Some(_) => state.hold_finished(fix),
                // No turn is in flight: the fix was awaiting
                // intervention, so the teardown runs now.
                None => {
                    state.fix_sessions.remove(fix.session.id());
                    shutdown_fix(&fix).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: fix.session.id().clone(),
                        })
                        .await;
                }
            }
        }
        Cancel::Explore(id) => {
            let Some(mut exploration) = state.running_explores.remove(&id) else {
                return;
            };
            let _ = exploration.session.cancel().await;
            let turn = exploration.turn.take();
            let exploration = exploration.into_phase(ExploredTerminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                Some(_) => state.hold_explore_finished(exploration),
                None => {
                    state.explore_sessions.remove(exploration.session.id());
                    shutdown_exploration(&exploration).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: exploration.session.id().clone(),
                        })
                        .await;
                }
            }
        }
        Cancel::Implement(id) => {
            let Some(mut implementation) = state.running_implements.remove(&id) else {
                return;
            };
            let _ = implementation.session.cancel().await;
            let turn = implementation.turn.take();
            let implementation = implementation.into_phase(ImplementedTerminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                Some(_) => state.hold_implement_finished(implementation),
                None => {
                    state.implement_sessions.remove(implementation.session.id());
                    shutdown_implementation(&implementation).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: implementation.session.id().clone(),
                        })
                        .await;
                }
            }
        }
        Cancel::Verify(id) => {
            let Some(mut verification) = state.running_verifies.remove(&id) else {
                return;
            };
            let _ = verification.session.cancel().await;
            let turn = verification.turn.take();
            let verification = verification.into_phase(VerifiedTerminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                Some(_) => state.hold_verify_finished(verification),
                None => {
                    state.verify_sessions.remove(verification.session.id());
                    shutdown_verification(&verification).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: verification.session.id().clone(),
                        })
                        .await;
                }
            }
        }
        Cancel::Review(id) => {
            let Some(mut review) = state.running_reviews.remove(&id) else {
                return;
            };
            let _ = review.session.cancel().await;
            let turn = review.turn.take();
            let review = review.into_phase(ReviewedTerminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                Some(_) => state.hold_review_finished(review),
                None => {
                    state.review_sessions.remove(review.session.id());
                    shutdown_review(&review).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: review.session.id().clone(),
                        })
                        .await;
                }
            }
        }
        Cancel::Specify(id) => {
            let Some(mut specification) = state.running_specifies.remove(&id) else {
                return;
            };
            let _ = specification.session.cancel().await;
            let turn = specification.turn.take();
            let specification = specification.into_phase(SpecifiedTerminal::Abandoned {
                reason: REASON.to_owned(),
            });
            match turn {
                Some(_) => state.hold_specify_finished(specification),
                None => {
                    state.specify_sessions.remove(specification.session.id());
                    shutdown_specification(&specification).await;
                    let _ = reports
                        .send(TurnReport::Closed {
                            session: specification.session.id().clone(),
                        })
                        .await;
                }
            }
        }
    }
}

/// Settles the death of the entry call the workflow `target` started.
///
/// A task-capable client's dead call ends the workflow: the task
/// handle was the only contract, and the call — cancelled or failed —
/// is gone, so the workflow is abandoned and its session stopped. A
/// client without the tasks capability ran the call as a blocking
/// fallback instead, and the call's end is not the work's cancel: it
/// is a give-up — Cursor's tool-call timeout, most commonly — so the
/// workflow stops and waits for the next entry call, which resumes it
/// with a new prompt.
async fn settle_dead_call(state: &mut State, target: Cancel, reports: &mpsc::Sender<TurnReport>) {
    match state.task_capable(&target) {
        Some(true) => cancel_running(state, target, reports).await,
        Some(false) => stop_running(state, target, reports).await,
        // The workflow is no longer running: the call's death has
        // nothing left to settle.
        None => {}
    }
}

/// Stops the workflow the dead entry call started, without ending it.
///
/// The in-flight turn is interrupted and the dead call's watch and
/// verdict are dropped — nobody is listening on them anymore — but the
/// workflow keeps running and the session stays alive, exactly as it
/// does after a turn ended without its completion tool: the workflow
/// awaits intervention, and the entry call that resumes it sends the
/// prompt that continues it.
async fn stop_running(state: &mut State, target: Cancel, reports: &mpsc::Sender<TurnReport>) {
    tracing::info!("the entry call died without a task; the workflow stops and awaits its resume");
    state.release_bound(&target);
    let session = match &target {
        Cancel::Fix(repo) => state.running_fixes.get(repo).map(|fix| fix.session.clone()),
        Cancel::Explore(id) => state
            .running_explores
            .get(id)
            .map(|exploration| exploration.session.clone()),
        Cancel::Implement(id) => state
            .running_implements
            .get(id)
            .map(|implementation| implementation.session.clone()),
        Cancel::Verify(id) => state
            .running_verifies
            .get(id)
            .map(|verification| verification.session.clone()),
        Cancel::Review(id) => state
            .running_reviews
            .get(id)
            .map(|review| review.session.clone()),
        Cancel::Specify(id) => state
            .running_specifies
            .get(id)
            .map(|specification| specification.session.clone()),
    };
    let Some(session) = session else {
        // The workflow is no longer running: there is nothing to stop.
        return;
    };
    // The transcript shows the call the agent reported as done; the
    // notice carries the runner's verdict: the call gave up, the
    // workflow stopped and awaits the resume the next entry call
    // brings.
    let _ = reports
        .send(TurnReport::Notice {
            session: session.id().clone(),
            text: "The entry call gave up — the workflow stopped and awaits its resume.".to_owned(),
        })
        .await;
    let _ = session.cancel().await;
    match target {
        Cancel::Fix(repo) => {
            if let Some(fix) = state.running_fixes.get_mut(&repo) {
                fix.verdict = None;
                fix.cancelled = None;
                fix.resume_owed = true;
            }
        }
        Cancel::Explore(id) => {
            if let Some(exploration) = state.running_explores.get_mut(&id) {
                exploration.verdict = None;
                exploration.cancelled = None;
                exploration.resume_owed = true;
            }
        }
        Cancel::Implement(id) => {
            if let Some(implementation) = state.running_implements.get_mut(&id) {
                implementation.verdict = None;
                implementation.cancelled = None;
                implementation.resume_owed = true;
            }
        }
        Cancel::Verify(id) => {
            if let Some(verification) = state.running_verifies.get_mut(&id) {
                verification.verdict = None;
                verification.cancelled = None;
                verification.resume_owed = true;
            }
        }
        Cancel::Review(id) => {
            if let Some(review) = state.running_reviews.get_mut(&id) {
                review.verdict = None;
                review.cancelled = None;
                review.resume_owed = true;
            }
        }
        Cancel::Specify(id) => {
            if let Some(specification) = state.running_specifies.get_mut(&id) {
                specification.verdict = None;
                specification.cancelled = None;
                specification.resume_owed = true;
            }
        }
    }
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

/// A session's question tool: the running server and the channel its
/// questions arrive on.
///
/// Every session — the main session and each delegated session —
/// serves its own `ask_question` tool, so the agent can ask the user
/// questions whatever workflow runs: not every agent offers a
/// question tool of its own. The server lives as long as the session;
/// the runner forwards the questions as the session's own elicitation
/// request once the session exists.
pub(crate) struct QuestionTools {
    server: question_tools::RunningServer,
    questions: mpsc::Receiver<question_tools::Asked>,
}

/// Why a session's question tool could not start.
#[derive(Debug)]
pub(crate) struct QuestionToolsError(String);

impl std::fmt::Display for QuestionToolsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl QuestionTools {
    /// Starts the server on an ephemeral loopback port.
    pub(crate) async fn start() -> Result<Self, QuestionToolsError> {
        let (questions_tx, questions) = mpsc::channel(8);
        Ok(Self {
            server: question_tools::serve(questions_tx)
                .await
                .map_err(|error| QuestionToolsError(error.to_string()))?,
            questions,
        })
    }

    /// The MCP server entry the session attaches.
    pub(crate) fn http(&self) -> HttpServer {
        HttpServer {
            name: question_tools::SERVER_NAME.to_owned(),
            url: ServerUrl::new(self.server.url.clone())
                .expect("the bound question tools server advertises a loopback http URL"),
        }
    }

    /// Forwards the questions to `view` as `session`'s own elicitation
    /// request, and returns the server the session holds for its
    /// lifetime: the task ends when the server is dropped, because the
    /// dropped server drops the channel's last sender.
    pub(crate) fn forward(
        self,
        session: SessionId,
        view: mpsc::Sender<AgentEvent>,
    ) -> question_tools::RunningServer {
        let Self { server, questions } = self;
        task::spawn(async move {
            let mut questions = questions;
            while let Some(asked) = questions.recv().await {
                let event = AgentEvent::QuestionRequested {
                    session: session.clone(),
                    request: asked.request,
                    reply: asked.reply,
                };
                if view.send(event).await.is_err() {
                    break;
                }
            }
        });
        server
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
    /// The explore entry requests.
    pub explore_entry: mpsc::Receiver<OpenExploreRequest>,
    /// The finished tools of the explore sessions.
    pub explore_tools: mpsc::Receiver<explore_tools::ToolFinished>,
    /// The implement entry requests.
    pub implement_entry: mpsc::Receiver<OpenImplementRequest>,
    /// The finished tools of the implement sessions.
    pub implement_tools: mpsc::Receiver<implement_tools::ToolFinished>,
    /// The verify entry requests.
    pub verify_entry: mpsc::Receiver<OpenVerifyRequest>,
    /// The finished tools of the verify sessions.
    pub verify_tools: mpsc::Receiver<verify_tools::ToolFinished>,
    /// The review entry requests.
    pub review_entry: mpsc::Receiver<OpenReviewRequest>,
    /// The finished tools of the review sessions.
    pub review_tools: mpsc::Receiver<review_tools::ToolFinished>,
    /// The specify entry requests.
    pub specify_entry: mpsc::Receiver<OpenSpecifyRequest>,
    /// The finished tools of the specify sessions.
    pub specify_tools: mpsc::Receiver<specify_tools::ToolFinished>,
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
    /// The main session's workflow-entry tool calls' lifecycle, the
    /// correlation a dead entry call needs to abandon the workflow it
    /// started.
    pub entry_calls: mpsc::Receiver<EntryCall>,
}

/// Fans the adapter's events out: the raw events go to the
/// presentation, the finished tool facts to the runner, and the
/// workflow-entry tool calls' lifecycle to the runner's correlation —
/// when the fanout watches the main session; the delegated sessions'
/// fanouts carry no entry-call target, their sessions never call the
/// entry tools.
pub fn spawn_event_fanout(
    mut events: mpsc::Receiver<AgentEvent>,
    view: mpsc::Sender<AgentEvent>,
    tools: mpsc::Sender<ToolEvent>,
    entry_calls: Option<mpsc::Sender<EntryCall>>,
) {
    task::spawn(async move {
        // The entry tool calls announced and not finished yet: id ->
        // entry tool. Their terminal updates are recognized by the id,
        // which the finished fact alone does not carry.
        let mut announced: HashMap<String, Tool> = HashMap::new();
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
            let entry_call = entry_call(&event, &mut announced);
            if view.send(event).await.is_err() {
                // The presentation is gone; the run is over.
                break;
            }
            if let Some(result) = result
                && tools.send(ToolEvent::Result(result)).await.is_err()
            {
                break;
            }
            if let (Some(entry_calls), Some(entry_call)) = (&entry_calls, entry_call)
                && entry_calls.send(entry_call).await.is_err()
            {
                break;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use workflow::{InitialWorkflow, Programming, WorkflowDefinition};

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

    /// A call's arguments as an agent sends them on the wire.
    fn call_input(cwd: &str, question: &str) -> serde_json::Value {
        serde_json::from_str(&format!(r#"{{"cwd": "{cwd}", "question": "{question}"}}"#))
            .expect("the call input parses")
    }

    /// An explore request's fingerprint for the same arguments.
    fn explore_fingerprint(cwd: &str, question: &str) -> serde_json::Value {
        serde_json::from_str(&format!(r#"{{"cwd": "{cwd}", "question": "{question}"}}"#))
            .expect("the fingerprint parses")
    }

    #[test]
    fn an_entry_call_matches_the_fingerprint_fields_it_carries() {
        let fingerprint = explore_fingerprint("/repo", "find the parser");

        assert!(entry_input_matches(
            &call_input("/repo", "find the parser"),
            &fingerprint
        ));
        // The call may carry fields the entry schema ignores.
        assert!(entry_input_matches(
            &serde_json::from_str::<serde_json::Value>(
                r#"{"cwd": "/repo", "question": "find the parser", "extra": 1}"#
            )
            .expect("the call input parses"),
            &fingerprint
        ));
        // A different value, a missing field, or a non-object input
        // never matches.
        assert!(!entry_input_matches(
            &call_input("/other", "find the parser"),
            &fingerprint
        ));
        assert!(!entry_input_matches(
            &call_input("/repo", "find the types"),
            &fingerprint
        ));
        assert!(!entry_input_matches(
            &serde_json::from_str::<serde_json::Value>(r#"{"cwd": "/repo"}"#)
                .expect("the call input parses"),
            &fingerprint
        ));
        assert!(!entry_input_matches(
            &serde_json::from_str::<serde_json::Value>(r#""explore""#)
                .expect("the call input parses"),
            &fingerprint
        ));
    }

    #[test]
    fn the_entry_tools_are_recognized_by_name() {
        assert!(entry_tool("explore_repo").is_some());
        assert!(entry_tool("specify_task").is_some());
        assert!(entry_tool("git_commit_with_fix").is_some());
        assert!(entry_tool("implement_task").is_some());
        assert!(entry_tool("verify_change").is_some());
        assert!(entry_tool("review_spec").is_some());
        assert!(entry_tool("fs_read").is_none());
        assert!(entry_tool("explore_summary").is_none());
    }

    #[test]
    fn an_announced_entry_call_binds_to_the_workflow_it_started() {
        let mut state = State {
            system_prompt: None,
            main_turn: None,
            running_fixes: HashMap::new(),
            finished_fixes: HashMap::new(),
            fix_sessions: HashMap::new(),
            running_explores: HashMap::new(),
            finished_explores: HashMap::new(),
            explore_sessions: HashMap::new(),
            running_implements: HashMap::new(),
            finished_implements: HashMap::new(),
            implement_sessions: HashMap::new(),
            running_verifies: HashMap::new(),
            finished_verifies: HashMap::new(),
            verify_sessions: HashMap::new(),
            running_reviews: HashMap::new(),
            finished_reviews: HashMap::new(),
            review_sessions: HashMap::new(),
            running_specifies: HashMap::new(),
            finished_specifies: HashMap::new(),
            specify_sessions: HashMap::new(),
            entry_calls: HashMap::new(),
            bound_calls: HashMap::new(),
            main_turn_generation: 3,
            next_exploration_id: 0,
            next_implementation_id: 0,
            next_verification_id: 0,
            next_review_id: 0,
            next_specification_id: 0,
        };

        // The call was announced before its workflow started: nothing
        // runs yet, so the call waits for the entry request.
        state.announce_entry_call(
            "call-1".to_owned(),
            Tool::new("explore_repo"),
            Some(call_input("/repo", "find the parser")),
            3,
        );
        assert_eq!(state.entry_calls.len(), 1);
        assert!(state.bound_calls.is_empty());

        // The entry request arrives: the announced call binds to the
        // workflow it started.
        state.bind_entry_call(
            &Tool::new("explore_repo"),
            &explore_fingerprint("/repo", "find the parser"),
            Cancel::Explore(7),
        );
        assert!(state.entry_calls.is_empty());
        assert_eq!(
            state
                .bound_calls
                .get("call-1")
                .map(|(target, generation)| (target.clone(), *generation)),
            Some((Cancel::Explore(7), 3))
        );

        // A re-announcement of a bound call is ignored.
        state.announce_entry_call(
            "call-1".to_owned(),
            Tool::new("explore_repo"),
            Some(call_input("/repo", "find the parser")),
            3,
        );
        assert!(state.entry_calls.is_empty());
        assert_eq!(state.bound_calls.len(), 1);

        // The binding is released when the workflow's finite state is
        // taken: a later report about the call binds nothing.
        state.release_bound(&Cancel::Explore(7));
        assert!(state.bound_calls.is_empty());
        assert_eq!(state.cancel_target_of_call("call-1"), None);

        // Two announced calls and no arguments to tell them apart: the
        // entry request binds neither.
        state.announce_entry_call("call-2".to_owned(), Tool::new("explore_repo"), None, 3);
        state.announce_entry_call("call-3".to_owned(), Tool::new("explore_repo"), None, 3);
        state.bind_entry_call(
            &Tool::new("explore_repo"),
            &explore_fingerprint("/repo", "find the parser"),
            Cancel::Explore(8),
        );
        assert_eq!(state.entry_calls.len(), 2);
        assert!(state.bound_calls.is_empty());

        // A single announced call without arguments binds as the only
        // candidate.
        state.entry_calls.clear();
        state.announce_entry_call("call-4".to_owned(), Tool::new("explore_repo"), None, 3);
        state.bind_entry_call(
            &Tool::new("explore_repo"),
            &explore_fingerprint("/repo", "find the types"),
            Cancel::Explore(9),
        );
        assert!(state.entry_calls.is_empty());
        assert!(state.bound_calls.contains_key("call-4"));
    }
}
