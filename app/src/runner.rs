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
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use acp::{
    AgentEvent, Client, Connected, HttpServer, McpServers, Observation, ServerUrl, SessionId,
    ToolOutcome, TurnOutcome,
    session::{Active, Session},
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
    pub async fn run(self, session: Arc<Session<Active>>, channels: RunChannels) {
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
                Control::ExploreEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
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
                        state.hold_explore_running(exploration);
                    }
                }
                Control::ImplementEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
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
                        state.hold_implement_running(implementation);
                    }
                }
                Control::VerifyEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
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
                        state.hold_verify_running(verification);
                    }
                }
                Control::ReviewEntry(Some(request)) => {
                    let presentation = Presentation {
                        reports: &reports,
                        view: &view,
                        tool_facts: &tool_facts,
                        turns: &turns_tx,
                    };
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
                        state.hold_review_running(review);
                    }
                }
                Control::SpecifyEntry(Some(request)) => {
                    // The specify workflow is exclusive: interviewing
                    // in several sessions at once would have the user
                    // active in several conversations at the same
                    // time. A second entry while one is in flight is
                    // rejected, not queued: the next specification is
                    // entered once this one has ended — sequential
                    // entries, one after another, stay fine.
                    if !state.specifies_settled() {
                        let _ = request.verdict.send(SpecifyVerdict::Rejected {
                            reason: "another specify workflow is in flight; specify workflows \
                                 cannot run in parallel"
                                .to_owned(),
                        });
                    } else {
                        let presentation = Presentation {
                            reports: &reports,
                            view: &view,
                            tool_facts: &tool_facts,
                            turns: &turns_tx,
                        };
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
    let entry = match workflow::CommitFixRequest::new(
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
    let question_server = question.forward(session.id().clone(), presentation.view.clone());
    Some(Fix {
        client: fix_client,
        session: session.clone(),
        repo,
        verdict: Some(request.verdict),
        turn: Some(turn),
        git_server,
        fs_read_server,
        rust_server,
        fs_write_server,
        question_server,
        phase: Ongoing(started.run()),
    })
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
    // is the agent drifting from its menu, so the exploration runs on
    // the agent's default instead of failing the entry request.
    if let Some(model) = &explore.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the explore model; running on the agent's default");
    }
    for (key, value) in &explore.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the explore option; running on the agent's default");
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
        client: explore_client,
        session,
        id: exploration_id,
        directory,
        verdict: Some(request.verdict),
        turn: Some(turn),
        explore_server,
        fs_read_server,
        question_server,
        phase: Exploring(started.run()),
    })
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
    // here is the agent drifting from its menu, so the task runs on the
    // agent's default instead of failing the entry request.
    if let Some(model) = &implement.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the implement model; running on the agent's default");
    }
    for (key, value) in &implement.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the implement option; running on the agent's default");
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
        client: implement_client,
        session,
        id: implementation_id,
        directory,
        verdict: Some(request.verdict),
        turn: Some(turn),
        implement_server,
        fs_read_server,
        rust_server,
        fs_write_server,
        question_server,
        phase: Implementing(started.run()),
    })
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
    // here is the agent drifting from its menu, so the review runs on
    // the agent's default instead of failing the entry request.
    if let Some(model) = &verify.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the verify model; running on the agent's default");
    }
    for (key, value) in &verify.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the verify option; running on the agent's default");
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
        client: verify_client,
        session,
        id: verification_id,
        directory,
        verdict: Some(request.verdict),
        turn: Some(turn),
        verify_server,
        fs_read_server,
        rust_server,
        question_server,
        phase: Verifying(started.run()),
    })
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
    // the agent drifting from its menu, so the review runs on the
    // agent's default instead of failing the entry request.
    if let Some(model) = &review.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the review model; running on the agent's default");
    }
    for (key, value) in &review.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the review option; running on the agent's default");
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
        client: review_client,
        session,
        id: review_id,
        directory,
        verdict: Some(request.verdict),
        turn: Some(turn),
        review_server,
        fs_read_server,
        question_server,
        phase: Reviewing(started.run()),
    })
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
    // here is the agent drifting from its menu, so the specify runs
    // on the agent's default instead of failing the entry request.
    if let Some(model) = &specify.model
        && let Err(error) = session.set_model(model).await
    {
        tracing::warn!(%model, %error, "could not select the specify model; running on the agent's default");
    }
    for (key, value) in &specify.options {
        if let Err(error) = session.set_config_option(key, value).await {
            tracing::warn!(key = %key, value = %value, %error, "could not select the specify option; running on the agent's default");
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
        client: specify_client,
        session,
        id: specification_id,
        directory,
        verdict: Some(request.verdict),
        turn: Some(turn),
        specify_server,
        question_server,
        phase: Specifying(started.run()),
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
        Some(specification)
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

/// Applies a finished explore tool to the running exploration it
/// belongs to, parking the exploration in the finished map when its
/// workflow reaches a finite state. A fact whose exploration is not
/// running — an unknown id, or an exploration that already finished —
/// is stale and dropped.
fn apply_explore_fact(state: &mut State, finished: &explore_tools::ToolFinished) {
    let Some(exploration) = state.running_explores.remove(&finished.id) else {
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

/// The session of the exploration whose session is `id`, in either
/// phase.
fn explore_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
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
fn implement_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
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
fn verify_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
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
fn review_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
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
fn specify_session(state: &State, id: &SessionId) -> Option<Arc<Session<Active>>> {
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
    session: Arc<Session<Active>>,
    /// The id the runner assigned to the exploration: its identity
    /// among the explorations in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the exploration runs in, for logs and
    /// presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<ExploreVerdict>>,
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
    session: Arc<Session<Active>>,
    /// The id the runner assigned to the implementation: its identity
    /// among the implementations in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the task runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<ImplementVerdict>>,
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
    session: Arc<Session<Active>>,
    /// The id the runner assigned to the verification: its identity
    /// among the verifications in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the review runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<VerifyVerdict>>,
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
    session: Arc<Session<Active>>,
    /// The id the runner assigned to the review: its identity among
    /// the reviews in flight, and the routing key of its tools'
    /// facts.
    id: u64,
    /// The directory the review runs in, for logs and presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<ReviewVerdict>>,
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
    session: Arc<Session<Active>>,
    /// The id the runner assigned to the specification: its identity
    /// among the specifications in flight, and the routing key of its
    /// tools' facts.
    id: u64,
    /// The directory the specification runs in, for logs and
    /// presentation.
    directory: Directory,
    /// The entry request's verdict channel, answered once the workflow
    /// reaches its finite state. `None` once answered.
    verdict: Option<oneshot::Sender<SpecifyVerdict>>,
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
}
