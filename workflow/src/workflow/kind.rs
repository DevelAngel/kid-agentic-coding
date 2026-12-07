use super::{Defined, Running, Started, Workflow, WorkflowDefinition, WorkflowPrompt};
use crate::{Tool, ToolCall, ToolSet};
use derive_more::{Deref, Display};
use serde_json::Value;

/// Adds the tools every workflow speaks to `tools`: the question tool
/// every session's agent asks the user through, whatever workflow the
/// session runs.
fn every_workflow_tools(tools: ToolSet) -> ToolSet {
    tools.with(Tool::new(question_tools::ASK_TOOL))
}

const COMMIT_FIX_ENTRY_TOOL: &str = "git_commit_with_fix";

/// The entry tool of the explore workflow.
const EXPLORE_ENTRY_TOOL: &str = "explore_repo";

/// The entry tool of the implement workflow.
const IMPLEMENT_ENTRY_TOOL: &str = "implement_task";

/// The explore session's completion tool: its successful call with the
/// summary ends the workflow.
const EXPLORE_SUMMARY_TOOL: &str = "explore_summary";

/// The explore session's abort tool, by which the explore agent ends
/// the workflow with an error.
const EXPLORE_ABORT_TOOL: &str = "explore_abort";

/// The implement session's completion tool: its successful call with
/// the summary ends the workflow.
const IMPLEMENT_SUMMARY_TOOL: &str = "implement_summary";

/// The implement session's abort tool, by which the implement agent
/// ends the workflow with an error.
const IMPLEMENT_ABORT_TOOL: &str = "implement_abort";

/// The entry tool of the verify workflow.
const VERIFY_ENTRY_TOOL: &str = "verify_change";

/// The verify session's completion tool: its successful call with the
/// report ends the workflow as a pass.
const VERIFY_SUMMARY_TOOL: &str = "verify_summary";

/// The verify session's abort tool, by which the verify agent ends the
/// workflow with an error: the deficiencies it found, or why the
/// change could not be reviewed at all.
const VERIFY_ABORT_TOOL: &str = "verify_abort";

/// The entry tool of the spec-review workflow.
const SPEC_REVIEW_ENTRY_TOOL: &str = "spec_review";

/// The spec-review session's completion tool: its successful call with the
/// report ends the workflow as a pass — the change fulfills the spec.
const SPEC_REVIEW_SUMMARY_TOOL: &str = "spec_review_summary";

/// The spec-review session's abort tool, by which the spec-review agent ends the
/// workflow with an error: the deviations it found, or why the change
/// could not be reviewed at all.
const SPEC_REVIEW_ABORT_TOOL: &str = "spec_review_abort";

/// The entry tool of the github-pr workflow.
const GITHUB_PR_ENTRY_TOOL: &str = "open_github_pr";

/// The github-pr session's completion tool: its successful call with
/// the report ends the workflow.
const GITHUB_PR_SUMMARY_TOOL: &str = "github_pr_summary";

/// The github-pr session's abort tool, by which the github-pr agent
/// ends the workflow with an error.
const GITHUB_PR_ABORT_TOOL: &str = "github_pr_abort";

/// The spec-review session's tool that opens a draft merge request for the
/// change with `glab`.
const SPEC_REVIEW_GLAB_MR_CREATE_TOOL: &str = "glab_mr_create";

/// The spec-review session's tool that updates an existing merge request's
/// title and description with `glab`.
const SPEC_REVIEW_GLAB_MR_EDIT_TOOL: &str = "glab_mr_edit";

/// The github-pr session's tool that opens a pull request for the
/// change with `gh`.
const GITHUB_PR_CREATE_TOOL: &str = "gh_pr_create";

/// The github-pr session's tool that updates an existing pull
/// request's title, body, or both with `gh`.
const GITHUB_PR_EDIT_TOOL: &str = "gh_pr_edit";

/// The entry tool of the gitlab-mr workflow.
const GITLAB_MR_ENTRY_TOOL: &str = "open_gitlab_mr";

/// The gitlab-mr session's completion tool: its successful call with
/// the report ends the workflow.
const GITLAB_MR_SUMMARY_TOOL: &str = "gitlab_mr_summary";

/// The gitlab-mr session's abort tool, by which the gitlab-mr agent
/// ends the workflow with an error.
const GITLAB_MR_ABORT_TOOL: &str = "gitlab_mr_abort";

/// The gitlab-mr session's tool that opens a draft merge request for
/// the change with `glab`.
const GITLAB_MR_CREATE_TOOL: &str = "glab_mr_create";

/// The gitlab-mr session's tool that updates an existing merge
/// request with `glab`.
const GITLAB_MR_EDIT_TOOL: &str = "glab_mr_edit";

/// The entry tool of the specify workflow.
const SPECIFY_ENTRY_TOOL: &str = "specify_task";

/// The specify session's completion tool: its successful call with the
/// spec ends the workflow.
const SPECIFY_SUMMARY_TOOL: &str = "specify_summary";

/// The specify session's abort tool, by which the specify agent ends
/// the workflow with an error.
const SPECIFY_ABORT_TOOL: &str = "specify_abort";

/// The entry server the agent addresses for the commit-fix workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `commit_fix_open::SERVER_NAME`;
/// the workflow crate cannot depend on that crate, which depends back
/// on it.
const COMMIT_FIX_OPEN_SERVER: &str = "git-commit-fix-open-tools";

/// The fix session's abort tool, by which the fix agent ends the
/// workflow with an error.
const COMMIT_FIX_ABORT_TOOL: &str = git_tools::write::ABORT_TOOL;
/// The fix session's read-only git tools server, as the agent
/// addresses it: MCP tool names are qualified with their server.
const GIT_READ_TOOLS_SERVER: &str = git_tools::read::SERVER_NAME;
/// The fix session's write git tools server, as the agent addresses
/// it: MCP tool names are qualified with their server.
const GIT_WRITE_TOOLS_SERVER: &str = git_tools::write::SERVER_NAME;

/// The question tool every session can ask the user through, and its
/// server, as the agent addresses them.
const QUESTION_ASK_TOOL: &str = question_tools::ASK_TOOL;
const QUESTION_TOOLS_SERVER: &str = question_tools::SERVER_NAME;

/// The entry server the agent addresses for the explore workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `explore_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const EXPLORE_OPEN_SERVER: &str = "explore-open-tools";

/// The explore session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `explore_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const EXPLORE_SESSION_SERVER: &str = "explore-session-tools";

/// The entry server the agent addresses for the implement workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `implement_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const IMPLEMENT_OPEN_SERVER: &str = "implement-open-tools";

/// The implement session's own tools server, as the agent addresses
/// it: MCP tool names are qualified with their server.
///
/// It mirrors `implement_tools::SERVER_NAME`; the workflow crate
/// cannot depend on that crate, which depends back on it.
const IMPLEMENT_SESSION_SERVER: &str = "implement-session-tools";

/// The entry server the agent addresses for the verify workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `verify_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const VERIFY_OPEN_SERVER: &str = "verify-open-tools";

/// The verify session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `verify_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const VERIFY_SESSION_SERVER: &str = "verify-session-tools";

/// The entry server the agent addresses for the spec-review workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `spec_review_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPEC_REVIEW_OPEN_SERVER: &str = "spec-review-open-tools";

/// The spec-review session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `spec_review_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPEC_REVIEW_SESSION_SERVER: &str = "spec-review-session-tools";

/// The entry server the agent addresses for the github-pr workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `github_pr_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const GITHUB_PR_OPEN_SERVER: &str = "github-pr-open-tools";

/// The github-pr session's own tools server, as the agent addresses
/// it: MCP tool names are qualified with their server.
///
/// It mirrors `github_pr_tools::SERVER_NAME`; the workflow crate
/// cannot depend on that crate, which depends back on it.
const GITHUB_PR_SESSION_SERVER: &str = "github-pr-session-tools";

/// The entry server the agent addresses for the gitlab-mr workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `gitlab_mr_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const GITLAB_MR_OPEN_SERVER: &str = "gitlab-mr-open-tools";

/// The gitlab-mr session's own tools server, as the agent addresses
/// it: MCP tool names are qualified with their server.
///
/// It mirrors `gitlab_mr_tools::SERVER_NAME`; the workflow crate
/// cannot depend on that crate, which depends back on it.
const GITLAB_MR_SESSION_SERVER: &str = "gitlab-mr-session-tools";

/// The entry server the agent addresses for the specify workflow's
/// entry tool: MCP tool names are qualified with their server.
///
/// It mirrors `specify_open::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPECIFY_OPEN_SERVER: &str = "specify-open-tools";

/// The specify session's own tools server, as the agent addresses it:
/// MCP tool names are qualified with their server.
///
/// It mirrors `specify_tools::SERVER_NAME`; the workflow crate cannot
/// depend on that crate, which depends back on it.
const SPECIFY_SESSION_SERVER: &str = "specify-session-tools";

/// The code-review request writing guide, embedded into both
/// review workflow's system prompts — github-pr's and gitlab-mr's —
/// so each prompt is self-contained: the guide's full text is
/// carried here, not referenced by its skill name.
///
/// The text is the guide's markdown body, verbatim, from its
/// "# Writing Guide for Code Reviews" heading through the end of
/// its Example section.
const CODE_REVIEW_REQUEST_WRITING_GUIDE: &str = r#"# Writing Guide for Code Reviews

These rules govern how code review descriptions are written. They are
tool-agnostic and can be adopted by any agent or human author.

## Audience

The reader is a reviewer with **very limited time** — assume 30 seconds for the
TL;DR and at most 2 minutes for the full description. They have a trust
threshold to cross. They read the description _instead of_ commits, not
alongside them.

## Brevity is king

Every sentence must earn its place. If a sentence does not help the reviewer say
yes or flag a concern, delete it. A shorter description is always better than a
longer one — _provided it still tells the story_. Target: a reviewer who skims
should grasp motivation, approach, and risk in under 90 seconds. If the full
description takes more than 2 minutes to read, it is too long.

Surface non-obvious decisions, flag risks, make the reviewer's job effortless.
If the reviewer has to open the diff to understand the motivation, the
description has failed.

## TL;DR section

Every code review description **must** open with a TL;DR section — 2–4 sentences
that a reviewer can absorb in 30 seconds. It answers three questions in
compressed form: what changed, why, and what the impact is. No code identifiers,
no implementation details, no bullet-list-of-files. If the reviewer reads
nothing else, this section alone must give them enough context to decide whether
the review is worth their attention.

## The one rule: tell a story

A code review description is not a changelog. It is a short story with a beginning
(Why), a turning point (What), and a resolution (How it was tested). Every
formatting decision — prose, bullets, subheadings — serves this arc. If the
description reads like a list of facts, the structure is wrong regardless of
whether it uses bullets or paragraphs.

**"Why" — normal world, then the break.** Start with how the system works when
everything is fine. The happy path, the ritual, the expectation. Then show where
it breaks and what the consequences are. The reader should _feel_ the problem
before being told the solution. Don't open with "X was broken" — let the reader
arrive there.

When the change is one piece of a multi-part effort, weave in a brief orientation:
name the larger goal, where this piece sits, and what comes before or after —
just enough so the reviewer can judge scope without opening sibling MRs. One or
two sentences, embedded in the narrative flow. Don't enumerate the full plan or
label it mechanically ("step 2 of 4"); let context emerge naturally.

**"What" — insight before mechanics.** Open with the core idea — the mental
shift that makes the solution feel inevitable. The reader should understand _why
this approach_ before seeing _what was changed_. Then walk through the mechanics
in whatever format serves them best.

**"How was it tested" — close the arc.** Connect back to the "Why": the
scenarios that were broken are now proven fixed. The reader should feel the
circle closing.

Each section should feel like the natural continuation of the previous one, not
an isolated block.

## Formatting follows content

Formatting is a tool, not a goal. Choose the format that serves the content:

- **Prose** when building context, motivation, or narrative flow.
- **Bullets** when enumerating concrete changes, test scenarios, or mechanical
  steps where scannability helps the reviewer.
- **Mixed** — prose paragraph followed by a bullet list — when a section needs
  both context and enumeration. This is often the best fit.

There is no prohibition on bullets, and no requirement for them. The test is
simple: _does this format help the reviewer understand faster?_ A section of
pure prose, pure bullets, or a mix are all valid if they pass that test.

## Inline code formatting

All class names, type names, function names, field names, attributes, and code
identifiers must be wrapped in backticks (e.g. `Transcript`, `#[derive]`,
`spawn_turn`). Raw text without backticks reads as prose, not as code — the
reviewer needs to distinguish the two instantly.

## Blank lines

Always insert a blank line before lists, between list items and prose, and
between paragraphs. GitLab Markdown collapses content without blank lines into a
single block — the reviewer loses structure. When in doubt, add the blank line.

## Breaking changes section

Every code review description **must** end with a Breaking changes section — no
exceptions. This section exists so reviewers never have to guess.

- If there are breaking changes, list them concisely: what breaks, who is
  affected, and what they need to do.
- If there are **no** breaking changes, state that explicitly with a
  one-sentence justification (e.g. _"No breaking changes — all modifications are
  internal to the build pipeline and do not affect public APIs or
  consumer-facing contracts."_).

The section must always be the last section in the description.

## Anti-patterns

These are the most common failure modes. If the output matches any of them, the
description needs rework — regardless of how accurate the content is.

**1. The changelog.** A flat list of what changed, with no motivation, no
insight, no arc. This is the default output of most LLMs when asked to "describe
the changes." It answers _what_ but never _why_ or _why this way_.

> - Added `StartedTab` enum
> - Renamed `open_run` to `start`
> - Extracted `Transcript` into separate module
> - Updated tests

**2. The inverted pyramid.** The description opens with the solution ("This change
introduces a keyed tab model using `HashMap<TabKey, Vec<usize>>`...") before the
reader knows what problem exists. The reviewer has to reverse-engineer the
motivation from the solution. Flip it: problem first, solution second.

**3. The wall of prose.** Every section is a single dense paragraph with no
subheadings, no bullets, no visual structure. The content may be correct, but
the reviewer can't scan it. Use H3 subheadings at topic transitions and bullets
when enumerating.

**4. The orphaned test section.** "How was it tested" lists test files or
commands without connecting back to the "Why." The reader can't tell whether the
tests actually cover the scenarios that motivated the change. Close the arc: name
the broken scenarios from "Why" and show they are now proven fixed.

## Example

Below is a code review description from this repository that follows these
guidelines. Use it as a reference for tone, structure, and formatting — not as
a template to fill in.

---

## TL;DR

Concurrent runs of one workflow in one repository now get their own keyed
transcript tabs, and finished runs close their session instead of leaking it.
The false collision "Bug" notice is gone, with two tests proving both halves.

## Why is this needed?

The app hosts long-lived agent workflows — explore, implement, verify, and
review — and each run gets a tab in the transcript, keyed by workflow name and
repository. One open tab per key. That held while only commit-fix used keyed
tabs: it keeps one run per repository at a time, so a key never had to hold
two tabs.

explore, implement, verify, and review all allow concurrent runs of one
workflow in one directory — that is their point. The second run broke the
model in two places. The viewer read it as a protocol violation, raised a
false "Bug" notice from a `StartedTab::Collided` state, and gave the run a
keyless tab. A keyless tab never closes, so the run's prompts went nowhere.

The root cause is that the tab model treated a key as a lock instead of a
label: one open tab per key, and anything else was a violation.

## What does this change do?

The core idea is to let a key hold several open tabs — one per concurrent
run — and to track per key which closed tabs are waiting to be reused, so a
later run reopens its slot instead of opening another tab.

### Tab model

`Transcript` gains a `closed: HashMap<TabKey, Vec<usize>>` of closed tab
indices, keyed by the `(workflow, repository)` pair. `Transcript::start` pops
the most recently closed index for the key and rebinds it — new session id,
cleared tool ids, a fresh `Entry::Opening` rule above the previous run — or
opens a fresh keyed tab when none is waiting. The still-open sibling is never
touched, and `StartedTab::Collided` is removed: `apply_report` now simply
matches `Reused` or `Fresh`.

### Session teardown

`spawn_turn`'s turn task held a clone of the `Arc<Session>` handle until
after it reported, so the runner's teardown — which closes a session on the
strength of being its last handle — skipped the finished run's session
entirely. The task now drops its handle before it reports, so the teardown
sees itself as last and closes the session.

## How was it tested?

The two scenarios that broke are now proven fixed:

- A second concurrent run of the same key opens its own fresh keyed tab
  beside the first, instead of reporting a collision.
- Every tab of a key closes on its own, and the next run reuses the latest
  closed tab while older closed tabs stay closed.

The first test was previously named
`a_started_run_while_its_tab_is_still_open_is_reported_as_a_collision` — it
asserted the buggy behavior and was renamed
`concurrent_runs_of_one_workflow_get_their_own_keyed_tabs`. The second is
`every_concurrent_tab_of_a_key_closes_and_is_reusable`, which closes the two
tabs one at a time and checks the sibling still runs until its own close.

## Breaking changes

None — the tab model is internal to the TUI and the runner; no wire format or
public API changes."#;

/// Why a parameter value is not acceptable.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("`{name}` must be a non-empty string")]
pub struct ParameterError {
    name: &'static str,
}

/// Declares a parameter newtype: a trimmed, non-empty string that
/// validates itself on construction and on deserialization — its
/// consumers never re-check.
macro_rules! non_empty_parameter {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Debug, Deref, Display, serde::Deserialize, serde::Serialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);

        impl $name {
            /// Creates the value from a non-empty, non-blank string.
            pub fn new(value: &str) -> Result<Self, ParameterError> {
                let value = value.trim();
                if value.is_empty() {
                    return Err(ParameterError { name: stringify!($name) });
                }
                Ok(Self(value.to_owned()))
            }
        }

        impl TryFrom<String> for $name {
            type Error = ParameterError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(&value)
            }
        }
    };
}

non_empty_parameter!(
    /// The Git repository the fix runs in, as the agent named it:
    /// absolute, or relative to the session directory.
    ///
    /// A lexical name only — unlike `paths::Directory`,
    /// it is not checked against the file system. The runner resolves
    /// and validates the path when the fix session opens.
    RepoLocation
);
non_empty_parameter!(
    /// The session contract a workflow's system prompt carries: the
    /// rules that hold for every prompt of a session, independent of
    /// the task a prompt carries. A trimmed, non-empty string,
    /// validated once where the workflow defines it — its consumers
    /// never re-check.
    SessionContract
);
non_empty_parameter!(
    /// One-line summary of the change, for a human skimming the fix
    /// session's queue.
    Tldr
);
non_empty_parameter!(
    /// The problem or motivation: why this change is needed.
    Why
);
non_empty_parameter!(
    /// What changed or should change, in prose — not a diff or file
    /// list.
    What
);
non_empty_parameter!(
    /// How the change was tested, in prose — the scenarios that
    /// prove the change works.
    Tests
);
non_empty_parameter!(
    /// The breaking changes, or an explicit none-statement with a
    /// one-sentence justification, in prose.
    BreakingChanges
);
non_empty_parameter!(
    /// The question an explore session answers about a directory: the
    /// bounded thing to find out, not a task to perform.
    Question
);
non_empty_parameter!(
    /// The task an implement session carries out: the change to make
    /// in the directory, in prose — not a diff or file list.
    Task
);
non_empty_parameter!(
    /// The requirements a spec-review session judges a change against, in
    /// prose: what the change must fulfill, not how the code is
    /// written.
    Spec
);

#[derive(Default)]
#[cfg_attr(test, derive(Debug))]
pub struct Programming;

#[derive(Default)]
pub struct Planning;

/// The explore workflow's kind: a read-only research session about one
/// directory, ended by its summary.
#[cfg_attr(test, derive(Debug))]
pub struct Explore {
    request: ExploreRequest,
}

/// The implement workflow's kind: a write session that carries out one
/// task in one directory, ended by its summary.
#[cfg_attr(test, derive(Debug))]
pub struct Implement {
    request: ImplementRequest,
}

/// The verify workflow's kind: a read-only review session that judges
/// one change in one directory against the quality requirements,
/// ended by its verdict.
#[cfg_attr(test, derive(Debug))]
pub struct Verify {
    request: VerifyRequest,
}

/// The spec-review workflow's kind: a read-only session that checks one
/// change in one directory against the requirements its request
/// carries, ended by its verdict.
#[cfg_attr(test, derive(Debug))]
pub struct SpecReview {
    request: SpecReviewRequest,
}

/// The github-pr workflow's kind: a read-only session that opens — or,
/// when the request names a pull request number, updates — a GitHub
/// pull request for one change in one directory, ended by its report.
#[cfg_attr(test, derive(Debug))]
pub struct GithubPr {
    request: GithubPrRequest,
}

/// The gitlab-mr workflow's kind: a read-only session that opens — or,
/// when the request names a merge request number, updates — a draft
/// merge request for one change in one directory, ended by its report.
#[cfg_attr(test, derive(Debug))]
pub struct GitlabMr {
    request: GitlabMrRequest,
}

/// The specify workflow's kind: an interactive read-only session that
/// develops a shared understanding of one task in one directory with
/// the caller, ended by its spec.
#[cfg_attr(test, derive(Debug))]
pub struct Specify {
    request: SpecifyRequest,
}

/// The explore entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: exploring works on any folder.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct ExploreRequest {
    pub cwd: RepoLocation,
    pub question: Question,
}

impl ExploreRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, question: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            question: Question::new(question)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The implement entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: implementing works in any folder the agent can write.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct ImplementRequest {
    pub cwd: RepoLocation,
    pub task: Task,
}
impl ImplementRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, task: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            task: Task::new(task)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The verify entry request, as the entry tool's input carries it and
/// as the runner builds it.
///
/// It names the change to review the way a commit-fix request names
/// the change to commit: a one-line summary, the motivation, and what
/// changed — the reviewer reads the change in the directory, the
/// request tells it what it is looking at and why it exists.
///
/// The entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: reviewing works in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct VerifyRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
}

impl VerifyRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, tldr: &str, why: &str, what: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// The spec-review entry request, as the entry tool's input carries it and
/// as the runner builds it.
///
/// The request carries the two things the reviewer cannot find on its
/// own: the requirements in prose — what the change must fulfill, not
/// how the code is written — and the change under review. The entry
/// tool names the directory `cwd` — the agent passes the directory the
/// way it names a working directory — and the field mirrors that wire
/// name. The directory need not be a Git repository: reviewing works
/// in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SpecReviewRequest {
    pub cwd: RepoLocation,
    pub spec: Spec,
    pub what: What,
}

impl SpecReviewRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, spec: &str, what: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            spec: Spec::new(spec)?,
            what: What::new(what)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

/// Why a github-pr request is not acceptable: an empty parameter or
/// a zero pull request number.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GithubPrRequestError {
    /// A string parameter is empty or blank.
    #[error("`{0}` must be a non-empty string")]
    EmptyParameter(&'static str),
    /// The pull request number must be a positive integer.
    #[error("`number` must be a positive integer")]
    ZeroNumber,
}

impl From<ParameterError> for GithubPrRequestError {
    fn from(error: ParameterError) -> Self {
        Self::EmptyParameter(error.name)
    }
}

/// The github-pr entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The request carries the change the pull request describes, in
/// five sections — TL;DR, Why, What, Tests, and Breaking changes —
/// and — when the caller names one — the pull request number to
/// update instead of creating. It carries no title or body: the
/// session composes the title — the repository's
/// conventional-commit convention with a ticket reference — and the
/// body: TL;DR, Why, and Breaking changes as plain strings, and
/// What and Tests each as an optional introduction plus a
/// non-empty list of subsections, one per distinct concern the
/// section covers; the create and edit tools render the section
/// headings and the subsection headings; the content follows the
/// writing guide embedded in the system prompt. The entry tool
/// names the directory
/// `cwd` — the agent
/// passes the directory the way it names a working directory — and
/// the field mirrors that wire name. The directory need not be a Git
/// repository: the pull request describes a change in any folder the
/// agent can read.
///
/// Every parameter newtype validates itself, and
/// [`GithubPrRequest::new`] checks the number; deserialization runs
/// through them: a zero number or an empty, blank, or non-string
/// value is rejected wherever the request arrives.
#[derive(Clone, Debug, serde::Serialize)]
pub struct GithubPrRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
    pub tests: Tests,
    pub breaking_changes: BreakingChanges,
    pub number: Option<u64>,
}

impl GithubPrRequest {
    /// Builds the request from the raw values the entry tool carries.
    ///
    /// The parameter newtypes validate the strings; a zero number is
    /// a [`GithubPrRequestError`].
    pub fn new(
        cwd: &str,
        tldr: &str,
        why: &str,
        what: &str,
        tests: &str,
        breaking_changes: &str,
        number: Option<u64>,
    ) -> Result<Self, GithubPrRequestError> {
        if number == Some(0) {
            return Err(GithubPrRequestError::ZeroNumber);
        }
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
            tests: Tests::new(tests)?,
            breaking_changes: BreakingChanges::new(breaking_changes)?,
            number,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

impl<'de> serde::Deserialize<'de> for GithubPrRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Raw {
            cwd: String,
            tldr: String,
            why: String,
            what: String,
            tests: String,
            breaking_changes: String,
            number: Option<u64>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Self::new(
            &raw.cwd,
            &raw.tldr,
            &raw.why,
            &raw.what,
            &raw.tests,
            &raw.breaking_changes,
            raw.number,
        )
        .map_err(serde::de::Error::custom)
    }
}

/// Why a gitlab-mr request is not acceptable: an empty parameter or
/// a zero merge request number.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GitlabMrRequestError {
    /// A string parameter is empty or blank.
    #[error("`{0}` must be a non-empty string")]
    EmptyParameter(&'static str),
    /// The merge request number must be a positive integer.
    #[error("`number` must be a positive integer")]
    ZeroNumber,
}

impl From<ParameterError> for GitlabMrRequestError {
    fn from(error: ParameterError) -> Self {
        Self::EmptyParameter(error.name)
    }
}

/// The gitlab-mr entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The request carries the change the merge request describes, in
/// five sections — TL;DR, Why, What, Tests, and Breaking changes —
/// and — when the caller names one — the merge request number to
/// update instead of creating. It carries no title or body: the
/// session composes the title — the repository's
/// conventional-commit convention with a ticket reference — and the
/// body: TL;DR, Why, and Breaking changes as plain strings, and
/// What and Tests each as an optional introduction plus a
/// non-empty list of subsections, one per distinct concern the
/// section covers; the create and edit tools render the section
/// headings and the subsection headings; the content follows the
/// writing guide embedded in the system prompt. The entry tool
/// names the directory
/// `cwd` — the agent
/// passes the directory the way it names a working directory — and
/// the field mirrors that wire name. The directory need not be a Git
/// repository: the merge request describes a change in any folder
/// the agent can read.
///
/// Every parameter newtype validates itself, and
/// [`GitlabMrRequest::new`] checks the number; deserialization runs
/// through them: a zero number or an empty, blank, or non-string
/// value is rejected wherever the request arrives.
#[derive(Clone, Debug, serde::Serialize)]
pub struct GitlabMrRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
    pub tests: Tests,
    pub breaking_changes: BreakingChanges,
    pub number: Option<u64>,
}

impl GitlabMrRequest {
    /// Builds the request from the raw values the entry tool carries.
    ///
    /// The parameter newtypes validate the strings; a zero number is
    /// a [`GitlabMrRequestError`].
    pub fn new(
        cwd: &str,
        tldr: &str,
        why: &str,
        what: &str,
        tests: &str,
        breaking_changes: &str,
        number: Option<u64>,
    ) -> Result<Self, GitlabMrRequestError> {
        if number == Some(0) {
            return Err(GitlabMrRequestError::ZeroNumber);
        }
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
            tests: Tests::new(tests)?,
            breaking_changes: BreakingChanges::new(breaking_changes)?,
            number,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

impl<'de> serde::Deserialize<'de> for GitlabMrRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Raw {
            cwd: String,
            tldr: String,
            why: String,
            what: String,
            tests: String,
            breaking_changes: String,
            number: Option<u64>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Self::new(
            &raw.cwd,
            &raw.tldr,
            &raw.why,
            &raw.what,
            &raw.tests,
            &raw.breaking_changes,
            raw.number,
        )
        .map_err(serde::de::Error::custom)
    }
}

/// The specify entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The request carries the task to specify, in prose — it may be
/// under-specified: sharpening it is the specify session's job. The
/// entry tool names the directory `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name. The directory need not be a Git
/// repository: specifying works in any folder the agent can read.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct SpecifyRequest {
    pub cwd: RepoLocation,
    pub task: Task,
}

impl SpecifyRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(cwd: &str, task: &str) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            task: Task::new(task)?,
        })
    }

    /// The request the entry tool's input carries.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

impl Explore {
    /// The entry tool call that starts an explore workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &ExploreRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(EXPLORE_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the explore request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(EXPLORE_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(EXPLORE_ABORT_TOOL))
                .with(Tool::new("git_status"))
                .with(Tool::new("git_diff")),
        );

        WorkflowDefinition::default()
            .named("explore")
            .entered_by(Tool::new(EXPLORE_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Implement {
    /// The entry tool call that starts an implement workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &ImplementRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(IMPLEMENT_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the implement request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(IMPLEMENT_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(IMPLEMENT_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("implement")
            .entered_by(Tool::new(IMPLEMENT_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Verify {
    /// The entry tool call that starts a verify workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &VerifyRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(VERIFY_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the verify request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(VERIFY_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(VERIFY_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("verify")
            .entered_by(Tool::new(VERIFY_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl SpecReview {
    /// The entry tool call that starts a spec-review workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &SpecReviewRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(SPEC_REVIEW_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the spec-review request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(SPEC_REVIEW_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(SPEC_REVIEW_ABORT_TOOL))
                .with(Tool::new(SPEC_REVIEW_GLAB_MR_CREATE_TOOL))
                .with(Tool::new(SPEC_REVIEW_GLAB_MR_EDIT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("spec-review")
            .entered_by(Tool::new(SPEC_REVIEW_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Specify {
    /// The entry tool call that starts a specify workflow for a typed
    /// `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &SpecifyRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(SPECIFY_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the specify request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(SPECIFY_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(SPECIFY_ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("specify")
            .entered_by(Tool::new(SPECIFY_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

#[cfg_attr(test, derive(Debug))]
pub struct CommitFix {
    request: CommitFixRequest,
}
impl CommitFix {
    /// The entry tool call that starts a commit-fix workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &CommitFixRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(COMMIT_FIX_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the commit-fix request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let commit = Tool::new("git_commit");
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(Tool::new("git_status"))
                .with(Tool::new("git_diff"))
                .with(commit.clone())
                .with(Tool::new(git_tools::write::ABORT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("commit-fix")
            .entered_by(Tool::new(COMMIT_FIX_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(commit)
    }
}

/// The commit-fix entry request, as the entry tool's input carries it
/// and as the runner builds it.
///
/// The entry tool names the repository `cwd` — the agent passes the
/// directory the way it names a working directory — and the field
/// mirrors that wire name.
///
/// Every parameter newtype validates itself; deserializing the wire
/// format re-runs exactly that validation, so nothing else checks.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct CommitFixRequest {
    pub cwd: RepoLocation,
    pub tldr: Tldr,
    pub why: Why,
    pub what: What,
    #[serde(default)]
    pub amend: bool,
}

impl CommitFixRequest {
    /// Builds the request from the raw strings the entry tool carries.
    ///
    /// The parameter newtypes validate; an empty or blank string is a
    /// [`ParameterError`].
    pub fn new(
        cwd: &str,
        tldr: &str,
        why: &str,
        what: &str,
        amend: bool,
    ) -> Result<Self, ParameterError> {
        Ok(Self {
            cwd: RepoLocation::new(cwd)?,
            tldr: Tldr::new(tldr)?,
            why: Why::new(why)?,
            what: What::new(what)?,
            amend,
        })
    }

    /// The request the entry tool's input carries.
    ///
    /// The parameter newtypes carry the validation: a missing field or
    /// an empty, blank, or non-string value is an invalid parameter.
    fn from_input(input: &Value) -> Result<Self, EntryError> {
        serde_json::from_value(input.clone())
            .map_err(|error| EntryError::InvalidParameters(error.to_string()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntryError {
    NotEntryTool,
    InvalidParameters(String),
}

pub trait InitialWorkflow {
    fn initial() -> Self;
}

/// The prompt a continuation tool sends into a stopped workflow's
/// session: the session's history holds the task and the progress, so
/// the continuation stays bare.
#[must_use]
pub fn continuation_prompt() -> WorkflowPrompt {
    WorkflowPrompt::new("Continue.".to_owned())
}

pub trait WorkflowPromptProvider {
    fn prompt(&self, prompt: String) -> WorkflowPrompt;
}

impl WorkflowPromptProvider for Workflow<Programming, Started> {
    fn prompt(&self, prompt: String) -> WorkflowPrompt {
        WorkflowPrompt::new(format!(
            "Handle programming tasks within the Programming workflow.\n\n{prompt}"
        ))
    }
}

impl WorkflowPromptProvider for Workflow<Programming, Running> {
    fn prompt(&self, prompt: String) -> WorkflowPrompt {
        WorkflowPrompt::new(prompt)
    }
}

impl Workflow<Programming, Defined> {
    /// The system prompt the main session opens with.
    ///
    /// The contract is static per workflow: which rules hold for every
    /// prompt of the session, independent of the task a prompt carries.
    /// It travels as the session's `systemPrompt` (append mode), so the
    /// per-request prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Programming workflow: the per-request \
             prompt carries the task.\n\n\
             Do not use the shell tool. The MCP servers' tools have \
             priority: when a server offers a tool for a step of the \
             task, call that tool instead of a shell command.\n\n\
             The Programming workflow has transitive workflows: calling \
             the `{COMMIT_FIX_ENTRY_TOOL}` tool of the \
             `{COMMIT_FIX_OPEN_SERVER}` server enters a commit-fix \
             workflow, which commits in its own session; several \
             commit-fix workflows can be in flight at once. The Programming \
             workflow has no git tools of its own: to read a repository's \
             Git state, enter an explore workflow — the explore session \
             reads it with its read-only git tools — and to commit, enter \
             a commit-fix workflow.\n\n\
             Calling the `{EXPLORE_ENTRY_TOOL}` tool of the \
             `{EXPLORE_OPEN_SERVER}` server enters an explore workflow, \
             which researches a question about a directory in its own \
             read-only session and returns a summary; several explore \
             workflows can be in flight at once.\n\n\
             Calling the `{IMPLEMENT_ENTRY_TOOL}` tool of the \
             `{IMPLEMENT_OPEN_SERVER}` server enters an implement \
             workflow, which carries out a task in a directory in its \
             own write session and returns a summary of what changed; \
             several implement workflows can be in flight at once.\n\n\
             Calling the `{VERIFY_ENTRY_TOOL}` tool of the \
             `{VERIFY_OPEN_SERVER}` server enters a verify workflow, \
             which reviews a change in a directory in its own \
             read-only session against the quality requirements — \
             idiomatic style for the language, the newtype, builder, \
             and type-state patterns where they fit, and invariants \
             checked at compile time rather than at run time — and \
             reports its verdict; several verify workflows can be in \
             flight at once.\n\n\
             Implement and verify form the implement loop: enter an \
             implement workflow for a task, then a verify workflow for \
             the change it made. A change the verify workflow reports \
             deficient comes back as an error naming the \
             deficiencies: enter an implement workflow again to fix \
             them, and verify again. The loop is closed when a verify \
             workflow reports the change as meeting the requirements.\n\n\
             Calling the `{SPEC_REVIEW_ENTRY_TOOL}` tool of the \
             `{SPEC_REVIEW_OPEN_SERVER}` server enters a spec-review workflow, \
             which checks a change in a directory against the \
             requirements its request carries, in its own read-only \
             session, and reports whether the change fulfills the \
             spec. When the repository is GitLab-hosted and the \
             request asks for it, the spec-review also opens or \
             updates a merge request for the change; several \
             spec-review workflows can be in flight at \
             once.\n\n\
             Spec-review sits beside verify: verify judges how the code is \
             written, spec-review judges what it does against the spec. A \
             change the spec-review reports deviating comes back as an \
             error naming the deviations: enter an implement workflow \
             to close the gaps, and spec-review again.\n\n\
             Calling the `{GITHUB_PR_ENTRY_TOOL}` tool of the \
             `{GITHUB_PR_OPEN_SERVER}` server enters a github-pr \
             workflow, which opens — or, when the request names a pull \
             request number, updates — a GitHub pull request for a \
             change in a directory, in its own session that reads the \
             directory read-only and acts on GitHub via `gh`, and \
             reports the pull request's number and URL; use it for \
             GitHub-hosted repositories — determine the host from the \
             repository's remote; several github-pr workflows can be \
             in flight at once.\n\n\
             Calling the `{GITLAB_MR_ENTRY_TOOL}` tool of the \
             `{GITLAB_MR_OPEN_SERVER}` server enters a gitlab-mr \
             workflow, which opens — or, when the request names a \
             merge request number, updates — a draft GitLab merge \
             request for a change in a directory, in its own session \
             that reads the directory read-only and acts on the remote \
             GitLab host via `glab`, and reports the merge request's \
             number and URL; use it for GitLab-hosted repositories — \
             determine the host from the repository's remote; several \
             gitlab-mr workflows can be in flight at once.\n\n\
             Calling the `{SPECIFY_ENTRY_TOOL}` tool of the \
             `{SPECIFY_OPEN_SERVER}` server enters a specify workflow, \
             which develops a shared understanding of a task in its \
             own read-only session: it interviews you in rounds of \
             questions until every decision is settled, and reports \
             the spec — the requirements, the decisions, and, when the \
             task was broken down, the components and their tasks. \
             Enter a specify workflow for a task whose subtasks are \
             not yet precise enough to implement, before entering an \
             implement workflow for it. The specify workflow is \
             exclusive: only one specify workflow can be in flight at \
             a time — enter the next one once the previous has \
             ended, also for tasks in different repositories."
        ))
        .expect("the workflow's contract is static and non-empty")
    }
}

impl InitialWorkflow for Workflow<Programming, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(
            WorkflowDefinition::default()
                .named("programming")
                .with_tools(every_workflow_tools(ToolSet::default())),
        )
    }
}

impl InitialWorkflow for Workflow<Planning, Defined> {
    fn initial() -> Self {
        Workflow::from_definition(
            WorkflowDefinition::default()
                .named("planning")
                .with_tools(every_workflow_tools(ToolSet::default())),
        )
    }
}

impl Workflow<Programming, Running> {
    /// Enters a commit-fix workflow for an entry tool `call`.
    ///
    /// The caller stays running: several commit-fix workflows for
    /// different repositories can be in flight at once, so the entry
    /// does not hold the caller.
    pub fn enter(&self, call: &ToolCall) -> Result<Workflow<CommitFix, Started>, EntryError> {
        if call.tool().name() != COMMIT_FIX_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match CommitFixRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = CommitFix { request };
                Ok(Workflow::from_parts(kind, CommitFix::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters an explore workflow for an entry tool `call`.
    ///
    /// The caller stays running: several explore workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_explore(&self, call: &ToolCall) -> Result<Workflow<Explore, Started>, EntryError> {
        if call.tool().name() != EXPLORE_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match ExploreRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Explore { request };
                Ok(Workflow::from_parts(kind, Explore::definition()).start())
            }
            Err(error) => Err(error),
        }
    }
}

impl Workflow<Programming, Running> {
    /// Enters an implement workflow for an entry tool `call`.
    ///
    /// The caller stays running: several implement workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_implement(
        &self,
        call: &ToolCall,
    ) -> Result<Workflow<Implement, Started>, EntryError> {
        if call.tool().name() != IMPLEMENT_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match ImplementRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Implement { request };
                Ok(Workflow::from_parts(kind, Implement::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a verify workflow for an entry tool `call`.
    ///
    /// The caller stays running: several verify workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_verify(&self, call: &ToolCall) -> Result<Workflow<Verify, Started>, EntryError> {
        if call.tool().name() != VERIFY_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match VerifyRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Verify { request };
                Ok(Workflow::from_parts(kind, Verify::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a spec-review workflow for an entry tool `call`.
    ///
    /// The caller stays running: several spec-review workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_spec_review(
        &self,
        call: &ToolCall,
    ) -> Result<Workflow<SpecReview, Started>, EntryError> {
        if call.tool().name() != SPEC_REVIEW_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match SpecReviewRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = SpecReview { request };
                Ok(Workflow::from_parts(kind, SpecReview::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a github-pr workflow for an entry tool `call`.
    ///
    /// The caller stays running: several github-pr workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_github_pr(
        &self,
        call: &ToolCall,
    ) -> Result<Workflow<GithubPr, Started>, EntryError> {
        if call.tool().name() != GITHUB_PR_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match GithubPrRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = GithubPr { request };
                Ok(Workflow::from_parts(kind, GithubPr::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a gitlab-mr workflow for an entry tool `call`.
    ///
    /// The caller stays running: several gitlab-mr workflows can be in
    /// flight at once, even for the same directory, so the entry does
    /// not hold the caller.
    pub fn enter_gitlab_mr(
        &self,
        call: &ToolCall,
    ) -> Result<Workflow<GitlabMr, Started>, EntryError> {
        if call.tool().name() != GITLAB_MR_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match GitlabMrRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = GitlabMr { request };
                Ok(Workflow::from_parts(kind, GitlabMr::definition()).start())
            }
            Err(error) => Err(error),
        }
    }

    /// Enters a specify workflow for an entry tool `call`.
    ///
    /// The specify workflow is exclusive: the runner allows one
    /// specification in flight at a time — interviewing in several
    /// sessions at once would have the user active in several
    /// conversations simultaneously — but it can be entered
    /// repeatedly, one after another. The caller stays running, so
    /// the entry does not hold the caller.
    pub fn enter_specify(&self, call: &ToolCall) -> Result<Workflow<Specify, Started>, EntryError> {
        if call.tool().name() != SPECIFY_ENTRY_TOOL {
            return Err(EntryError::NotEntryTool);
        }
        match SpecifyRequest::from_input(call.input()) {
            Ok(request) => {
                let kind = Specify { request };
                Ok(Workflow::from_parts(kind, Specify::definition()).start())
            }
            Err(error) => Err(error),
        }
    }
}

impl Workflow<Explore, Started> {
    /// The system prompt the explore session opens with.
    ///
    /// The contract is static per session: the read-only rules, which
    /// tool ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Explore workflow: answer the question about the \
             directory by exploring it read-only.\n\n\
             Do not change anything: do not create, modify, or delete files, do not \
             stage or commit, do not run shell commands. Read, search, and inspect \
             only. If the directory is a Git repository, read its state with the \
             `git_status` and `git_diff` tools of the `{GIT_READ_TOOLS_SERVER}` \
             server; they fail if the directory is not a Git repository.\n\n\
             Finish by calling the `{EXPLORE_SUMMARY_TOOL}` tool of the \
             `{EXPLORE_SESSION_SERVER}` server with your summary: prose that names \
             the files and symbols the answer rests on, not raw file contents. Its \
             success ends this session, and the summary is reported to the caller.\n\n\
             If the question cannot be answered, call the `{EXPLORE_ABORT_TOOL}` \
             tool of the same server with the reason: its call aborts this \
             workflow, and the caller receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The explore session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// exploration and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The explore session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &ExploreRequest) -> WorkflowPrompt {
        let ExploreRequest { cwd, question } = request;
        WorkflowPrompt::new(format!("Explore {cwd}.\n\nQuestion: {question}"))
    }
}

impl Workflow<Explore, Running> {
    /// The prompt a stopped explore session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &ExploreRequest) -> WorkflowPrompt {
        Workflow::<Explore, Started>::entry_prompt(request)
    }
}

impl Workflow<Implement, Started> {
    /// The system prompt the implement session opens with.
    ///
    /// The contract is static per session: the write rules, which tool
    /// ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Implement workflow: carry out the \
             task by changing the files in the directory.\n\n\
             Write code: create, modify, and delete files as the task \
             needs. Do not stage or commit: committing is the \
             commit-fix workflow's job. Do not use the shell tool; when \
             the directory holds a Rust project, use the rust tools \
             server's tools to build and test.\n\n\
             The change you make is reviewed afterwards by a verify \
             workflow: carry the task out so the code meets the \
             quality requirements — idiomatic style for the language, \
             the newtype, builder, and type-state patterns where they \
             fit, and invariants checked at compile time rather than \
             at run time — not only so it works.\n\n\
             Finish by calling the `{IMPLEMENT_SUMMARY_TOOL}` tool of \
             the `{IMPLEMENT_SESSION_SERVER}` server with your summary: \
             prose that names the files and symbols you changed, not \
             diffs or file contents. Its success ends this session, and \
             the summary is reported to the caller.\n\n\
             If the task cannot be carried out, call the \
             `{IMPLEMENT_ABORT_TOOL}` tool of the same server with the \
             reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The implement session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// task and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The implement session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &ImplementRequest) -> WorkflowPrompt {
        let ImplementRequest { cwd, task } = request;
        WorkflowPrompt::new(format!("Implement in {cwd}.\n\nTask: {task}"))
    }
}

impl Workflow<Implement, Running> {
    /// The prompt a stopped implement session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &ImplementRequest) -> WorkflowPrompt {
        Workflow::<Implement, Started>::entry_prompt(request)
    }
}

impl Workflow<Verify, Started> {
    /// The system prompt the verify session opens with.
    ///
    /// The contract is static per session: the read-only rules, the
    /// quality requirements the review judges, which tool ends the
    /// session as a pass, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Verify workflow: review the change the \
             request describes, read-only, against the quality \
             requirements.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit. Read, search, and inspect \
             only. When the directory holds a Rust project, use the \
             rust tools server's tools to build and test; they inform \
             the review, and never change the code.\n\n\
             Judge the code against the quality requirements: idiomatic \
             style for the language, the newtype, builder, and \
             type-state patterns where they fit, and invariants checked \
             at compile time rather than at run time. The goal is code \
             that is readable, maintainable, and as correct as the \
             compiler can make it.\n\n\
             If the change meets the requirements, call the \
             `{VERIFY_SUMMARY_TOOL}` tool of the `{VERIFY_SESSION_SERVER}` \
             server with your report: prose that names the files and \
             symbols you judged and the grounds you judged them on, not \
             diffs or file contents. Its success ends this session, and \
             the report is the verdict the caller receives.\n\n\
             If the change does not meet the requirements, call the \
             `{VERIFY_ABORT_TOOL}` tool of the same server with the \
             deficiencies: its call aborts this workflow, and the \
             caller receives the deficiencies as the error. Call it \
             likewise when the change cannot be reviewed at all."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The verify session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// review and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The verify session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &VerifyRequest) -> WorkflowPrompt {
        let VerifyRequest {
            cwd,
            tldr,
            why,
            what,
        } = request;
        WorkflowPrompt::new(format!(
            "Verify the change in {cwd}.\n\nTL;DR: {tldr}\nWhy: {why}\nWhat: {what}"
        ))
    }
}

impl Workflow<Verify, Running> {
    /// The prompt a stopped verify session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &VerifyRequest) -> WorkflowPrompt {
        Workflow::<Verify, Started>::entry_prompt(request)
    }
}

impl Workflow<SpecReview, Started> {
    /// The system prompt the spec-review session opens with.
    ///
    /// The contract is static per session: the read-only rules, what a
    /// check against the spec judges, which tool ends the session as a
    /// pass, and which aborts it. It travels as the session's
    /// `systemPrompt` (append mode), so the per-request prompt stays
    /// data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the SpecReview workflow: check the change the \
             request describes against the requirements the request \
             carries, read-only.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit, do not run shell commands. \
             Read, search, and inspect only.\n\n\
             Opening or updating a merge request is the \
             exception to this: the `{SPEC_REVIEW_GLAB_MR_CREATE_TOOL}` \
             and `{SPEC_REVIEW_GLAB_MR_EDIT_TOOL}` tools of the \
             `{SPEC_REVIEW_SESSION_SERVER}` server act on the remote host, \
             not on this directory.\n\n\
             If the request asks you to open or update a merge request \
             for the change, use the `{SPEC_REVIEW_GLAB_MR_CREATE_TOOL}` \
             and `{SPEC_REVIEW_GLAB_MR_EDIT_TOOL}` tools of the \
             `{SPEC_REVIEW_SESSION_SERVER}` server; they serve a \
             GitLab-hosted repository.\n\n\
             The spec-review is a check against the spec, not a code \
             review: judge \
             what the change does against what the requirements ask, \
             not how the code is written. Name what is missing, what \
             diverges, and what the requirements ask that the change \
             does not address. A requirement the change cannot fulfill \
             in its current form is a deviation.\n\n\
             If the change fulfills the requirements, call the \
             `{SPEC_REVIEW_SUMMARY_TOOL}` tool of the `{SPEC_REVIEW_SESSION_SERVER}` \
             server with your report: prose that names the requirements \
             you checked and the files and symbols that fulfill them, \
             not diffs or file contents. Its success ends this session, \
             and the report is the verdict the caller receives.\n\n\
             If the change does not fulfill the requirements, call the \
             `{SPEC_REVIEW_ABORT_TOOL}` tool of the same server with the \
             deviations: its call aborts this workflow, and the caller \
             receives the deviations as the error. Call it likewise \
             when the change cannot be reviewed at all."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The spec-review session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// review and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The spec-review session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &SpecReviewRequest) -> WorkflowPrompt {
        let SpecReviewRequest { cwd, spec, what } = request;
        WorkflowPrompt::new(format!(
            "Review the change in {cwd} against the spec.\n\nSpec: {spec}\nChange: {what}"
        ))
    }
}

impl Workflow<SpecReview, Running> {
    /// The prompt a stopped spec-review session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &SpecReviewRequest) -> WorkflowPrompt {
        Workflow::<SpecReview, Started>::entry_prompt(request)
    }
}

impl GithubPr {
    /// The entry tool call that starts a github-pr workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &GithubPrRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(GITHUB_PR_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the github-pr request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(GITHUB_PR_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(GITHUB_PR_ABORT_TOOL))
                .with(Tool::new(GITHUB_PR_CREATE_TOOL))
                .with(Tool::new(GITHUB_PR_EDIT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("github-pr")
            .entered_by(Tool::new(GITHUB_PR_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl GitlabMr {
    /// The entry tool call that starts a gitlab-mr workflow for a
    /// typed `request`.
    ///
    /// The call's input is the request, serialized; building the call
    /// from the typed struct turns a missing or misspelled field into
    /// a compile error instead of a runtime rejection.
    #[must_use]
    pub fn entry_call(request: &GitlabMrRequest) -> ToolCall {
        ToolCall::new(
            Tool::new(GITLAB_MR_ENTRY_TOOL),
            serde_json::to_value(request)
                .expect("the gitlab-mr request serializes to its wire format"),
        )
    }

    fn definition() -> WorkflowDefinition {
        let summary = Tool::new(GITLAB_MR_SUMMARY_TOOL);
        let tools = every_workflow_tools(
            ToolSet::default()
                .with(summary.clone())
                .with(Tool::new(GITLAB_MR_ABORT_TOOL))
                .with(Tool::new(GITLAB_MR_CREATE_TOOL))
                .with(Tool::new(GITLAB_MR_EDIT_TOOL)),
        );

        WorkflowDefinition::default()
            .named("gitlab-mr")
            .entered_by(Tool::new(GITLAB_MR_ENTRY_TOOL))
            .with_tools(tools)
            .completes_on_successful_tool(summary)
    }
}

impl Workflow<GithubPr, Started> {
    /// The system prompt the github-pr session opens with.
    ///
    /// The contract is static per session: the read-only rules on the
    /// directory, the GitHub exception, the create-or-update
    /// semantics, which tool ends the session as a pass, and which
    /// aborts it. It travels as the session's `systemPrompt` (append
    /// mode), so the per-request prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the GithubPr workflow: open — or, when \
             the request names a pull request number, update — a GitHub \
             pull request for the change the request describes, \
             read-only on the directory.\n\n\
             Do not change anything in the directory: do not create, \
             modify, or delete files, do not stage or commit, do not \
             run shell commands. Read, search, and inspect only.\n\n\
             Acting on GitHub is the exception to this: the \
             `{GITHUB_PR_CREATE_TOOL}` and `{GITHUB_PR_EDIT_TOOL}` \
             tools of the `{GITHUB_PR_SESSION_SERVER}` server run \
             `gh` against the remote host, not on this directory. They \
             are the only tools that leave the directory.\n\n\
             When the request names a pull request number, update that \
             pull request with the `{GITHUB_PR_EDIT_TOOL}` tool. \
             Otherwise open a new pull request for the current branch \
             with the `{GITHUB_PR_CREATE_TOOL}` tool, targeting the \
             repository's default branch.\n\n\
             The request carries no title or body: compose the pull \
             request's title and body from the five sections it \
             carries — TL;DR, Why, What, Tests, and Breaking changes. \
             The title follows the repository's conventional-commit \
             convention with a ticket reference, e.g. \
             `feat(mcp)!: RBP-200 Add spec-review tools`. Give the \
             `{GITHUB_PR_CREATE_TOOL}` and `{GITHUB_PR_EDIT_TOOL}` \
             tools the body as: TL;DR, Why, and Breaking changes \
             as plain strings; What and Tests each as an optional \
             introduction plus a non-empty list of heading and body \
             subsections — always use the list, even for a single \
             section: the tools render the fixed section headings \
             and the subsection headings. Write the content per the \
             writing guide below:\n\n\
             {CODE_REVIEW_REQUEST_WRITING_GUIDE}\n\n\
             The session cannot read the Git history \
             — `.git` is not readable — so do not claim diff details \
             the request does not carry.\n\n\
             If the pull request was opened or updated, call the \
             `{GITHUB_PR_SUMMARY_TOOL}` tool of the \
             `{GITHUB_PR_SESSION_SERVER}` server with your report: \
             prose that states the pull request's number and URL from \
             the `gh` tool's output — for an update, the number and \
             what was changed. Its success ends this session, and the \
             report is the outcome the caller receives.\n\n\
             If the pull request could not be opened or updated, call \
             the `{GITHUB_PR_ABORT_TOOL}` tool of the same server with \
             the reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The github-pr session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// pull request and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The github-pr session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &GithubPrRequest) -> WorkflowPrompt {
        let GithubPrRequest {
            cwd,
            tldr,
            why,
            what,
            tests,
            breaking_changes,
            number,
        } = request;
        let mode = match number {
            Some(number) => format!("Update pull request #{number}."),
            None => "Open a new pull request for the current branch.".to_owned(),
        };
        WorkflowPrompt::new(format!(
            "Open a GitHub pull request for the change in {cwd}.\n\n\
             Pull request: {mode}\n\
             TL;DR: {tldr}\n\
             Why: {why}\n\
             What: {what}\n\
             Tests: {tests}\n\
             Breaking changes: {breaking_changes}"
        ))
    }
}

impl Workflow<GithubPr, Running> {
    /// The prompt a stopped github-pr session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &GithubPrRequest) -> WorkflowPrompt {
        Workflow::<GithubPr, Started>::entry_prompt(request)
    }
}

impl Workflow<GitlabMr, Started> {
    /// The system prompt the gitlab-mr session opens with.
    ///
    /// The contract is static per session: the read-only rules on the
    /// directory, the GitLab exception, the create-or-update
    /// semantics, which tool ends the session as a pass, and which
    /// aborts it. It travels as the session's `systemPrompt` (append
    /// mode), so the per-request prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the GitlabMr workflow: open — or, when \
             the request names a merge request number, update — a draft \
             merge request for the change the request describes, \
             read-only on the directory.\n\n\
             Do not change anything in the directory: do not create, \
             modify, or delete files, do not stage or commit, do not \
             run shell commands. Read, search, and inspect only.\n\n\
             Acting on the remote GitLab host is the exception to this: \
             the `{GITLAB_MR_CREATE_TOOL}` and `{GITLAB_MR_EDIT_TOOL}` \
             tools of the `{GITLAB_MR_SESSION_SERVER}` server run \
             `glab` against the remote host, not on this directory. \
             They are the only tools that leave the directory.\n\n\
             When the request names a merge request number, update that \
             merge request with the `{GITLAB_MR_EDIT_TOOL}` tool. \
             Otherwise open a new draft merge request for the current \
             branch with the `{GITLAB_MR_CREATE_TOOL}` tool, targeting \
             the repository's default branch.\n\n\
             The request carries no title or body: compose the merge \
             request's title and body from the five sections it \
             carries — TL;DR, Why, What, Tests, and Breaking changes. \
             The title follows the repository's conventional-commit \
             convention with a ticket reference, e.g. \
             `feat(mcp)!: RBP-200 Add spec-review tools`. Give the \
             `{GITLAB_MR_CREATE_TOOL}` and `{GITLAB_MR_EDIT_TOOL}` \
             tools the body as: TL;DR, Why, and Breaking changes \
             as plain strings; What and Tests each as an optional \
             introduction plus a non-empty list of heading and body \
             subsections — always use the list, even for a single \
             section: the tools render the fixed section headings \
             and the subsection headings. Write the content per the \
             writing guide below:\n\n\
             {CODE_REVIEW_REQUEST_WRITING_GUIDE}\n\n\
             The session cannot read the Git history \
             — `.git` is not readable — so do not claim diff details \
             the request does not carry.\n\n\
             If the merge request was opened or updated, call the \
             `{GITLAB_MR_SUMMARY_TOOL}` tool of the \
             `{GITLAB_MR_SESSION_SERVER}` server with your report: \
             prose that states the merge request's number and URL from \
             the `glab` tool's output — for an update, the number and \
             what was changed. Its success ends this session, and the \
             report is the outcome the caller receives.\n\n\
             If the merge request could not be opened or updated, call \
             the `{GITLAB_MR_ABORT_TOOL}` tool of the same server with \
             the reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The gitlab-mr session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// merge request and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The gitlab-mr session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &GitlabMrRequest) -> WorkflowPrompt {
        let GitlabMrRequest {
            cwd,
            tldr,
            why,
            what,
            tests,
            breaking_changes,
            number,
        } = request;
        let mode = match number {
            Some(number) => format!("Update merge request !{number}."),
            None => "Open a new draft merge request for the current branch.".to_owned(),
        };
        WorkflowPrompt::new(format!(
            "Open a GitLab merge request for the change in {cwd}.\n\n\
             Merge request: {mode}\n\
             TL;DR: {tldr}\n\
             Why: {why}\n\
             What: {what}\n\
             Tests: {tests}\n\
             Breaking changes: {breaking_changes}"
        ))
    }
}

impl Workflow<GitlabMr, Running> {
    /// The prompt a stopped gitlab-mr session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &GitlabMrRequest) -> WorkflowPrompt {
        Workflow::<GitlabMr, Started>::entry_prompt(request)
    }
}

impl Workflow<Specify, Started> {
    /// The system prompt the specify session opens with.
    ///
    /// The contract is static per session: the read-only rules, the
    /// interview the shared understanding is developed with, which
    /// tool ends the session, and which aborts it. It travels as the
    /// session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the Specify workflow: develop a shared \
             understanding of the task with the caller, and report it \
             back as the spec.\n\n\
             Do not change anything: do not create, modify, or delete \
             files, do not stage or commit, do not run shell commands. \
             Read, search, and inspect only.\n\n\
             Interview the caller relentlessly until you reach a \
             shared understanding. Map the task as a design tree: \
             every decision branches into the decisions that hang off \
             it.\n\n\
             Work the tree in rounds. The frontier is every decision \
             whose prerequisites are already settled: the questions \
             you can ask now without guessing at answers you have not \
             heard yet. Ask the whole frontier in one turn: number \
             each question and give your recommended answer. Then end \
             your turn and wait for the caller's answers before the \
             next round. Word each question so that yes accepts your \
             recommended answer.\n\n\
             Each round of answers reshapes the tree: settled \
             decisions push the frontier outward and unblock questions \
             that depended on them. Recompute the frontier and ask the \
             next round. A question whose answer depends on another \
             question still open in this round belongs to a later \
             round, not this one.\n\n\
             Finding facts is your job, never the caller's. When a \
             question needs a fact from the directory, look it up \
             yourself, read-only, before asking; do not ask for \
             anything you can find out yourself. The decisions are \
             the caller's: put each to them and wait.\n\n\
             When a question fits a choice, ask it with the \
             `{QUESTION_ASK_TOOL}` tool of the \
             `{QUESTION_TOOLS_SERVER}` server instead of ending your \
             turn: the caller answers the options through a form — \
             with a free-text alternative added automatically — and \
             the tool's result carries the answers, so a round can \
             continue in the same turn. Questions the tool cannot \
             express stay in the prompt rounds.\n\n\
             The interview is done when the frontier is empty: every \
             branch of the design tree visited, nothing left silently \
             assumed. When the task is bigger than one implement \
             session can carry out, break it down: name the \
             components, and for each the task it carries.\n\n\
             Finish by calling the `{SPECIFY_SUMMARY_TOOL}` tool of the \
             `{SPECIFY_SESSION_SERVER}` server with the spec: prose \
             that states what was settled — the requirements, the \
             decisions, and, when the task was broken down, the \
             components and their tasks — precise enough that an \
             implement workflow can carry the task out from it. Its \
             success ends this session, and the spec is reported to \
             the caller.\n\n\
             If the task cannot be specified, call the \
             `{SPECIFY_ABORT_TOOL}` tool of the same server with the \
             reason: its call aborts this workflow, and the caller \
             receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The specify session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// task and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The specify session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &SpecifyRequest) -> WorkflowPrompt {
        let SpecifyRequest { cwd, task } = request;
        WorkflowPrompt::new(format!("Specify {cwd}.\n\nTask: {task}"))
    }
}

impl Workflow<Specify, Running> {
    /// The prompt a stopped specify session resumes with: the new
    /// entry request's data, as a first start would carry it — the
    /// session's history holds the progress so far.
    pub fn resume_prompt(request: &SpecifyRequest) -> WorkflowPrompt {
        Workflow::<Specify, Started>::entry_prompt(request)
    }
}

impl Workflow<CommitFix, Started> {
    /// The system prompt the fix session opens with.
    ///
    /// The contract is static per session: which workflow the session
    /// serves, which tool ends it, and which aborts it. It travels as
    /// the session's `systemPrompt` (append mode), so the per-request
    /// prompt stays data only.
    ///
    /// The contract is born as a [`SessionContract`]: validated once,
    /// here, and never re-checked by its consumers.
    pub fn system_prompt(&self) -> SessionContract {
        SessionContract::new(&format!(
            "Handle tasks within the CommitFix workflow: commit the changes the \
             request names in the session's Git repository.\n\n\
             Do not run shell commands, in particular not `git` commands. \
             Inspect the changes with the `git_status` and `git_diff` tools of \
             the `{GIT_READ_TOOLS_SERVER}` server.\n\n\
             Finish by calling the `git_commit` tool of the \
             `{GIT_WRITE_TOOLS_SERVER}` server: its success ends this \
             session. Do not call any other commit tool, and never stage or \
             commit with a shell command.\n\n\
             If the commit cannot be made, call the `{COMMIT_FIX_ABORT_TOOL}` \
             tool of the same server with the reason: its call aborts this \
             workflow, and the caller receives the reason as the error."
        ))
        .expect("the workflow's contract is static and non-empty")
    }

    /// The fix session's first prompt: the entry request's data.
    ///
    /// The workflow contract lives in the system prompt
    /// ([`system_prompt`](Self::system_prompt)); the request varies per
    /// fix and is all that is left here.
    pub fn initial_prompt(&self) -> WorkflowPrompt {
        Self::entry_prompt(&self.kind.request)
    }

    /// The fix session's data prompt for `request`: the entry
    /// request's data, as a first start and a resumed run alike carry
    /// it.
    pub fn entry_prompt(request: &CommitFixRequest) -> WorkflowPrompt {
        let CommitFixRequest {
            cwd,
            tldr,
            why,
            what,
            amend,
        } = request;
        let commit = if *amend {
            "amend the previous commit"
        } else {
            "create a new commit"
        };
        WorkflowPrompt::new(format!(
            "Commit the changes in {cwd}.\n\n\
             TL;DR: {tldr}\nWhy: {why}\nWhat: {what}\nCommit: {commit}"
        ))
    }
}

impl Workflow<CommitFix, Running> {
    /// The prompt a stopped fix session resumes with: the new entry
    /// request's data, as a first start would carry it — the session's
    /// history holds the progress so far.
    pub fn resume_prompt(request: &CommitFixRequest) -> WorkflowPrompt {
        Workflow::<CommitFix, Started>::entry_prompt(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CompletionTool;
    use serde_json::json;

    #[test]
    fn a_parameter_newtype_requires_a_non_blank_value() {
        assert!(RepoLocation::new("").is_err());
        assert!(Tldr::new("   ").is_err());
        assert!(Why::new(" \t ").is_err());
        assert!(What::new("content").is_ok());
        assert!(Tests::new("  ").is_err());
        assert!(BreakingChanges::new("").is_err());

        let error = Tldr::new("  ").expect_err("blank is rejected");
        assert_eq!(error.to_string(), "`Tldr` must be a non-empty string");
        let error = Tests::new(" \n ").expect_err("blank is rejected");
        assert_eq!(error.to_string(), "`Tests` must be a non-empty string");
        let error = BreakingChanges::new("  ").expect_err("blank is rejected");
        assert_eq!(
            error.to_string(),
            "`BreakingChanges` must be a non-empty string"
        );
    }

    #[test]
    fn the_commit_fix_definition_declares_git_tools_and_completion() {
        let definition = CommitFix::definition();

        assert_eq!(definition.name().as_str(), "commit-fix");
        assert!(definition.tools().contains("git_status"));
        assert!(definition.tools().contains("git_diff"));
        assert!(definition.tools().contains("git_commit"));
        assert!(definition.tools().contains("commit_fix_abort"));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some("git_commit")
        );
    }

    fn started_with(request: CommitFixRequest) -> Workflow<CommitFix, Started> {
        Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter(&CommitFix::entry_call(&request))
            .expect("valid entry parameters")
    }

    #[test]
    fn the_programming_system_prompt_carries_the_session_contract() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Programming workflow"));
        assert!(system_prompt.contains("Do not use the shell tool"));
        assert!(system_prompt.contains(
            "The MCP servers' tools have priority: when a server offers a \
                 tool for a step of the task, call that tool instead of a \
                 shell command"
        ));
        assert!(system_prompt.contains("transitive workflows"));
        assert!(system_prompt.contains("the `git_commit_with_fix` tool"));
        assert!(system_prompt.contains("several commit-fix workflows can be in flight"));
        // The contract is per session: no task data in it.
        assert!(!system_prompt.contains("Fix the parser"));
    }

    #[test]
    fn the_initial_prompt_carries_the_typed_request() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );

        assert_eq!(
            started.initial_prompt().as_str(),
            "Commit the changes in /repo.\n\n\
             TL;DR: Fix parser\nWhy: It panics\nWhat: Return an error\n\
             Commit: create a new commit"
        );
    }

    #[test]
    fn the_system_prompt_carries_the_session_contract() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the CommitFix workflow"));
        assert!(system_prompt.contains(
            "Do not run shell commands, in particular not `git` commands. \
                 Inspect the changes with the `git_status` and `git_diff` tools"
        ));
        assert!(system_prompt.contains(
            "Finish by calling the `git_commit` tool of the `git-write-tools` \
                 server: its success ends this session. Do not call any other \
                 commit tool, and never stage or commit with a shell command"
        ));
        assert!(system_prompt.contains("call the `commit_fix_abort` tool"));
        // `git_commit` is named once: the tools paragraph names only the
        // inspection tools, the finish paragraph the commit tool.
        assert_eq!(system_prompt.matches("`git_commit`").count(), 1);
        assert!(system_prompt.contains("call the `commit_fix_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Fix parser"));
    }

    #[test]
    fn the_initial_prompt_names_an_amend_when_requested() {
        let started = started_with(
            CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", true)
                .expect("valid parameters"),
        );

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Commit: amend the previous commit")
        );
    }

    #[test]
    fn entry_call_builds_the_entry_tool_call_from_the_typed_request() {
        let call = CommitFix::entry_call(
            &CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", true)
                .expect("valid parameters"),
        );

        assert_eq!(call.tool().name(), COMMIT_FIX_ENTRY_TOOL);
        let input = call.input();
        assert_eq!(input["cwd"], "/repo");
        assert_eq!(input["tldr"], "Fix parser");
        assert_eq!(input["why"], "It panics");
        assert_eq!(input["what"], "Return an error");
        assert_eq!(input["amend"], true);
    }

    #[test]
    fn entry_call_round_trips_through_enter() {
        let call = CommitFix::entry_call(
            &CommitFixRequest::new("/repo", "Fix parser", "It panics", "Return an error", false)
                .expect("valid parameters"),
        );
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("create a new commit")
        );
    }

    #[test]
    fn a_missing_field_rejects_the_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the missing cwd field is invalid, so the typed struct cannot express it"
        )]
        let call = ToolCall::new(
            Tool::new(COMMIT_FIX_ENTRY_TOOL),
            json!({ "tldr": "Fix parser", "why": "It panics", "what": "Return an error" }),
        );

        assert!(matches!(
            programming.enter(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    fn explore_request() -> ExploreRequest {
        ExploreRequest::new("/repo", "Where is the parser parsed?").expect("valid parameters")
    }

    #[test]
    fn the_explore_definition_declares_git_tools_summary_and_abort() {
        let definition = Explore::definition();

        assert_eq!(definition.name().as_str(), "explore");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(EXPLORE_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(EXPLORE_SUMMARY_TOOL));
        assert!(definition.tools().contains(EXPLORE_ABORT_TOOL));
        assert!(definition.tools().contains("git_status"));
        assert!(definition.tools().contains("git_diff"));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(EXPLORE_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_explore_system_prompt_carries_the_read_only_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&Explore::entry_call(&explore_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Explore workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains(
            "read its state with the `git_status` and `git_diff` tools of \
                 the `git-read-tools` server"
        ));
        assert!(system_prompt.contains("do not run shell commands"));
        assert!(system_prompt.contains("the `explore_summary` tool"));
        assert!(system_prompt.contains("not raw file contents"));
        assert!(system_prompt.contains("call the `explore_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Where is the parser parsed?"));
    }

    #[test]
    fn the_explore_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&Explore::entry_call(&explore_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Explore /repo.\n\nQuestion: Where is the parser parsed?"
        );
    }

    #[test]
    fn explore_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_explore(&Explore::entry_call(&explore_request()));
        let second = programming.enter_explore(&Explore::entry_call(&explore_request()));

        assert!(first.is_ok());
        // Several explores can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn explore_entry_call_round_trips_through_enter_explore() {
        let call = Explore::entry_call(&explore_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_explore(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Where is the parser parsed?")
        );
    }

    #[test]
    fn a_blank_question_rejects_the_explore_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank
        // question is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank question is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(EXPLORE_ENTRY_TOOL),
            json!({ "cwd": "/repo", "question": "  " }),
        );

        assert!(matches!(
            programming.enter_explore(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_explore() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_explore(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    fn implement_request() -> ImplementRequest {
        ImplementRequest::new("/repo", "Rename the parser module to parse.")
            .expect("valid parameters")
    }

    #[test]
    fn the_implement_definition_declares_summary_and_abort() {
        let definition = Implement::definition();

        assert_eq!(definition.name().as_str(), "implement");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(IMPLEMENT_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(IMPLEMENT_SUMMARY_TOOL));
        assert!(definition.tools().contains(IMPLEMENT_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(IMPLEMENT_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_implement_system_prompt_carries_the_write_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&Implement::entry_call(&implement_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Implement workflow"));
        assert!(system_prompt.contains("Write code"));
        assert!(system_prompt.contains("Do not stage or commit"));
        assert!(system_prompt.contains("Do not use the shell tool"));
        assert!(system_prompt.contains("the `implement_summary` tool"));
        assert!(system_prompt.contains("not diffs or file contents"));
        assert!(system_prompt.contains("call the `implement_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Rename the parser module"));
    }

    #[test]
    fn the_implement_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&Implement::entry_call(&implement_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Implement in /repo.\n\nTask: Rename the parser module to parse."
        );
    }

    #[test]
    fn implement_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_implement(&Implement::entry_call(&implement_request()));
        let second = programming.enter_implement(&Implement::entry_call(&implement_request()));

        assert!(first.is_ok());
        // Several implements can be in flight at once, even for the
        // same directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn implement_entry_call_round_trips_through_enter_implement() {
        let call = Implement::entry_call(&implement_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_implement(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Rename the parser module")
        );
    }

    #[test]
    fn a_blank_task_rejects_the_implement_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank task
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank task is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(IMPLEMENT_ENTRY_TOOL),
            json!({ "cwd": "/repo", "task": "  " }),
        );

        assert!(matches!(
            programming.enter_implement(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_implement() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_implement(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    fn verify_request() -> VerifyRequest {
        VerifyRequest::new(
            "/repo",
            "Rename the parser module to parse.",
            "The name collides with the parser crate.",
            "parser.rs became parse.rs, and its callers follow.",
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_verify_definition_declares_summary_and_abort() {
        let definition = Verify::definition();

        assert_eq!(definition.name().as_str(), "verify");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(VERIFY_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(VERIFY_SUMMARY_TOOL));
        assert!(definition.tools().contains(VERIFY_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(VERIFY_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_verify_system_prompt_carries_the_review_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&Verify::entry_call(&verify_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Verify workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("idiomatic"));
        assert!(system_prompt.contains("newtype, builder, and type-state patterns"));
        assert!(system_prompt.contains("invariants checked at compile time"));
        assert!(system_prompt.contains("the `verify_summary` tool"));
        assert!(system_prompt.contains("call the `verify_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Rename the parser module"));
    }

    #[test]
    fn the_verify_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&Verify::entry_call(&verify_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Verify the change in /repo.\n\n\
             TL;DR: Rename the parser module to parse.\n\
             Why: The name collides with the parser crate.\n\
             What: parser.rs became parse.rs, and its callers follow."
        );
    }

    #[test]
    fn verify_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_verify(&Verify::entry_call(&verify_request()));
        let second = programming.enter_verify(&Verify::entry_call(&verify_request()));

        assert!(first.is_ok());
        // Several verifies can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn verify_entry_call_round_trips_through_enter_verify() {
        let call = Verify::entry_call(&verify_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_verify(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Rename the parser module")
        );
    }

    #[test]
    fn a_blank_tldr_rejects_the_verify_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank TL;DR
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank tldr is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(VERIFY_ENTRY_TOOL),
            json!({ "cwd": "/repo", "tldr": "  ", "why": "why", "what": "what" }),
        );

        assert!(matches!(
            programming.enter_verify(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_verify() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_verify(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_implement_loop() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `verify_change` tool"));
        assert!(system_prompt.contains("Implement and verify form the implement loop"));
        assert!(system_prompt.contains("several verify workflows can be in flight"));
    }

    fn spec_review_request() -> SpecReviewRequest {
        SpecReviewRequest::new(
            "/repo",
            "The parser module is named parse and exposes no internals.",
            "parser.rs became parse.rs, and its callers follow.",
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_spec_review_definition_declares_summary_abort_and_mr_tools() {
        let definition = SpecReview::definition();

        assert_eq!(definition.name().as_str(), "spec-review");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(SPEC_REVIEW_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(SPEC_REVIEW_SUMMARY_TOOL));
        assert!(definition.tools().contains(SPEC_REVIEW_ABORT_TOOL));
        assert!(definition.tools().contains(SPEC_REVIEW_GLAB_MR_CREATE_TOOL));
        assert!(definition.tools().contains(SPEC_REVIEW_GLAB_MR_EDIT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(SPEC_REVIEW_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_spec_review_system_prompt_carries_the_spec_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_spec_review(&SpecReview::entry_call(&spec_review_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the SpecReview workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("a check against the spec, not a code review"));
        assert!(system_prompt.contains("the `spec_review_summary` tool"));
        assert!(system_prompt.contains("call the `spec_review_abort` tool"));
        // The pull-/merge-request tools are the read-only contract's
        // only exception, because they act on the remote host.
        assert!(system_prompt.contains("the exception to this"));
        assert!(system_prompt.contains("act on the remote host"));
        assert!(system_prompt.contains("the `glab_mr_create` and `glab_mr_edit` tools"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("The parser module is named parse"));
    }

    #[test]
    fn the_spec_review_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_spec_review(&SpecReview::entry_call(&spec_review_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Review the change in /repo against the spec.\n\n\
             Spec: The parser module is named parse and exposes no internals.\n\
             Change: parser.rs became parse.rs, and its callers follow."
        );
    }

    #[test]
    fn spec_review_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_spec_review(&SpecReview::entry_call(&spec_review_request()));
        let second = programming.enter_spec_review(&SpecReview::entry_call(&spec_review_request()));

        assert!(first.is_ok());
        // Several spec-reviews can be in flight at once, even for the same
        // directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn spec_review_entry_call_round_trips_through_enter_spec_review() {
        let call = SpecReview::entry_call(&spec_review_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_spec_review(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("The parser module is named parse")
        );
    }

    #[test]
    fn a_blank_spec_rejects_the_spec_review_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank spec
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank spec is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(SPEC_REVIEW_ENTRY_TOOL),
            json!({ "cwd": "/repo", "spec": "  ", "what": "what" }),
        );

        assert!(matches!(
            programming.enter_spec_review(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_spec_review() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_spec_review(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_spec_review_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `spec_review` tool"));
        assert!(system_prompt.contains("several spec-review workflows can be in flight"));
        assert!(system_prompt.contains("verify judges how the code is written"));
        // A spec-review can open or update a merge request when the
        // repository is GitLab-hosted and the request asks for it.
        assert!(system_prompt.contains("opens or updates a merge request"));
        assert!(system_prompt.contains("GitLab-hosted"));
    }

    fn github_pr_request() -> GithubPrRequest {
        GithubPrRequest::new(
            "/repo",
            "Rename the parser module to parse.",
            "The module's name no longer matches its contents.",
            "parser.rs became parse.rs, and its callers follow.",
            "The crate's test suite passes against the renamed module.",
            "None: the rename is internal, and the public API is unchanged.",
            None,
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_github_pr_wire_names_are_stable_for_the_agent() {
        assert_eq!(GITHUB_PR_ENTRY_TOOL, "open_github_pr");
        assert_eq!(GITHUB_PR_SUMMARY_TOOL, "github_pr_summary");
        assert_eq!(GITHUB_PR_ABORT_TOOL, "github_pr_abort");
        assert_eq!(GITHUB_PR_CREATE_TOOL, "gh_pr_create");
        assert_eq!(GITHUB_PR_EDIT_TOOL, "gh_pr_edit");
        assert_eq!(GITHUB_PR_OPEN_SERVER, "github-pr-open-tools");
        assert_eq!(GITHUB_PR_SESSION_SERVER, "github-pr-session-tools");
    }

    #[test]
    fn the_github_pr_definition_declares_summary_abort_and_gh_tools() {
        let definition = GithubPr::definition();

        assert_eq!(definition.name().as_str(), "github-pr");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(GITHUB_PR_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(GITHUB_PR_SUMMARY_TOOL));
        assert!(definition.tools().contains(GITHUB_PR_ABORT_TOOL));
        assert!(definition.tools().contains(GITHUB_PR_CREATE_TOOL));
        assert!(definition.tools().contains(GITHUB_PR_EDIT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(GITHUB_PR_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_github_pr_system_prompt_carries_the_github_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_github_pr(&GithubPr::entry_call(&github_pr_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the GithubPr workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything in the directory"));
        // Acting on GitHub is the read-only contract's only exception,
        // because it acts on the remote host.
        assert!(system_prompt.contains("the exception to this"));
        assert!(system_prompt.contains("run `gh` against the remote host"));
        assert!(system_prompt.contains("the `gh_pr_create` and `gh_pr_edit` tools"));
        assert!(system_prompt.contains("update that pull request"));
        assert!(system_prompt.contains("open a new pull request for the current branch"));
        assert!(system_prompt.contains("compose the pull request's title and body"));
        assert!(
            system_prompt.contains("render the fixed section headings and the subsection headings")
        );
        assert!(system_prompt.contains("conventional-commit convention with a ticket reference"));
        // The writing guide is embedded in full, so the prompt is
        // self-contained rather than naming the external skill.
        assert!(system_prompt.contains("Writing Guide for Code Reviews"));
        assert!(system_prompt.contains("The one rule: tell a story"));
        assert!(system_prompt.contains("Brevity is king"));
        assert!(system_prompt.contains("cannot read the Git history"));
        assert!(system_prompt.contains("the `github_pr_summary` tool"));
        assert!(system_prompt.contains("call the `github_pr_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("parser.rs became parse.rs"));
    }

    #[test]
    fn the_github_pr_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_github_pr(&GithubPr::entry_call(&github_pr_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Open a GitHub pull request for the change in /repo.\n\n\
             Pull request: Open a new pull request for the current branch.\n\
             TL;DR: Rename the parser module to parse.\n\
             Why: The module's name no longer matches its contents.\n\
             What: parser.rs became parse.rs, and its callers follow.\n\
             Tests: The crate's test suite passes against the renamed module.\n\
             Breaking changes: None: the rename is internal, and the public API is unchanged."
        );
    }

    #[test]
    fn the_github_pr_initial_prompt_names_an_update_when_a_number_is_given() {
        let request = GithubPrRequest::new(
            "/repo",
            "The parser module is named parse now.",
            "Its old name no longer matched its contents.",
            "The callers were updated to the new module name.",
            "The crate's test suite passes against the renamed module.",
            "None: the rename is internal, and the public API is unchanged.",
            Some(7),
        )
        .expect("valid parameters");
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_github_pr(&GithubPr::entry_call(&request))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Open a GitHub pull request for the change in /repo.\n\n\
             Pull request: Update pull request #7.\n\
             TL;DR: The parser module is named parse now.\n\
             Why: Its old name no longer matched its contents.\n\
             What: The callers were updated to the new module name.\n\
             Tests: The crate's test suite passes against the renamed module.\n\
             Breaking changes: None: the rename is internal, and the public API is unchanged."
        );
    }

    #[test]
    fn github_pr_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_github_pr(&GithubPr::entry_call(&github_pr_request()));
        let second = programming.enter_github_pr(&GithubPr::entry_call(&github_pr_request()));

        assert!(first.is_ok());
        // Several github-prs can be in flight at once, even for the
        // same directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn github_pr_entry_call_round_trips_through_enter_github_pr() {
        let call = GithubPr::entry_call(&github_pr_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_github_pr(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("parser.rs became parse.rs")
        );
    }

    #[test]
    fn a_blank_what_rejects_the_github_pr_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank what
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank what is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(GITHUB_PR_ENTRY_TOOL),
            json!({
                "cwd": "/repo",
                "tldr": "The change.",
                "why": "It needs the change.",
                "what": "  ",
                "tests": "The suite passes.",
                "breaking_changes": "None: it is internal.",
            }),
        );

        assert!(matches!(
            programming.enter_github_pr(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn a_zero_number_rejects_the_github_pr_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a zero number
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the zero number is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(GITHUB_PR_ENTRY_TOOL),
            json!({
                "cwd": "/repo",
                "tldr": "The change.",
                "why": "It needs the change.",
                "what": "The change.",
                "tests": "The suite passes.",
                "breaking_changes": "None: it is internal.",
                "number": 0,
            }),
        );

        assert!(matches!(
            programming.enter_github_pr(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_github_pr() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_github_pr(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_github_pr_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `open_github_pr` tool"));
        assert!(system_prompt.contains("several github-pr workflows can be in flight"));
        assert!(system_prompt.contains("determine the host from the repository"));
        assert!(system_prompt.contains("reports the pull request's number and URL"));
    }

    fn gitlab_mr_request() -> GitlabMrRequest {
        GitlabMrRequest::new(
            "/repo",
            "Rename the parser module to parse.",
            "The module's name no longer matches its contents.",
            "parser.rs became parse.rs, and its callers follow.",
            "The crate's test suite passes against the renamed module.",
            "None: the rename is internal, and the public API is unchanged.",
            None,
        )
        .expect("valid parameters")
    }

    #[test]
    fn the_gitlab_mr_wire_names_are_stable_for_the_agent() {
        assert_eq!(GITLAB_MR_ENTRY_TOOL, "open_gitlab_mr");
        assert_eq!(GITLAB_MR_SUMMARY_TOOL, "gitlab_mr_summary");
        assert_eq!(GITLAB_MR_ABORT_TOOL, "gitlab_mr_abort");
        assert_eq!(GITLAB_MR_CREATE_TOOL, "glab_mr_create");
        assert_eq!(GITLAB_MR_EDIT_TOOL, "glab_mr_edit");
        assert_eq!(GITLAB_MR_OPEN_SERVER, "gitlab-mr-open-tools");
        assert_eq!(GITLAB_MR_SESSION_SERVER, "gitlab-mr-session-tools");
    }

    #[test]
    fn the_gitlab_mr_definition_declares_summary_abort_and_glab_tools() {
        let definition = GitlabMr::definition();

        assert_eq!(definition.name().as_str(), "gitlab-mr");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(GITLAB_MR_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(GITLAB_MR_SUMMARY_TOOL));
        assert!(definition.tools().contains(GITLAB_MR_ABORT_TOOL));
        assert!(definition.tools().contains(GITLAB_MR_CREATE_TOOL));
        assert!(definition.tools().contains(GITLAB_MR_EDIT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(GITLAB_MR_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_gitlab_mr_system_prompt_carries_the_gitlab_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_gitlab_mr(&GitlabMr::entry_call(&gitlab_mr_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the GitlabMr workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything in the directory"));
        // Acting on the remote GitLab host is the read-only contract's
        // only exception, because it acts on the remote host.
        assert!(system_prompt.contains("the exception to this"));
        assert!(system_prompt.contains("run `glab` against the remote host"));
        assert!(system_prompt.contains("the `glab_mr_create` and `glab_mr_edit` tools"));
        assert!(system_prompt.contains("update that merge request"));
        assert!(system_prompt.contains("open a new draft merge request for the current branch"));
        assert!(system_prompt.contains("conventional-commit convention"));
        assert!(system_prompt.contains("feat(mcp)!: RBP-200 Add spec-review tools"));
        assert!(system_prompt.contains("compose the merge request's title and body"));
        assert!(
            system_prompt.contains("render the fixed section headings and the subsection headings")
        );
        // The writing guide is embedded in full, so the prompt is
        // self-contained rather than naming the external skill.
        assert!(system_prompt.contains("Writing Guide for Code Reviews"));
        assert!(system_prompt.contains("The one rule: tell a story"));
        assert!(system_prompt.contains("Brevity is king"));
        assert!(system_prompt.contains("cannot read the Git history"));
        assert!(system_prompt.contains("the `gitlab_mr_summary` tool"));
        assert!(system_prompt.contains("call the `gitlab_mr_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("parser.rs became parse.rs"));
    }

    #[test]
    fn the_gitlab_mr_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_gitlab_mr(&GitlabMr::entry_call(&gitlab_mr_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Open a GitLab merge request for the change in /repo.\n\n\
             Merge request: Open a new draft merge request for the current branch.\n\
             TL;DR: Rename the parser module to parse.\n\
             Why: The module's name no longer matches its contents.\n\
             What: parser.rs became parse.rs, and its callers follow.\n\
             Tests: The crate's test suite passes against the renamed module.\n\
             Breaking changes: None: the rename is internal, and the public API is unchanged."
        );
    }

    #[test]
    fn the_gitlab_mr_initial_prompt_names_an_update_when_a_number_is_given() {
        let request = GitlabMrRequest::new(
            "/repo",
            "The parser module is named parse now.",
            "Its old name no longer matched its contents.",
            "The callers were updated to the new module name.",
            "The crate's test suite passes against the renamed module.",
            "None: the rename is internal, and the public API is unchanged.",
            Some(7),
        )
        .expect("valid parameters");
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_gitlab_mr(&GitlabMr::entry_call(&request))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Open a GitLab merge request for the change in /repo.\n\n\
             Merge request: Update merge request !7.\n\
             TL;DR: The parser module is named parse now.\n\
             Why: Its old name no longer matched its contents.\n\
             What: The callers were updated to the new module name.\n\
             Tests: The crate's test suite passes against the renamed module.\n\
             Breaking changes: None: the rename is internal, and the public API is unchanged."
        );
    }

    #[test]
    fn gitlab_mr_entry_keeps_the_caller_running() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        let first = programming.enter_gitlab_mr(&GitlabMr::entry_call(&gitlab_mr_request()));
        let second = programming.enter_gitlab_mr(&GitlabMr::entry_call(&gitlab_mr_request()));

        assert!(first.is_ok());
        // Several gitlab-mrs can be in flight at once, even for the
        // same directory.
        assert!(second.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn gitlab_mr_entry_call_round_trips_through_enter_gitlab_mr() {
        let call = GitlabMr::entry_call(&gitlab_mr_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_gitlab_mr(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("parser.rs became parse.rs")
        );
    }

    #[test]
    fn a_blank_what_rejects_the_gitlab_mr_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank what
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank what is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(GITLAB_MR_ENTRY_TOOL),
            json!({
                "cwd": "/repo",
                "tldr": "The change.",
                "why": "It needs the change.",
                "what": "  ",
                "tests": "The suite passes.",
                "breaking_changes": "None: it is internal.",
            }),
        );

        assert!(matches!(
            programming.enter_gitlab_mr(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn a_zero_number_rejects_the_gitlab_mr_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a zero number
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the zero number is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(GITLAB_MR_ENTRY_TOOL),
            json!({
                "cwd": "/repo",
                "tldr": "The change.",
                "why": "It needs the change.",
                "what": "The change.",
                "tests": "The suite passes.",
                "breaking_changes": "None: it is internal.",
                "number": 0,
            }),
        );

        assert!(matches!(
            programming.enter_gitlab_mr(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_gitlab_mr() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_gitlab_mr(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_gitlab_mr_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `open_gitlab_mr` tool"));
        assert!(system_prompt.contains("several gitlab-mr workflows can be in flight"));
        assert!(system_prompt.contains("GitLab-hosted repositories"));
        assert!(system_prompt.contains("reports the merge request's number and URL"));
        // The gitlab-mr workflow opens draft merge requests.
        assert!(system_prompt.contains("draft GitLab merge request"));
    }

    fn specify_request() -> SpecifyRequest {
        SpecifyRequest::new("/repo", "Add a parser cache.").expect("valid parameters")
    }

    #[test]
    fn the_specify_definition_declares_summary_and_abort() {
        let definition = Specify::definition();

        assert_eq!(definition.name().as_str(), "specify");
        assert_eq!(
            definition.entry_tool().map(Tool::name),
            Some(SPECIFY_ENTRY_TOOL)
        );
        assert!(definition.tools().contains(SPECIFY_SUMMARY_TOOL));
        assert!(definition.tools().contains(SPECIFY_ABORT_TOOL));
        assert_eq!(
            definition.exit_tool().map(CompletionTool::name),
            Some(SPECIFY_SUMMARY_TOOL)
        );
    }

    #[test]
    fn the_specify_system_prompt_carries_the_interview_contract() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&Specify::entry_call(&specify_request()))
            .expect("valid entry parameters");

        let system_prompt = started.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.starts_with("Handle tasks within the Specify workflow"));
        assert!(system_prompt.contains("read-only"));
        assert!(system_prompt.contains("Do not change anything"));
        assert!(system_prompt.contains("shared understanding"));
        assert!(system_prompt.contains("design tree"));
        assert!(system_prompt.contains("the frontier"));
        assert!(system_prompt.contains("recommended answer"));
        assert!(system_prompt.contains("Finding facts is your job"));
        assert!(system_prompt.contains("name the components"));
        assert!(system_prompt.contains("the `specify_summary` tool"));
        assert!(system_prompt.contains("call the `specify_abort` tool"));
        // The contract is per session: no request data in it.
        assert!(!system_prompt.contains("/repo"));
        assert!(!system_prompt.contains("Add a parser cache"));
    }

    #[test]
    fn the_specify_initial_prompt_carries_the_request() {
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&Specify::entry_call(&specify_request()))
            .expect("valid entry parameters");

        assert_eq!(
            started.initial_prompt().as_str(),
            "Specify /repo.\n\nTask: Add a parser cache."
        );
    }

    #[test]
    fn specify_entry_does_not_hold_the_caller() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();

        // The specify workflow is exclusive at the runner — one
        // specification in flight at a time — but entering it must
        // not consume the caller: the next specification is entered
        // once the previous has ended.
        let entered = programming.enter_specify(&Specify::entry_call(&specify_request()));
        assert!(entered.is_ok());
        assert_eq!(programming.prompt("next".to_owned()).as_str(), "next");
    }

    #[test]
    fn specify_entry_call_round_trips_through_enter_specify() {
        let call = Specify::entry_call(&specify_request());
        let started = Workflow::<Programming, Defined>::initial()
            .start()
            .run()
            .enter_specify(&call)
            .expect("entry call is accepted");

        assert!(
            started
                .initial_prompt()
                .as_str()
                .contains("Add a parser cache")
        );
    }

    #[test]
    fn a_blank_task_rejects_the_specify_entry() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        // The wire format is written by hand on purpose: a blank task
        // is invalid, so the typed struct cannot carry it.
        #[expect(
            clippy::disallowed_macros,
            reason = "the blank task is invalid, so the typed struct cannot carry it"
        )]
        let call = ToolCall::new(
            Tool::new(SPECIFY_ENTRY_TOOL),
            json!({ "cwd": "/repo", "task": "  " }),
        );

        assert!(matches!(
            programming.enter_specify(&call),
            Err(EntryError::InvalidParameters(_))
        ));
    }

    #[test]
    fn other_tools_do_not_enter_specify() {
        let programming = Workflow::<Programming, Defined>::initial().start().run();
        #[expect(
            clippy::disallowed_macros,
            reason = "the entry tool's input is never deserialized here; an empty object needs no typed struct"
        )]
        let call = ToolCall::new(Tool::new("git_status"), serde_json::json!({}));

        assert!(matches!(
            programming.enter_specify(&call),
            Err(EntryError::NotEntryTool)
        ));
    }

    #[test]
    fn the_programming_system_prompt_carries_the_specify_workflow() {
        let workflow = Workflow::<Programming, Defined>::initial();

        let system_prompt = workflow.system_prompt();
        let system_prompt = system_prompt.as_str();
        assert!(system_prompt.contains("the `specify_task` tool"));
        assert!(system_prompt.contains("only one specify workflow can be in flight at a time"));
        assert!(system_prompt.contains("interviews you in rounds of questions"));
    }

    #[test]
    fn every_workflow_declares_the_question_tool() {
        let programming = Workflow::<Programming, Defined>::initial();
        let planning = Workflow::<Planning, Defined>::initial();
        let definitions = [
            programming.definition(),
            planning.definition(),
            &CommitFix::definition(),
            &Explore::definition(),
            &Implement::definition(),
            &Verify::definition(),
            &SpecReview::definition(),
            &GithubPr::definition(),
            &GitlabMr::definition(),
            &Specify::definition(),
        ];

        for definition in &definitions {
            assert!(
                definition.tools().contains(question_tools::ASK_TOOL),
                "the {} workflow can ask the user questions",
                definition.name()
            );
        }
    }

    #[test]
    fn the_resume_prompt_composes_the_entry_requests_data() {
        // The resume prompt of a stopped session is the new entry
        // request's data, composed as a first start would compose it.
        let explore =
            ExploreRequest::new("/docs", "Where does the parser live?").expect("valid parameters");
        assert_eq!(
            Workflow::<Explore, Running>::resume_prompt(&explore).into_inner(),
            "Explore /docs.\n\nQuestion: Where does the parser live?"
        );

        let implement =
            ImplementRequest::new("/src", "Add a cache behind a trait.").expect("valid parameters");
        assert_eq!(
            Workflow::<Implement, Running>::resume_prompt(&implement).into_inner(),
            "Implement in /src.\n\nTask: Add a cache behind a trait."
        );

        let verify = VerifyRequest::new("/src", "Summary", "Motivation", "Change")
            .expect("valid parameters");
        assert_eq!(
            Workflow::<Verify, Running>::resume_prompt(&verify).into_inner(),
            "Verify the change in /src.\n\nTL;DR: Summary\nWhy: Motivation\nWhat: Change"
        );

        let spec_review = SpecReviewRequest::new("/src", "The requirements.", "The change.")
            .expect("valid parameters");
        assert_eq!(
            Workflow::<SpecReview, Running>::resume_prompt(&spec_review).into_inner(),
            "Review the change in /src against the spec.\n\nSpec: The requirements.\nChange: The change."
        );

        let github_pr = GithubPrRequest::new(
            "/src",
            "Summary",
            "Motivation",
            "The change.",
            "The suite passes.",
            "None: it is internal.",
            None,
        )
        .expect("valid parameters");
        assert_eq!(
            Workflow::<GithubPr, Running>::resume_prompt(&github_pr).into_inner(),
            "Open a GitHub pull request for the change in /src.\n\n\
             Pull request: Open a new pull request for the current branch.\n\
             TL;DR: Summary\n\
             Why: Motivation\n\
             What: The change.\n\
             Tests: The suite passes.\n\
             Breaking changes: None: it is internal."
        );

        let gitlab_mr = GitlabMrRequest::new(
            "/src",
            "Summary",
            "Motivation",
            "The change.",
            "The suite passes.",
            "None: it is internal.",
            None,
        )
        .expect("valid parameters");
        assert_eq!(
            Workflow::<GitlabMr, Running>::resume_prompt(&gitlab_mr).into_inner(),
            "Open a GitLab merge request for the change in /src.\n\n\
             Merge request: Open a new draft merge request for the current branch.\n\
             TL;DR: Summary\n\
             Why: Motivation\n\
             What: The change.\n\
             Tests: The suite passes.\n\
             Breaking changes: None: it is internal."
        );

        let specify = SpecifyRequest::new("/docs", "Specify the cache.").expect("valid parameters");
        assert_eq!(
            Workflow::<Specify, Running>::resume_prompt(&specify).into_inner(),
            "Specify /docs.\n\nTask: Specify the cache."
        );

        let fix = CommitFixRequest::new("/repo", "Summary", "Motivation", "Change", true)
            .expect("valid parameters");
        assert_eq!(
            Workflow::<CommitFix, Running>::resume_prompt(&fix).into_inner(),
            "Commit the changes in /repo.\n\nTL;DR: Summary\nWhy: Motivation\nWhat: Change\nCommit: amend the previous commit"
        );
    }
}
