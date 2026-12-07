//! app3 — a workflow-driven ACP chat client.
//!
//! The binary is the application shell and the composition root: it
//! parses the command line, starts the in-process MCP servers, connects
//! to the agent, opens a session, and hands it to the workflow runner,
//! which drives the programming workflow over the terminal UI — or
//! headless, with prompts on standard input. All ACP communication and
//! update translation live in the `kid-agentic-coding-acp` crate; the
//! workflow policy and lifecycle live in the
//! `kid-agentic-coding-workflow` crate; the transcript model and its
//! terminal presentation live in `kid-agentic-coding-tui`.
//!
//! # Usage
//!
//! ```bash
//! cargo run --bin app3 -- --command "opencode acp" "What is 2+2?"
//! ```
//!
//! Every workflow runs on its own agent process. `--command` and
//! `--model` set the default for all of them; `--command-<workflow>` and
//! `--model-<workflow>` override them per workflow, e.g.
//! `--command-commit-fix "opencode acp"` keeps the main conversation on
//! a different binary.
//!
//! Without a prompt the chat opens with an empty prompt area.

use std::cmp;
use std::env;
use std::error::Error;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use acp::{AgentCommand, AgentEvent, Client, HttpServer, McpServers, ServerUrl, SessionId};
use clap::Parser;
use clap_verbosity_flag::{InfoLevel, Verbosity};
use log_buffer::LogBuffer;
use paths::Directory;
use tokio::io::AsyncBufReadExt;
use tokio::sync::mpsc;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tui::{TurnReport, run};
use workflow::{Defined, InitialWorkflow, Programming, Workflow};

mod runner;

use runner::{QuestionTools, RunChannels, Runner, spawn_event_fanout};

#[derive(Parser)]
#[command(name = "app3")]
#[command(about = "A workflow-driven ACP chat client", long_about = None)]
struct Cli {
    /// The command used to start the agent for every workflow without
    /// its own `--command-<workflow>` override (e.g., "opencode acp").
    #[arg(short, long)]
    command: String,

    /// The agent command for the programming workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_programming: Option<String>,

    /// The agent command for the commit-fix workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_commit_fix: Option<String>,

    /// The agent command for the explore workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_explore: Option<String>,

    /// The agent command for the implement workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_implement: Option<String>,

    /// The agent command for the verify workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_verify: Option<String>,

    /// The agent command for the spec-review workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_spec_review: Option<String>,

    /// The agent command for the github-pr workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_github_pr: Option<String>,

    /// The agent command for the gitlab-mr workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_gitlab_mr: Option<String>,

    /// The agent command for the specify workflow, overriding
    /// `--command`.
    #[arg(long, value_name = "COMMAND")]
    command_specify: Option<String>,

    /// The model for every workflow without its own `--model-<workflow>`
    /// override, as the agent's model value id (e.g. "anthropic/claude-sonnet-4.5").
    #[arg(long)]
    model: Option<String>,

    /// The model for the programming workflow, overriding `--model`.
    #[arg(long)]
    model_programming: Option<String>,

    /// The model for the commit-fix workflow, overriding `--model`.
    #[arg(long)]
    model_commit_fix: Option<String>,

    /// The model for the explore workflow, overriding `--model`.
    #[arg(long)]
    model_explore: Option<String>,

    /// The model for the implement workflow, overriding `--model`.
    #[arg(long)]
    model_implement: Option<String>,

    /// The model for the verify workflow, overriding `--model`.
    #[arg(long)]
    model_verify: Option<String>,

    /// The model for the spec-review workflow, overriding `--model`.
    #[arg(long)]
    model_spec_review: Option<String>,

    /// The model for the github-pr workflow, overriding `--model`.
    #[arg(long)]
    model_github_pr: Option<String>,

    /// The model for the gitlab-mr workflow, overriding `--model`.
    #[arg(long)]
    model_gitlab_mr: Option<String>,

    /// The model for the specify workflow, overriding `--model`.
    #[arg(long)]
    model_specify: Option<String>,

    /// A session configuration option to set on every workflow without
    /// its own `--option-<workflow>` override, as `key=value` — the
    /// key is the option's id or name as the agent reports it (see
    /// `kid-agentic-coding-info models`), the value one of the values
    /// the option offers. May be repeated.
    #[arg(long = "option", value_name = "KEY=VALUE")]
    option: Vec<String>,

    /// A session configuration option for the programming workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-programming", value_name = "KEY=VALUE")]
    option_programming: Vec<String>,

    /// A session configuration option for the commit-fix workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-commit-fix", value_name = "KEY=VALUE")]
    option_commit_fix: Vec<String>,

    /// A session configuration option for the explore workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-explore", value_name = "KEY=VALUE")]
    option_explore: Vec<String>,

    /// A session configuration option for the implement workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-implement", value_name = "KEY=VALUE")]
    option_implement: Vec<String>,

    /// A session configuration option for the verify workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-verify", value_name = "KEY=VALUE")]
    option_verify: Vec<String>,

    /// A session configuration option for the spec-review workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-spec-review", value_name = "KEY=VALUE")]
    option_spec_review: Vec<String>,

    /// A session configuration option for the github-pr workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-github-pr", value_name = "KEY=VALUE")]
    option_github_pr: Vec<String>,

    /// A session configuration option for the gitlab-mr workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-gitlab-mr", value_name = "KEY=VALUE")]
    option_gitlab_mr: Vec<String>,

    /// A session configuration option for the specify workflow,
    /// overriding the global `--option` with the same key. May be
    /// repeated.
    #[arg(long = "option-specify", value_name = "KEY=VALUE")]
    option_specify: Vec<String>,

    /// Run without the terminal UI: prompts are read from standard
    /// input, one per line, and turn reports are printed to standard
    /// output.
    #[arg(long)]
    headless: bool,

    /// The initial prompt to send (the chat continues interactively).
    prompt: Option<String>,

    #[command(flatten)]
    verbosity: Verbosity<InfoLevel>,

    /// Log level for dependencies outside this crate
    #[arg(long, default_value = "warn")]
    log_baseline: LevelFilter,

    /// Additionally writes the log to PATH, appending.
    #[arg(long, value_name = "PATH")]
    log_file: Option<PathBuf>,
}

impl Cli {
    /// Resolves the agent options per workflow: the workflow-specific
    /// flags override the global `--command`, `--model` and `--option`
    /// defaults.
    fn agent_options(&self) -> Result<WorkflowAgents, String> {
        let global_options = parse_options(&self.option)?;
        let agent_command = |command: &Option<String>| -> Result<AgentCommand, String> {
            match command {
                Some(command) => AgentCommand::new(command).map_err(|error| error.to_string()),
                None => AgentCommand::new(&self.command).map_err(|error| error.to_string()),
            }
        };
        let programming_options =
            merge_options(&parse_options(&self.option_programming)?, &global_options);
        let commit_fix_options =
            merge_options(&parse_options(&self.option_commit_fix)?, &global_options);
        let explore_options = merge_options(&parse_options(&self.option_explore)?, &global_options);
        let implement_options =
            merge_options(&parse_options(&self.option_implement)?, &global_options);
        let verify_options = merge_options(&parse_options(&self.option_verify)?, &global_options);
        let spec_review_options =
            merge_options(&parse_options(&self.option_spec_review)?, &global_options);
        let github_pr_options =
            merge_options(&parse_options(&self.option_github_pr)?, &global_options);
        let gitlab_mr_options =
            merge_options(&parse_options(&self.option_gitlab_mr)?, &global_options);
        let specify_options = merge_options(&parse_options(&self.option_specify)?, &global_options);
        Ok(WorkflowAgents {
            programming: AgentOptions {
                command: agent_command(&self.command_programming)?,
                model: self
                    .model_programming
                    .clone()
                    .or_else(|| self.model.clone()),
                options: programming_options,
            },
            commit_fix: AgentOptions {
                command: agent_command(&self.command_commit_fix)?,
                model: self.model_commit_fix.clone().or_else(|| self.model.clone()),
                options: commit_fix_options,
            },
            explore: AgentOptions {
                command: agent_command(&self.command_explore)?,
                model: self.model_explore.clone().or_else(|| self.model.clone()),
                options: explore_options,
            },
            implement: AgentOptions {
                command: agent_command(&self.command_implement)?,
                model: self.model_implement.clone().or_else(|| self.model.clone()),
                options: implement_options,
            },
            verify: AgentOptions {
                command: agent_command(&self.command_verify)?,
                model: self.model_verify.clone().or_else(|| self.model.clone()),
                options: verify_options,
            },
            spec_review: AgentOptions {
                command: agent_command(&self.command_spec_review)?,
                model: self
                    .model_spec_review
                    .clone()
                    .or_else(|| self.model.clone()),
                options: spec_review_options,
            },
            github_pr: AgentOptions {
                command: agent_command(&self.command_github_pr)?,
                model: self.model_github_pr.clone().or_else(|| self.model.clone()),
                options: github_pr_options,
            },
            gitlab_mr: AgentOptions {
                command: agent_command(&self.command_gitlab_mr)?,
                model: self.model_gitlab_mr.clone().or_else(|| self.model.clone()),
                options: gitlab_mr_options,
            },
            specify: AgentOptions {
                command: agent_command(&self.command_specify)?,
                model: self.model_specify.clone().or_else(|| self.model.clone()),
                options: specify_options,
            },
        })
    }
}

/// Parses `key=value` repetitions into pairs.
fn parse_options(raw: &[String]) -> Result<Vec<(String, String)>, String> {
    raw.iter()
        .map(|entry| {
            entry
                .split_once('=')
                .map(|(key, value)| (key.trim().to_owned(), value.trim().to_owned()))
                .ok_or_else(|| format!("the session option `{entry}` is not `key=value`"))
        })
        .collect()
}

/// Merges the workflow-specific options over the global ones: a key
/// given specifically wins, the global ones fill the rest.
fn merge_options(
    specific: &[(String, String)],
    global: &[(String, String)],
) -> Vec<(String, String)> {
    let mut merged: Vec<(String, String)> = specific.to_vec();
    for (key, value) in global {
        if !merged.iter().any(|(seen, _)| seen == key) {
            merged.push((key.clone(), value.clone()));
        }
    }
    merged
}

/// The agent binary and model a workflow's sessions run with.
#[derive(Clone)]
struct AgentOptions {
    /// The command that starts the agent process.
    command: AgentCommand,
    /// The model to select on every session, as the agent's model value
    /// id; `None` leaves the agent's default in place.
    model: Option<String>,
    /// The session configuration options to select on every session,
    /// matched against the options the agent reports.
    options: Vec<(String, String)>,
}

/// The agent options per workflow.
struct WorkflowAgents {
    /// The main session's agent, driving the programming workflow.
    programming: AgentOptions,
    /// The delegated commit-fix sessions' agent.
    commit_fix: AgentOptions,
    /// The delegated explore sessions' agent.
    explore: AgentOptions,
    /// The delegated implement sessions' agent.
    implement: AgentOptions,
    /// The delegated verify sessions' agent.
    verify: AgentOptions,
    /// The delegated spec-review sessions' agent.
    spec_review: AgentOptions,
    /// The delegated github-pr sessions' agent.
    github_pr: AgentOptions,
    /// The delegated gitlab-mr sessions' agent.
    gitlab_mr: AgentOptions,
    /// The delegated specify sessions' agent.
    specify: AgentOptions,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    let logs = LogBuffer::default();
    init_logging(
        &cli.verbosity,
        cli.log_baseline,
        cli.log_file.as_deref(),
        (!cli.headless).then_some(&logs),
    )?;
    tracing::debug!("logging initialized");
    let agents = cli.agent_options()?;
    let cwd = Directory::new(env::current_dir().unwrap_or_else(|_| PathBuf::from("/")))?;

    // The configured agents are validated before anything runs: the
    // programming workflow's session is checked when it opens below,
    // and the delegated agents are probed with a throwaway process up
    // front — a misconfigured binary or model fails at startup, not
    // mid-run.
    validate_delegated_agent(&agents.commit_fix, &cwd, "commit-fix").await?;
    validate_delegated_agent(&agents.explore, &cwd, "explore").await?;
    validate_delegated_agent(&agents.implement, &cwd, "implement").await?;
    validate_delegated_agent(&agents.verify, &cwd, "verify").await?;
    validate_delegated_agent(&agents.spec_review, &cwd, "spec-review").await?;
    validate_delegated_agent(&agents.github_pr, &cwd, "github-pr").await?;
    validate_delegated_agent(&agents.gitlab_mr, &cwd, "gitlab-mr").await?;
    validate_delegated_agent(&agents.specify, &cwd, "specify").await?;

    // The workflow entry tools attach to the main session: the agent
    // needs them to trigger the workflows. The delegated sessions' own
    // servers start only when a workflow begins, bound to the
    // directory the agent chose — see the runner.
    let (entry_tx, entry_rx) = mpsc::channel(8);
    let entry_server = commit_fix_open::serve(entry_tx).await?;
    let (explore_entry_tx, explore_entry_rx) = mpsc::channel(8);
    let explore_entry_server = explore_open::serve(explore_entry_tx).await?;
    let (implement_entry_tx, implement_entry_rx) = mpsc::channel(8);
    let implement_entry_server = implement_open::serve(implement_entry_tx).await?;
    let (verify_entry_tx, verify_entry_rx) = mpsc::channel(8);
    let verify_entry_server = verify_open::serve(verify_entry_tx).await?;
    let (spec_review_entry_tx, spec_review_entry_rx) = mpsc::channel(8);
    let spec_review_entry_server = spec_review_open::serve(spec_review_entry_tx).await?;
    let (github_pr_entry_tx, github_pr_entry_rx) = mpsc::channel(8);
    let github_pr_entry_server = github_pr_open::serve(github_pr_entry_tx).await?;
    let (gitlab_mr_entry_tx, gitlab_mr_entry_rx) = mpsc::channel(8);
    let gitlab_mr_entry_server = gitlab_mr_open::serve(gitlab_mr_entry_tx).await?;
    let (specify_entry_tx, specify_entry_rx) = mpsc::channel(8);
    let specify_entry_server = specify_open::serve(specify_entry_tx).await?;
    // The main session's question tool starts with it: the agent can
    // ask the user questions whatever workflow runs.
    let question = QuestionTools::start()
        .await
        .map_err(|error| format!("the question tool could not be started: {error}"))?;

    let (git_tx, git_rx) = mpsc::channel(8);
    let (explore_tools_tx, explore_tools_rx) = mpsc::channel(8);
    let (implement_tools_tx, implement_tools_rx) = mpsc::channel(8);
    let (verify_tools_tx, verify_tools_rx) = mpsc::channel(8);
    let (spec_review_tools_tx, spec_review_tools_rx) = mpsc::channel(8);
    let (github_pr_tools_tx, github_pr_tools_rx) = mpsc::channel(8);
    let (gitlab_mr_tools_tx, gitlab_mr_tools_rx) = mpsc::channel(8);
    let (specify_tools_tx, specify_tools_rx) = mpsc::channel(8);

    let (events_tx, events_rx) = mpsc::channel(32);
    let client = Arc::new(
        Client::new(agents.programming.command.as_str())
            .connect(events_tx)
            .await?,
    );
    // The main session opens with the programming workflow's system
    // prompt: the session-wide contract (tool rules, transitive
    // workflows) travels on the session request, the per-request
    // prompts stay data only. An agent without the `systemPrompt`
    // capability gets the contract prepended to its first prompt
    // instead by the runner; the TUI shows it as the system prompt
    // either way.
    let supports_system_prompt = client.supports_system_prompt();
    let programming = Workflow::<Programming, Defined>::initial();
    // The contract is born validated in the workflow crate; the
    // boundary to the agent protocol re-checks it, and a failure is a
    // startup error, not a panic.
    let system_prompt = acp::SystemPrompt::new(programming.system_prompt().as_str())
        .map_err(|_| "the programming workflow's system prompt is empty")?;
    let session = client
        .new_session(
            cwd.as_path().to_owned(),
            McpServers {
                confetti: true,
                http: vec![
                    HttpServer {
                        name: commit_fix_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: explore_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(explore_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: implement_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(implement_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: verify_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(verify_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: spec_review_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(spec_review_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: github_pr_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(github_pr_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: gitlab_mr_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(gitlab_mr_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    HttpServer {
                        name: specify_open::SERVER_NAME.to_owned(),
                        url: ServerUrl::new(specify_entry_server.url.clone())
                            .expect("the bound entry server advertises a loopback http URL"),
                    },
                    question.http(),
                ],
            },
            supports_system_prompt.then(|| system_prompt.clone()),
        )
        .await?;
    // The programming workflow's model and session options are a
    // startup matter: `configured` applies them — an unconfigured
    // session cannot be prompted, so the model cannot be forgotten.
    let session = Arc::new(
        session
            .configured(
                agents.programming.model.as_deref(),
                &agents.programming.options,
            )
            .await
            .map_err(|error| config_error("programming", &agents.programming, error))?,
    );

    // Fan the adapter's events out: the raw events go to the
    // presentation, the tool results to the runner. The fix sessions
    // reuse the same targets through their own client and fanout.
    let (view_tx, view_rx) = mpsc::channel(32);
    let (tools_tx, tools_rx) = mpsc::channel(32);
    let (entry_calls_tx, entry_calls_rx) = mpsc::channel(32);
    spawn_event_fanout(
        events_rx,
        view_tx.clone(),
        tools_tx.clone(),
        Some(entry_calls_tx),
    );
    // The question tool forwards its questions as the main session's
    // own elicitation request; the server lives for the whole run.
    let _question_server = question.forward(session.id().clone(), view_tx.clone());

    let runner = Runner::new(
        programming,
        client.clone(),
        cwd.clone(),
        git_tx,
        explore_tools_tx,
        implement_tools_tx,
        verify_tools_tx,
        spec_review_tools_tx,
        github_pr_tools_tx,
        gitlab_mr_tools_tx,
        specify_tools_tx,
        agents.commit_fix,
        agents.explore,
        agents.implement,
        agents.verify,
        agents.spec_review,
        agents.github_pr,
        agents.gitlab_mr,
        agents.specify,
    );
    let workflow = runner.name().to_string();
    let (prompts_tx, prompts_rx) = mpsc::channel(1);
    let (reports_tx, reports_rx) = mpsc::channel(1);
    let (interrupts_tx, interrupts_rx) = mpsc::channel(1);
    let channels = RunChannels {
        prompts: prompts_rx,
        tools: tools_rx,
        entry_calls: entry_calls_rx,
        entry: entry_rx,
        git: git_rx,
        explore_entry: explore_entry_rx,
        explore_tools: explore_tools_rx,
        implement_entry: implement_entry_rx,
        implement_tools: implement_tools_rx,
        verify_entry: verify_entry_rx,
        verify_tools: verify_tools_rx,
        spec_review_entry: spec_review_entry_rx,
        spec_review_tools: spec_review_tools_rx,
        github_pr_entry: github_pr_entry_rx,
        github_pr_tools: github_pr_tools_rx,
        gitlab_mr_entry: gitlab_mr_entry_rx,
        gitlab_mr_tools: gitlab_mr_tools_rx,
        specify_entry: specify_entry_rx,
        specify_tools: specify_tools_rx,
        interrupts: interrupts_rx,
        reports: reports_tx,
        view: view_tx,
        tool_facts: tools_tx,
    };
    // Capture the session's model before the runner takes the session.
    let main_model = session.model();
    let runner_task = tokio::spawn(runner.run(session, channels));

    let result = if cli.headless {
        run_headless(prompts_tx, reports_rx, view_rx).await;
        Ok(())
    } else {
        run(
            workflow,
            Some(cwd.clone()),
            main_model,
            system_prompt.as_str(),
            cli.prompt.unwrap_or_default(),
            tui::ViewerChannels {
                prompts: prompts_tx,
                reports: reports_rx,
                events: view_rx,
                interrupts: interrupts_tx,
            },
            logs,
        )
        .await
    };

    // Let the runner exit, then tear the connection down.
    let _ = runner_task.await;
    if let Ok(client) = Arc::try_unwrap(client) {
        let _ = client.disconnect().await;
    }
    result
}

/// Why a workflow's agent could not be configured as requested: a
/// menu the agent reported did not include the requested selection,
/// or the agent rejected it.
#[derive(Debug, thiserror::Error)]
enum ConfigError {
    /// The probe could not start the agent.
    #[error("the {workflow} agent could not be started: {error}")]
    Start {
        workflow: &'static str,
        error: String,
    },
    /// The probe's throwaway session failed.
    #[error("the {workflow} probe session failed: {error}")]
    ProbeSession {
        workflow: &'static str,
        error: String,
    },
    /// The agent reports no model selection to configure.
    #[error(
        "the {workflow} agent does not offer a model selection, \
         so the model `{model}` cannot be selected"
    )]
    NoModelSelection {
        workflow: &'static str,
        model: String,
    },
    /// The agent's model menu does not offer the model.
    #[error(
        "the {workflow} agent offers the models [{}], not `{model}`",
        offered_list(offered, "no known values")
    )]
    ModelNotOffered {
        workflow: &'static str,
        model: String,
        offered: Vec<String>,
    },
    /// The agent rejected the model selection.
    #[error("the {workflow} agent rejected the model `{model}`: {error}")]
    ModelRejected {
        workflow: &'static str,
        model: String,
        error: String,
    },
    /// The agent reports no option with the key.
    #[error(
        "the {workflow} agent reports the options [{}], not `{key}`",
        offered_list(offered, "none")
    )]
    UnknownOption {
        workflow: &'static str,
        key: String,
        offered: Vec<String>,
    },
    /// The option's menu does not offer the value.
    #[error(
        "the {workflow} option `{key}` offers the values [{}], not `{value}`",
        offered.join(", ")
    )]
    ValueNotOffered {
        workflow: &'static str,
        key: String,
        value: String,
        offered: Vec<String>,
    },
    /// The agent rejected the selection.
    #[error("the {workflow} agent rejected `{key}={value}`: {error}")]
    Rejected {
        workflow: &'static str,
        key: String,
        value: String,
        error: String,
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

/// Maps a failed session configuration to the startup error. The
/// requested model travels along: the configuration error knows only
/// what the agent offered, not what was asked for.
fn config_error(
    workflow: &'static str,
    requested: &AgentOptions,
    error: acp::session::ConfigureError,
) -> ConfigError {
    let model = || {
        requested
            .model
            .clone()
            .expect("the model errors imply a requested model")
    };
    match error {
        acp::session::ConfigureError::NoModelSelection => ConfigError::NoModelSelection {
            workflow,
            model: model(),
        },
        acp::session::ConfigureError::ModelNotOffered { offered } => ConfigError::ModelNotOffered {
            workflow,
            model: model(),
            offered,
        },
        acp::session::ConfigureError::ModelRejected(error) => ConfigError::ModelRejected {
            workflow,
            model: model(),
            error: error.to_string(),
        },
        acp::session::ConfigureError::UnknownOption { key, offered } => {
            ConfigError::UnknownOption {
                workflow,
                key,
                offered,
            }
        }
        acp::session::ConfigureError::ValueNotOffered {
            key,
            value,
            offered,
        } => ConfigError::ValueNotOffered {
            workflow,
            key,
            value,
            offered,
        },
        acp::session::ConfigureError::Rejected { key, value, error } => ConfigError::Rejected {
            workflow,
            key,
            value,
            error: error.to_string(),
        },
    }
}

/// Probes a delegated workflow's agent: the workflow runs in its own
/// process that only starts when a run begins, so a broken command
/// would fail the first real entry, mid-conversation. The probe starts
/// the process once up front — with a model or session options
/// configured, it also opens a throwaway session and configures it — so
/// a misconfiguration fails at startup, binary, model, and options
/// alike.
///
/// A delegated session's model problem then remains a warning: it
/// cannot happen after this validation short of an agent that changes
/// its menu between sessions.
async fn validate_delegated_agent(
    agent: &AgentOptions,
    cwd: &Directory,
    workflow: &'static str,
) -> Result<(), ConfigError> {
    let (events_tx, events_rx) = mpsc::channel(32);
    // The events are drained by dropping the receiver: the probe never
    // presents anything.
    drop(events_rx);
    let client = Client::new(agent.command.as_str())
        .connect(events_tx)
        .await
        .map_err(|error| ConfigError::Start {
            workflow,
            error: error.to_string(),
        })?;
    let probe = async {
        if agent.model.is_none() && agent.options.is_empty() {
            // Nothing to check: the connect above already proved the
            // binary starts and answers the initialization.
            return Ok(());
        }
        let session = client
            .new_session(cwd.as_path().to_owned(), McpServers::default(), None)
            .await
            .map_err(|error| ConfigError::ProbeSession {
                workflow,
                error: error.to_string(),
            })?;
        let session = session
            .configured(agent.model.as_deref(), &agent.options)
            .await
            .map_err(|error| config_error(workflow, agent, error))?;
        let _ = session.close().await;
        Ok(())
    };
    let result = probe.await;
    let _ = client.disconnect().await;
    if result.is_ok() {
        tracing::debug!(workflow, command = %agent.command, "the delegated agent validated");
    }
    result
}

/// Runs without the terminal UI: prompts come from standard input, one
/// per line, and turn reports go to standard output.
async fn run_headless(
    prompts_tx: mpsc::Sender<(Option<SessionId>, String)>,
    mut reports_rx: mpsc::Receiver<TurnReport>,
    mut view_rx: mpsc::Receiver<AgentEvent>,
) {
    // Prompts come from standard input, one per line.
    let prompt_task = tokio::spawn(async move {
        let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if prompts_tx.send((None, line.to_owned())).await.is_err() {
                break;
            }
        }
    });
    // Headless has no presentation; drain the view events so the fanout
    // does not backpressure.
    let view_task = tokio::spawn(async move {
        while let Some(event) = view_rx.recv().await {
            tracing::trace!(?event, "agent event");
        }
    });
    while let Some(report) = reports_rx.recv().await {
        match report {
            TurnReport::Started { .. } => {}
            TurnReport::Finished { result, .. } => match result {
                Ok(outcome) => {
                    println!("turn finished: {:?}", outcome.stop_reason);
                }
                Err(message) => {
                    println!("turn failed: {message}");
                }
            },
            TurnReport::Closed { .. } => {}
            TurnReport::Notice { text, .. } => {
                println!("{text}");
            }
            TurnReport::Ended(text) => {
                println!("{text}");
                break;
            }
        }
    }
    prompt_task.abort();
    view_task.abort();
}

/// The log filter: `RUST_LOG` wins, otherwise the crate logs at the
/// verbosity level and every dependency at the baseline — whichever is
/// more verbose.
fn env_filter(verbosity: &Verbosity<InfoLevel>, log_baseline: LevelFilter) -> EnvFilter {
    if let Ok(filter) = EnvFilter::try_from_default_env() {
        return filter;
    }
    let verbosity: LevelFilter = verbosity.tracing_level_filter();
    let baseline = cmp::min(verbosity, log_baseline);
    let directive = format!("kid_agentic_coding={verbosity}")
        .parse()
        .expect("crate name and level filter always form a valid directive");
    // tui-markdown warns for every code fence whose info string is not a
    // syntect token; those warnings drowned out the real errors.
    let tui_markdown = "tui_markdown=error"
        .parse()
        .expect("target and level filter always form a valid directive");
    EnvFilter::default()
        .add_directive(baseline.into())
        .add_directive(directive)
        .add_directive(tui_markdown)
}

/// Initializes logging.
///
/// In the TUI, the console never receives log events: standard output
/// is the alternate screen, and log lines would tear the transcript
/// apart. The log buffer collects them instead — the panel is only a
/// window onto it. Headless, there is no screen to protect: the log
/// goes to standard error.
///
/// The log file, when given, always receives the same events,
/// appended.
fn init_logging(
    verbosity: &Verbosity<InfoLevel>,
    log_baseline: LevelFilter,
    log_file: Option<&Path>,
    logs: Option<&LogBuffer>,
) -> Result<(), Box<dyn Error>> {
    let filter = env_filter(verbosity, log_baseline);
    // Headless writes to standard error; the TUI never writes to
    // standard output, so the log buffer collects instead.
    let console = logs.is_none().then(|| {
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(io::stderr)
            .with_filter(filter.clone())
    });
    let buffer = logs.map(|logs| {
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(logs.clone())
            .with_filter(filter.clone())
    });
    let file = log_file
        .map(|path| {
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map(|file| {
                    tracing_subscriber::fmt::layer()
                        .with_ansi(false)
                        .with_writer(LogFile(Arc::new(file)))
                        .with_filter(filter)
                })
        })
        .transpose()?;
    tracing_subscriber::registry()
        .with(console)
        .with(buffer)
        .with(file)
        .try_init()
        .map_err(|error| format!("logging is already initialized: {error}"))?;
    Ok(())
}

/// Writes log events to a file opened once and duplicated per write.
///
/// `tracing_subscriber` asks for a fresh writer per event; duplicating
/// the handle keeps every event on the same open file, even across
/// rotations done by external tools.
#[derive(Clone)]
struct LogFile(Arc<fs::File>);

impl<'a> MakeWriter<'a> for LogFile {
    type Writer = fs::File;

    fn make_writer(&'a self) -> Self::Writer {
        self.0
            .try_clone()
            .expect("the log file handle is duplicable")
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use clap_verbosity_flag::Verbosity;
    use std::{env, fs, process};
    use tracing::callsite::{Callsite, Identifier};
    use tracing::field::FieldSet;
    use tracing::level_filters::LevelFilter;
    use tracing::metadata::Kind;
    use tracing::subscriber::{Interest, Subscriber};
    use tracing::{Level, Metadata};
    use tracing_subscriber::layer::SubscriberExt;

    use super::{Cli, LogBuffer, env_filter, init_logging, parse_options};

    #[test]
    fn parses_agent_command_and_prompt() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp", "What is 2+2?"]);

        assert_eq!(args.command, "opencode acp");
        assert_eq!(args.prompt.as_deref(), Some("What is 2+2?"));
        assert!(!args.headless);
    }

    #[test]
    fn the_workflow_flags_fall_back_to_the_global_defaults() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp", "--model", "m"]);

        let agents = args.agent_options().expect("the options resolve");
        assert_eq!(agents.programming.command.as_str(), "opencode acp");
        assert_eq!(agents.commit_fix.command.as_str(), "opencode acp");
        assert_eq!(agents.verify.command.as_str(), "opencode acp");
        assert_eq!(agents.spec_review.command.as_str(), "opencode acp");
        assert_eq!(agents.github_pr.command.as_str(), "opencode acp");
        assert_eq!(agents.gitlab_mr.command.as_str(), "opencode acp");
        assert_eq!(agents.specify.command.as_str(), "opencode acp");
        assert_eq!(agents.programming.model.as_deref(), Some("m"));
        assert_eq!(agents.commit_fix.model.as_deref(), Some("m"));
        assert_eq!(agents.verify.model.as_deref(), Some("m"));
        assert_eq!(agents.spec_review.model.as_deref(), Some("m"));
        assert_eq!(agents.github_pr.model.as_deref(), Some("m"));
        assert_eq!(agents.gitlab_mr.model.as_deref(), Some("m"));
        assert_eq!(agents.specify.model.as_deref(), Some("m"));
    }

    #[test]
    fn the_workflow_flags_override_the_global_defaults() {
        let args = Cli::parse_from([
            "app3",
            "--command",
            "opencode acp",
            "--model",
            "m",
            "--command-commit-fix",
            "cursor-agent --acp",
            "--model-commit-fix",
            "cf-model",
        ]);

        let agents = args.agent_options().expect("the options resolve");
        assert_eq!(agents.programming.command.as_str(), "opencode acp");
        assert_eq!(agents.commit_fix.command.as_str(), "cursor-agent --acp");
        assert_eq!(agents.programming.model.as_deref(), Some("m"));
        assert_eq!(agents.commit_fix.model.as_deref(), Some("cf-model"));
    }

    #[test]
    fn the_programming_command_overrides_the_global_one() {
        let args = Cli::parse_from([
            "app3",
            "--command",
            "global-agent",
            "--command-programming",
            "programming-agent",
        ]);

        let agents = args.agent_options().expect("the options resolve");
        assert_eq!(agents.programming.command.as_str(), "programming-agent");
        assert_eq!(agents.commit_fix.command.as_str(), "global-agent");
    }

    #[test]
    fn a_blank_workflow_command_is_rejected() {
        let args = Cli::parse_from([
            "app3",
            "--command",
            "opencode acp",
            "--command-programming",
            "   ",
        ]);

        assert!(args.agent_options().is_err());
    }

    #[test]
    fn the_options_parse_from_key_value_repetitions() {
        let args = Cli::parse_from([
            "app3",
            "--command",
            "opencode acp",
            "--option",
            "Mode=agent",
            "--option",
            "fast=false",
        ]);

        let agents = args.agent_options().expect("the options resolve");
        assert_eq!(
            agents.programming.options,
            vec![
                ("Mode".to_owned(), "agent".to_owned()),
                ("fast".to_owned(), "false".to_owned()),
            ]
        );
        assert_eq!(agents.commit_fix.options, agents.programming.options);
    }

    #[test]
    fn the_workflow_options_override_the_global_ones_by_key() {
        let args = Cli::parse_from([
            "app3",
            "--command",
            "opencode acp",
            "--option",
            "fast=false",
            "--option-commit-fix",
            "fast=true",
            "--option-commit-fix",
            "Mode=plan",
        ]);

        let agents = args.agent_options().expect("the options resolve");
        // The programming workflow keeps the global option.
        assert_eq!(
            agents.programming.options,
            vec![("fast".to_owned(), "false".to_owned())]
        );
        // The commit-fix workflow overrides the key and keeps the rest.
        assert_eq!(
            agents.commit_fix.options,
            vec![
                ("fast".to_owned(), "true".to_owned()),
                ("Mode".to_owned(), "plan".to_owned()),
            ]
        );
    }

    #[test]
    fn an_option_without_a_value_is_rejected() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp", "--option", "fast"]);

        assert!(args.agent_options().is_err());
    }

    #[test]
    fn parse_options_splits_at_the_first_equals_sign() {
        let parsed =
            parse_options(&["a=b=c".to_owned(), " x = y ".to_owned()]).expect("the options parse");

        assert_eq!(
            parsed,
            vec![
                ("a".to_owned(), "b=c".to_owned()),
                ("x".to_owned(), "y".to_owned())
            ]
        );
    }

    #[test]
    fn parses_without_a_prompt() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp"]);

        assert_eq!(args.command, "opencode acp");
        assert_eq!(args.prompt, None);
        assert!(!args.headless);
    }

    #[test]
    fn parses_headless() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp", "--headless"]);

        assert!(args.headless);
        assert_eq!(args.prompt, None);
    }

    #[test]
    fn verbosity_defaults_to_info_and_rises_with_the_flag() {
        let default = Cli::parse_from(["app3", "--command", "opencode acp"]);
        let verbose = Cli::parse_from(["app3", "--command", "opencode acp", "-v"]);

        assert_eq!(default.verbosity.tracing_level_filter(), LevelFilter::INFO);
        assert_eq!(verbose.verbosity.tracing_level_filter(), LevelFilter::DEBUG);
    }

    #[test]
    fn the_baseline_defaults_to_warn_and_never_covers_the_crate() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp", "--log-baseline", "off"]);
        assert_eq!(args.log_baseline, LevelFilter::OFF);

        // Even with an `off` baseline, the crate logs at its verbosity.
        let filter = env_filter(&args.verbosity, args.log_baseline);
        assert!(
            filter
                .max_level_hint()
                .is_some_and(|hint| hint >= LevelFilter::INFO)
        );
    }

    // The filter tests below identify events by the `Metadata` they
    // carry, which names a callsite that never registers with a
    // dispatcher: the filter only inspects the metadata it is handed.
    struct TestCallsite;
    impl Callsite for TestCallsite {
        fn set_interest(&self, _interest: Interest) {}
        fn metadata(&self) -> &Metadata<'_> {
            unimplemented!("the filter only inspects the metadata it is handed")
        }
    }

    static TEST_CALLSITE: TestCallsite = TestCallsite;

    /// A warning from tui-markdown's code fence renderer — one per code
    /// fence whose info string is not a syntect token.
    static TUI_FENCE_WARNING: &Metadata<'static> = &Metadata::new(
        "code fence",
        "tui_markdown::renderer::code",
        Level::WARN,
        None,
        None,
        None,
        FieldSet::new(&[], Identifier(&TEST_CALLSITE)),
        Kind::EVENT,
    );

    /// A real error from the same target.
    static TUI_FENCE_ERROR: &Metadata<'static> = &Metadata::new(
        "code fence error",
        "tui_markdown::renderer::code",
        Level::ERROR,
        None,
        None,
        None,
        FieldSet::new(&[], Identifier(&TEST_CALLSITE)),
        Kind::EVENT,
    );

    /// An info event from this crate.
    static CRATE_INFO_EVENT: &Metadata<'static> = &Metadata::new(
        "crate event",
        "kid_agentic_coding",
        Level::INFO,
        None,
        None,
        None,
        FieldSet::new(&[], Identifier(&TEST_CALLSITE)),
        Kind::EVENT,
    );

    #[test]
    fn the_default_filter_pins_tui_markdown_to_errors() {
        let args = Cli::parse_from(["app3", "--command", "opencode acp"]);
        let filter = env_filter(&args.verbosity, args.log_baseline);
        // The composed subscriber decides per event, exactly as
        // `init_logging` does with the same filter.
        let subscriber = tracing_subscriber::registry().with(filter);

        // The code fence warning is silenced...
        assert!(!subscriber.enabled(TUI_FENCE_WARNING));
        // ...but a real error from tui-markdown still gets through.
        assert!(subscriber.enabled(TUI_FENCE_ERROR));
        // ...and this crate's own events are unaffected.
        assert!(subscriber.enabled(CRATE_INFO_EVENT));
    }

    #[test]
    fn the_log_file_receives_events_appended() {
        let log_file =
            env::temp_dir().join(format!("kid-agentic-coding-app-log-{}", process::id()));
        let _ = fs::remove_file(&log_file);

        let logs = LogBuffer::default();
        init_logging(
            &Verbosity::default(),
            LevelFilter::WARN,
            Some(&log_file),
            Some(&logs),
        )
        .expect("logging initializes");
        tracing::warn!("the log file marker");

        let content = fs::read_to_string(&log_file).expect("the log file exists");
        assert!(content.contains("the log file marker"));
        // The TUI's log buffer receives the same line.
        assert!(
            logs.lines()
                .iter()
                .any(|line| line.contains("the log file marker"))
        );

        fs::remove_file(&log_file).expect("remove the log file");
    }
}
