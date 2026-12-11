use crate::{
    client::ControlClient,
    format::{
        LogStreamFormatter, format_approval_decision, format_approvals_list, format_cancel_run,
        format_doctor_report, format_health, format_init_report, format_post_event,
        format_run_detail, format_runs_list, format_steer,
    },
    onboarding::{run_doctor, run_init},
};
use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionValue, ListRunsQuery, PostEventRequest, RunMode,
    RunStreamEvent, SteerRequest,
};
use serde::Serialize;
use serde_json::json;
use std::{io::Write, path::PathBuf, time::Duration};

/// Thin CLI control-plane client for the `fenod` background agent runtime.
#[derive(Debug, Clone, Parser)]
#[command(name = "feno", version, about = "CLI client for the fenod agent daemon")]
pub struct Cli {
    /// Unix domain socket path for local control plane (`$FENO_SOCKET` or `$XDG_RUNTIME_DIR/feno/control.sock`).
    #[arg(long, global = true, env = "FENO_SOCKET")]
    pub socket: Option<PathBuf>,

    /// Remote HTTP(S) control-plane URL (e.g. `http://100.64.0.10:8787`), overriding `--socket`.
    #[arg(long, global = true, env = "FENO_URL")]
    pub url: Option<String>,

    /// Bearer authentication token for TCP control-plane endpoints (`$FENOD_CONTROL_TOKEN`).
    #[arg(long, global = true, env = "FENOD_CONTROL_TOKEN")]
    pub token: Option<String>,

    /// Emit raw JSON (or NDJSON for `feno logs`) suitable for scripting.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Commands {
    /// Query daemon health, SQLite WAL status, active crofts, and running runs.
    Status,

    /// Manually trigger a new agent run (`POST /v1/events`).
    Trigger {
        /// Target agent ID configured in `fenod.toml`.
        agent_id: String,

        /// Execution mode (`mutating` or `readonly`).
        #[arg(long, default_value_t = RunMode::Readonly)]
        mode: RunMode,

        /// Prompt / goal instructions for the agent run.
        prompt: String,
    },

    /// List runs with optional filters and token / KV-cache statistics.
    Runs {
        /// Filter by agent ID.
        #[arg(long)]
        agent: Option<String>,

        /// Filter by run state (e.g. `RUNNING`, `WAITING_APPROVAL`, `COMPLETED`).
        #[arg(long)]
        state: Option<String>,

        /// Filter by run mode (`mutating` or `readonly`).
        #[arg(long)]
        mode: Option<String>,

        /// Maximum number of runs to return.
        #[arg(long)]
        limit: Option<u32>,

        /// Pagination cursor returned by a previous listing.
        #[arg(long)]
        cursor: Option<String>,
    },

    /// Inspect detailed metadata, KV-cache ratio, and pending approvals for a single run.
    Run {
        /// Run ID to inspect.
        run_id: String,
    },

    /// Cancel an active or queued run (`POST /v1/runs/{id}/cancel`).
    Cancel {
        /// Run ID to cancel.
        run_id: String,
    },

    /// Replay and optionally follow live SSE step/approval/state events for a run.
    Logs {
        /// Keep streaming live events until the run reaches a terminal state.
        #[arg(short = 'f', long = "follow")]
        follow: bool,

        /// Exit cleanly as soon as the run parks in `WAITING_APPROVAL`.
        #[arg(long)]
        exit_on_park: bool,

        /// Run ID to stream events from.
        run_id: String,

        /// Replay only steps after this sequence number.
        #[arg(long)]
        after_seq: Option<i64>,
    },

    /// Queue a mid-run steering instruction (`POST /v1/runs/{id}/steer`).
    Steer {
        /// Run ID to steer.
        run_id: String,

        /// Steering instruction injected into the next user turn.
        instruction: String,

        /// Author label recorded with the steering note.
        #[arg(long, default_value = "cli")]
        author: String,
    },

    /// List all pending tool approvals across agents.
    Approvals,

    /// Approve a pending tool execution (`POST /v1/approvals/{id}/decide`).
    Approve {
        /// Pending approval ID.
        approval_id: String,

        /// Optional audit note attached to the approval.
        #[arg(long)]
        note: Option<String>,
    },

    /// Deny a pending tool execution with an explanatory note (`POST /v1/approvals/{id}/decide`).
    Deny {
        /// Pending approval ID.
        approval_id: String,

        /// Required reason explaining why the action was denied (fed back to the agent).
        #[arg(long)]
        note: String,
    },

    /// Launch interactive terminal dashboard for runs, live SSE streams, steering, and approvals.
    Tui {
        /// Daemon poll interval in milliseconds for health, runs, and pending approvals.
        #[arg(long, default_value_t = 1500)]
        refresh_ms: u64,

        /// Optional initial agent ID filter.
        #[arg(long)]
        agent: Option<String>,
    },

    /// Scaffold starter `fenod.toml`, default agent prompt, and user systemd service unit.
    Init {
        /// Directory for `fenod.toml` and `prompts/`.
        #[arg(long, default_value = "~/.config/feno")]
        config_dir: PathBuf,

        /// Directory for `systemd --user` service units.
        #[arg(long, default_value = "~/.config/systemd/user")]
        systemd_dir: PathBuf,

        /// Skip writing `fenod.service` into `--systemd-dir`.
        #[arg(long)]
        skip_systemd: bool,

        /// Overwrite existing files instead of preserving and marking them skipped.
        #[arg(long)]
        force: bool,
    },

    /// Run preflight checks on config, host tools, Podman/MicroVM, providers, and `fenod`.
    Doctor {
        /// Path to `fenod.toml` configuration file to validate.
        #[arg(long, default_value = "~/.config/feno/fenod.toml")]
        config: PathBuf,
    },
}

pub fn is_terminal_run_state(state: &str) -> bool {
    matches!(state, "COMPLETED" | "FAILED" | "CANCELLED")
}

/// Executes a parsed [`Cli`] command using a resolved [`ControlClient`], writing output to `out`.
pub async fn execute_cli<W>(cli: &Cli, out: &mut W) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    let client =
        ControlClient::from_options(cli.socket.clone(), cli.url.clone(), cli.token.clone())?;
    execute_with_client(&client, &cli.command, cli.json, out).await
}

/// Executes a [`Commands`] variant against an explicit [`ControlClient`].
pub async fn execute_with_client<W>(
    client: &ControlClient,
    command: &Commands,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    match command {
        Commands::Status => {
            let resp = client.health().await?;
            write_output(out, json_mode, &resp, format_health)?;
        }
        Commands::Trigger {
            agent_id,
            mode,
            prompt,
        } => {
            let req = PostEventRequest {
                agent_id: agent_id.clone(),
                source: "cli".to_string(),
                dedupe_key: None,
                mode: Some(*mode),
                goal: Some(prompt.clone()),
                payload: json!({ "prompt": prompt }),
            };
            let resp = client.post_event(&req).await?;
            write_output(out, json_mode, &resp, format_post_event)?;
        }
        Commands::Runs {
            agent,
            state,
            mode,
            limit,
            cursor,
        } => {
            let query = ListRunsQuery {
                agent_id: agent.clone(),
                state: state.clone(),
                mode: mode.clone(),
                cursor: cursor.clone(),
                limit: *limit,
            };
            let resp = client.list_runs(&query).await?;
            write_output(out, json_mode, &resp, format_runs_list)?;
        }
        Commands::Run { run_id } => {
            let resp = client.get_run(run_id).await?;
            write_output(out, json_mode, &resp, format_run_detail)?;
        }
        Commands::Cancel { run_id } => {
            let resp = client.cancel_run(run_id).await?;
            write_output(out, json_mode, &resp, format_cancel_run)?;
        }
        Commands::Logs {
            follow,
            exit_on_park,
            run_id,
            after_seq,
        } => {
            stream_logs(
                client,
                run_id,
                *after_seq,
                *follow,
                *exit_on_park,
                json_mode,
                out,
            )
            .await?;
        }
        Commands::Steer {
            run_id,
            instruction,
            author,
        } => {
            let req = SteerRequest {
                author: author.clone(),
                message: instruction.clone(),
            };
            let resp = client.steer_run(run_id, &req).await?;
            write_output(out, json_mode, &resp, format_steer)?;
        }
        Commands::Approvals => {
            let resp = client.list_approvals().await?;
            write_output(out, json_mode, &resp, format_approvals_list)?;
        }
        Commands::Approve { approval_id, note } => {
            let req = ApprovalDecisionRequest {
                decision: ApprovalDecisionValue::Approved,
                decided_by: "cli".to_string(),
                note: note.clone(),
            };
            let resp = client.decide_approval(approval_id, &req).await?;
            write_output(out, json_mode, &resp, format_approval_decision)?;
        }
        Commands::Deny { approval_id, note } => {
            let req = ApprovalDecisionRequest {
                decision: ApprovalDecisionValue::Denied,
                decided_by: "cli".to_string(),
                note: Some(note.clone()),
            };
            let resp = client.decide_approval(approval_id, &req).await?;
            write_output(out, json_mode, &resp, format_approval_decision)?;
        }
        Commands::Tui { refresh_ms, agent } => {
            crate::tui::run_tui(client, *refresh_ms, agent.clone()).await?;
        }
        Commands::Init {
            config_dir,
            systemd_dir,
            skip_systemd,
            force,
        } => {
            let report = run_init(config_dir, systemd_dir, *skip_systemd, *force)?;
            write_output(out, json_mode, &report, format_init_report)?;
        }
        Commands::Doctor { config } => {
            let report = run_doctor(client, config).await;
            write_output(out, json_mode, &report, format_doctor_report)?;
            out.flush().context("failed flushing output")?;
            if !report.ok {
                let failed: Vec<&str> = report
                    .checks
                    .iter()
                    .filter(|c| c.status == "fail")
                    .map(|c| c.name.as_str())
                    .collect();
                bail!(
                    "feno doctor detected {} failing check(s): {}",
                    failed.len(),
                    failed.join(", ")
                );
            }
            return Ok(());
        }
    }

    out.flush().context("failed flushing output")?;
    Ok(())
}

async fn stream_logs<W>(
    client: &ControlClient,
    run_id: &str,
    after_seq: Option<i64>,
    follow: bool,
    exit_on_park: bool,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    let mut stream = client.stream_run_events(run_id, after_seq).await?;
    let mut saw_any_event = false;
    let mut formatter = LogStreamFormatter::new();

    loop {
        let next_item = if follow {
            stream.next().await
        } else {
            // In non-follow replay mode, drain replayed SSE frames and exit cleanly
            // once the server becomes idle (even if backed by an open broadcast channel).
            let idle_window = if saw_any_event {
                Duration::from_millis(150)
            } else {
                Duration::from_millis(300)
            };
            match tokio::time::timeout(idle_window, stream.next()).await {
                Ok(item) => item,
                Err(_) => break,
            }
        };

        let Some(item) = next_item else {
            break;
        };

        let event = item?;
        saw_any_event = true;

        if json_mode {
            let raw = serde_json::to_string(&event).context("failed to serialize SSE event")?;
            writeln!(out, "{raw}")?;
        } else {
            let rendered = formatter.format_event(&event);
            if !rendered.is_empty() {
                write!(out, "{rendered}")?;
            }
        }
        out.flush()?;

        if let RunStreamEvent::StateChanged { state, .. } = &event {
            if is_terminal_run_state(state) {
                break;
            }
            if state == "WAITING_APPROVAL" && (exit_on_park || !follow) {
                break;
            }
        }
    }

    if !json_mode {
        let tail = formatter.finish();
        if !tail.is_empty() {
            write!(out, "{tail}")?;
            out.flush()?;
        }
    }

    Ok(())
}

fn write_output<T, F, W>(out: &mut W, json_mode: bool, value: &T, human_fmt: F) -> Result<()>
where
    T: Serialize,
    F: FnOnce(&T) -> String,
    W: Write + ?Sized,
{
    if json_mode {
        let raw = serde_json::to_string_pretty(value).context("failed to serialize JSON output")?;
        writeln!(out, "{raw}")?;
    } else {
        let rendered = human_fmt(value);
        write!(out, "{rendered}")?;
    }
    Ok(())
}
