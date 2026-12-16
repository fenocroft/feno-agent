use crate::{
    client::ControlClient,
    commands::{
        acp::{self, AcpCommands},
        models::{self, ModelsArgs},
        plugin::{self, PluginCommands},
        routine as routine_cmd,
        skills as skills_cmd,
        token::{self, TokenCommands},
    },
    format::{
        LogStreamFormatter, format_approval_decision, format_approvals_list, format_cancel_run,
        format_doctor_report, format_fire_routine, format_health, format_init_report,
        format_post_event, format_routine_detail, format_routine_mutation, format_routine_summary,
        format_routines_list, format_run_detail, format_runs_list, format_steer,
    },
    knowledge::{MemoryCommands, SkillCommands},
    onboarding::{
        format_setup_report, format_ui_report, run_doctor, run_init, run_setup, run_ui,
    },
    service::{self, ServiceAction},
};
use anyhow::{Context, Result, bail};
use clap::{ArgGroup, CommandFactory, Parser, Subcommand};
use feno_protocol::paths::PlatformPaths;
use feno_protocol::{
    ApprovalDecisionRequest, ApprovalDecisionValue, CreateRoutineRequest,
    DEFAULT_MAX_CONSECUTIVE_FAILURES, ExecutionPolicy, FilterSpec, FireRoutineRequest,
    ListRoutinesQuery, ListRunsQuery, MisfirePolicy, PostEventRequest, RoutineSpec, RunMode,
    RunStreamEvent, SteerRequest, TriggerSpec, expand_path, parse_duration_str,
};
use futures_util::StreamExt;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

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

    /// One-step onboarding: bootstrap config, start `fenod`, run checks, and optionally enable the browser UI.
    Setup {
        /// Enable loopback browser UI (`control_tcp_bind`) and print a one-time pairing link.
        #[arg(long)]
        web: bool,

        /// Loopback TCP address used with `--web`.
        #[arg(long, default_value = "127.0.0.1:9470")]
        bind: String,

        /// Role for the minted browser token when `--web` is passed.
        #[arg(long, value_enum, default_value = "admin")]
        role: token::TokenRole,

        /// Expiration period for the browser token when `--web` is passed (e.g. `24h`).
        #[arg(long, default_value = "24h")]
        expires_in: String,

        /// Skip installing/starting the user service.
        #[arg(long)]
        no_enable: bool,
    },

    /// Start the daemon if needed, enable loopback web UI access, and print a browser pairing link.
    Ui {
        /// Loopback TCP address for the embedded web UI.
        #[arg(long, default_value = "127.0.0.1:9470")]
        bind: String,

        /// Role for the minted browser access token.
        #[arg(long, value_enum, default_value = "admin")]
        role: token::TokenRole,

        /// Validity period for the minted token (e.g. `24h`, `7d`).
        #[arg(long, default_value = "24h")]
        expires_in: String,

        /// Open the pairing link in the system browser.
        #[arg(long)]
        open: bool,
    },

    /// Scaffold starter `fenod.toml`, default agent prompt, and user systemd service unit.
    Init {
        /// Directory for `fenod.toml` and `prompts/`.
        #[arg(long)]
        config_dir: Option<PathBuf>,

        /// Directory for `systemd --user` service units.
        #[arg(long)]
        systemd_dir: Option<PathBuf>,

        /// Skip writing `fenod.service` into `--systemd-dir`.
        #[arg(long)]
        skip_systemd: bool,

        /// Overwrite existing files instead of preserving and marking them skipped.
        #[arg(long)]
        force: bool,
    },

    /// Run preflight checks on config, host tools, Podman/MicroVM, providers, routines, and `fenod`.
    Doctor {
        /// Path to `fenod.toml` configuration file to validate.
        #[arg(long, env = "FENOD_CONFIG")]
        config: Option<PathBuf>,
    },

    /// Install or inspect the per-user daemon service.
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },

    /// Discover and install Agent Client Protocol (ACP) adapters from the official ACP Registry.
    Acp {
        #[command(subcommand)]
        action: AcpCommands,
    },

    /// List configured model profiles and live discovered models across providers.
    #[command(visible_alias = "model")]
    Models(ModelsArgs),

    /// Discover, install, and configure curated MCP plugins.
    Plugin {
        /// Path to the daemon configuration file.
        #[arg(long, global = true, env = "FENOD_CONFIG")]
        config: Option<PathBuf>,
        #[command(subcommand)]
        action: PluginCommands,
    },

    /// Manage scoped control-plane API tokens.
    Token {
        #[command(subcommand)]
        action: TokenCommands,
    },

    /// Manage scheduled & event-driven routine playbooks (`/v1/routines/*` and curated blueprints).
    Routine {
        /// Path to the daemon configuration file.
        #[arg(long, global = true, env = "FENOD_CONFIG")]
        config: Option<PathBuf>,
        #[command(subcommand)]
        action: RoutineCommands,
    },
    /// Discover, inspect, search, install, update, and remove skill packs.
    Skill {
        /// Path to the daemon configuration file.
        #[arg(long, global = true, env = "FENOD_CONFIG")]
        config: Option<PathBuf>,
        #[command(subcommand)]
        action: SkillCommands,
    },
    /// Search, pin, and review durable memory.
    Memory {
        #[command(subcommand)]
        action: MemoryCommands,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum RoutineCommands {
    /// List routines with optional agent, status, and origin filters (`GET /v1/routines`).
    Ls {
        /// Filter by agent ID.
        #[arg(long)]
        agent: Option<String>,

        /// Filter by routine status (`ACTIVE`, `PAUSED`, `PENDING_APPROVAL`, `COMPLETED`, `ERROR`).
        #[arg(long)]
        status: Option<String>,

        /// Filter by routine origin (`file`, `toml`, `cli`, `chat`, `agent`).
        #[arg(long)]
        origin: Option<String>,
    },

    /// Inspect full definition, triggers, filter predicates, cursor, and recent runs (`GET /v1/routines/{id}`).
    Inspect {
        /// Routine ID to inspect.
        routine_id: String,
    },

    /// Create a dynamic scheduled routine (`POST /v1/routines`).
    #[command(group(
        ArgGroup::new("trigger_schedule")
            .required(true)
            .multiple(false)
            .args(["cron", "every", "at"])
    ))]
    Add {
        /// Unique routine ID slug (`[a-zA-Z0-9_.-]{1,128}`).
        id: String,

        /// Parent agent ID configured in `fenod.toml`.
        #[arg(long)]
        agent: String,

        /// Human-readable routine title (defaults to `<id>`).
        #[arg(long)]
        name: Option<String>,

        /// Cron schedule expression (e.g. `"0 9 * * MON-FRI"`).
        #[arg(long)]
        cron: Option<String>,

        /// Fixed interval after completion (e.g. `15m`, `1h`, `30s`).
        #[arg(long)]
        every: Option<String>,

        /// One-shot fire time as integer epoch milliseconds or RFC3339 timestamp.
        #[arg(long)]
        at: Option<String>,

        /// IANA timezone for `--cron` evaluation (defaults to `"UTC"`).
        #[arg(long, default_value = "UTC")]
        tz: String,

        /// Execution mode (`readonly` or `mutating`).
        #[arg(long, default_value_t = RunMode::Readonly)]
        mode: RunMode,

        /// Prompt template instructions for the routine.
        #[arg(long)]
        prompt: String,
    },

    /// Fire a routine immediately or dry-run predicate matching & prompt rendering (`POST /v1/routines/{id}/fire`).
    Fire {
        /// Routine ID to fire.
        routine_id: String,

        /// Path to a JSON event file or an inline JSON string for predicate/template evaluation.
        #[arg(long)]
        event_json: Option<String>,

        /// Evaluate predicates and render the prompt without spawning a run.
        #[arg(long)]
        dry_run: bool,
    },

    /// Pause a routine and clear its pending debounce batches (`POST /v1/routines/{id}/pause`).
    Pause {
        /// Routine ID to pause.
        routine_id: String,
    },

    /// Resume a paused or errored routine and reset consecutive failures (`POST /v1/routines/{id}/resume`).
    Resume {
        /// Routine ID to resume.
        routine_id: String,
    },

    /// Delete a dynamic routine (`DELETE /v1/routines/{id}`; static `file`/`toml` routines return 409 Conflict).
    Rm {
        /// Routine ID to delete.
        routine_id: String,
    },

    /// Refresh the curated routine playbooks catalog cache.
    Sync,

    /// Browse or search the curated routine playbooks catalog.
    Catalog {
        query: Option<String>,
        #[arg(long, value_parser = ["review", "triage", "quality", "ops", "release"])]
        category: Option<String>,
    },

    /// Show blueprint variables, required plugins, recommended skills, and storm policy.
    #[command(name = "template-info", visible_alias = "info")]
    TemplateInfo {
        /// Playbook blueprint slug.
        slug: String,
    },

    /// Instantiate a parameterized playbook blueprint into `~/.config/feno/routines/<id>.md`.
    Install {
        /// Blueprint slug from the catalog or local template path.
        slug_or_path: String,
        /// Custom routine instance ID (defaults to the blueprint slug).
        #[arg(long)]
        id: Option<String>,
        /// Target agent ID configured in `fenod.toml`.
        #[arg(long)]
        agent: Option<String>,
        /// Bind blueprint variables (`KEY=VALUE`), repeatable.
        #[arg(long = "set", value_name = "KEY=VAL")]
        set: Vec<String>,
        /// Install the routine disabled (`enabled = false`).
        #[arg(long)]
        paused: bool,
        /// Automatically install missing preloaded/recommended skills from the curated catalog.
        #[arg(long)]
        install_deps: bool,
        /// Render the instantiated Markdown playbook to stdout without writing to disk.
        #[arg(long)]
        dry_run: bool,
        /// Skip preflight plugin/agent blocking checks.
        #[arg(long)]
        force: bool,
    },

    /// Check installed blueprint routines for newer catalog versions and apply updates.
    Upgrade {
        /// Optional specific routine instance ID to upgrade.
        instance_id: Option<String>,
        /// Apply upgrades without interactive confirmation.
        #[arg(short = 'y', long)]
        yes: bool,
    },
}

pub fn is_terminal_run_state(state: &str) -> bool {
    matches!(state, "COMPLETED" | "FAILED" | "CANCELLED")
}

pub fn command() -> clap::Command {
    Cli::command()
}

/// Executes a parsed [`Cli`] command using a resolved [`ControlClient`], writing output to `out`.
pub async fn execute_cli<W>(cli: &Cli, out: &mut W) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    if let Commands::Plugin { config, action } = &cli.command {
        plugin::run(action, config.as_deref(), cli.json, out).await?;
        return Ok(());
    }
    if let Commands::Skill { config, action } = &cli.command {
        let client = ControlClient::from_options(
            cli.socket.clone(),
            cli.url.clone(),
            cli.token.clone(),
        )
        .ok();
        skills_cmd::run(action, client.as_ref(), config.as_deref(), cli.json, out).await?;
        return Ok(());
    }
    if let Commands::Routine { config, action } = &cli.command
        && is_local_routine_command(action)
    {
        execute_local_routine_command(action, config.as_deref(), cli.json, out).await?;
        out.flush().context("failed flushing output")?;
        return Ok(());
    }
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
        Commands::Acp { action } => {
            acp::run(client, action, json_mode, out).await?;
        }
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
        Commands::Setup {
            web,
            bind,
            role,
            expires_in,
            no_enable,
        } => {
            let report = run_setup(
                client,
                !*no_enable,
                *web,
                bind,
                (*role).into(),
                Some(expires_in.as_str()),
            )
            .await?;
            write_output(out, json_mode, &report, format_setup_report)?;
        }
        Commands::Ui {
            bind,
            role,
            expires_in,
            open,
        } => {
            let report = run_ui(
                client,
                bind,
                (*role).into(),
                Some(expires_in.as_str()),
                *open,
            )
            .await?;
            write_output(out, json_mode, &report, format_ui_report)?;
        }
        Commands::Init {
            config_dir,
            systemd_dir,
            skip_systemd,
            force,
        } => {
            let default_config_dir = PlatformPaths::discover().config_dir;
            let default_systemd_dir = PlatformPaths::systemd_user_dir();
            let skip = *skip_systemd || !cfg!(target_os = "linux")
                || (config_dir.is_none() && systemd_dir.is_none() && service::packaged_unit_present());
            let report = run_init(
                config_dir.as_deref().unwrap_or(&default_config_dir),
                systemd_dir.as_deref().unwrap_or(&default_systemd_dir),
                skip, *force,
            )?;
            write_output(out, json_mode, &report, format_init_report)?;
            if !json_mode {
                writeln!(out, "Run `feno setup` (or `feno ui` for browser access) to start fenod and finish configuration in the UI.")?;
            }
        }
        Commands::Doctor { config } => {
            let default_config = PlatformPaths::discover().config_file();
            let report = run_doctor(client, config.as_deref().unwrap_or(&default_config)).await;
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
        Commands::Service { action } => {
            let result = service::run(action).await?;
            write_output(out, json_mode, &result, |status| format!("{status}\n"))?;
        }
        Commands::Plugin { config, action } => {
            plugin::run(action, config.as_deref(), json_mode, out).await?;
        }
        Commands::Token { action } => {
            token::run(client, action, json_mode, out).await?;
        }
        Commands::Routine { config, action } => {
            if is_local_routine_command(action) {
                execute_local_routine_command(action, config.as_deref(), json_mode, out).await?;
            } else {
                execute_routine_command(client, action, json_mode, out).await?;
            }
        }
        Commands::Skill { config, action } => {
            skills_cmd::run(action, Some(client), config.as_deref(), json_mode, out).await?;
        }
        Commands::Memory { action } => {
            let value = action.execute(client).await?;
            write_output(out, json_mode, &value, crate::knowledge::format_memory)?;
        }
        Commands::Models(args) => {
            models::run(client, args, json_mode, out).await?;
        }
    }

    out.flush().context("failed flushing output")?;
    Ok(())
}

async fn execute_routine_command<W>(
    client: &ControlClient,
    action: &RoutineCommands,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    match action {
        RoutineCommands::Ls {
            agent,
            status,
            origin,
        } => {
            let query = ListRoutinesQuery {
                agent_id: agent.clone(),
                status: status.clone(),
                origin: origin.clone(),
            };
            let resp = client.list_routines(&query).await?;
            write_output(out, json_mode, &resp, format_routines_list)?;
        }
        RoutineCommands::Inspect { routine_id } => {
            let resp = client.get_routine(routine_id).await?;
            write_output(out, json_mode, &resp, format_routine_detail)?;
        }
        RoutineCommands::Add {
            id,
            agent,
            name,
            cron,
            every,
            at,
            tz,
            mode,
            prompt,
        } => {
            let trigger = if let Some(expr) = cron.as_ref() {
                TriggerSpec::Cron {
                    expr: expr.clone(),
                    tz: tz.clone(),
                    misfire: MisfirePolicy::default(),
                }
            } else if let Some(dur_str) = every.as_ref() {
                let dur = parse_duration_str(dur_str)
                    .with_context(|| format!("invalid --every duration '{dur_str}'"))?;
                let every_ms = u64::try_from(dur.as_millis())
                    .context("--every duration overflowed u64 milliseconds")?;
                TriggerSpec::Interval {
                    every_ms,
                    jitter_ms: 0,
                }
            } else if let Some(at_str) = at.as_ref() {
                let timestamp_ms = parse_at_timestamp_ms(at_str)?;
                TriggerSpec::At {
                    timestamp_ms,
                    misfire: MisfirePolicy::default(),
                }
            } else {
                bail!("one of --cron, --every, or --at must be provided");
            };

            let spec = RoutineSpec {
                id: id.clone(),
                name: name.clone().unwrap_or_else(|| id.clone()),
                agent_id: agent.clone(),
                enabled: true,
                mode: *mode,
                triggers: vec![trigger],
                filter: FilterSpec::default(),
                execution: ExecutionPolicy::default(),
                policy_override: None,
                prompt_template: prompt.clone(),
                max_consecutive_failures: DEFAULT_MAX_CONSECUTIVE_FAILURES,
            };
            spec.validate()?;

            let req = CreateRoutineRequest {
                spec,
                created_by: Some("cli".to_string()),
            };
            let resp = client.create_routine(&req).await?;
            write_output(out, json_mode, &resp, format_routine_summary)?;
        }
        RoutineCommands::Fire {
            routine_id,
            event_json,
            dry_run,
        } => {
            let mock_event = match event_json.as_deref() {
                Some(raw) => Some(parse_event_json_arg(raw)?),
                None => None,
            };
            let req = FireRoutineRequest {
                mock_event,
                dry_run: *dry_run,
            };
            let resp = client.fire_routine(routine_id, &req).await?;
            write_output(out, json_mode, &resp, format_fire_routine)?;
        }
        RoutineCommands::Pause { routine_id } => {
            let resp = client.pause_routine(routine_id).await?;
            write_output(out, json_mode, &resp, format_routine_mutation)?;
        }
        RoutineCommands::Resume { routine_id } => {
            let resp = client.resume_routine(routine_id).await?;
            write_output(out, json_mode, &resp, format_routine_mutation)?;
        }
        RoutineCommands::Rm { routine_id } => {
            let resp = client.delete_routine(routine_id).await?;
            write_output(out, json_mode, &resp, format_routine_mutation)?;
        }
        RoutineCommands::Sync
        | RoutineCommands::Catalog { .. }
        | RoutineCommands::TemplateInfo { .. }
        | RoutineCommands::Install { .. }
        | RoutineCommands::Upgrade { .. } => {
            unreachable!("local routine catalog commands handled before daemon dispatch")
        }
    }
    Ok(())
}

fn is_local_routine_command(action: &RoutineCommands) -> bool {
    matches!(
        action,
        RoutineCommands::Sync
            | RoutineCommands::Catalog { .. }
            | RoutineCommands::TemplateInfo { .. }
            | RoutineCommands::Install { .. }
            | RoutineCommands::Upgrade { .. }
    )
}

async fn execute_local_routine_command<W>(
    action: &RoutineCommands,
    config_path: Option<&Path>,
    json_mode: bool,
    out: &mut W,
) -> Result<()>
where
    W: Write + Send + ?Sized,
{
    match action {
        RoutineCommands::Sync => routine_cmd::cmd_sync(json_mode, out).await?,
        RoutineCommands::Catalog { query, category } => {
            routine_cmd::cmd_catalog(query.as_deref(), category.as_deref(), json_mode, out).await?;
        }
        RoutineCommands::TemplateInfo { slug } => {
            routine_cmd::cmd_template_info(slug, json_mode, out).await?;
        }
        RoutineCommands::Install {
            slug_or_path,
            id,
            agent,
            set,
            paused,
            install_deps,
            dry_run,
            force,
        } => {
            routine_cmd::cmd_install(
                slug_or_path,
                id.as_deref(),
                agent.as_deref(),
                set,
                *paused,
                *install_deps,
                *dry_run,
                *force,
                config_path,
                json_mode,
                out,
            )
            .await?;
        }
        RoutineCommands::Upgrade { instance_id, yes } => {
            routine_cmd::cmd_upgrade(instance_id.as_deref(), *yes, config_path, json_mode, out)
                .await?;
        }
        _ => unreachable!("non-local routine command"),
    }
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

pub(crate) fn write_output<T, F, W>(
    out: &mut W,
    json_mode: bool,
    value: &T,
    human_fmt: F,
) -> Result<()>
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

/// Parses `--event-json <path_or_inline_json>`: if `<path_or_inline_json>` points to an existing
/// file, reads and parses JSON from disk; otherwise parses it as an inline JSON value.
pub fn parse_event_json_arg(raw: &str) -> Result<Value> {
    let expanded = expand_path(raw);
    if expanded.exists() && expanded.is_file() {
        let contents = fs::read_to_string(&expanded)
            .with_context(|| format!("failed reading --event-json file {}", expanded.display()))?;
        return serde_json::from_str(&contents).with_context(|| {
            format!(
                "failed parsing JSON from --event-json file {}",
                expanded.display()
            )
        });
    }

    let direct = Path::new(raw);
    if direct.exists() && direct.is_file() {
        let contents = fs::read_to_string(direct)
            .with_context(|| format!("failed reading --event-json file {}", direct.display()))?;
        return serde_json::from_str(&contents).with_context(|| {
            format!(
                "failed parsing JSON from --event-json file {}",
                direct.display()
            )
        });
    }

    serde_json::from_str(raw.trim()).with_context(|| {
        format!("failed parsing --event-json as an existing file path or inline JSON: '{raw}'")
    })
}

/// Parses `--at <epoch_ms_or_rfc3339>` into Unix epoch milliseconds.
pub fn parse_at_timestamp_ms(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--at timestamp cannot be empty");
    }
    if let Ok(epoch_ms) = trimmed.parse::<i64>() {
        return Ok(epoch_ms);
    }
    parse_rfc3339_to_epoch_ms(trimmed).with_context(|| {
        format!(
            "invalid --at timestamp '{trimmed}' (expected integer epoch ms or RFC3339 timestamp)"
        )
    })
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = (year as i64) - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

fn parse_rfc3339_to_epoch_ms(s: &str) -> Result<i64> {
    // Format: YYYY-MM-DD('T'|'t'|' ')HH:MM:SS(.frac)?('Z'|'z'|('+'|'-')HH:MM)
    let bytes = s.as_bytes();
    if bytes.len() < 20 {
        bail!("RFC3339 timestamp too short");
    }
    if bytes[4] != b'-' || bytes[7] != b'-' {
        bail!("expected YYYY-MM-DD date prefix");
    }
    if !matches!(bytes[10], b'T' | b't' | b' ') {
        bail!("expected 'T' separator after date");
    }
    if bytes[13] != b':' || bytes[16] != b':' {
        bail!("expected HH:MM:SS time component");
    }

    let year: i32 = s[0..4].parse().context("invalid year")?;
    let month: u32 = s[5..7].parse().context("invalid month")?;
    let day: u32 = s[8..10].parse().context("invalid day")?;
    let hour: u32 = s[11..13].parse().context("invalid hour")?;
    let minute: u32 = s[14..16].parse().context("invalid minute")?;
    let second_raw: u32 = s[17..19].parse().context("invalid second")?;

    if !(1..=12).contains(&month) {
        bail!("month {month} out of range 1..=12");
    }
    let max_day = days_in_month(year, month);
    if day == 0 || day > max_day {
        bail!("day {day} out of range 1..={max_day} for {year:04}-{month:02}");
    }
    if hour > 23 {
        bail!("hour {hour} out of range 0..=23");
    }
    if minute > 59 {
        bail!("minute {minute} out of range 0..=59");
    }
    if second_raw > 60 {
        bail!("second {second_raw} out of range 0..=60");
    }
    let second = second_raw.min(59);

    let mut idx = 19usize;
    let mut frac_ms: i64 = 0;
    if idx < bytes.len() && bytes[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        while idx < bytes.len() && bytes[idx].is_ascii_digit() {
            idx += 1;
        }
        let frac_str = &s[frac_start..idx];
        if frac_str.is_empty() {
            bail!("empty fractional seconds after '.'");
        }
        let mut ms_val = 0i64;
        for i in 0..3 {
            let digit = frac_str
                .as_bytes()
                .get(i)
                .map(|b| (b - b'0') as i64)
                .unwrap_or(0);
            ms_val = ms_val * 10 + digit;
        }
        frac_ms = ms_val;
    }

    let tz_part = &s[idx..];
    let offset_ms: i64 = if tz_part.eq_ignore_ascii_case("Z") {
        0
    } else if tz_part.len() == 6
        && matches!(tz_part.as_bytes()[0], b'+' | b'-')
        && tz_part.as_bytes()[3] == b':'
    {
        let sign: i64 = if tz_part.as_bytes()[0] == b'-' { -1 } else { 1 };
        let off_h: u32 = tz_part[1..3]
            .parse()
            .context("invalid timezone offset hour")?;
        let off_m: u32 = tz_part[4..6]
            .parse()
            .context("invalid timezone offset minute")?;
        if off_h > 23 || off_m > 59 {
            bail!("timezone offset '{tz_part}' out of range");
        }
        sign * (((off_h as i64) * 3600 + (off_m as i64) * 60) * 1000)
    } else {
        bail!("invalid RFC3339 timezone offset '{tz_part}' (expected 'Z' or '+HH:MM'/'-HH:MM')");
    };

    let days = days_from_civil(year, month, day);
    let day_seconds = (hour as i64) * 3600 + (minute as i64) * 60 + (second as i64);
    let naive_ms = days
        .checked_mul(86_400_000)
        .and_then(|v| v.checked_add(day_seconds * 1000 + frac_ms))
        .ok_or_else(|| anyhow::anyhow!("RFC3339 timestamp overflow"))?;

    naive_ms
        .checked_sub(offset_ms)
        .ok_or_else(|| anyhow::anyhow!("RFC3339 timestamp offset overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_epoch_ms_and_rfc3339_timestamps_accurately() {
        assert_eq!(
            parse_at_timestamp_ms("1797029400000").unwrap(),
            1_797_029_400_000
        );
        assert_eq!(parse_at_timestamp_ms("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            parse_at_timestamp_ms("2026-12-11T22:50:00Z").unwrap(),
            1_797_029_400_000
        );
        assert_eq!(
            parse_at_timestamp_ms("2026-12-11T17:50:00-05:00").unwrap(),
            1_797_029_400_000
        );
        assert_eq!(
            parse_at_timestamp_ms("2026-12-12T04:20:00.25+05:30").unwrap(),
            1_797_029_400_250
        );
        // Leap day 2024-02-29 passes; non-leap 2026-02-29 fails.
        assert!(parse_at_timestamp_ms("2024-02-29T12:00:00Z").is_ok());
        assert!(parse_at_timestamp_ms("2026-02-29T12:00:00Z").is_err());
        assert!(parse_at_timestamp_ms("not-a-timestamp").is_err());
    }
}
