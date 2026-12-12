use crate::{
    ToolCallContext,
    store::{StateStore, parse_and_validate_proposed_routine},
};
use anyhow::{Result, anyhow};
use feno_protocol::{
    ListRoutinesQuery, RoutineOrigin, RoutineStatus, ToolSpec, canonicalize_tool_specs,
};
use serde_json::{Value, json};

pub const HOST_TOOL_ROUTINES_LIST: &str = "routines.list";
pub const HOST_TOOL_ROUTINES_SET_CURSOR: &str = "routines.set_cursor";
pub const HOST_TOOL_ROUTINES_PROPOSE: &str = "routines.propose";

pub fn is_routine_host_tool(tool_name: &str) -> bool {
    matches!(
        tool_name,
        HOST_TOOL_ROUTINES_LIST | HOST_TOOL_ROUTINES_SET_CURSOR | HOST_TOOL_ROUTINES_PROPOSE
    )
}

pub fn routine_host_tool_specs() -> Vec<ToolSpec> {
    canonicalize_tool_specs(vec![
        ToolSpec {
            name: HOST_TOOL_ROUTINES_LIST.to_string(),
            description: "List scheduled and event-driven routine playbooks attached to this agent."
                .to_string(),
            json_schema: json!({
                "type": "object",
                "properties": {
                    "status": {
                        "type": "string",
                        "description": "Optional status filter ('ACTIVE', 'PAUSED', 'PENDING_APPROVAL', 'COMPLETED', 'ERROR')."
                    }
                },
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: HOST_TOOL_ROUTINES_SET_CURSOR.to_string(),
            description:
                "Stage an updated JSON cursor watermark for the current routine-backed run (promoted atomically only when the run reaches COMPLETED)."
                    .to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["cursor"],
                "properties": {
                    "cursor": {
                        "description": "Opaque JSON watermark value (object, string, or number) to commit upon run completion."
                    }
                },
                "additionalProperties": false
            }),
        },
        ToolSpec {
            name: HOST_TOOL_ROUTINES_PROPOSE.to_string(),
            description:
                "Propose a new scheduled or event-driven routine playbook for this agent. Requires human operator approval before activating."
                    .to_string(),
            json_schema: json!({
                "type": "object",
                "required": ["id", "name", "triggers", "prompt_template"],
                "properties": {
                    "id": {
                        "type": "string",
                        "description": "Unique routine slug matching [a-zA-Z0-9_.-]{1,128}."
                    },
                    "name": {
                        "type": "string",
                        "description": "Human-readable routine name."
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["readonly", "mutating"],
                        "description": "Execution mode ('readonly' default)."
                    },
                    "triggers": {
                        "type": "array",
                        "description": "One or more cron, interval, at, built_in_event, or mcp_event triggers.",
                        "items": { "type": "object" }
                    },
                    "filter": {
                        "type": "object",
                        "description": "Optional deterministic JSON dot-path predicate filter."
                    },
                    "execution": {
                        "type": "object",
                        "description": "Optional partition_key, debounce_ms, max_batch_wait_ms, concurrency, max_steps, and worktree_ref."
                    },
                    "policy_override": {
                        "type": "object",
                        "description": "Optional allow_only tool glob narrowing and notify_channels."
                    },
                    "prompt_template": {
                        "type": "string",
                        "description": "Markdown playbook prompt template."
                    }
                },
                "additionalProperties": false
            }),
        },
    ])
}

pub async fn exec_routines_list(
    store: &StateStore,
    ctx: &ToolCallContext,
    args: &Value,
) -> Result<String> {
    let status = args
        .get("status")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let resp = store
        .list_routines(&ListRoutinesQuery {
            agent_id: Some(ctx.agent_id.clone()),
            status,
            origin: None,
        })
        .await?;

    Ok(serde_json::to_string_pretty(&resp)?)
}

pub async fn exec_routines_set_cursor(
    store: &StateStore,
    ctx: &ToolCallContext,
    args: &Value,
) -> Result<String> {
    let cursor = args
        .get("cursor")
        .ok_or_else(|| anyhow!("routines.set_cursor requires a 'cursor' field"))?;

    store
        .stage_routine_proposed_cursor(&ctx.run_id, cursor)
        .await?;

    let out = serde_json::to_string(&json!({
        "staged": true,
        "run_id": ctx.run_id,
        "proposed_cursor": cursor,
    }))?;
    store
        .record_tool_receipt(
            &ctx.run_id,
            &ctx.call_id,
            HOST_TOOL_ROUTINES_SET_CURSOR,
            &out,
            false,
        )
        .await?;
    Ok(out)
}

/// Executes `routines.propose` (`WP-10` Hard Invariant #3):
/// - When called after human approval (`record_approval_decision` already flipped the staged
///   `origin = 'agent'` row from `'PENDING_APPROVAL'` to `'ACTIVE'`), confirms `'ACTIVE'` status
///   and records an idempotent tool receipt.
/// - If invoked directly without a prior `APPROVED` approval gate, stages the routine strictly in
///   `'PENDING_APPROVAL'` (`next_fire_at = NULL`) so it can never self-activate autonomously.
pub async fn exec_routines_propose(
    store: &StateStore,
    ctx: &ToolCallContext,
    args: &Value,
) -> Result<String> {
    let spec = parse_and_validate_proposed_routine(&ctx.agent_id, args)?;

    if let Some(existing) = store.get_routine(&spec.id).await? {
        if existing.origin != RoutineOrigin::Agent || existing.agent_id != ctx.agent_id {
            anyhow::bail!(
                "routine '{}' already exists with origin '{}'",
                spec.id,
                existing.origin
            );
        }
        let out = serde_json::to_string(&json!({
            "routine_id": existing.id,
            "status": existing.status.as_str(),
            "next_fire_at": existing.next_fire_at,
        }))?;
        store
            .record_tool_receipt(
                &ctx.run_id,
                &ctx.call_id,
                HOST_TOOL_ROUTINES_PROPOSE,
                &out,
                false,
            )
            .await?;
        return Ok(out);
    }

    let created_by = format!("agent:{}", ctx.agent_id);
    let summary = store
        .create_dynamic_routine(
            &spec,
            RoutineOrigin::Agent,
            &created_by,
            Some(RoutineStatus::PendingApproval),
            StateStore::now_ms(),
        )
        .await?;

    let out = serde_json::to_string(&json!({
        "routine_id": summary.id,
        "status": summary.status,
        "next_fire_at": summary.next_fire_at,
    }))?;
    store
        .record_tool_receipt(
            &ctx.run_id,
            &ctx.call_id,
            HOST_TOOL_ROUTINES_PROPOSE,
            &out,
            false,
        )
        .await?;
    Ok(out)
}
