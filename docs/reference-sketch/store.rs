use crate::types::*;
use anyhow::Result;
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{path::Path, str::FromStr, time::Duration};
use ulid::Ulid;

#[derive(Clone)]
pub struct StateStore {
    writer: SqlitePool,
    reader: SqlitePool,
}

#[derive(Debug, Clone)]
pub struct ActiveRun {
    pub id: String,
    pub agent_id: String,
    pub mode: String,
    pub goal_summary: String,
    pub step_count: i64,
    pub last_prompt_tokens: i64,
}

impl StateStore {
    pub async fn open(db_path: &Path) -> Result<Self> {
        let base_opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", db_path.display()))?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5))
            .pragma("temp_store", "MEMORY")
            .pragma("mmap_size", "268435456");

        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(base_opts.clone())
            .await?;

        let reader = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(base_opts.read_only(true))
            .await?;

        Ok(Self { writer, reader })
    }

    pub fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock before epoch")
            .as_millis() as i64
    }

    /// Atomically claims the next eligible QUEUED run (or expired crashed RUNNING lease).
    pub async fn claim_next_run(&self, lease_ms: i64) -> Result<Option<ActiveRun>> {
        let now = Self::now_ms();
        let lease_until = now + lease_ms;
        let mut tx = self.writer.begin().await?;

        let row = sqlx::query(
            "SELECT id, agent_id, mode, goal_summary, step_count, prompt_tokens
             FROM runs
             WHERE state = 'QUEUED'
                OR (state = 'RUNNING' AND lease_expires_at < ?1)
             ORDER BY updated_at ASC
             LIMIT 1",
        )
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let run_id: String = row.get("id");
        sqlx::query(
            "UPDATE runs
             SET state = 'RUNNING', lease_expires_at = ?1, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(lease_until)
        .bind(now)
        .bind(&run_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(Some(ActiveRun {
            id: run_id,
            agent_id: row.get("agent_id"),
            mode: row.get("mode"),
            goal_summary: row.get("goal_summary"),
            step_count: row.get("step_count"),
            last_prompt_tokens: row.get("prompt_tokens"),
        }))
    }

    pub async fn renew_lease(&self, run_id: &str, lease_ms: i64) -> Result<()> {
        let now = Self::now_ms();
        sqlx::query("UPDATE runs SET lease_expires_at = ?1, updated_at = ?2 WHERE id = ?3")
            .bind(now + lease_ms)
            .bind(now)
            .bind(run_id)
            .execute(&self.writer)
            .await?;
        Ok(())
    }

    pub async fn load_active_turns(&self, run_id: &str) -> Result<(i64, Vec<CanonicalTurn>)> {
        let rows = sqlx::query(
            "SELECT seq, content_json
             FROM run_steps
             WHERE run_id = ?1 AND compacted_by_seq IS NULL
             ORDER BY seq ASC",
        )
        .bind(run_id)
        .fetch_all(&self.reader)
        .await?;

        let mut max_seq = 0_i64;
        let mut turns = Vec::with_capacity(rows.len());
        for row in rows {
            let seq: i64 = row.get("seq");
            let content_json: String = row.get("content_json");
            max_seq = max_seq.max(seq);
            turns.push(serde_json::from_str(&content_json)?);
        }
        Ok((max_seq, turns))
    }

    pub async fn find_step_by_idempotency(&self, key: &str) -> Result<Option<CanonicalTurn>> {
        let row = sqlx::query("SELECT content_json FROM run_steps WHERE idempotency_key = ?1")
            .bind(key)
            .fetch_optional(&self.reader)
            .await?;

        match row {
            Some(r) => {
                let raw: String = r.get("content_json");
                Ok(Some(serde_json::from_str(&raw)?))
            }
            None => Ok(None),
        }
    }

    /// Appends a step and optionally drains queued human steering messages into the same User turn.
    pub async fn append_step_with_steering(
        &self,
        run_id: &str,
        kind: &str,
        idempotency_key: &str,
        model_id: Option<&str>,
        mut turn: CanonicalTurn,
        usage: Option<&TokenUsage>,
        duration_ms: i64,
        drain_steering: bool,
    ) -> Result<i64> {
        let now = Self::now_ms();
        let mut tx = self.writer.begin().await?;

        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;

        if drain_steering && turn.role == Role::User {
            let steering_rows = sqlx::query(
                "SELECT id, author, message
                 FROM run_steering
                 WHERE run_id = ?1 AND consumed_by_seq IS NULL
                 ORDER BY created_at ASC",
            )
            .bind(run_id)
            .fetch_all(&mut *tx)
            .await?;

            for srow in steering_rows {
                let sid: String = srow.get("id");
                let author: String = srow.get("author");
                let msg: String = srow.get("message");
                turn.blocks.push(ContentBlock::Text {
                    text: format!("[USER STEERING ({author})]: {msg}"),
                });
                sqlx::query("UPDATE run_steering SET consumed_by_seq = ?1 WHERE id = ?2")
                    .bind(next_seq)
                    .bind(sid)
                    .execute(&mut *tx)
                    .await?;
            }
        }

        let content_json = serde_json::to_string(&turn)?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, model_id, content_json, duration_ms, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(run_id)
        .bind(next_seq)
        .bind(kind)
        .bind(idempotency_key)
        .bind(model_id)
        .bind(&content_json)
        .bind(duration_ms)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let (p_tok, c_tok, out_tok) = usage
            .map(|u| (u.prompt_tokens, u.cached_tokens, u.completion_tokens))
            .unwrap_or((0, 0, 0));

        sqlx::query(
            "UPDATE runs
             SET step_count = step_count + 1,
                 prompt_tokens = CASE WHEN ?1 > 0 THEN ?1 ELSE prompt_tokens END,
                 cached_tokens = cached_tokens + ?2,
                 completion_tokens = completion_tokens + ?3,
                 updated_at = ?4
             WHERE id = ?5",
        )
        .bind(p_tok)
        .bind(c_tok)
        .bind(out_tok)
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(next_seq)
    }

    pub async fn park_for_approval(
        &self,
        run_id: &str,
        step_seq: i64,
        tool_use_id: &str,
        tool_name: &str,
        tool_args: &serde_json::Value,
        risk_summary: &str,
        ttl_ms: i64,
    ) -> Result<String> {
        let now = Self::now_ms();
        let approval_id = Ulid::new().to_string();
        let args_json = serde_json::to_string(tool_args)?;
        let mut tx = self.writer.begin().await?;

        sqlx::query(
            "INSERT INTO approvals
                (id, run_id, step_seq, tool_use_id, tool_name, tool_args_json, risk_summary, decision, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'PENDING', ?8)",
        )
        .bind(&approval_id)
        .bind(run_id)
        .bind(step_seq)
        .bind(tool_use_id)
        .bind(tool_name)
        .bind(&args_json)
        .bind(risk_summary)
        .bind(now + ttl_ms)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE runs
             SET state = 'WAITING_APPROVAL', lease_expires_at = NULL, updated_at = ?1
             WHERE id = ?2",
        )
        .bind(now)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(approval_id)
    }

    pub async fn get_approval_decision(
        &self,
        run_id: &str,
        step_seq: i64,
        tool_use_id: &str,
    ) -> Result<Option<(String, Option<String>)>> {
        let row = sqlx::query(
            "SELECT decision, decision_note
             FROM approvals
             WHERE run_id = ?1 AND step_seq = ?2 AND tool_use_id = ?3",
        )
        .bind(run_id)
        .bind(step_seq)
        .bind(tool_use_id)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.map(|r| (r.get("decision"), r.get("decision_note"))))
    }

    pub async fn compact_older_steps(
        &self,
        run_id: &str,
        up_to_seq: i64,
        summary_markdown: &str,
    ) -> Result<i64> {
        let now = Self::now_ms();
        let compaction_turn = CanonicalTurn {
            role: Role::User,
            blocks: vec![ContentBlock::Text {
                text: format!("## Prior Execution Checkpoint Summary\n{summary_markdown}"),
            }],
        };
        let content_json = serde_json::to_string(&compaction_turn)?;
        let mut tx = self.writer.begin().await?;

        let new_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_steps WHERE run_id = ?1",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO run_steps
                (run_id, seq, kind, idempotency_key, content_json, created_at)
             VALUES (?1, ?2, 'COMPACTION', ?3, ?4, ?5)",
        )
        .bind(run_id)
        .bind(new_seq)
        .bind(format!("compact:{run_id}:{up_to_seq}"))
        .bind(&content_json)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE run_steps
             SET compacted_by_seq = ?1
             WHERE run_id = ?2 AND seq <= ?3 AND compacted_by_seq IS NULL",
        )
        .bind(new_seq)
        .bind(run_id)
        .bind(up_to_seq)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(new_seq)
    }

    pub async fn transition_run_state(&self, run_id: &str, new_state: &str) -> Result<()> {
        sqlx::query(
            "UPDATE runs
             SET state = ?1, lease_expires_at = NULL, updated_at = ?2
             WHERE id = ?3",
        )
        .bind(new_state)
        .bind(Self::now_ms())
        .bind(run_id)
        .execute(&self.writer)
        .await?;
        Ok(())
    }
}
