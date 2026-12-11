use feno_protocol::{ContentBlock, RunMode, RunStepDto, UpsertStatusArgs};
use serde_json::Value;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

pub const MAX_OUTBOX_RETRIES: i64 = 8;

/// Computes the outbox retry backoff delay (`2s -> 5s -> 15s -> 60s`, max 8 retries).
/// Returns `None` once `next_retry_count > MAX_OUTBOX_RETRIES`.
pub fn outbox_retry_delay(next_retry_count: i64) -> Option<Duration> {
    match next_retry_count {
        ..=0 => Some(Duration::ZERO),
        1 => Some(Duration::from_secs(2)),
        2 => Some(Duration::from_secs(5)),
        3 => Some(Duration::from_secs(15)),
        4..=MAX_OUTBOX_RETRIES => Some(Duration::from_secs(60)),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BindingKey {
    pub run_id: String,
    pub plugin_id: String,
    pub channel_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusSnapshot {
    pub run_id: String,
    pub short_code: String,
    pub agent_id: String,
    pub mode: RunMode,
    pub state: String,
    pub goal: String,
    pub step_current: i64,
    pub step_budget: usize,
    pub active_tool: Option<String>,
    pub cache_hit_pct: u8,
    pub show_cancel_button: bool,
}

impl StatusSnapshot {
    pub fn into_upsert_args(
        self,
        channel_id: String,
        thread_id: Option<String>,
        status_msg_id: Option<String>,
    ) -> UpsertStatusArgs {
        UpsertStatusArgs {
            channel_id,
            thread_id,
            status_msg_id,
            run_id: self.run_id,
            short_code: self.short_code,
            agent_id: self.agent_id,
            mode: self.mode,
            state: self.state,
            goal: self.goal,
            step_current: self.step_current,
            step_budget: self.step_budget,
            active_tool: self.active_tool,
            cache_hit_pct: self.cache_hit_pct,
            show_cancel_button: self.show_cancel_button,
        }
    }
}

#[derive(Debug, Default)]
struct SlotState {
    last_sent_at: Option<Instant>,
    dirty: Option<StatusSnapshot>,
    next_flush_at: Option<Instant>,
}

/// Per-thread token-bucket status coalescer:
/// - Enforces at most 1 `feno_chat.upsert_status` call per `edit_interval` (`3000 ms` default)
///   for `supports_live_edits == true` plugins, coalescing bursts into a single trailing flush.
/// - Completely suppresses intermediate step updates for `supports_live_edits == false` plugins.
pub struct StatusCoalescer {
    edit_interval: Duration,
    live_edit_plugins: HashMap<String, bool>,
    slots: HashMap<BindingKey, SlotState>,
}

impl StatusCoalescer {
    pub fn new(edit_interval: Duration, live_edit_plugins: HashMap<String, bool>) -> Self {
        Self {
            edit_interval,
            live_edit_plugins,
            slots: HashMap::new(),
        }
    }

    pub fn edit_interval(&self) -> Duration {
        self.edit_interval
    }

    pub fn supports_live_edits(&self, plugin_id: &str) -> bool {
        self.live_edit_plugins
            .get(plugin_id)
            .copied()
            .unwrap_or(false)
    }

    pub fn note_sent(&mut self, key: BindingKey, now: Instant) {
        if !self.supports_live_edits(&key.plugin_id) {
            return;
        }
        let slot = self.slots.entry(key).or_default();
        slot.last_sent_at = Some(now);
        slot.dirty = None;
        slot.next_flush_at = None;
    }

    /// Submits a step snapshot. Returns `Some(snapshot)` if the token bucket allows immediate
    /// transmission, or `None` if coalesced into `dirty` (or suppressed because `supports_live_edits == false`).
    pub fn submit_step(
        &mut self,
        key: BindingKey,
        snapshot: StatusSnapshot,
        now: Instant,
    ) -> Option<StatusSnapshot> {
        if !self.supports_live_edits(&key.plugin_id) {
            return None;
        }

        let slot = self.slots.entry(key).or_default();
        match slot.last_sent_at {
            None => {
                slot.last_sent_at = Some(now);
                slot.dirty = None;
                slot.next_flush_at = None;
                Some(snapshot)
            }
            Some(last) if now.saturating_duration_since(last) >= self.edit_interval => {
                slot.last_sent_at = Some(now);
                slot.dirty = None;
                slot.next_flush_at = None;
                Some(snapshot)
            }
            Some(last) => {
                slot.dirty = Some(snapshot);
                slot.next_flush_at = Some(last + self.edit_interval);
                None
            }
        }
    }

    /// Extracts all dirty status edits whose throttle window has elapsed as of `now`.
    pub fn take_due_flushes(&mut self, now: Instant) -> Vec<(BindingKey, StatusSnapshot)> {
        let mut due = Vec::new();
        for (key, slot) in &mut self.slots {
            if slot.dirty.is_some()
                && slot.next_flush_at.is_some_and(|deadline| now >= deadline)
                && let Some(snap) = slot.dirty.take()
            {
                slot.last_sent_at = Some(now);
                slot.next_flush_at = None;
                due.push((key.clone(), snap));
            }
        }
        due
    }

    /// Immediately drains any pending dirty status edits for `run_id` (used prior to milestone
    /// transitions like `APPROVAL_REQUESTED`).
    pub fn flush_run_immediate(
        &mut self,
        run_id: &str,
        now: Instant,
    ) -> Vec<(BindingKey, StatusSnapshot)> {
        let mut out = Vec::new();
        for (key, slot) in &mut self.slots {
            if key.run_id == run_id
                && let Some(snap) = slot.dirty.take()
            {
                slot.last_sent_at = Some(now);
                slot.next_flush_at = None;
                out.push((key.clone(), snap));
            }
        }
        out
    }

    pub fn clear_run(&mut self, run_id: &str) {
        self.slots.retain(|k, _| k.run_id != run_id);
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.slots
            .values()
            .filter(|s| s.dirty.is_some())
            .filter_map(|s| s.next_flush_at)
            .min()
    }
}

/// Formats a concise `active_tool` summary (e.g. `"shell.exec (cargo test -p fenod)"`) from a committed step.
pub fn summarize_step_active_tool(step: &RunStepDto) -> Option<String> {
    if step.kind == "COMPACTION" {
        return Some("compacting context".to_string());
    }

    for block in step.turn.blocks.iter().rev() {
        if let ContentBlock::ToolUse { name, input, .. } = block {
            for key in ["cmd", "path", "query", "branch", "title", "topic", "issue_id", "key"] {
                if let Some(arg) = input.get(key).and_then(Value::as_str) {
                    let trimmed = arg.trim();
                    if !trimmed.is_empty() {
                        let first_line = trimmed.lines().next().unwrap_or(trimmed).trim();
                        let preview: String = first_line.chars().take(60).collect();
                        return Some(format!("{name} ({preview})"));
                    }
                }
            }
            return Some(name.clone());
        }
    }

    None
}

pub fn compute_cache_hit_pct(prompt_tokens: i64, cached_tokens: i64) -> u8 {
    if prompt_tokens <= 0 || cached_tokens <= 0 {
        0
    } else {
        ((cached_tokens * 100) / prompt_tokens).clamp(0, 100) as u8
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(step: i64) -> StatusSnapshot {
        StatusSnapshot {
            run_id: "01JF8Q9M2P7X4R3K8Q2K".into(),
            short_code: "8Q2K".into(),
            agent_id: "core-maintainer".into(),
            mode: RunMode::Mutating,
            state: "RUNNING".into(),
            goal: "Fix proxy".into(),
            step_current: step,
            step_budget: 25,
            active_tool: Some(format!("fs.read_range (step {step})")),
            cache_hit_pct: 90,
            show_cancel_button: true,
        }
    }

    #[test]
    fn coalesces_bursts_and_suppresses_non_live_edit_plugins() {
        let mut plugins = HashMap::new();
        plugins.insert("slack".to_string(), true);
        plugins.insert("whatsapp".to_string(), false);

        let mut coalescer = StatusCoalescer::new(Duration::from_millis(3000), plugins);
        let t0 = Instant::now();

        let slack_key = BindingKey {
            run_id: "r1".into(),
            plugin_id: "slack".into(),
            channel_id: "C1".into(),
        };
        let wa_key = BindingKey {
            run_id: "r1".into(),
            plugin_id: "whatsapp".into(),
            channel_id: "+16035550199".into(),
        };

        // First Slack step fires immediately; WhatsApp is suppressed.
        assert!(coalescer.submit_step(slack_key.clone(), snap(1), t0).is_some());
        assert!(coalescer.submit_step(wa_key.clone(), snap(1), t0).is_none());

        // 14 rapid follow-up steps inside 400ms are coalesced in memory.
        for s in 2..=15 {
            let now = t0 + Duration::from_millis((s as u64) * 25);
            assert!(coalescer.submit_step(slack_key.clone(), snap(s), now).is_none());
            assert!(coalescer.submit_step(wa_key.clone(), snap(s), now).is_none());
        }

        // Not due yet at t0 + 500ms
        assert!(coalescer.take_due_flushes(t0 + Duration::from_millis(500)).is_empty());

        // Single trailing flush fires at t0 + 3000ms carrying step 15!
        let flushed = coalescer.take_due_flushes(t0 + Duration::from_millis(3000));
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].0, slack_key);
        assert_eq!(flushed[0].1.step_current, 15);
    }
}
