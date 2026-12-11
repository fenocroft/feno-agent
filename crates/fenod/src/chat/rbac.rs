use feno_protocol::{ChatRbacConfig, RunMode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ChatRole {
    None,
    Viewer,
    Steerer,
    Approver,
}

#[derive(Debug, Clone)]
pub struct ChatRbacEvaluator {
    approvers: Vec<String>,
    steerers: Vec<String>,
    viewers: Vec<String>,
}

impl ChatRbacEvaluator {
    pub fn from_config(cfg: &ChatRbacConfig) -> Self {
        Self {
            approvers: normalize_entries(&cfg.approvers),
            steerers: normalize_entries(&cfg.steerers),
            viewers: normalize_entries(&cfg.viewers),
        }
    }

    pub fn role_for_actor(&self, canonical_actor: &str) -> ChatRole {
        let actor = canonical_actor.trim();
        if actor.is_empty() {
            return ChatRole::None;
        }
        if matches_list(&self.approvers, actor) {
            ChatRole::Approver
        } else if matches_list(&self.steerers, actor) {
            ChatRole::Steerer
        } else if matches_list(&self.viewers, actor) {
            ChatRole::Viewer
        } else {
            ChatRole::None
        }
    }

    pub fn can_trigger(&self, canonical_actor: &str, mode: RunMode) -> bool {
        match mode {
            RunMode::Readonly => matches!(
                self.role_for_actor(canonical_actor),
                ChatRole::Approver | ChatRole::Steerer
            ),
            RunMode::Mutating => self.role_for_actor(canonical_actor) == ChatRole::Approver,
        }
    }

    pub fn can_steer_or_cancel(
        &self,
        canonical_actor: &str,
        run_mode: RunMode,
        created_by_actor: Option<&str>,
    ) -> bool {
        let role = self.role_for_actor(canonical_actor);
        match (run_mode, role) {
            (_, ChatRole::Approver) => true,
            (RunMode::Readonly, ChatRole::Steerer) => {
                created_by_actor.is_none_or(|owner| owner == canonical_actor.trim())
            }
            _ => false,
        }
    }

    pub fn can_decide_approval(&self, canonical_actor: &str) -> bool {
        self.role_for_actor(canonical_actor) == ChatRole::Approver
    }

    /// Returns raw platform-local actor IDs (e.g. `"U049XYZ123"`) listed in `approvers`
    /// for `platform` (e.g. `"slack"`), suitable for `mention_actor_ids` on approval cards.
    pub fn approver_actor_ids_for_platform(&self, platform: &str) -> Vec<String> {
        let prefix = format!("{}:", platform.trim());
        self.approvers
            .iter()
            .filter_map(|entry| entry.strip_prefix(&prefix))
            .filter(|id| !id.is_empty() && *id != "*")
            .map(str::to_string)
            .collect()
    }
}

fn normalize_entries(raw: &[String]) -> Vec<String> {
    raw.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn matches_list(entries: &[String], canonical_actor: &str) -> bool {
    let platform_wildcard = canonical_actor
        .split_once(':')
        .map(|(plat, _)| format!("{plat}:*"));

    entries.iter().any(|pattern| {
        pattern == "*"
            || pattern == canonical_actor
            || platform_wildcard.as_deref() == Some(pattern.as_str())
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedApprovalCommand {
    pub approved: bool,
    pub note: Option<String>,
}

/// Parses a leading `#XXXX <rest>` or `[#XXXX] <rest>` 4-character run short-code prefix
/// used by append-only / threadless messengers like WhatsApp.
pub fn extract_short_code_prefix(text: &str) -> Option<(String, &str)> {
    let trimmed = text.trim_start();
    if let Some(after_hash) = trimmed.strip_prefix('#') {
        let mut chars = after_hash.char_indices();
        let mut end_idx = 0;
        let mut count = 0;
        for (idx, ch) in &mut chars {
            if count < 4 {
                if !ch.is_ascii_alphanumeric() {
                    return None;
                }
                count += 1;
                end_idx = idx + ch.len_utf8();
            } else {
                if !ch.is_whitespace() {
                    return None;
                }
                break;
            }
        }
        if count != 4 {
            return None;
        }
        let code = after_hash[..end_idx].to_ascii_uppercase();
        let rest = after_hash[end_idx..].trim();
        if rest.is_empty() {
            return None;
        }
        return Some((code, rest));
    }

    if let Some(after_open) = trimmed.strip_prefix("[#")
        && let Some((code_part, after_close)) = after_open.split_once(']')
        && code_part.len() == 4
        && code_part.chars().all(|c| c.is_ascii_alphanumeric())
    {
        let rest = after_close.trim();
        if !rest.is_empty() {
            return Some((code_part.to_ascii_uppercase(), rest));
        }
    }

    None
}

/// Parses fallback text approval commands:
/// - `approve` | `yes` | `lgtm` -> `approved: true`
/// - `deny` | `no` | `deny: <reason>` | `reject: <reason>` -> `approved: false, note`
pub fn parse_approval_text_command(text: &str) -> Option<ParsedApprovalCommand> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some((kw, rest)) = trimmed.split_once(':') {
        let kw_lower = kw.trim().to_ascii_lowercase();
        let note = {
            let n = rest.trim();
            (!n.is_empty()).then(|| n.to_string())
        };
        match kw_lower.as_str() {
            "deny" | "reject" => {
                return Some(ParsedApprovalCommand {
                    approved: false,
                    note,
                });
            }
            "approve" | "lgtm" => {
                return Some(ParsedApprovalCommand {
                    approved: true,
                    note,
                });
            }
            _ => {}
        }
    }

    let bare = trimmed
        .trim_end_matches(['.', '!'])
        .trim()
        .to_ascii_lowercase();
    match bare.as_str() {
        "approve" | "approved" | "yes" | "lgtm" => Some(ParsedApprovalCommand {
            approved: true,
            note: None,
        }),
        "deny" | "denied" | "no" | "reject" | "rejected" => Some(ParsedApprovalCommand {
            approved: false,
            note: None,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rbac_matrix_enforces_viewer_steerer_and_approver_boundaries() {
        let eval = ChatRbacEvaluator::from_config(&ChatRbacConfig {
            approvers: vec!["slack:U049ADMIN".into()],
            steerers: vec!["slack:U051DEV".into()],
            viewers: vec!["*".into()],
        });

        assert_eq!(eval.role_for_actor("slack:U049ADMIN"), ChatRole::Approver);
        assert_eq!(eval.role_for_actor("slack:U051DEV"), ChatRole::Steerer);
        assert_eq!(eval.role_for_actor("slack:URANDOM"), ChatRole::Viewer);

        // Viewers cannot trigger, steer, cancel, or decide approvals
        assert!(!eval.can_trigger("slack:URANDOM", RunMode::Readonly));
        assert!(!eval.can_trigger("slack:URANDOM", RunMode::Mutating));
        assert!(!eval.can_steer_or_cancel("slack:URANDOM", RunMode::Readonly, None));
        assert!(!eval.can_decide_approval("slack:URANDOM"));

        // Steerers can trigger readonly & steer own readonly, but never mutating or approvals
        assert!(eval.can_trigger("slack:U051DEV", RunMode::Readonly));
        assert!(!eval.can_trigger("slack:U051DEV", RunMode::Mutating));
        assert!(eval.can_steer_or_cancel(
            "slack:U051DEV",
            RunMode::Readonly,
            Some("slack:U051DEV")
        ));
        assert!(!eval.can_steer_or_cancel(
            "slack:U051DEV",
            RunMode::Readonly,
            Some("slack:U049ADMIN")
        ));
        assert!(!eval.can_steer_or_cancel(
            "slack:U051DEV",
            RunMode::Mutating,
            Some("slack:U051DEV")
        ));
        assert!(!eval.can_decide_approval("slack:U051DEV"));

        // Approvers have full authority
        assert!(eval.can_trigger("slack:U049ADMIN", RunMode::Mutating));
        assert!(eval.can_steer_or_cancel(
            "slack:U049ADMIN",
            RunMode::Mutating,
            Some("slack:U051DEV")
        ));
        assert!(eval.can_decide_approval("slack:U049ADMIN"));
        assert_eq!(
            eval.approver_actor_ids_for_platform("slack"),
            vec!["U049ADMIN".to_string()]
        );
    }

    #[test]
    fn parses_short_codes_and_approval_grammar() {
        assert_eq!(
            extract_short_code_prefix("#8q2k deny: squash commits first"),
            Some(("8Q2K".to_string(), "deny: squash commits first"))
        );
        assert_eq!(
            extract_short_code_prefix("[#8Q2K] also check tests"),
            Some(("8Q2K".to_string(), "also check tests"))
        );
        assert_eq!(extract_short_code_prefix("normal thread message"), None);

        assert_eq!(
            parse_approval_text_command("lgtm!"),
            Some(ParsedApprovalCommand {
                approved: true,
                note: None
            })
        );
        assert_eq!(
            parse_approval_text_command("deny: squash commits first"),
            Some(ParsedApprovalCommand {
                approved: false,
                note: Some("squash commits first".into())
            })
        );
        assert_eq!(
            parse_approval_text_command("reject: keep v1 flag"),
            Some(ParsedApprovalCommand {
                approved: false,
                note: Some("keep v1 flag".into())
            })
        );
        assert_eq!(
            parse_approval_text_command("Don't add a new crate"),
            None
        );
    }
}
