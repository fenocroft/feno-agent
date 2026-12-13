use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, str::FromStr};
use ts_rs::TS;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename = "MessageRole")]
pub enum Role {
    User,
    Assistant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Mutating,
    Readonly,
}

impl RunMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Mutating => "mutating",
            Self::Readonly => "readonly",
        }
    }

    pub fn is_mutating(&self) -> bool {
        matches!(self, Self::Mutating)
    }

    pub fn is_readonly(&self) -> bool {
        matches!(self, Self::Readonly)
    }
}

impl fmt::Display for RunMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RunMode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "mutating" => Ok(Self::Mutating),
            "readonly" => Ok(Self::Readonly),
            other => anyhow::bail!("invalid run mode '{other}'; expected 'mutating' or 'readonly'"),
        }
    }
}

/// Normalized block union persisted in `run_steps.content_json`.
/// Bridges OpenAI's separate `tool` role / Responses items and Anthropic's content-block model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Reasoning {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        signature: Option<String>,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: String,
        is_error: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, TS)]
pub struct CanonicalTurn {
    pub role: Role,
    pub blocks: Vec<ContentBlock>,
}

impl CanonicalTurn {
    pub fn user_text(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            blocks: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    pub fn assistant_text(text: impl Into<String>) -> Self {
        Self {
            role: Role::Assistant,
            blocks: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    pub fn has_tool_use(&self) -> bool {
        self.blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolUse { .. }))
    }

    pub fn has_tool_result(&self) -> bool {
        self.blocks
            .iter()
            .any(|b| matches!(b, ContentBlock::ToolResult { .. }))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub json_schema: Value,
}

impl ToolSpec {
    pub fn canonicalized(mut self) -> Self {
        self.json_schema = canonicalize_json(self.json_schema);
        self
    }
}

/// Sorts tools alphabetically by `name` and recursively canonicalizes every `json_schema`
/// so prompt prefixes stay byte-identical across turns and daemon restarts.
pub fn canonicalize_tool_specs(tools: impl IntoIterator<Item = ToolSpec>) -> Vec<ToolSpec> {
    let mut out: Vec<ToolSpec> = tools.into_iter().map(ToolSpec::canonicalized).collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Enforces strict byte-prefix ordering:
/// Block A: [system_instructions + repo_map] -> Block B: [active_goal_and_notes] -> Block C: [turns]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextPayload {
    pub system_instructions: String,
    pub repo_map: String,
    pub active_goal_and_notes: String,
    pub tools: Vec<ToolSpec>,
    pub turns: Vec<CanonicalTurn>,
    pub max_output_tokens: u32,
    pub temperature: f32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub prompt_tokens: i64,
    pub cached_tokens: i64,
    pub completion_tokens: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    ToolUse,
    MaxTokens,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelOutput {
    pub model_id: String,
    pub blocks: Vec<ContentBlock>,
    pub stop_reason: StopReason,
    pub usage: TokenUsage,
}

/// Recursively sorts JSON object keys via `BTreeMap` so schema serialization is deterministic.
pub fn canonicalize_json(val: Value) -> Value {
    match val {
        Value::Object(map) => {
            let mut sorted: BTreeMap<String, Value> = BTreeMap::new();
            for (k, v) in map {
                sorted.insert(k, canonicalize_json(v));
            }
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(arr) => Value::Array(arr.into_iter().map(canonicalize_json).collect()),
        other => other,
    }
}

/// Returns true if a tool name performs external or workspace mutations and must be omitted
/// from `readonly` runs.
pub fn is_mutating_tool_name(name: &str) -> bool {
    matches!(name, "fs.apply_patch" | "memory.upsert_note")
        || name.starts_with("git.remote.")
        || name.starts_with("scm.")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonicalize_json_produces_identical_bytes_regardless_of_insertion_order() {
        let mut outer_a = serde_json::Map::new();
        outer_a.insert("z_field".into(), json!(1));
        let mut nested_a = serde_json::Map::new();
        nested_a.insert("beta".into(), json!(true));
        nested_a.insert("alpha".into(), json!("x"));
        outer_a.insert("a_nested".into(), Value::Object(nested_a));
        outer_a.insert(
            "m_list".into(),
            json!([{"second": 2, "first": 1}, {"y": "b", "x": "a"}]),
        );

        let mut outer_b = serde_json::Map::new();
        outer_b.insert(
            "m_list".into(),
            json!([{"first": 1, "second": 2}, {"x": "a", "y": "b"}]),
        );
        let mut nested_b = serde_json::Map::new();
        nested_b.insert("alpha".into(), json!("x"));
        nested_b.insert("beta".into(), json!(true));
        outer_b.insert("a_nested".into(), Value::Object(nested_b));
        outer_b.insert("z_field".into(), json!(1));

        let bytes_a = serde_json::to_vec(&canonicalize_json(Value::Object(outer_a))).unwrap();
        let bytes_b = serde_json::to_vec(&canonicalize_json(Value::Object(outer_b))).unwrap();
        assert_eq!(bytes_a, bytes_b);

        let rendered = String::from_utf8(bytes_a).unwrap();
        assert!(rendered.find("\"a_nested\"").unwrap() < rendered.find("\"m_list\"").unwrap());
        assert!(rendered.find("\"m_list\"").unwrap() < rendered.find("\"z_field\"").unwrap());
        assert!(rendered.find("\"alpha\"").unwrap() < rendered.find("\"beta\"").unwrap());
    }

    #[test]
    fn canonicalize_tool_specs_sorts_by_name_and_schema_keys() {
        let tools = vec![
            ToolSpec {
                name: "shell.exec".into(),
                description: "run".into(),
                json_schema: json!({"required": ["cmd"], "properties": {"cmd": {"type": "string"}}}),
            },
            ToolSpec {
                name: "fs.read_range".into(),
                description: "read".into(),
                json_schema: json!({"type": "object", "additionalProperties": false}),
            },
        ];

        let sorted = canonicalize_tool_specs(tools);
        assert_eq!(sorted[0].name, "fs.read_range");
        assert_eq!(sorted[1].name, "shell.exec");

        let s0 = serde_json::to_string(&sorted[0].json_schema).unwrap();
        assert!(s0.find("\"additionalProperties\"").unwrap() < s0.find("\"type\"").unwrap());
    }

    #[test]
    fn canonical_turn_roundtrip_serde() {
        let turn = CanonicalTurn {
            role: Role::Assistant,
            blocks: vec![
                ContentBlock::Reasoning {
                    text: "checking".into(),
                    signature: Some("sig123".into()),
                },
                ContentBlock::ToolUse {
                    id: "call_1".into(),
                    name: "fs.list_dir".into(),
                    input: json!({"path": "."}),
                },
            ],
        };
        let raw = serde_json::to_string(&turn).unwrap();
        let decoded: CanonicalTurn = serde_json::from_str(&raw).unwrap();
        assert_eq!(turn, decoded);
        assert!(decoded.has_tool_use());
    }
}
