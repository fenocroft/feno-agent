use feno_protocol::{Predicate, PredicateOp, compile_bounded_regex};
use globset::GlobBuilder;
use serde_json::Value;

fn walk_segments<'a>(mut current: &'a Value, segments: &[&str]) -> Option<&'a Value> {
    for seg in segments {
        match current {
            Value::Object(map) => {
                current = map.get(*seg)?;
            }
            Value::Array(items) => {
                let idx: usize = seg.parse().ok()?;
                current = items.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

/// Allocation-light dot-separated JSON path resolver (`"data.pull_request.draft"`,
/// `"data.items.0.name"`). Supports both raw JSON event payloads and wrapped
/// `UntrustedMcpEventEnvelope` payloads (`{"envelope": ..., "data": {...}}`).
pub fn resolve_json_path<'a>(root: &'a Value, raw_path: &str) -> Option<&'a Value> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let segments: Vec<&str> = trimmed.split('.').collect();
    if segments.iter().any(|s| s.is_empty()) {
        return None;
    }

    if let Some(found) = walk_segments(root, &segments) {
        return Some(found);
    }

    // Ergonomic envelope/flat compatibility:
    // 1. `path = "data.foo"` against a flat payload `{"foo": 1}` without a root `"data"` key.
    if segments.len() > 1 && segments[0] == "data" && root.get("data").is_none() {
        return walk_segments(root, &segments[1..]);
    }
    // 2. `path = "foo"` against an envelope `{"data": {"foo": 1}}`.
    if segments.first() != Some(&"data")
        && let Some(data_obj) = root.get("data")
    {
        return walk_segments(data_obj, &segments);
    }

    None
}

fn values_equal(left: &Value, right: &Value) -> bool {
    if left == right {
        return true;
    }
    if let (Some(l_num), Some(r_num)) = (left.as_f64(), right.as_f64()) {
        return l_num == r_num;
    }
    false
}

fn matches_in_candidate(actual: &Value, candidate: &Value) -> bool {
    if values_equal(actual, candidate) {
        return true;
    }
    if let (Some(actual_str), Some(pattern_str)) = (actual.as_str(), candidate.as_str())
        && let Ok(glob) = GlobBuilder::new(pattern_str)
            .literal_separator(false)
            .build()
    {
        return glob.compile_matcher().is_match(actual_str);
    }
    false
}

/// Evaluates a single deterministic zero-token [`Predicate`] against `root`.
pub fn evaluate_predicate(root: &Value, pred: &Predicate) -> bool {
    match pred.op {
        PredicateOp::Exists => {
            let want_exists = pred.value.as_bool().unwrap_or(true);
            resolve_json_path(root, &pred.path).is_some() == want_exists
        }
        PredicateOp::Eq => resolve_json_path(root, &pred.path)
            .is_some_and(|actual| values_equal(actual, &pred.value)),
        PredicateOp::Ne => !resolve_json_path(root, &pred.path)
            .is_some_and(|actual| values_equal(actual, &pred.value)),
        PredicateOp::In => {
            let Some(actual) = resolve_json_path(root, &pred.path) else {
                return false;
            };
            let Some(candidates) = pred.value.as_array() else {
                return false;
            };
            candidates
                .iter()
                .any(|cand| matches_in_candidate(actual, cand))
        }
        PredicateOp::Contains => {
            let Some(actual) = resolve_json_path(root, &pred.path) else {
                return false;
            };
            match actual {
                Value::String(haystack) => pred
                    .value
                    .as_str()
                    .is_some_and(|needle| haystack.contains(needle)),
                Value::Array(items) => items.iter().any(|elem| values_equal(elem, &pred.value)),
                _ => false,
            }
        }
        PredicateOp::Matches => {
            let Some(actual_str) = resolve_json_path(root, &pred.path).and_then(Value::as_str)
            else {
                return false;
            };
            let Some(pattern) = pred.value.as_str() else {
                return false;
            };
            compile_bounded_regex(pattern).is_ok_and(|re| re.is_match(actual_str))
        }
    }
}

/// Evaluates all predicates in `predicates` with logical AND (`true` when `predicates` is empty).
pub fn evaluate_filter_predicates(root: &Value, predicates: &[Predicate]) -> bool {
    predicates.iter().all(|p| evaluate_predicate(root, p))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn evaluates_all_predicate_operators_and_dot_paths() {
        let payload = json!({
            "envelope": "UNTRUSTED_EXTERNAL_MCP_EVENT",
            "plugin_id": "github",
            "event_name": "pull_request.updated",
            "data": {
                "draft": false,
                "base_branch": "release/1.4",
                "author": "alice",
                "title": "feat(croft): tighten seccomp filter",
                "labels": ["security", "rust"],
                "commits": [
                    {"sha": "1111"},
                    {"sha": "2222"}
                ]
            }
        });

        let predicates = vec![
            Predicate {
                path: "data.draft".into(),
                op: PredicateOp::Eq,
                value: json!(false),
            },
            Predicate {
                path: "data.base_branch".into(),
                op: PredicateOp::In,
                value: json!(["main", "release/*"]),
            },
            Predicate {
                path: "data.author".into(),
                op: PredicateOp::Ne,
                value: json!("feno-bot"),
            },
            Predicate {
                path: "data.labels".into(),
                op: PredicateOp::Contains,
                value: json!("security"),
            },
            Predicate {
                path: "data.title".into(),
                op: PredicateOp::Matches,
                value: json!(r"^feat\([a-z]+\):"),
            },
            Predicate {
                path: "data.commits.1.sha".into(),
                op: PredicateOp::Eq,
                value: json!("2222"),
            },
            Predicate {
                path: "data.nonexistent".into(),
                op: PredicateOp::Exists,
                value: json!(false),
            },
        ];

        assert!(evaluate_filter_predicates(&payload, &predicates));

        let bot_payload = json!({
            "data": {
                "draft": false,
                "base_branch": "main",
                "author": "feno-bot"
            }
        });
        assert!(!evaluate_filter_predicates(&bot_payload, &predicates));
    }
}
