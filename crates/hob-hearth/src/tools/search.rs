use crate::{
    HearthError, HearthResult,
    server::ActiveRequest,
    tools::{HearthContext, RawToolOutcome, fs::resolve_workspace_path},
};
use serde::Deserialize;
use serde_json::Value;
use std::{path::Path, process::Stdio, sync::Arc};
use tokio::{io::AsyncReadExt, process::Command};
use tree_sitter::{Language, Node, Parser};

#[derive(Debug, Deserialize)]
struct RipgrepArgs {
    pattern: String,
    path: Option<String>,
    glob: Option<String>,
    max_matches: Option<usize>,
    #[serde(default)]
    literal: bool,
}

pub async fn ripgrep(
    ctx: &HearthContext,
    args: &Value,
    active: &Arc<ActiveRequest>,
) -> HearthResult<RawToolOutcome> {
    let parsed: RipgrepArgs = serde_json::from_value(args.clone())
        .map_err(|e| HearthError::InvalidArguments(format!("search.ripgrep: {e}")))?;

    if parsed.pattern.is_empty() {
        return Err(HearthError::InvalidArguments(
            "search.ripgrep pattern must not be empty".to_string(),
        ));
    }

    let max_matches = parsed.max_matches.unwrap_or(100).clamp(1, 5000);
    let target_rel = parsed.path.as_deref().unwrap_or(".");
    let target = resolve_workspace_path(ctx, target_rel, true)?;

    let mut cmd = Command::new("rg");
    cmd.arg("--json")
        .arg("--line-number")
        .arg("--color=never")
        .current_dir(ctx.workspace_dir())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);

    if parsed.literal {
        cmd.arg("-F");
    }
    if let Some(glob) = parsed.glob.as_deref()
        && !glob.trim().is_empty()
    {
        cmd.arg("-g").arg(glob);
    }
    cmd.arg("--").arg(&parsed.pattern).arg(&target);

    let mut child = cmd.spawn().map_err(|e| {
        HearthError::ToolFailed(format!("failed to execute 'rg' (ripgrep): {e}"))
    })?;

    if let Some(pid) = child.id() {
        active.register_pgid(pid as libc::pid_t);
    }

    let mut stdout_pipe = child.stdout.take().expect("stdout piped");
    let mut stderr_pipe = child.stderr.take().expect("stderr piped");

    let stdout_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stdout_pipe.read_to_end(&mut buf).await;
        buf
    });
    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stderr_pipe.read_to_end(&mut buf).await;
        buf
    });

    let status = tokio::select! {
        _ = active.cancel.cancelled() => {
            if let Some(pgid) = active.current_pgid() {
                crate::tools::shell::terminate_pgid_and_reap(&mut child, pgid).await;
            }
            active.clear_pgid();
            return Err(HearthError::Cancelled);
        }
        res = child.wait() => {
            active.clear_pgid();
            res?
        }
    };

    let stdout_bytes = stdout_task.await.unwrap_or_default();
    let stderr_bytes = stderr_task.await.unwrap_or_default();

    let exit_code = status.code().unwrap_or(-1);
    if exit_code == 2 || (exit_code != 0 && exit_code != 1) {
        let err_msg = String::from_utf8_lossy(&stderr_bytes).trim().to_string();
        return Ok(RawToolOutcome::err(if err_msg.is_empty() {
            format!("rg failed with exit code {exit_code}")
        } else {
            err_msg
        }));
    }

    let stdout_str = String::from_utf8_lossy(&stdout_bytes);
    let mut matches = Vec::new();
    let mut truncated_matches = false;

    for raw_line in stdout_str.lines() {
        let Ok(event) = serde_json::from_str::<Value>(raw_line) else {
            continue;
        };
        if event.get("type").and_then(Value::as_str) != Some("match") {
            continue;
        }
        if matches.len() >= max_matches {
            truncated_matches = true;
            break;
        }
        let Some(data) = event.get("data") else {
            continue;
        };
        let file_text = data
            .pointer("/path/text")
            .and_then(Value::as_str)
            .unwrap_or("");
        let rel_path = Path::new(file_text)
            .strip_prefix(ctx.workspace_dir())
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| file_text.to_string());
        let line_no = data
            .get("line_number")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let line_body = data
            .pointer("/lines/text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim_end_matches(['\r', '\n']);

        matches.push(format!("{rel_path}:{line_no}: {line_body}"));
    }

    if matches.is_empty() {
        return Ok(RawToolOutcome::ok("No matches found."));
    }

    if truncated_matches {
        matches.push(format!(
            "[... limited to max_matches={max_matches}; narrow pattern or path for more ...]"
        ));
    }

    Ok(RawToolOutcome::ok(matches.join("\n")))
}

#[derive(Debug, Deserialize)]
struct FileOutlineArgs {
    path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutlineLang {
    Rust,
    Go,
    TypeScript,
    Tsx,
    Python,
}

impl OutlineLang {
    fn from_path(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        match ext.as_str() {
            "rs" => Some(Self::Rust),
            "go" => Some(Self::Go),
            "ts" | "mts" | "cts" => Some(Self::TypeScript),
            "tsx" => Some(Self::Tsx),
            "py" | "pyi" => Some(Self::Python),
            _ => None,
        }
    }

    fn ts_language(self) -> Language {
        match self {
            Self::Rust => tree_sitter_rust::LANGUAGE.into(),
            Self::Go => tree_sitter_go::LANGUAGE.into(),
            Self::TypeScript => tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
            Self::Tsx => tree_sitter_typescript::LANGUAGE_TSX.into(),
            Self::Python => tree_sitter_python::LANGUAGE.into(),
        }
    }
}

pub async fn file_outline(ctx: &HearthContext, args: &Value) -> HearthResult<RawToolOutcome> {
    let parsed: FileOutlineArgs = serde_json::from_value(args.clone())
        .map_err(|e| HearthError::InvalidArguments(format!("search.file_outline: {e}")))?;

    let target = resolve_workspace_path(ctx, &parsed.path, true)?;
    let lang = OutlineLang::from_path(&target).ok_or_else(|| {
        HearthError::ToolFailed(format!(
            "unsupported file extension for '{}'; supported extensions: .rs, .go, .ts, .tsx, .py",
            parsed.path
        ))
    })?;

    let source = tokio::fs::read_to_string(&target).await?;
    let outline = extract_outline(&source, lang)?;
    if outline.is_empty() {
        return Ok(RawToolOutcome::ok("No top-level symbols found."));
    }
    Ok(RawToolOutcome::ok(outline.join("\n")))
}

fn extract_outline(source: &str, lang: OutlineLang) -> HearthResult<Vec<String>> {
    let mut parser = Parser::new();
    parser
        .set_language(&lang.ts_language())
        .map_err(|e| HearthError::ToolFailed(format!("failed loading tree-sitter grammar: {e}")))?;

    let tree = parser
        .parse(source, None)
        .ok_or_else(|| HearthError::ToolFailed("tree-sitter failed to parse file".to_string()))?;

    let mut out = Vec::new();
    let root = tree.root_node();

    match lang {
        OutlineLang::Rust => collect_rust(root, source, 0, &mut out),
        OutlineLang::Go => collect_go(root, source, 0, &mut out),
        OutlineLang::TypeScript | OutlineLang::Tsx => collect_ts(root, source, 0, &mut out),
        OutlineLang::Python => collect_python(root, source, 0, &mut out),
    }

    Ok(out)
}

fn emit_line(out: &mut Vec<String>, line_1based: usize, indent: usize, sig: &str) {
    let cleaned = collapse_ws(sig);
    if !cleaned.is_empty() {
        let pad = "  ".repeat(indent);
        out.push(format!("{line_1based}: {pad}{cleaned}"));
    }
}

fn collapse_ws(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .trim_end_matches('{')
        .trim_end_matches(';')
        .trim();
    let mut out = String::with_capacity(trimmed.len());
    let mut prev_ws = false;
    for ch in trimmed.chars() {
        if ch.is_whitespace() {
            if !prev_ws {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    out
}

fn slice_header<'a>(source: &'a str, start_byte: usize, node: Node<'_>, body_field: &str) -> &'a str {
    let end_byte = node
        .child_by_field_name(body_field)
        .map(|b| b.start_byte())
        .unwrap_or_else(|| node.end_byte());
    &source[start_byte..end_byte.max(start_byte)]
}

fn collect_rust(parent: Node<'_>, source: &str, indent: usize, out: &mut Vec<String>) {
    let mut cursor = parent.walk();
    for child in parent.named_children(&mut cursor) {
        let line = child.start_position().row + 1;
        match child.kind() {
            "function_item"
            | "function_signature_item"
            | "struct_item"
            | "enum_item"
            | "union_item"
            | "type_item"
            | "const_item"
            | "static_item"
            | "macro_definition" => {
                let sig = slice_header(source, child.start_byte(), child, "body");
                emit_line(out, line, indent, sig);
            }
            "impl_item" | "trait_item" | "mod_item" => {
                let sig = slice_header(source, child.start_byte(), child, "body");
                emit_line(out, line, indent, sig);
                if let Some(body) = child.child_by_field_name("body") {
                    collect_rust(body, source, indent + 1, out);
                }
            }
            _ => {}
        }
    }
}

fn collect_go(parent: Node<'_>, source: &str, indent: usize, out: &mut Vec<String>) {
    let mut cursor = parent.walk();
    for child in parent.named_children(&mut cursor) {
        let line = child.start_position().row + 1;
        match child.kind() {
            "function_declaration" | "method_declaration" => {
                let sig = slice_header(source, child.start_byte(), child, "body");
                emit_line(out, line, indent, sig);
            }
            "type_declaration" => {
                let mut spec_cursor = child.walk();
                for spec in child.named_children(&mut spec_cursor) {
                    if matches!(spec.kind(), "type_spec" | "type_alias") {
                        let spec_line = spec.start_position().row + 1;
                        let name_text = spec
                            .child_by_field_name("name")
                            .map(|n| &source[n.byte_range()])
                            .unwrap_or("");
                        if let Some(ty_node) = spec.child_by_field_name("type") {
                            match ty_node.kind() {
                                "struct_type" => {
                                    emit_line(out, spec_line, indent, &format!("type {name_text} struct"));
                                }
                                "interface_type" => {
                                    emit_line(
                                        out,
                                        spec_line,
                                        indent,
                                        &format!("type {name_text} interface"),
                                    );
                                    let mut iface_cursor = ty_node.walk();
                                    for elem in ty_node.named_children(&mut iface_cursor) {
                                        if matches!(elem.kind(), "method_elem" | "method_spec") {
                                            emit_line(
                                                out,
                                                elem.start_position().row + 1,
                                                indent + 1,
                                                &source[elem.byte_range()],
                                            );
                                        }
                                    }
                                }
                                _ => {
                                    emit_line(
                                        out,
                                        spec_line,
                                        indent,
                                        &format!("type {}", &source[spec.byte_range()]),
                                    );
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

fn collect_ts(parent: Node<'_>, source: &str, indent: usize, out: &mut Vec<String>) {
    let mut cursor = parent.walk();
    for child in parent.named_children(&mut cursor) {
        if child.kind() == "export_statement" {
            if let Some(decl) = child.child_by_field_name("declaration") {
                emit_ts_decl(decl, child.start_byte(), source, indent, out);
            }
            continue;
        }
        emit_ts_decl(child, child.start_byte(), source, indent, out);
    }
}

fn emit_ts_decl(
    node: Node<'_>,
    outer_start_byte: usize,
    source: &str,
    indent: usize,
    out: &mut Vec<String>,
) {
    let line = node.start_position().row + 1;
    match node.kind() {
        "function_declaration"
        | "function_signature"
        | "generator_function_declaration"
        | "method_definition"
        | "abstract_method_signature"
        | "method_signature" => {
            let sig = slice_header(source, outer_start_byte, node, "body");
            emit_line(out, line, indent, sig);
        }
        "class_declaration"
        | "abstract_class_declaration"
        | "interface_declaration"
        | "enum_declaration" => {
            let sig = slice_header(source, outer_start_byte, node, "body");
            emit_line(out, line, indent, sig);
            if let Some(body) = node.child_by_field_name("body") {
                collect_ts(body, source, indent + 1, out);
            }
        }
        "type_alias_declaration" | "property_signature" | "public_field_definition" => {
            let raw = &source[outer_start_byte..node.end_byte()];
            let short = raw.split('{').next().unwrap_or(raw);
            let first_line = short.lines().next().unwrap_or(short);
            emit_line(out, line, indent, first_line);
        }
        "lexical_declaration" | "variable_declaration" if indent == 0 => {
            let raw = &source[outer_start_byte..node.end_byte()];
            let short = raw.split('{').next().unwrap_or(raw);
            let first_line = short.lines().next().unwrap_or(short);
            emit_line(out, line, indent, first_line);
        }
        _ => {}
    }
}

fn collect_python(parent: Node<'_>, source: &str, indent: usize, out: &mut Vec<String>) {
    let mut cursor = parent.walk();
    for child in parent.named_children(&mut cursor) {
        let target = if child.kind() == "decorated_definition" {
            match child.child_by_field_name("definition") {
                Some(inner) => inner,
                None => continue,
            }
        } else {
            child
        };

        let line = target.start_position().row + 1;
        match target.kind() {
            "function_definition" => {
                let sig = slice_header(source, target.start_byte(), target, "body")
                    .trim_end()
                    .trim_end_matches(':');
                emit_line(out, line, indent, sig);
            }
            "class_definition" => {
                let sig = slice_header(source, target.start_byte(), target, "body")
                    .trim_end()
                    .trim_end_matches(':');
                emit_line(out, line, indent, sig);
                if let Some(body) = target.child_by_field_name("body") {
                    collect_python(body, source, indent + 1, out);
                }
            }
            _ => {}
        }
    }
}
