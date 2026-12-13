pub mod fs;
pub mod search;
pub mod shell;

use crate::{
    CroftError, CroftResult,
    server::{ActiveRequest, ToolOutput},
};
use feno_protocol::{McpToolInfo, canonicalize_json, is_mutating_tool_name};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{Mutex, mpsc};

#[derive(Debug)]
pub struct RawToolOutcome {
    pub raw_text: String,
    pub is_error: bool,
    pub read_source_path: Option<PathBuf>,
}

impl RawToolOutcome {
    pub fn ok(raw_text: impl Into<String>) -> Self {
        Self {
            raw_text: raw_text.into(),
            is_error: false,
            read_source_path: None,
        }
    }

    pub fn ok_from_path(raw_text: impl Into<String>, path: PathBuf) -> Self {
        Self {
            raw_text: raw_text.into(),
            is_error: false,
            read_source_path: Some(path),
        }
    }

    pub fn err(raw_text: impl Into<String>) -> Self {
        Self {
            raw_text: raw_text.into(),
            is_error: true,
            read_source_path: None,
        }
    }
}

pub struct CroftContext {
    workspace_dir: PathBuf,
    artifact_dir: PathBuf,
    bg_processes: Mutex<HashMap<String, Arc<Mutex<shell::BgProcess>>>>,
}

impl CroftContext {
    pub fn new(workspace_dir: PathBuf, artifact_dir: PathBuf) -> CroftResult<Self> {
        let workspace_canon = std::fs::canonicalize(&workspace_dir)?;
        let artifact_canon = std::fs::canonicalize(&artifact_dir)?;
        Ok(Self {
            workspace_dir: workspace_canon,
            artifact_dir: artifact_canon,
            bg_processes: Mutex::new(HashMap::new()),
        })
    }

    pub fn workspace_dir(&self) -> &Path {
        &self.workspace_dir
    }

    pub fn artifact_dir(&self) -> &Path {
        &self.artifact_dir
    }

    pub(crate) fn bg_registry(&self) -> &Mutex<HashMap<String, Arc<Mutex<shell::BgProcess>>>> {
        &self.bg_processes
    }

    pub async fn shutdown_all_bg(&self) {
        shell::shutdown_all_bg(self).await;
    }

    pub async fn dispatch_tool(
        &self,
        name: &str,
        args: &Value,
        active: &Arc<ActiveRequest>,
    ) -> CroftResult<RawToolOutcome> {
        self.dispatch_tool_with_output(name, args, active, None)
            .await
    }

    pub(crate) async fn dispatch_tool_with_output(
        &self,
        name: &str,
        args: &Value,
        active: &Arc<ActiveRequest>,
        output: Option<mpsc::Sender<ToolOutput>>,
    ) -> CroftResult<RawToolOutcome> {
        match name {
            "fs.read_range" => fs::read_range(self, args).await,
            "fs.apply_patch" => fs::apply_patch(self, args).await,
            "fs.list_dir" => fs::list_dir(self, args).await,
            "search.ripgrep" => search::ripgrep(self, args, active).await,
            "search.file_outline" => search::file_outline(self, args).await,
            "shell.exec" => shell::exec_with_output(self, args, active, output).await,
            "shell.spawn_bg" => shell::spawn_bg(self, args).await,
            "shell.poll_handle" => shell::poll_handle(self, args).await,
            other => Err(CroftError::InvalidArguments(format!(
                "unknown guest tool '{other}'"
            ))),
        }
    }
}

fn build_tool_info(name: &str, description: &str, schema: Value) -> McpToolInfo {
    McpToolInfo {
        name: name.to_string(),
        description: description.to_string(),
        input_schema: canonicalize_json(schema),
        mutating: is_mutating_tool_name(name),
    }
}

/// Returns deterministically sorted and BTreeMap-canonicalized guest tool schemas.
pub fn guest_tools_list() -> Vec<McpToolInfo> {
    let mut tools = vec![
        build_tool_info(
            "fs.read_range",
            "Read a 1-based line-numbered slice of a file inside the workspace or /tmp/artifacts.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative file path or /tmp/artifacts/*.log path."
                    },
                    "start_line": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "1-based inclusive start line (defaults to 1)."
                    },
                    "end_line": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "1-based inclusive end line (defaults to EOF)."
                    }
                }
            }),
        ),
        build_tool_info(
            "fs.apply_patch",
            "Atomically modify workspace files using exact search/replace or a unified diff.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative target file path (required for search/replace; optional default target for unified_diff)."
                    },
                    "old_string": {
                        "type": "string",
                        "description": "Exact text to find (empty string creates a new file)."
                    },
                    "new_string": {
                        "type": "string",
                        "description": "Replacement text."
                    },
                    "replace_all": {
                        "type": "boolean",
                        "description": "Replace every occurrence of old_string when true."
                    },
                    "unified_diff": {
                        "type": "string",
                        "description": "Unified diff patch text (alternative to old_string/new_string)."
                    }
                }
            }),
        ),
        build_tool_info(
            "fs.list_dir",
            "Return a deterministically sorted directory listing inside the workspace.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative directory path (defaults to '.')."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 16,
                        "description": "Maximum directory traversal depth (defaults to 2)."
                    }
                }
            }),
        ),
        build_tool_info(
            "search.ripgrep",
            "Search workspace file contents with ripgrep (rg --json) and return concise file:line matches.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["pattern"],
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": "Regular expression or literal string to search for."
                    },
                    "path": {
                        "type": "string",
                        "description": "Optional workspace-relative subdirectory or file to search."
                    },
                    "glob": {
                        "type": "string",
                        "description": "Optional glob pattern filter (passed to rg -g)."
                    },
                    "max_matches": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 5000,
                        "description": "Maximum number of matching lines to return (defaults to 100)."
                    },
                    "literal": {
                        "type": "boolean",
                        "description": "Treat pattern as literal text (-F) instead of regex."
                    }
                }
            }),
        ),
        build_tool_info(
            "search.file_outline",
            "Parse a Rust, Go, TypeScript/TSX, or Python source file with Tree-sitter and emit symbol signatures with line numbers.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Workspace-relative source file (.rs, .go, .ts, .tsx, .py)."
                    }
                }
            }),
        ),
        build_tool_info(
            "shell.exec",
            "Execute a foreground bash command in an isolated process group inside the workspace.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["command"],
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Shell command executed via bash -c."
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Optional workspace-relative working directory."
                    },
                    "timeout_ms": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Execution timeout in milliseconds (defaults to 120000)."
                    },
                    "env": {
                        "type": "object",
                        "additionalProperties": { "type": "string" },
                        "description": "Optional environment variables to set for the command."
                    }
                }
            }),
        ),
        build_tool_info(
            "shell.spawn_bg",
            "Spawn a background command in its own process group, streaming stdout/stderr to /tmp/artifacts/bg-{handle_id}.log.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["command"],
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Background bash command to spawn."
                    },
                    "cwd": {
                        "type": "string",
                        "description": "Optional workspace-relative working directory."
                    },
                    "env": {
                        "type": "object",
                        "additionalProperties": { "type": "string" },
                        "description": "Optional environment variables to set for the process."
                    }
                }
            }),
        ),
        build_tool_info(
            "shell.poll_handle",
            "Inspect status and unread output of a background process spawned with shell.spawn_bg, or terminate it.",
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["handle_id"],
                "properties": {
                    "handle_id": {
                        "type": "string",
                        "description": "Background process handle ID returned by shell.spawn_bg."
                    },
                    "kill": {
                        "type": "boolean",
                        "description": "Terminate the background process group (SIGTERM -> 2s -> SIGKILL) when true."
                    }
                }
            }),
        ),
    ];

    tools.sort_by(|a, b| a.name.cmp(&b.name));
    tools
}
