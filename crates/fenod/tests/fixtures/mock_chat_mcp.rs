//! Standalone pure-`std` mock Chat Channel MCP stdio server binary for `WP-8` integration tests.
//!
//! Supports:
//! - Standard MCP `2025-03-26` `initialize` -> `notifications/initialized` handshake
//! - `tools/list` advertising `feno_chat.{upsert_status,prompt_approval,finish_run,ack_input}`
//!   plus a regular LLM-visible tool `read_channel_history`
//! - `tools/call` execution with JSONL audit logging (`--log-file <path>`)
//! - Out-of-band Unix control socket (`--control-sock <path>`) accepting:
//!   - `EMIT:<raw-json-line>` to emit server-initiated `notifications/feno.chat.inbound` frames on `stdout`
//!   - `RELEASE_HOLD` to unblock a held `read_channel_history` (`hold_until_release: true`) call

use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    os::unix::net::UnixListener,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

#[derive(Debug, Clone)]
enum JVal {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JVal>),
    Obj(Vec<(String, JVal)>),
}

impl JVal {
    fn get(&self, key: &str) -> Option<&JVal> {
        match self {
            Self::Obj(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    fn render(&self) -> String {
        match self {
            Self::Null => "null".to_string(),
            Self::Bool(true) => "true".to_string(),
            Self::Bool(false) => "false".to_string(),
            Self::Num(n) => n.clone(),
            Self::Str(s) => escape_json_str(s),
            Self::Arr(items) => {
                let inner: Vec<String> = items.iter().map(Self::render).collect();
                format!("[{}]", inner.join(","))
            }
            Self::Obj(entries) => {
                let inner: Vec<String> = entries
                    .iter()
                    .map(|(k, v)| format!("{}:{}", escape_json_str(k), v.render()))
                    .collect();
                format!("{{{}}}", inner.join(","))
            }
        }
    }
}

fn escape_json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn parse_value(&mut self) -> Option<JVal> {
        self.skip_ws();
        let b = *self.bytes.get(self.pos)?;
        match b {
            b'n' => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
                    self.pos += 4;
                    Some(JVal::Null)
                } else {
                    None
                }
            }
            b't' => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
                    self.pos += 4;
                    Some(JVal::Bool(true))
                } else {
                    None
                }
            }
            b'f' => {
                if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
                    self.pos += 5;
                    Some(JVal::Bool(false))
                } else {
                    None
                }
            }
            b'"' => self.parse_string().map(JVal::Str),
            b'[' => self.parse_array(),
            b'{' => self.parse_object(),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => None,
        }
    }

    fn parse_string(&mut self) -> Option<String> {
        if *self.bytes.get(self.pos)? != b'"' {
            return None;
        }
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Some(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.bytes.get(self.pos)?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let hex_slice = self.bytes.get(self.pos..self.pos + 4)?;
                        let hex_str = std::str::from_utf8(hex_slice).ok()?;
                        let code = u32::from_str_radix(hex_str, 16).ok()?;
                        self.pos += 4;
                        if let Some(ch) = char::from_u32(code) {
                            out.push(ch);
                        }
                    }
                    _ => return None,
                }
            } else {
                let rest = std::str::from_utf8(&self.bytes[self.pos..]).ok()?;
                let ch = rest.chars().next()?;
                out.push(ch);
                self.pos += ch.len_utf8();
            }
        }
        None
    }

    fn parse_number(&mut self) -> Option<JVal> {
        let start = self.pos;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b.is_ascii_digit() || matches!(b, b'-' | b'+' | b'.' | b'e' | b'E') {
                self.pos += 1;
            } else {
                break;
            }
        }
        let s = std::str::from_utf8(&self.bytes[start..self.pos]).ok()?;
        Some(JVal::Num(s.to_string()))
    }

    fn parse_array(&mut self) -> Option<JVal> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            if *self.bytes.get(self.pos)? == b']' {
                self.pos += 1;
                return Some(JVal::Arr(items));
            }
            items.push(self.parse_value()?);
            self.skip_ws();
            match *self.bytes.get(self.pos)? {
                b',' => self.pos += 1,
                b']' => {
                    self.pos += 1;
                    return Some(JVal::Arr(items));
                }
                _ => return None,
            }
        }
    }

    fn parse_object(&mut self) -> Option<JVal> {
        self.pos += 1; // '{'
        let mut entries = Vec::new();
        loop {
            self.skip_ws();
            if *self.bytes.get(self.pos)? == b'}' {
                self.pos += 1;
                return Some(JVal::Obj(entries));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if *self.bytes.get(self.pos)? != b':' {
                return None;
            }
            self.pos += 1;
            let val = self.parse_value()?;
            entries.push((key, val));
            self.skip_ws();
            match *self.bytes.get(self.pos)? {
                b',' => self.pos += 1,
                b'}' => {
                    self.pos += 1;
                    return Some(JVal::Obj(entries));
                }
                _ => return None,
            }
        }
    }
}

struct ServerState {
    stdout_lock: Mutex<io::Stdout>,
    log_lock: Mutex<Option<PathBuf>>,
    ready_file: Option<PathBuf>,
    msg_seq: AtomicU64,
    hold_gate: (Mutex<bool>, Condvar),
}

impl ServerState {
    fn write_stdout_line(&self, line: &str) {
        let mut out = self.stdout_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }

    fn append_audit_log(&self, raw_line: &str) {
        let guard = self.log_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref path) = *guard
            && let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path)
        {
            let _ = writeln!(file, "{raw_line}");
            let _ = file.flush();
        }
    }

    fn release_hold(&self) {
        let (lock, cvar) = &self.hold_gate;
        let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
        *released = true;
        cvar.notify_all();
    }

    fn wait_for_hold_release(&self) {
        let (lock, cvar) = &self.hold_gate;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        let _ = cvar.wait_timeout_while(guard, Duration::from_secs(5), |released| !*released);
    }
}

fn tools_list_payload(id_rendered: &str) -> String {
    format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id_rendered},\"result\":{{\"tools\":[\
        {{\"name\":\"feno_chat.upsert_status\",\"description\":\"Create or update run status card\",\"inputSchema\":{{\"type\":\"object\"}}}},\
        {{\"name\":\"feno_chat.prompt_approval\",\"description\":\"Post interactive approval card\",\"inputSchema\":{{\"type\":\"object\"}}}},\
        {{\"name\":\"feno_chat.finish_run\",\"description\":\"Post final run outcome\",\"inputSchema\":{{\"type\":\"object\"}}}},\
        {{\"name\":\"feno_chat.ack_input\",\"description\":\"React to inbound user message\",\"inputSchema\":{{\"type\":\"object\"}}}},\
        {{\"name\":\"read_channel_history\",\"description\":\"Read recent channel messages\",\"inputSchema\":{{\"type\":\"object\",\"properties\":{{\"channel_id\":{{\"type\":\"string\"}}}}}},\"annotations\":{{\"readOnlyHint\":true}}}}\
        ]}}}}"
    )
}

fn handle_tool_call(state: &ServerState, id_rendered: String, msg: JVal) {
    let Some(params) = msg.get("params") else {
        return;
    };
    let tool_name = params.get("name").and_then(JVal::as_str).unwrap_or("");
    let args = params.get("arguments");
    let seq = state.msg_seq.fetch_add(1, Ordering::SeqCst);

    let result_json = match tool_name {
        "feno_chat.upsert_status" => {
            let thread_id = args
                .and_then(|a| a.get("thread_id"))
                .and_then(JVal::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("thr-{seq}"));
            let status_msg_id = args
                .and_then(|a| a.get("status_msg_id"))
                .and_then(JVal::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| format!("status-{seq}"));
            let structured = format!(
                "{{\"thread_id\":{},\"status_msg_id\":{}}}",
                escape_json_str(&thread_id),
                escape_json_str(&status_msg_id)
            );
            format!(
                "{{\"structuredContent\":{structured},\"content\":[{{\"type\":\"text\",\"text\":{}}}],\"isError\":false}}",
                escape_json_str(&structured)
            )
        }
        "feno_chat.prompt_approval" => {
            let msg_id = format!("approval-msg-{seq}");
            let structured = format!("{{\"message_id\":{}}}", escape_json_str(&msg_id));
            format!(
                "{{\"structuredContent\":{structured},\"content\":[{{\"type\":\"text\",\"text\":{}}}],\"isError\":false}}",
                escape_json_str(&structured)
            )
        }
        "feno_chat.finish_run" => {
            let msg_id = format!("finish-msg-{seq}");
            let structured = format!("{{\"message_id\":{}}}", escape_json_str(&msg_id));
            format!(
                "{{\"structuredContent\":{structured},\"content\":[{{\"type\":\"text\",\"text\":{}}}],\"isError\":false}}",
                escape_json_str(&structured)
            )
        }
        "feno_chat.ack_input" => {
            let structured = "{\"ok\":true}";
            format!(
                "{{\"structuredContent\":{structured},\"content\":[{{\"type\":\"text\",\"text\":{}}}],\"isError\":false}}",
                escape_json_str(structured)
            )
        }
        "read_channel_history" => {
            let hold = args
                .and_then(|a| a.get("hold_until_release"))
                .and_then(JVal::as_bool)
                .unwrap_or(false);
            if hold {
                state.wait_for_hold_release();
            }
            "{\"content\":[{\"type\":\"text\",\"text\":\"channel_history:ok\"}],\"isError\":false}"
                .to_string()
        }
        other => format!(
            "{{\"content\":[{{\"type\":\"text\",\"text\":{}}}],\"isError\":true}}",
            escape_json_str(&format!("unknown tool '{other}'"))
        ),
    };

    let resp = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id_rendered},\"result\":{result_json}}}");
    state.write_stdout_line(&resp);
}

fn spawn_control_listener(sock_path: PathBuf, state: Arc<ServerState>) {
    if sock_path.exists() {
        let _ = fs::remove_file(&sock_path);
    }
    let listener = UnixListener::bind(&sock_path).expect("failed binding mock_chat_mcp control-sock");
    thread::spawn(move || {
        for stream_res in listener.incoming() {
            let Ok(stream) = stream_res else {
                continue;
            };
            let st = Arc::clone(&state);
            thread::spawn(move || {
                let reader = BufReader::new(stream);
                for line_res in reader.lines() {
                    let Ok(line) = line_res else {
                        break;
                    };
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    if let Some(frame) = trimmed.strip_prefix("EMIT:") {
                        st.write_stdout_line(frame.trim());
                    } else if trimmed == "RELEASE_HOLD" {
                        st.release_hold();
                    }
                }
            });
        }
    });
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut log_file: Option<PathBuf> = None;
    let mut control_sock: Option<PathBuf> = None;
    let mut ready_file: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--log-file" if i + 1 < args.len() => {
                log_file = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--control-sock" if i + 1 < args.len() => {
                control_sock = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--ready-file" if i + 1 < args.len() => {
                ready_file = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            _ => {
                i += 1;
            }
        }
    }

    let state = Arc::new(ServerState {
        stdout_lock: Mutex::new(io::stdout()),
        log_lock: Mutex::new(log_file),
        ready_file,
        msg_seq: AtomicU64::new(1),
        hold_gate: (Mutex::new(false), Condvar::new()),
    });

    if let Some(sock) = control_sock {
        spawn_control_listener(sock, Arc::clone(&state));
    }

    let stdin = io::stdin();
    for line_res in stdin.lock().lines() {
        let Ok(raw_line) = line_res else {
            break;
        };
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        state.append_audit_log(trimmed);

        let Some(msg) = JsonParser::new(trimmed).parse_value() else {
            continue;
        };
        let method = msg.get("method").and_then(JVal::as_str).unwrap_or("");
        let id_rendered = msg.get("id").map(JVal::render);

        match method {
            "initialize" => {
                if let Some(id_str) = id_rendered {
                    let resp = format!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":{id_str},\"result\":{{\"protocolVersion\":\"2025-03-26\",\"capabilities\":{{\"tools\":{{}}}},\"serverInfo\":{{\"name\":\"mock_chat_mcp\",\"version\":\"0.1.0\"}}}}}}"
                    );
                    state.write_stdout_line(&resp);
                }
            }
            "notifications/initialized" => {
                if let Some(ref rf) = state.ready_file {
                    let _ = fs::write(rf, b"ready\n");
                }
            }
            "tools/list" => {
                if let Some(id_str) = id_rendered {
                    state.write_stdout_line(&tools_list_payload(&id_str));
                }
            }
            "tools/call" => {
                if let Some(id_str) = id_rendered {
                    let st = Arc::clone(&state);
                    thread::spawn(move || {
                        handle_tool_call(&st, id_str, msg);
                    });
                }
            }
            _ => {}
        }
    }
}
