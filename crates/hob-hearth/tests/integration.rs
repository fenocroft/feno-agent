use clap::Parser;
use hob_hearth::{
    BoundListener, CliArgs, Endpoint, HearthConfig, HearthServer, spawn_proxy_bridge,
};
use hob_protocol::{
    DEFAULT_TOOLS_TTL_MS, JSONRPC_REQUEST_CANCELLED, JsonRpcId, JsonRpcRequest, JsonRpcResponse,
    PingResult, ToolCallResult, ToolsListResult,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

struct TestHarness {
    _temp: TempDir,
    workspace_dir: PathBuf,
    artifact_dir: PathBuf,
    endpoint: Endpoint,
    shutdown: CancellationToken,
    server_task: JoinHandle<()>,
}

impl TestHarness {
    async fn start_unix() -> Self {
        let temp = TempDir::new().expect("tempdir");
        let workspace_dir = temp.path().join("workspace");
        let artifact_dir = temp.path().join("artifacts");
        let sock_path = temp.path().join("run/rpc.sock");
        let requested = Endpoint::Unix(sock_path);
        Self::start_with_endpoint(temp, workspace_dir, artifact_dir, &requested).await
    }

    async fn start_tcp() -> Self {
        let temp = TempDir::new().expect("tempdir");
        let workspace_dir = temp.path().join("workspace");
        let artifact_dir = temp.path().join("artifacts");
        let requested = Endpoint::Tcp("127.0.0.1:0".to_string());
        Self::start_with_endpoint(temp, workspace_dir, artifact_dir, &requested).await
    }

    async fn start_with_endpoint(
        temp: TempDir,
        workspace_dir: PathBuf,
        artifact_dir: PathBuf,
        requested: &Endpoint,
    ) -> Self {
        std::fs::create_dir_all(&workspace_dir).unwrap();
        std::fs::create_dir_all(&artifact_dir).unwrap();

        let server = HearthServer::new(HearthConfig {
            workspace_dir: workspace_dir.clone(),
            artifact_dir: artifact_dir.clone(),
        })
        .expect("HearthServer::new");

        let listener = BoundListener::bind(requested).await.expect("bind listener");
        let endpoint = listener.resolved_endpoint();
        let shutdown = CancellationToken::new();
        let srv_shutdown = shutdown.clone();

        let server_task = tokio::spawn(async move {
            server
                .serve_listener(listener, srv_shutdown)
                .await
                .expect("serve_listener");
        });

        Self {
            _temp: temp,
            workspace_dir,
            artifact_dir,
            endpoint,
            shutdown,
            server_task,
        }
    }

    async fn connect(&self) -> RpcClient {
        match &self.endpoint {
            Endpoint::Unix(path) => {
                let stream = UnixStream::connect(path).await.expect("connect unix");
                RpcClient::new(Box::new(stream))
            }
            Endpoint::Tcp(addr) => {
                let stream = TcpStream::connect(addr).await.expect("connect tcp");
                RpcClient::new(Box::new(stream))
            }
            other => panic!("unexpected test endpoint: {other}"),
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.server_task).await;
    }
}

struct RpcClient {
    reader: BufReader<tokio::io::ReadHalf<hob_hearth::endpoint::BoxedStream>>,
    writer: tokio::io::WriteHalf<hob_hearth::endpoint::BoxedStream>,
}

impl RpcClient {
    fn new(stream: hob_hearth::endpoint::BoxedStream) -> Self {
        let (r, w) = tokio::io::split(stream);
        Self {
            reader: BufReader::new(r),
            writer: w,
        }
    }

    async fn send(&mut self, req: &JsonRpcRequest) {
        let mut line = serde_json::to_string(req).expect("serialize req");
        assert!(!line.contains('\n'));
        line.push('\n');
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write req");
        self.writer.flush().await.expect("flush req");
    }

    async fn recv(&mut self) -> JsonRpcResponse {
        let mut line = String::new();
        let n = self
            .reader
            .read_line(&mut line)
            .await
            .expect("read response line");
        assert!(n > 0, "unexpected EOF waiting for JSON-RPC response");
        serde_json::from_str(line.trim()).expect("parse JsonRpcResponse")
    }

    async fn call(&mut self, req: &JsonRpcRequest) -> JsonRpcResponse {
        self.send(req).await;
        self.recv().await
    }

    async fn call_tool(
        &mut self,
        id: &str,
        name: &str,
        args: Value,
        call_id: Option<&str>,
    ) -> ToolCallResult {
        let req = JsonRpcRequest::new_tools_call(
            JsonRpcId::String(id.to_string()),
            name,
            args,
            call_id.map(str::to_string),
        );
        let resp = self.call(&req).await;
        assert!(
            resp.error.is_none(),
            "unexpected JSON-RPC error for {name}: {:?}",
            resp.error
        );
        serde_json::from_value(resp.result.expect("result")).expect("ToolCallResult")
    }
}

#[tokio::test]
async fn ping_and_tools_list_work_over_unix_and_tcp() {
    let unix_harness = TestHarness::start_unix().await;
    let tcp_harness = TestHarness::start_tcp().await;

    let mut unix_client = unix_harness.connect().await;
    let mut tcp_client = tcp_harness.connect().await;

    // 1. Ping on both transports.
    for client in [&mut unix_client, &mut tcp_client] {
        let resp = client
            .call(&JsonRpcRequest::new_ping(JsonRpcId::Number(1)))
            .await;
        let ping: PingResult = serde_json::from_value(resp.result.unwrap()).unwrap();
        assert!(ping.ok);
    }

    // 2. tools/list on both transports: verify ttlMs == 3_600_000, sorted order, mutating flag, and byte-identical schemas.
    let unix_list_raw = unix_client
        .call(&JsonRpcRequest::new_tools_list(JsonRpcId::String(
            "list-1".into(),
        )))
        .await
        .result
        .unwrap();
    let tcp_list_raw = tcp_client
        .call(&JsonRpcRequest::new_tools_list(JsonRpcId::String(
            "list-1".into(),
        )))
        .await
        .result
        .unwrap();

    assert_eq!(
        serde_json::to_string(&unix_list_raw).unwrap(),
        serde_json::to_string(&tcp_list_raw).unwrap(),
        "tool schemas must serialize byte-identically across transports and invocations"
    );

    let list: ToolsListResult = serde_json::from_value(unix_list_raw).unwrap();
    assert_eq!(list.ttl_ms, DEFAULT_TOOLS_TTL_MS);
    assert_eq!(list.ttl_ms, 3_600_000);

    let names: Vec<&str> = list.tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "fs.apply_patch",
            "fs.list_dir",
            "fs.read_range",
            "search.file_outline",
            "search.ripgrep",
            "shell.exec",
            "shell.poll_handle",
            "shell.spawn_bg",
        ]
    );

    for tool in &list.tools {
        if tool.name == "fs.apply_patch" {
            assert!(tool.mutating, "fs.apply_patch must be marked mutating");
        } else {
            assert!(
                !tool.mutating,
                "{} must not be marked mutating",
                tool.name
            );
        }
    }

    drop(unix_client);
    drop(tcp_client);
    unix_harness.stop().await;
    tcp_harness.stop().await;
}

#[tokio::test]
async fn shell_exec_truncates_over_12kib_and_fs_read_range_inspects_artifact() {
    let harness = TestHarness::start_unix().await;
    let mut client = harness.connect().await;

    // Generate 1,200 lines (> 24 KiB) so middle lines (e.g. line 500) are omitted from inline result.
    let res = client
        .call_tool(
            "req-trunc",
            "shell.exec",
            json!({
                "command": "for i in $(seq 1 1200); do printf 'LINE_%04d_PAYLOAD_0123456789\\n' \"$i\"; done"
            }),
            Some("call-big-output"),
        )
        .await;

    assert!(!res.is_error);
    let expected_artifact = harness.artifact_dir.join("call-big-output.log");
    assert_eq!(
        res.artifact_path.as_deref(),
        Some(expected_artifact.to_str().unwrap())
    );
    assert!(expected_artifact.exists());

    let text = res.combined_text();
    assert!(text.starts_with("LINE_0001_PAYLOAD_0123456789\n"));
    assert!(text.ends_with("LINE_1200_PAYLOAD_0123456789\n"));
    assert!(text.contains(&format!(
        "full log at {} — inspect with fs.read_range",
        expected_artifact.display()
    )));
    assert!(
        !text.contains("LINE_0500_PAYLOAD_0123456789"),
        "middle line 500 should be omitted from truncated inline output"
    );

    // Inspect the omitted lines in the spillover log using fs.read_range!
    let range_res = client
        .call_tool(
            "req-read-artifact",
            "fs.read_range",
            json!({
                "path": expected_artifact.to_str().unwrap(),
                "start_line": 499,
                "end_line": 501
            }),
            Some("call-inspect-artifact"),
        )
        .await;

    assert!(!range_res.is_error);
    assert_eq!(
        range_res.combined_text(),
        "499: LINE_0499_PAYLOAD_0123456789\n500: LINE_0500_PAYLOAD_0123456789\n501: LINE_0501_PAYLOAD_0123456789"
    );

    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn fs_search_outline_bg_and_sandbox_escape_protections() {
    let harness = TestHarness::start_tcp().await;
    let mut client = harness.connect().await;

    // 1. Create files via fs.apply_patch (empty old_string) & modify via search/replace + unified_diff.
    let create_rs = client
        .call_tool(
            "p1",
            "fs.apply_patch",
            json!({
                "path": "src/lib.rs",
                "old_string": "",
                "new_string": "pub struct Calculator {\n    pub base: i32,\n}\n\npub trait Addable {\n    fn add(&self, x: i32) -> i32;\n}\n\nimpl Calculator {\n    pub fn compute(&self, x: i32) -> i32 {\n        self.base + x\n    }\n}\n"
            }),
            Some("c-p1"),
        )
        .await;
    assert!(!create_rs.is_error);

    let patch_sr = client
        .call_tool(
            "p2",
            "fs.apply_patch",
            json!({
                "path": "src/lib.rs",
                "old_string": "self.base + x",
                "new_string": "self.base + (x * 2)"
            }),
            Some("c-p2"),
        )
        .await;
    assert!(!patch_sr.is_error);

    let unified = "\
--- a/src/lib.rs
+++ b/src/lib.rs
@@ -8,5 +8,9 @@
 impl Calculator {
     pub fn compute(&self, x: i32) -> i32 {
-        self.base + (x * 2)
+        self.base + (x * 3)
+    }
+
+    pub fn reset(&mut self) {
+        self.base = 0;
     }
 }
";
    let patch_ud = client
        .call_tool(
            "p3",
            "fs.apply_patch",
            json!({ "unified_diff": unified }),
            Some("c-p3"),
        )
        .await;
    assert!(!patch_ud.is_error, "unified diff failed: {:?}", patch_ud);

    // Also add Go, TypeScript, TSX, and Python files for Tree-sitter outline & ripgrep testing.
    std::fs::write(
        harness.workspace_dir.join("src/service.go"),
        "package main\n\ntype Runner interface {\n\tRun(id string) error\n}\n\ntype Engine struct {\n\tworkers int\n}\n\nfunc (e *Engine) Start() error {\n\treturn nil\n}\n",
    )
    .unwrap();

    std::fs::write(
        harness.workspace_dir.join("src/app.ts"),
        "export interface Config {\n  port: number;\n}\n\nexport class HttpServer {\n  start(cfg: Config): void {}\n}\n\nexport function createServer(): HttpServer {\n  return new HttpServer();\n}\n",
    )
    .unwrap();

    std::fs::write(
        harness.workspace_dir.join("src/view.tsx"),
        "export function StatusBadge(props: { label: string }) {\n  return <span>{props.label}</span>;\n}\n",
    )
    .unwrap();

    std::fs::write(
        harness.workspace_dir.join("src/worker.py"),
        "class TaskRunner:\n    def execute(self, name: str) -> bool:\n        return True\n\ndef bootstrap() -> TaskRunner:\n    return TaskRunner()\n",
    )
    .unwrap();

    // 2. fs.list_dir deterministic sorted output.
    let list_res = client
        .call_tool(
            "ld1",
            "fs.list_dir",
            json!({ "max_depth": 2 }),
            Some("c-ld1"),
        )
        .await;
    assert!(!list_res.is_error);
    assert_eq!(
        list_res.combined_text(),
        "src/\nsrc/app.ts\nsrc/lib.rs\nsrc/service.go\nsrc/view.tsx\nsrc/worker.py"
    );

    // 3. search.ripgrep.
    let rg_res = client
        .call_tool(
            "rg1",
            "search.ripgrep",
            json!({
                "pattern": "self.base + (x * 3)",
                "literal": true,
                "glob": "*.rs"
            }),
            Some("c-rg1"),
        )
        .await;
    assert!(!rg_res.is_error);
    assert!(
        rg_res.combined_text().contains("src/lib.rs:11:"),
        "unexpected rg output: {}",
        rg_res.combined_text()
    );

    // 4. search.file_outline across Rust, Go, TypeScript, TSX, Python.
    let rs_outline = client
        .call_tool(
            "fo-rs",
            "search.file_outline",
            json!({ "path": "src/lib.rs" }),
            None,
        )
        .await
        .combined_text();
    assert!(rs_outline.contains("1: pub struct Calculator"), "{rs_outline}");
    assert!(rs_outline.contains("5: pub trait Addable"), "{rs_outline}");
    assert!(rs_outline.contains("9: impl Calculator"), "{rs_outline}");
    assert!(
        rs_outline.contains("10:   pub fn compute(&self, x: i32) -> i32"),
        "{rs_outline}"
    );
    assert!(
        rs_outline.contains("14:   pub fn reset(&mut self)"),
        "{rs_outline}"
    );

    let go_outline = client
        .call_tool(
            "fo-go",
            "search.file_outline",
            json!({ "path": "src/service.go" }),
            None,
        )
        .await
        .combined_text();
    assert!(go_outline.contains("3: type Runner interface"));
    assert!(go_outline.contains("7: type Engine struct"));
    assert!(go_outline.contains("11: func (e *Engine) Start() error"));

    let ts_outline = client
        .call_tool(
            "fo-ts",
            "search.file_outline",
            json!({ "path": "src/app.ts" }),
            None,
        )
        .await
        .combined_text();
    assert!(ts_outline.contains("1: export interface Config"));
    assert!(ts_outline.contains("5: export class HttpServer"));
    assert!(ts_outline.contains("6:   start(cfg: Config): void"));
    assert!(ts_outline.contains("9: export function createServer(): HttpServer"));

    let tsx_outline = client
        .call_tool(
            "fo-tsx",
            "search.file_outline",
            json!({ "path": "src/view.tsx" }),
            None,
        )
        .await
        .combined_text();
    assert!(tsx_outline.contains("1: export function StatusBadge"));

    let py_outline = client
        .call_tool(
            "fo-py",
            "search.file_outline",
            json!({ "path": "src/worker.py" }),
            None,
        )
        .await
        .combined_text();
    assert!(py_outline.contains("1: class TaskRunner"));
    assert!(py_outline.contains("2:   def execute(self, name: str) -> bool"));
    assert!(py_outline.contains("5: def bootstrap() -> TaskRunner"));

    // 5. shell.spawn_bg & shell.poll_handle (unread logs + kill: true).
    let bg_res = client
        .call_tool(
            "bg-start",
            "shell.spawn_bg",
            json!({
                "command": "echo READY_LINE_1; sleep 30"
            }),
            Some("c-bg-start"),
        )
        .await;
    assert!(!bg_res.is_error);
    let bg_info: Value = serde_json::from_str(&bg_res.combined_text()).unwrap();
    let handle_id = bg_info["handle_id"].as_str().unwrap().to_string();
    let bg_pid = bg_info["pid"].as_i64().unwrap() as libc::pid_t;

    // Poll until READY_LINE_1 appears.
    let mut saw_ready = false;
    for _ in 0..30 {
        let poll = client
            .call_tool(
                "bg-poll",
                "shell.poll_handle",
                json!({ "handle_id": handle_id }),
                None,
            )
            .await;
        assert!(!poll.is_error);
        let txt = poll.combined_text();
        assert!(txt.contains("status: running"));
        if txt.contains("READY_LINE_1") {
            saw_ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_ready, "expected READY_LINE_1 in background log");

    // Second poll without new output should have consumed READY_LINE_1 already.
    let poll_empty = client
        .call_tool(
            "bg-poll-2",
            "shell.poll_handle",
            json!({ "handle_id": handle_id }),
            None,
        )
        .await;
    assert!(!poll_empty.combined_text().contains("READY_LINE_1"));

    // Kill the background process group via kill: true.
    let poll_kill = client
        .call_tool(
            "bg-kill",
            "shell.poll_handle",
            json!({ "handle_id": handle_id, "kill": true }),
            None,
        )
        .await;
    assert!(!poll_kill.is_error);
    assert!(poll_kill.combined_text().contains("status: exited("));
    assert!(
        unsafe { libc::kill(-bg_pid, 0) } != 0,
        "background process group should be dead after kill: true"
    );

    // 6. Path traversal & symlink escape rejection.
    let outside_file = harness._temp.path().join("outside-secret.txt");
    std::fs::write(&outside_file, "TOP_SECRET").unwrap();
    std::os::unix::fs::symlink(&outside_file, harness.workspace_dir.join("evil-link.txt")).unwrap();
    std::os::unix::fs::symlink(
        harness._temp.path().join("dangling-outside.txt"),
        harness.workspace_dir.join("dangling-evil.txt"),
    )
    .unwrap();

    for bad_path in [
        "../outside-secret.txt",
        "../../etc/passwd",
        "/etc/passwd",
        "evil-link.txt",
    ] {
        let attempt = client
            .call_tool(
                "escape-read",
                "fs.read_range",
                json!({ "path": bad_path }),
                None,
            )
            .await;
        assert!(
            attempt.is_error,
            "fs.read_range must reject path escape '{bad_path}'"
        );
        assert!(attempt.combined_text().contains("path escape rejected"));
    }

    let write_dangling = client
        .call_tool(
            "escape-write-symlink",
            "fs.apply_patch",
            json!({
                "path": "dangling-evil.txt",
                "old_string": "",
                "new_string": "pwned"
            }),
            None,
        )
        .await;
    assert!(write_dangling.is_error);
    assert!(!harness._temp.path().join("dangling-outside.txt").exists());

    let diff_escape = client
        .call_tool(
            "escape-diff",
            "fs.apply_patch",
            json!({
                "unified_diff": "--- /dev/null\n+++ b/../outside-pwn.txt\n@@ -0,0 +1 @@\n+pwned\n"
            }),
            None,
        )
        .await;
    assert!(diff_escape.is_error);
    assert!(!harness._temp.path().join("outside-pwn.txt").exists());

    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn notifications_cancelled_kills_active_shell_process_group_promptly() {
    let harness = TestHarness::start_unix().await;
    let mut client = harness.connect().await;

    let child_pid_file = harness.workspace_dir.join("grandchild.pid");
    let req_id = JsonRpcId::String("long-sleep-req".to_string());
    let exec_req = JsonRpcRequest::new_tools_call(
        req_id.clone(),
        "shell.exec",
        json!({
            "command": "sleep 30 & echo $! > grandchild.pid; wait"
        }),
        Some("call-sleep".to_string()),
    );

    client.send(&exec_req).await;

    // Wait until the grandchild `sleep 30` PID file is written.
    let mut grandchild_pid: Option<libc::pid_t> = None;
    for _ in 0..100 {
        if let Ok(raw) = std::fs::read_to_string(&child_pid_file)
            && let Ok(pid) = raw.trim().parse::<libc::pid_t>()
        {
            grandchild_pid = Some(pid);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let grandchild_pid = grandchild_pid.expect("grandchild sleep pid recorded");
    assert_eq!(
        unsafe { libc::kill(grandchild_pid, 0) },
        0,
        "grandchild sleep 30 should be alive before cancellation"
    );

    // Send notifications/cancelled over the SAME NDJSON stream while shell.exec is running!
    let cancel_started = Instant::now();
    let cancel_notif =
        JsonRpcRequest::new_cancel_notification(req_id.clone(), Some("user aborted".to_string()));
    client.send(&cancel_notif).await;

    let resp = tokio::time::timeout(Duration::from_secs(3), client.recv())
        .await
        .expect("cancelled response must arrive within < 3s");
    let elapsed = cancel_started.elapsed();

    assert_eq!(resp.id, req_id);
    let err = resp.error.expect("expected JSONRPC_REQUEST_CANCELLED error");
    assert_eq!(err.code, JSONRPC_REQUEST_CANCELLED);
    assert!(
        elapsed < Duration::from_secs(3),
        "cancellation took {:?}, expected < 3s",
        elapsed
    );

    // Verify grandchild process in the process group was also terminated!
    assert_ne!(
        unsafe { libc::kill(grandchild_pid, 0) },
        0,
        "grandchild process in group must be dead after notifications/cancelled"
    );

    // Connection remains healthy for subsequent requests after cancellation!
    let ping = client
        .call(&JsonRpcRequest::new_ping(JsonRpcId::Number(99)))
        .await;
    assert!(ping.error.is_none());

    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn proxy_bridge_forwards_bytes_bidirectionally_over_unix_and_tcp_upstreams() {
    // 1. Test proxy bridge -> Unix domain socket upstream.
    let temp = TempDir::new().unwrap();
    let upstream_sock = temp.path().join("host-proxy.sock");
    let unix_upstream = UnixListener::bind(&upstream_sock).unwrap();

    let upstream_server = tokio::spawn(async move {
        let (mut stream, _) = unix_upstream.accept().await.unwrap();
        let mut req_buf = [0u8; 39];
        stream.read_exact(&mut req_buf).await.unwrap();
        assert_eq!(&req_buf, b"CONNECT crates.io:443 HTTP/1.1\r\n\r\nPING!");
        stream
            .write_all(b"HTTP/1.1 200 OK\r\n\r\nPONG!")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    });

    let shutdown = CancellationToken::new();
    let bridge = spawn_proxy_bridge(
        "127.0.0.1:0".parse().unwrap(),
        Endpoint::Unix(upstream_sock),
        shutdown.clone(),
    )
    .await
    .unwrap();

    let mut guest_conn = TcpStream::connect(bridge.listen_addr).await.unwrap();
    guest_conn
        .write_all(b"CONNECT crates.io:443 HTTP/1.1\r\n\r\nPING!")
        .await
        .unwrap();
    let mut reply = Vec::new();
    guest_conn.read_to_end(&mut reply).await.unwrap();
    assert_eq!(reply, b"HTTP/1.1 200 OK\r\n\r\nPONG!");

    upstream_server.await.unwrap();
    shutdown.cancel();
    let _ = bridge.task.await;

    // 2. Test proxy bridge -> TCP upstream (as used in libkrun TSI isolated netns).
    let tcp_upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = tcp_upstream.local_addr().unwrap();

    let tcp_upstream_server = tokio::spawn(async move {
        let (mut stream, _) = tcp_upstream.accept().await.unwrap();
        let mut buf = [0u8; 16];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"HELLO_TSI_BRIDGE");
        stream.write_all(b"ACK_FROM_HOST_OK").await.unwrap();
        stream.shutdown().await.unwrap();
    });

    let shutdown_tcp = CancellationToken::new();
    let bridge_tcp = spawn_proxy_bridge(
        "127.0.0.1:0".parse().unwrap(),
        Endpoint::Tcp(upstream_addr.to_string()),
        shutdown_tcp.clone(),
    )
    .await
    .unwrap();

    let mut guest_tcp = TcpStream::connect(bridge_tcp.listen_addr).await.unwrap();
    guest_tcp.write_all(b"HELLO_TSI_BRIDGE").await.unwrap();
    let mut reply_tcp = Vec::new();
    guest_tcp.read_to_end(&mut reply_tcp).await.unwrap();
    assert_eq!(reply_tcp, b"ACK_FROM_HOST_OK");

    tcp_upstream_server.await.unwrap();
    shutdown_tcp.cancel();
    let _ = bridge_tcp.task.await;
}

#[tokio::test]
async fn binary_cli_end_to_end_and_shell_timeout() {
    let temp = TempDir::new().unwrap();
    let ws = temp.path().join("ws");
    let artifacts = temp.path().join("artifacts");
    let rpc_sock = temp.path().join("rpc.sock");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&artifacts).unwrap();

    let mut proc = tokio::process::Command::new(env!("CARGO_BIN_EXE_hob-hearth"))
        .arg("--listen")
        .arg(format!("unix://{}", rpc_sock.display()))
        .arg("--workspace")
        .arg(&ws)
        .arg("--artifact-dir")
        .arg(&artifacts)
        .kill_on_drop(true)
        .spawn()
        .expect("spawn hob-hearth binary");

    for _ in 0..100 {
        if rpc_sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(rpc_sock.exists(), "hob-hearth binary did not bind rpc.sock");

    let stream = UnixStream::connect(&rpc_sock).await.unwrap();
    let mut client = RpcClient::new(Box::new(stream));

    let ping = client
        .call(&JsonRpcRequest::new_ping(JsonRpcId::Number(1)))
        .await;
    assert!(ping.error.is_none());

    // Verify shell.exec timeout_ms terminates timed-out process groups cleanly.
    let timeout_res = client
        .call_tool(
            "t-timeout",
            "shell.exec",
            json!({
                "command": "echo BEFORE_TIMEOUT; sleep 20",
                "timeout_ms": 150
            }),
            Some("call-timeout"),
        )
        .await;
    assert!(timeout_res.is_error);
    assert!(timeout_res.combined_text().contains("BEFORE_TIMEOUT"));
    assert!(timeout_res.combined_text().contains("timed out after 150ms"));

    drop(client);
    unsafe {
        if let Some(pid) = proc.id() {
            let _ = libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }
    let status = tokio::time::timeout(Duration::from_secs(3), proc.wait())
        .await
        .expect("hob-hearth binary exited promptly on SIGTERM")
        .unwrap();
    assert!(status.success());
}

#[test]
fn cli_flags_parse_all_documented_variants() {
    let args = CliArgs::try_parse_from([
        "hob-hearth",
        "--listen",
        "vsock://5050",
        "--proxy-bridge",
        "vsock://5051",
        "--proxy-listen",
        "127.0.0.1:9118",
        "--workspace",
        "/custom/ws",
        "--artifact-dir",
        "/custom/artifacts",
    ])
    .unwrap();

    assert_eq!(args.listen, "vsock://5050");
    assert_eq!(args.proxy_bridge.as_deref(), Some("vsock://5051"));
    assert_eq!(args.proxy_listen, "127.0.0.1:9118".parse().unwrap());
    assert_eq!(args.workspace, PathBuf::from("/custom/ws"));
    assert_eq!(args.artifact_dir, PathBuf::from("/custom/artifacts"));
}
