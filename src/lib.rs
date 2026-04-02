// chorograph-opencode-server-plugin-rust
//
// Plugin that:
//   1. Spawns `opencode serve --port 0` as a background child process.
//   2. Parses the HTTP address + port from its stdout.
//   3. Pushes a "pill" UI component with the server URL (via "pill_refresh" action).
//   4. Observes the SSE stream at GET /global/event and emits AIEvents for
//      tool calls and turn completions (via "sidecar_poll" action at ~100 ms).
//
// Actions:
//   "pill_refresh"  — re-push the pill UI (driven by host at 500 ms for 15 s)
//   "sidecar_poll"  — drain SSE stream and emit AIEvents (driven by host at 100 ms, always-on)
//   "shutdown"      — kill the opencode serve process (called by host on app quit)

use chorograph_plugin_sdk_rust::prelude::*;
use chorograph_plugin_sdk_rust::sse::sse_read_raw;
use serde_json::{json, Value};
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Extra host FFI (host_sse_get is not yet in the standard SDK)
// ---------------------------------------------------------------------------

mod extra_ffi {
    extern "C" {
        /// Open a non-blocking GET SSE stream.
        /// Returns a handle > 0 on success, <= 0 on error.
        pub fn host_sse_get(
            url_ptr: *const u8,
            url_len: i32,
            headers_ptr: *const u8,
            headers_len: i32,
        ) -> i32;
    }
}

fn sse_get(url: &str) -> i32 {
    unsafe { extra_ffi::host_sse_get(url.as_ptr(), url.len() as i32, core::ptr::null(), 0) }
}

// ---------------------------------------------------------------------------
// Plugin state (global statics — WASM is single-threaded)
// ---------------------------------------------------------------------------

/// Handle for the `opencode serve` background ChildProcess.
static mut SERVE_PROC_HANDLE: i32 = -1;
/// Actual port opencode serve is listening on (0 until parsed).
static mut SERVER_PORT: u16 = 0;
/// Cached server URL string (empty until ready).
static mut SERVER_URL: String = String::new();

/// Whether a client has connected to the server (server.connected SSE received).
static mut CLIENT_CONNECTED: bool = false;

/// Handle for the GET /global/event SSE stream.
static mut SSE_HANDLE: i32 = -1;
/// Accumulation buffer for partial SSE data across sidecar_poll calls.
static mut SSE_LINE_BUF: Vec<u8> = Vec::new();

/// Deduplication map: file path -> POLL_TICK at which we last emitted a WRITE event.
/// Prevents double-firing when both `message.part.updated` (write/edit completed)
/// and `file.edited` fire for the same file within a short window.
static mut WRITE_DEDUP: Option<HashMap<String, u32>> = None;
/// Monotonic tick counter incremented on every sidecar_poll call (~100 ms each).
static mut POLL_TICK: u32 = 0;
/// Number of ticks within which a duplicate WRITE for the same path is suppressed (~500 ms).
const WRITE_DEDUP_TICKS: u32 = 5;

// ---------------------------------------------------------------------------
// WASM plugin entry points
// ---------------------------------------------------------------------------

#[chorograph_plugin]
pub fn init() {
    log!("[opencode-server] init: spawning opencode serve...");

    // -----------------------------------------------------------------------
    // Step 1 — Spawn `opencode serve --port 0`
    // -----------------------------------------------------------------------
    let serve_child = match ChildProcess::spawn(
        "opencode",
        vec!["serve", "--port", "0"],
        None,
        HashMap::new(),
    ) {
        Ok(c) => c,
        Err(_) => {
            fail_init("Failed to spawn opencode serve. Is opencode installed?");
            return;
        }
    };

    unsafe {
        SERVE_PROC_HANDLE = serve_child.handle();
        WRITE_DEDUP = Some(HashMap::new());
    }

    // -----------------------------------------------------------------------
    // Step 2 — Read stdout until we see "listening on http://127.0.0.1:<PORT>"
    // -----------------------------------------------------------------------
    let (port, url) = match wait_for_port(&serve_child) {
        Some((p, u)) => (p, u),
        None => {
            fail_init("opencode serve did not print a port within the startup timeout.");
            return;
        }
    };

    log!("[opencode-server] opencode serve is listening on {}", url);

    unsafe {
        SERVER_PORT = port;
        SERVER_URL = url.clone();
    }

    // -----------------------------------------------------------------------
    // Step 3 — Open SSE sidecar to GET /global/event
    // -----------------------------------------------------------------------
    start_sidecar(port);

    // -----------------------------------------------------------------------
    // Step 4 — Push the pill UI: waiting state (no client yet)
    // -----------------------------------------------------------------------
    push_pill_waiting(&url);
}

#[chorograph_plugin]
pub fn handle_action(action_id: String, _payload: serde_json::Value) {
    match action_id.as_str() {
        // Driven by host at ~100 ms, always-on once the server is ready.
        // Drains the SSE stream and emits AIEvents for tool calls / turn completions.
        "sidecar_poll" => {
            sidecar_poll();
        }

        // Driven by host at 500 ms for ~15 s after app launch.
        // Re-asserts the pill so uiJson is refreshed even if it was read before
        // the serve process finished starting up.
        "pill_refresh" => unsafe {
            if !SERVER_URL.is_empty() {
                let url = SERVER_URL.clone();
                if CLIENT_CONNECTED {
                    push_pill_connected(&url);
                } else {
                    push_pill_waiting(&url);
                }
            }
        },

        // Called by the host's applicationWillTerminate delegate.
        // Kills opencode serve so it doesn't linger after Chorograph exits.
        "shutdown" => {
            shutdown_serve();
        }

        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Startup helpers
// ---------------------------------------------------------------------------

/// Push the pill in "waiting for client" state: URL only, default accent tint.
fn push_pill_waiting(url: &str) {
    let ui = json!([{
        "type": "pill",
        "text": url
    }]);
    push_ui(&ui.to_string());
}

/// Push the pill in "client connected" state: green dot prefix, success tint.
fn push_pill_connected(url: &str) {
    let ui = json!([{
        "type": "pill",
        "text": format!("● {}", url),
        "tint": "success"
    }]);
    push_ui(&ui.to_string());
}

/// Push an error pill and log the message.
fn fail_init(msg: &str) {
    log!("[opencode-server] FATAL: {}", msg);
    let ui = json!([{
        "type": "pill",
        "text": format!("opencode: {}", msg),
        "tint": "error"
    }]);
    push_ui(&ui.to_string());
}

/// Kill the opencode serve child process. Called from the "shutdown" action.
fn shutdown_serve() {
    let handle = unsafe { SERVE_PROC_HANDLE };
    if handle <= 0 {
        return;
    }
    ffi_kill(handle);
    unsafe {
        SERVE_PROC_HANDLE = -1;
    }
    log!("[opencode-server] opencode serve killed (shutdown action)");
}

/// Direct call to the host_kill FFI — kills the child process by handle.
fn ffi_kill(handle: i32) {
    extern "C" {
        fn host_kill(handle: i32) -> i32;
    }
    unsafe {
        host_kill(handle);
    }
}

/// Read stdout from `serve_child` until we see "listening on http://..." and
/// parse the port. Returns `Some((port, full_url))` or `None` on timeout.
/// Times out after ~4 seconds (80 × 50 ms spins).
fn wait_for_port(child: &ChildProcess) -> Option<(u16, String)> {
    let mut buf: Vec<u8> = Vec::new();
    let needle = b"listening on http://";

    for _ in 0..80 {
        // Drain stderr so the pipe doesn't block.
        if let Ok(ReadResult::Data(err)) = child.read(PipeType::Stderr) {
            log!(
                "[opencode-server] serve stderr: {}",
                String::from_utf8_lossy(&err)
            );
        }

        match child.read(PipeType::Stdout) {
            Ok(ReadResult::Data(data)) => {
                buf.extend_from_slice(&data);
                if let Some(pos) = buf.windows(needle.len()).position(|w| w == needle) {
                    if let Some(end) = buf[pos..].iter().position(|&b| b == b'\n') {
                        let line = &buf[pos..pos + end];
                        let line_str = String::from_utf8_lossy(line);
                        // line_str: "listening on http://127.0.0.1:59114"
                        let url = line_str
                            .trim()
                            .strip_prefix("listening on ")
                            .unwrap_or(line_str.as_ref())
                            .trim()
                            .trim_end_matches(|c: char| c == '/' || c.is_whitespace())
                            .to_string();
                        if let Some(port_str) = url.split(':').last() {
                            let clean = port_str
                                .trim()
                                .trim_end_matches(|c: char| !c.is_ascii_digit());
                            if let Ok(port) = clean.parse::<u16>() {
                                return Some((port, url));
                            }
                        }
                    }
                }
            }
            Ok(ReadResult::EOF) => break,
            Ok(ReadResult::Empty) => {
                child.wait_for_data(50);
            }
            Err(_) => break,
        }
    }
    None
}

// ---------------------------------------------------------------------------
// SSE sidecar
// ---------------------------------------------------------------------------

/// Open the SSE stream to GET /global/event and store the handle.
fn start_sidecar(port: u16) {
    let url = format!("http://127.0.0.1:{}/global/event", port);
    let handle = sse_get(&url);
    if handle > 0 {
        unsafe {
            SSE_HANDLE = handle;
        }
        log!("[opencode-server] SSE sidecar connected, handle={}", handle);
    } else {
        log!(
            "[opencode-server] SSE sidecar failed to connect (handle={})",
            handle
        );
    }
}

/// Drain available SSE bytes, parse complete events, and emit AIEvents.
fn sidecar_poll() {
    unsafe {
        POLL_TICK = POLL_TICK.wrapping_add(1);
    }

    let sse_handle = unsafe { SSE_HANDLE };
    if sse_handle <= 0 {
        return;
    }

    let mut read_buf = [0u8; 4096];
    let n = sse_read_raw(sse_handle, &mut read_buf);
    match n {
        n if n > 0 => unsafe {
            SSE_LINE_BUF.extend_from_slice(&read_buf[..n as usize]);
        },
        -1 => {
            log!("[opencode-server] SSE stream ended");
            unsafe {
                SSE_HANDLE = -1;
            }
            return;
        }
        _ => {
            // 0 = no data yet, stream still open.
        }
    }

    // Safety cap: discard if buffer grows beyond 64 KB without an event boundary.
    const SSE_BUF_MAX: usize = 64 * 1024;
    unsafe {
        if SSE_LINE_BUF.len() > SSE_BUF_MAX {
            log!(
                "[opencode-server] SSE buffer exceeded {}KB — discarding",
                SSE_BUF_MAX / 1024
            );
            SSE_LINE_BUF.clear();
        }
    }

    // Parse complete SSE events (separated by blank lines "\n\n").
    loop {
        let buf = unsafe { &SSE_LINE_BUF };
        match find_double_newline(buf) {
            None => break,
            Some(end) => {
                let event_bytes: Vec<u8> = unsafe { SSE_LINE_BUF.drain(..=end).collect() };
                process_sse_event(&event_bytes);
            }
        }
    }
}

/// Find the position of the second `\n` in the first `\n\n` sequence.
fn find_double_newline(buf: &[u8]) -> Option<usize> {
    for i in 0..buf.len().saturating_sub(1) {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some(i + 1);
        }
    }
    None
}

/// Parse a raw SSE event blob and map it to Chorograph AIEvents.
fn process_sse_event(raw: &[u8]) {
    let text = String::from_utf8_lossy(raw);

    let mut data_lines: Vec<&str> = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("data: ") {
            data_lines.push(rest);
        }
    }
    if data_lines.is_empty() {
        return;
    }

    let data_str = data_lines.join("");
    let v: Value = match serde_json::from_str(&data_str) {
        Ok(v) => v,
        Err(_) => return,
    };

    map_sse_event_to_ai_events(&v);
}

/// Emit a WRITE ToolCall for a path, deduplicating within WRITE_DEDUP_TICKS ticks.
/// Returns true if the event was emitted, false if suppressed as a duplicate.
fn emit_write(session: &str, path: &str) -> bool {
    let tick = unsafe { POLL_TICK };
    let dedup = unsafe { WRITE_DEDUP.as_mut() };
    if let Some(map) = dedup {
        if let Some(&last_tick) = map.get(path) {
            if tick.wrapping_sub(last_tick) < WRITE_DEDUP_TICKS {
                return false; // duplicate within dedup window — suppress
            }
        }
        map.insert(path.to_string(), tick);
    }
    push_ai_event(
        session,
        &AIEvent::ToolCall {
            name: format!("WRITE {}", path),
        },
    );
    true
}

/// Map a parsed SSE event JSON value to one or more Chorograph AIEvents.
///
/// SSE events are wrapped:
/// { "directory": "...", "payload": { "type": "...", "properties": {...} } }
fn map_sse_event_to_ai_events(v: &Value) {
    let payload = match v.get("payload") {
        Some(p) => p,
        None => return,
    };
    let event_type = match payload.get("type").and_then(|t| t.as_str()) {
        Some(t) => t,
        None => return,
    };
    let props = payload.get("properties").unwrap_or(&Value::Null);

    // The workspace root for this event — used to relativise file paths in
    // activity log rows. Changes when the user opens a different project (⌘O).
    let dir = v.get("directory").and_then(|d| d.as_str()).unwrap_or("");

    const SESSION: &str = "opencode";

    match event_type {
        // ------------------------------------------------------------------
        // Server / connection lifecycle
        // ------------------------------------------------------------------
        "server.connected" => {
            // First event on SSE connect — a client is now observing the server.
            // Update the pill to show a green "connected" indicator.
            unsafe {
                CLIENT_CONNECTED = true;
                if !SERVER_URL.is_empty() {
                    push_pill_connected(&SERVER_URL.clone());
                }
            }
            log!("[opencode-server] client connected (server.connected)");
        }

        // ------------------------------------------------------------------
        // Tool call events
        // ------------------------------------------------------------------
        "message.part.updated" => {
            let part = match props.get("part") {
                Some(p) => p,
                None => return,
            };
            let part_type = part.get("type").and_then(|t| t.as_str()).unwrap_or("");

            if part_type == "tool" {
                let state = part.get("state").unwrap_or(&Value::Null);
                let status = state.get("status").and_then(|s| s.as_str()).unwrap_or("");
                let tool_name = part.get("tool").and_then(|t| t.as_str()).unwrap_or("tool");
                let input = state.get("input").unwrap_or(&Value::Null);

                // Only emit on "completed" — "running" has no useful input yet and
                // would fire a generic spatial pulse before the path is known.
                if status == "completed" {
                    match tool_name {
                        "write" | "edit" => {
                            let path = input
                                .get("filePath")
                                .or_else(|| input.get("path"))
                                .or_else(|| input.get("file_path"))
                                .and_then(|p| p.as_str())
                                .unwrap_or("unknown");
                            // emit_write deduplicates against file.edited for the same path.
                            if emit_write(SESSION, rel(dir, path)) {
                                // Also emit CrdtWrite for the spatial canvas overlay.
                                match read_host_file(path) {
                                    Ok(content) => {
                                        push_ai_event(
                                            SESSION,
                                            &AIEvent::CrdtWrite {
                                                session_id: SESSION.to_string(),
                                                path: path.to_string(),
                                                content,
                                            },
                                        );
                                    }
                                    Err(e) => {
                                        log!(
                                            "[opencode-server] CrdtWrite: failed to read {}: {:?}",
                                            path,
                                            e
                                        );
                                    }
                                }
                            }
                        }
                        "read" => {
                            let path = input
                                .get("filePath")
                                .or_else(|| input.get("file_path"))
                                .or_else(|| input.get("path"))
                                .and_then(|p| p.as_str())
                                .unwrap_or("unknown");
                            push_ai_event(
                                SESSION,
                                &AIEvent::ToolCall {
                                    name: format!("READ {}", rel(dir, path)),
                                },
                            );
                        }
                        "bash" => {
                            let title =
                                state
                                    .get("title")
                                    .and_then(|t| t.as_str())
                                    .unwrap_or_else(|| {
                                        input.get("command").and_then(|v| v.as_str()).unwrap_or("")
                                    });
                            push_ai_event(
                                SESSION,
                                &AIEvent::ToolCall {
                                    name: format!("BASH {}", title),
                                },
                            );
                        }
                        "glob" => {
                            let title =
                                state
                                    .get("title")
                                    .and_then(|t| t.as_str())
                                    .unwrap_or_else(|| {
                                        input.get("pattern").and_then(|v| v.as_str()).unwrap_or("")
                                    });
                            push_ai_event(
                                SESSION,
                                &AIEvent::ToolCall {
                                    name: format!("GLOB {}", title),
                                },
                            );
                        }
                        "grep" => {
                            let title =
                                state
                                    .get("title")
                                    .and_then(|t| t.as_str())
                                    .unwrap_or_else(|| {
                                        input
                                            .get("pattern")
                                            .or_else(|| input.get("query"))
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                    });
                            push_ai_event(
                                SESSION,
                                &AIEvent::ToolCall {
                                    name: format!("GREP {}", title),
                                },
                            );
                        }
                        other => {
                            let title =
                                state.get("title").and_then(|t| t.as_str()).unwrap_or(other);
                            push_ai_event(
                                SESSION,
                                &AIEvent::ToolCall {
                                    name: title.to_string(),
                                },
                            );
                        }
                    }
                }
            }
        }

        // ------------------------------------------------------------------
        // Direct file-edit signal (opencode emits this for every file write)
        // ------------------------------------------------------------------
        "file.edited" => {
            let path = props
                .get("file")
                .and_then(|f| f.as_str())
                .unwrap_or("unknown");
            // emit_write deduplicates against message.part.updated (write completed)
            // for the same path within ~500 ms.
            emit_write(SESSION, rel(dir, path));
        }

        // ------------------------------------------------------------------
        // Session lifecycle
        // ------------------------------------------------------------------
        "session.status" => {
            let status_type = props
                .get("status")
                .and_then(|s| s.get("type"))
                .and_then(|t| t.as_str())
                .unwrap_or("");
            match status_type {
                "idle" => {
                    push_ai_event(
                        SESSION,
                        &AIEvent::TurnCompleted {
                            session_id: SESSION.to_string(),
                        },
                    );
                }
                "error" => {
                    let msg = props
                        .get("status")
                        .and_then(|s| s.get("message"))
                        .and_then(|m| m.as_str())
                        .unwrap_or("opencode session error");
                    push_ai_event(
                        SESSION,
                        &AIEvent::Error {
                            message: msg.to_string(),
                        },
                    );
                }
                _ => {}
            }
        }

        // Dedicated idle signal — belt-and-suspenders alongside session.status idle.
        "session.idle" => {
            push_ai_event(
                SESSION,
                &AIEvent::TurnCompleted {
                    session_id: SESSION.to_string(),
                },
            );
        }

        // Dedicated error signal.
        "session.error" => {
            let msg = props
                .get("error")
                .and_then(|e| e.get("data"))
                .and_then(|d| d.get("message"))
                .and_then(|m| m.as_str())
                .unwrap_or("opencode session error");
            push_ai_event(
                SESSION,
                &AIEvent::Error {
                    message: msg.to_string(),
                },
            );
        }

        // ------------------------------------------------------------------
        // Permission request — AI is waiting for user approval.
        // ------------------------------------------------------------------
        "permission.updated" => {
            let title = props
                .get("title")
                .and_then(|t| t.as_str())
                .unwrap_or("permission required");
            push_ai_event(
                SESSION,
                &AIEvent::ToolCall {
                    name: format!("PERMISSION {}", title),
                },
            );
        }

        // ------------------------------------------------------------------
        // Todo list updated — show a compact summary in the activity log.
        // ------------------------------------------------------------------
        "todo.updated" => {
            if let Some(list) = props.get("todos").and_then(|t| t.as_array()) {
                let total = list.len();
                let done = list
                    .iter()
                    .filter(|t| {
                        t.get("status")
                            .and_then(|s| s.as_str())
                            .map(|s| s == "completed")
                            .unwrap_or(false)
                    })
                    .count();
                push_ai_event(
                    SESSION,
                    &AIEvent::ToolCall {
                        name: format!("TODO {}/{} tasks", done, total),
                    },
                );
            }
        }

        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Strip `base + "/"` prefix from `abs`, returning the remainder.
/// Falls back to `abs` unchanged if it doesn't start with base, or base is empty.
fn rel<'a>(base: &str, abs: &'a str) -> &'a str {
    if base.is_empty() {
        return abs;
    }
    let sep = if base.ends_with('/') { "" } else { "/" };
    // Build prefix on the stack using a small fixed buffer where possible,
    // otherwise fall back to a heap String just for the comparison.
    let prefix = format!("{}{}", base, sep);
    abs.strip_prefix(prefix.as_str()).unwrap_or(abs)
}

fn push_ai_event(session_id: &str, event: &AIEvent) {
    chorograph_plugin_sdk_rust::ui::push_ai_event(session_id, event);
}

fn push_ui(json: &str) {
    chorograph_plugin_sdk_rust::ui::push_ui(json);
}
