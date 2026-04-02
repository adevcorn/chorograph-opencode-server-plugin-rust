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
//   "pill_refresh" — re-push the pill UI (driven by host at 500 ms for 15 s)
//   "sidecar_poll" — drain SSE stream and emit AIEvents (driven by host at 100 ms, always-on)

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

/// Handle for the GET /global/event SSE stream.
static mut SSE_HANDLE: i32 = -1;
/// Accumulation buffer for partial SSE data across sidecar_poll calls.
static mut SSE_LINE_BUF: Vec<u8> = Vec::new();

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
    // Step 4 — Push the pill UI with the server address
    // -----------------------------------------------------------------------
    push_server_pill(&url);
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
                push_server_pill(&SERVER_URL.clone());
            }
        },

        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Startup helpers
// ---------------------------------------------------------------------------

/// Push the server-address pill to the host UI.
fn push_server_pill(url: &str) {
    let ui = json!([{
        "type": "pill",
        "text": url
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

    const SESSION: &str = "opencode";

    match event_type {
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

                match status {
                    "running" => {
                        push_ai_event(
                            SESSION,
                            &AIEvent::ToolCall {
                                name: tool_name.to_string(),
                            },
                        );
                    }
                    "completed" => {
                        match tool_name {
                            "write" | "edit" => {
                                let path = input
                                    .get("filePath")
                                    .or_else(|| input.get("path"))
                                    .or_else(|| input.get("file_path"))
                                    .and_then(|p| p.as_str())
                                    .unwrap_or("unknown");
                                push_ai_event(
                                    SESSION,
                                    &AIEvent::ToolCall {
                                        name: format!("WRITE {}", path),
                                    },
                                );
                                // Emit CrdtWrite for spatial canvas overlay.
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
                                        name: format!("READ {}", path),
                                    },
                                );
                            }
                            "bash" | "glob" | "grep" => {
                                let title = state
                                    .get("title")
                                    .and_then(|t| t.as_str())
                                    .unwrap_or_else(|| {
                                        input
                                            .get("command")
                                            .or_else(|| input.get("pattern"))
                                            .or_else(|| input.get("query"))
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("")
                                    });
                                push_ai_event(
                                    SESSION,
                                    &AIEvent::ToolCall {
                                        name: format!("{} {}", tool_name, title),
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
                    _ => {}
                }
            }
        }

        // ------------------------------------------------------------------
        // Session lifecycle events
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

        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn push_ai_event(session_id: &str, event: &AIEvent) {
    chorograph_plugin_sdk_rust::ui::push_ai_event(session_id, event);
}

fn push_ui(json: &str) {
    chorograph_plugin_sdk_rust::ui::push_ui(json);
}
