// chorograph-opencode-server-plugin-rust
//
// Lightweight plugin that:
//   1. Spawns `opencode serve --port 0` as a background child process.
//   2. Parses the HTTP address + port from its stdout.
//   3. Pushes a "pill" UI component with the server URL so the host can
//      display it as a floating HUD badge on the spatial canvas.
//
// No PTY, no SSE, no AI events — purely a server launcher.

use chorograph_plugin_sdk_rust::prelude::*;
use serde_json::json;
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Plugin state (global statics — WASM is single-threaded)
// ---------------------------------------------------------------------------

/// Handle for the `opencode serve` background ChildProcess.
static mut SERVE_PROC_HANDLE: i32 = -1;
/// Actual port opencode serve is listening on (0 until parsed).
static mut SERVER_PORT: u16 = 0;
/// Cached server URL string (empty until ready).
static mut SERVER_URL: String = String::new();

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
    // Step 3 — Push the pill UI with the server address
    // -----------------------------------------------------------------------
    push_server_pill(&url);
}

#[chorograph_plugin]
pub fn handle_action(action_id: String, _payload: serde_json::Value) {
    match action_id.as_str() {
        "sidecar_poll" => {
            // Re-assert the pill on every poll tick so the host always has the
            // latest uiJson even if it was read before the server was ready.
            unsafe {
                if !SERVER_URL.is_empty() {
                    push_server_pill(&SERVER_URL.clone());
                }
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Startup helpers
// ---------------------------------------------------------------------------

/// Push the green server-address pill to the host UI.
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
                        // Extract the URL part after "listening on "
                        let url = line_str
                            .trim()
                            .strip_prefix("listening on ")
                            .unwrap_or(line_str.as_ref())
                            .trim()
                            .trim_end_matches(|c: char| c == '/' || c.is_whitespace())
                            .to_string();
                        // Parse the port from the URL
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

fn push_ui(json: &str) {
    chorograph_plugin_sdk_rust::ui::push_ui(json);
}
