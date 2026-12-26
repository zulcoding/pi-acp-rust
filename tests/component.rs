//! Component tests: drive the real binary over stdio against fake-pi.
//! No model, no network. Covers initialize, session/new, prompt streaming
//! (thought separate from message), permission round-trip, usage_update,
//! set_mode/set_config_option validation, session/load reuse, loud pi death.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::Duration;

struct Client {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<Value>,
}

impl Client {
    fn spawn() -> Self {
        let fake = format!("{}/tests/fake-pi.py", env!("CARGO_MANIFEST_DIR"));
        let mut child = Command::new(env!("CARGO_BIN_EXE_pi-acp-rust"))
            .env("PI_ACP_RUST_PI_BIN", &fake)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn adapter");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.expect("read adapter stdout");
                if line.trim().is_empty() {
                    continue;
                }
                let v: Value = serde_json::from_str(&line).expect("adapter emits JSON");
                if tx.send(v).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            lines,
        }
    }

    fn send(&mut self, v: Value) {
        writeln!(self.stdin, "{v}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn next(&self) -> Value {
        self.lines
            .recv_timeout(Duration::from_secs(10))
            .expect("adapter response within 10s")
    }

    /// Collect messages until the response with `id` arrives.
    /// Auto-answers permission requests with allow_once.
    fn until_response(&mut self, id: i64) -> (Value, Vec<Value>) {
        let mut seen = Vec::new();
        loop {
            let msg = self.next();
            if msg.get("method").and_then(Value::as_str) == Some("session/request_permission") {
                let title = msg["params"]["toolCall"]["title"]
                    .as_str()
                    .unwrap_or("")
                    .to_string();
                assert!(
                    title.contains("bash"),
                    "permission carries command: {title}"
                );
                let req_id = msg["id"].clone();
                seen.push(msg);
                self.send(json!({
                    "jsonrpc": "2.0", "id": req_id,
                    "result": { "outcome": { "outcome": "selected", "optionId": "allow_once" } }
                }));
                continue;
            }
            if msg.get("id").and_then(Value::as_i64) == Some(id) {
                return (msg, seen);
            }
            seen.push(msg);
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn updates(seen: &[Value]) -> Vec<Value> {
    seen.iter()
        .filter(|m| m.get("method").and_then(Value::as_str) == Some("session/update"))
        .map(|m| m["params"]["update"].clone())
        .collect()
}

#[test]
fn full_turn_with_permission_and_usage_update() {
    let mut c = Client::spawn();
    c.send(json!({"jsonrpc":"2.0","id":1,"method":"initialize",
                  "params":{"protocolVersion":1}}));
    let (resp, _) = c.until_response(1);
    assert_eq!(resp["result"]["protocolVersion"], 1);
    assert_eq!(resp["result"]["agentCapabilities"]["loadSession"], true);

    let cwd = env!("CARGO_MANIFEST_DIR");
    c.send(json!({"jsonrpc":"2.0","id":2,"method":"session/new",
                  "params":{"cwd":cwd,"mcpServers":[]}}));
    let (resp, _) = c.until_response(2);
    let sid = resp["result"]["sessionId"].as_str().unwrap().to_string();
    assert_eq!(resp["result"]["modes"]["currentModeId"], "medium");
    assert_eq!(
        resp["result"]["configOptions"][1]["currentValue"],
        "fake/test-model"
    );

    c.send(json!({"jsonrpc":"2.0","id":3,"method":"session/prompt",
                  "params":{"sessionId":sid,
                            "prompt":[{"type":"text","text":"hello"}]}}));
    let (resp, seen) = c.until_response(3);
    assert_eq!(resp["result"]["stopReason"], "end_turn", "{resp}");
    let ups = updates(&seen);
    let kinds: Vec<&str> = ups
        .iter()
        .filter_map(|u| u["sessionUpdate"].as_str())
        .collect();
    assert!(kinds.contains(&"agent_thought_chunk"), "{kinds:?}");
    assert!(kinds.contains(&"agent_message_chunk"), "{kinds:?}");
    assert!(kinds.contains(&"tool_call"), "{kinds:?}");
    // The differentiator: usage_update with the 272k cap applied.
    let usage = ups
        .iter()
        .find(|u| u["sessionUpdate"] == "usage_update")
        .expect("usage_update emitted");
    assert_eq!(usage["used"], 6200);
    assert_eq!(usage["size"], 272000);

    // Thinking validation: max ok, turbo explicit error.
    c.send(json!({"jsonrpc":"2.0","id":4,"method":"session/set_mode",
                  "params":{"sessionId":sid,"modeId":"max"}}));
    let (resp, _) = c.until_response(4);
    assert!(resp.get("result").is_some(), "{resp}");
    c.send(json!({"jsonrpc":"2.0","id":5,"method":"session/set_mode",
                  "params":{"sessionId":sid,"modeId":"turbo"}}));
    let (resp, _) = c.until_response(5);
    assert!(resp["error"]["message"]
        .as_str()
        .unwrap()
        .contains("thinking"));

    // Model validation: known model ok, bad model explicit error.
    c.send(
        json!({"jsonrpc":"2.0","id":6,"method":"session/set_config_option",
                  "params":{"sessionId":sid,"configId":"model","value":"fake/other"}}),
    );
    let (resp, _) = c.until_response(6);
    assert_eq!(
        resp["result"]["configOptions"][1]["currentValue"],
        "fake/other"
    );
    c.send(
        json!({"jsonrpc":"2.0","id":7,"method":"session/set_config_option",
                  "params":{"sessionId":sid,"configId":"model","value":"fake/bad-model"}}),
    );
    let (resp, _) = c.until_response(7);
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("not available"),
        "{resp}"
    );

    // session/load reuses the live session and replays history.
    c.send(json!({"jsonrpc":"2.0","id":8,"method":"session/load",
                  "params":{"sessionId":sid,"cwd":cwd,"mcpServers":[]}}));
    let (resp, seen) = c.until_response(8);
    assert!(
        resp["result"].get("sessionId").is_none(),
        "load returns state only"
    );
    assert!(!updates(&seen).is_empty(), "history replayed");
}

#[test]
fn pi_death_mid_turn_fails_loudly() {
    let mut c = Client::spawn();
    c.send(json!({"jsonrpc":"2.0","id":1,"method":"initialize",
                  "params":{"protocolVersion":1}}));
    c.until_response(1);
    let cwd = env!("CARGO_MANIFEST_DIR");
    c.send(json!({"jsonrpc":"2.0","id":2,"method":"session/new",
                  "params":{"cwd":cwd,"mcpServers":[]}}));
    let (resp, _) = c.until_response(2);
    let sid = resp["result"]["sessionId"].as_str().unwrap().to_string();
    c.send(json!({"jsonrpc":"2.0","id":3,"method":"session/prompt",
                  "params":{"sessionId":sid,
                            "prompt":[{"type":"text","text":"die"}]}}));
    let (resp, _) = c.until_response(3);
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains("pi exited"),
        "{resp}"
    );
}
