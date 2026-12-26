//! pi-acp-rust: ACP JSON-RPC 2.0 over stdio -> `pi --mode rpc` child.
//! Single-threaded agent loop; bounded channels everywhere (backpressure);
//! delta coalescing; usage_update after every turn.

mod config;
mod pi;
mod translate;

use config::{validate_thinking, Config, THINKING_LEVELS};
use pi::{PiChild, PiEvent};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Write};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TryRecvError};
use std::time::Duration;
use translate::DeltaCoalescer;

const PERMISSION_EXTENSION: &str = include_str!("../extensions/permission-gate.ts");
const CLIENT_IN_CAP: usize = 64;
const CLIENT_OUT_CAP: usize = 256;

struct Session {
    pi: PiChild,
    cwd: String,
    history: Vec<Value>,
    model_value: String, // "provider/id"
    model_window: Option<u64>,
    available_models: Vec<Value>, // {value,name,contextWindow}
    thinking: String,
    available_thinking: Vec<String>,
    last_used: u64,
    last_cost: f64,
    // Private per-session temp dir (extension + MCP config), removed on
    // drop after the pi child is shut down.
    temp_dir: std::path::PathBuf,
}

impl Drop for Session {
    fn drop(&mut self) {
        // MCP config may carry sensitive env values: stop pi first, then
        // never leave the private directory behind.
        self.pi.shutdown();
        let _ = std::fs::remove_dir_all(&self.temp_dir);
    }
}

/// Create a uniquely-owned private (0700 on Unix) session temp directory.
/// `create_dir` (not `create_dir_all`) plus a nanosecond suffix means a
/// pre-planted predictable path is never reused; collisions retry.
fn create_private_session_dir(seq: u64) -> Result<std::path::PathBuf, String> {
    for attempt in 0..16u32 {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "pi-acp-rust-{}-{}-{}-{}",
            std::process::id(),
            seq,
            nanos,
            attempt
        ));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&dir) {
            Ok(()) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
                        .map_err(|e| e.to_string())?;
                }
                return Ok(dir);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Err("could not create a unique private session temp directory".into())
}

/// Write a file that may carry sensitive values: create_new, 0600 on Unix.
fn write_private_file(path: &std::path::Path, contents: &str) -> Result<(), String> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path).map_err(|e| e.to_string())?;
    file.write_all(contents.as_bytes())
        .map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

struct Agent {
    cfg: Config,
    out: SyncSender<Value>,
    inbox: Receiver<Value>,
    pending_client: VecDeque<Value>,
    sessions: HashMap<String, Session>,
    next_perm: u64,
    next_session: u64,
}

fn rpc_result(id: &Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}
fn rpc_error(id: &Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

impl Agent {
    fn send(&self, v: Value) {
        // Bounded outbox: if the client stops reading, we block here rather
        // than buffering unboundedly (backpressure).
        let _ = self.out.send(v);
    }

    fn notify_update(&self, session_id: &str, update: Value) {
        self.send(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": { "sessionId": session_id, "update": update }
        }));
    }

    fn modes(&self, s: &Session) -> Value {
        json!({
            "currentModeId": s.thinking,
            "availableModes": s.available_thinking.iter().map(|l| json!({
                "id": l, "name": format!("Thinking: {l}")
            })).collect::<Vec<_>>()
        })
    }

    fn config_options(&self, s: &Session) -> Vec<Value> {
        vec![
            json!({
                "id": "thought_level",
                "name": "Thinking",
                "category": "thought_level",
                "type": "select",
                "currentValue": s.thinking,
                "options": s.available_thinking.iter().map(|l| json!({
                    "value": l, "name": l
                })).collect::<Vec<_>>()
            }),
            json!({
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": s.model_value,
                "options": s.available_models.iter().map(|m| json!({
                    "value": m["value"], "name": m["name"]
                })).collect::<Vec<_>>()
            }),
        ]
    }

    fn load_result(&self, s: &Session) -> Value {
        // ACP session/load: client already has the id; return state only.
        json!({
            "modes": self.modes(s),
            "configOptions": self.config_options(s)
        })
    }

    fn emit_commands(&self, session_id: &str, s: &mut Session) {
        if let Ok(data) =
            s.pi.request(json!({ "type": "get_commands" }), Duration::from_secs(10))
        {
            let commands = data
                .get("commands")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            self.notify_update(
                session_id,
                json!({
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": commands.iter().map(|c| json!({
                        "name": c.get("name").cloned().unwrap_or(json!("")),
                        "description": c.get("description").cloned().unwrap_or(json!(""))
                    })).collect::<Vec<_>>()
                }),
            );
        }
    }

    fn session_result(&self, session_id: &str, s: &Session) -> Value {
        json!({
            "sessionId": session_id,
            "modes": self.modes(s),
            "configOptions": self.config_options(s)
        })
    }

    fn spawn_session(
        &mut self,
        cwd: &str,
        mcp_servers: &[Value],
        resume_id: Option<&str>,
    ) -> Result<(String, Session), String> {
        if !std::path::Path::new(cwd).is_absolute() {
            return Err(format!("cwd must be an absolute path: {cwd}"));
        }
        self.next_session += 1;
        let dir = create_private_session_dir(self.next_session)?;
        match self.spawn_session_inner(cwd, mcp_servers, resume_id, dir.clone()) {
            Ok(pair) => Ok(pair),
            Err(e) => {
                // Session never started: remove the private dir (which may
                // already hold an MCP config) instead of leaking it.
                let _ = std::fs::remove_dir_all(&dir);
                Err(e)
            }
        }
    }

    fn spawn_session_inner(
        &mut self,
        cwd: &str,
        mcp_servers: &[Value],
        resume_id: Option<&str>,
        dir: std::path::PathBuf,
    ) -> Result<(String, Session), String> {
        let ext_path = dir.join("permission-gate.ts");
        write_private_file(&ext_path, PERMISSION_EXTENSION)?;

        let mut args: Vec<String> = vec![
            "--mode".into(),
            "rpc".into(),
            "--extension".into(),
            ext_path.to_string_lossy().into_owned(),
        ];
        if let Some(id) = resume_id {
            args.push("--session".into());
            args.push(id.to_string());
        }
        if let Some(model) = &self.cfg.model {
            args.push("--model".into());
            args.push(model.clone());
        }
        // MCP passthrough, per-session, when cheap: hand pi a config file.
        if !mcp_servers.is_empty() {
            let mcp_path = dir.join("mcp.json");
            let cfg = json!({ "mcpServers": mcp_servers });
            // MCP server definitions may embed sensitive env values.
            write_private_file(&mcp_path, &cfg.to_string())?;
            args.push("--mcp-config".into());
            args.push(mcp_path.to_string_lossy().into_owned());
        }

        let envs = vec![(
            "PI_ACP_RUST_APPROVAL".to_string(),
            self.cfg.approval.as_str().to_string(),
        )];
        let mut child = PiChild::spawn(&self.cfg.pi_bin, &args, cwd, &envs)?;

        let state = child
            .request(json!({ "type": "get_state" }), Duration::from_secs(15))
            .map_err(|e| format!("pi get_state failed: {e}"))?;
        let model = state.get("model").cloned().unwrap_or(Value::Null);
        let provider = model.get("provider").and_then(Value::as_str).unwrap_or("");
        let model_id = model.get("id").and_then(Value::as_str).unwrap_or("");
        let model_value = if provider.is_empty() {
            model_id.to_string()
        } else {
            format!("{provider}/{model_id}")
        };
        let model_window = model.get("contextWindow").and_then(Value::as_u64);
        if let Some(level) = self.cfg.thinking {
            child
                .request(
                    json!({ "type": "set_thinking_level", "level": level }),
                    Duration::from_secs(10),
                )
                .map_err(|e| format!("pi set_thinking_level {level} failed: {e}"))?;
        }
        let thinking = state
            .get("thinkingLevel")
            .and_then(Value::as_str)
            .unwrap_or("medium")
            .to_string();
        let thinking = self.cfg.thinking.map(str::to_string).unwrap_or(thinking);
        validate_thinking(&thinking)
            .map_err(|e| format!("pi reported an unknown thinking level: {e}"))?;

        // Model catalogue for config options + validation. Tolerate absence.
        let mut available_models = Vec::new();
        if let Ok(data) = child.request(
            json!({ "type": "get_available_models" }),
            Duration::from_secs(15),
        ) {
            let list = data
                .get("models")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for m in list {
                let p = m.get("provider").and_then(Value::as_str).unwrap_or("");
                let i = m.get("id").and_then(Value::as_str).unwrap_or("");
                if i.is_empty() {
                    continue;
                }
                let value = if p.is_empty() {
                    i.to_string()
                } else {
                    format!("{p}/{i}")
                };
                available_models.push(json!({
                    "value": value,
                    "name": value,
                    "contextWindow": m.get("contextWindow").cloned().unwrap_or(Value::Null)
                }));
            }
        }
        if let Some(want) = &self.cfg.model {
            if !available_models.is_empty()
                && !available_models
                    .iter()
                    .any(|m| m["value"].as_str() == Some(want.as_str()))
            {
                return Err(format!(
                    "model {want:?} is not available (unknown model or missing API key)"
                ));
            }
        }

        let mut available_thinking: Vec<String> = Vec::new();
        if let Ok(data) = child.request(
            json!({ "type": "get_available_thinking_levels" }),
            Duration::from_secs(10),
        ) {
            if let Some(levels) = data.get("levels").and_then(Value::as_array) {
                available_thinking = levels
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|l| validate_thinking(l).is_ok())
                    .map(str::to_string)
                    .collect();
            }
        }
        if available_thinking.is_empty() {
            available_thinking = THINKING_LEVELS.iter().map(|l| l.to_string()).collect();
        }
        let session_id = state
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("session-{}", self.next_session));

        Ok((
            session_id,
            Session {
                pi: child,
                cwd: cwd.to_string(),
                history: Vec::new(),
                model_value,
                model_window,
                available_models,
                thinking,
                available_thinking,
                last_used: 0,
                last_cost: 0.0,
                temp_dir: dir,
            },
        ))
    }

    /// Emit usage_update from pi stats, falling back to last message usage.
    /// Always emitted when we know any occupancy: clients depend on it.
    fn emit_usage(&self, session_id: &str, s: &mut Session) {
        let mut used = s.last_used;
        let mut cost = s.last_cost;
        if let Ok(stats) = s.pi.request(
            json!({ "type": "get_session_stats" }),
            Duration::from_secs(5),
        ) {
            if let Some(t) = stats
                .get("contextUsage")
                .and_then(|c| c.get("tokens"))
                .and_then(Value::as_u64)
            {
                used = t;
            }
            // contextUsage omitted/null (no window, old pi, post-compaction):
            // keep the previous occupancy; never substitute cumulative
            // tokens.total, which can exceed the window.
            if let Some(c) = stats.get("cost").and_then(Value::as_f64) {
                cost = c;
            }
            if let Some(w) = stats
                .get("contextUsage")
                .and_then(|c| c.get("contextWindow"))
                .and_then(Value::as_u64)
            {
                s.model_window = Some(w);
            }
        }
        if used > 0 {
            s.last_used = used;
            s.last_cost = cost;
            let update = translate::usage_update(used, s.model_window, self.cfg.context_cap, cost);
            self.notify_update(session_id, update);
        }
    }
}

impl Agent {
    fn run(&mut self) {
        loop {
            let msg = match self.pending_client.pop_front() {
                Some(m) => m,
                None => match self.inbox.recv() {
                    Ok(m) => m,
                    Err(_) => break, // client stdin closed; sessions drop -> pi killed
                },
            };
            self.dispatch(msg);
        }
    }

    fn dispatch(&mut self, msg: Value) {
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        let id = msg.get("id").cloned().unwrap_or(Value::Null);
        let params = msg.get("params").cloned().unwrap_or(json!({}));
        let is_request = msg.get("id").is_some();
        match method {
            "initialize" => {
                self.send(rpc_result(&id, json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {
                        "loadSession": true,
                        "promptCapabilities": { "image": true, "audio": false, "embeddedContext": true },
                        "mcpCapabilities": { "http": false, "sse": false }
                    },
                    "agentInfo": { "name": "pi-acp-rust", "version": env!("CARGO_PKG_VERSION") },
                    "authMethods": []
                })));
            }
            "session/new" => {
                let cwd = params.get("cwd").and_then(Value::as_str).unwrap_or("");
                let mcp = params
                    .get("mcpServers")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                match self.spawn_session(cwd, &mcp, None) {
                    Ok((sid, mut s)) => {
                        let result = self.session_result(&sid, &s);
                        self.send(rpc_result(&id, result));
                        self.emit_commands(&sid, &mut s);
                        self.emit_usage(&sid, &mut s);
                        self.sessions.insert(sid, s);
                    }
                    Err(e) => self.send(rpc_error(&id, -32000, &e)),
                }
            }
            "session/load" => self.handle_load(&id, &params),
            "session/prompt" => self.handle_prompt(&id, &params),
            "session/cancel" => {
                if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                    if let Some(s) = self.sessions.get_mut(sid) {
                        let _ = s.pi.send(&json!({ "type": "abort" }));
                    }
                }
            }
            "session/set_mode" => self.handle_set_mode(&id, &params),
            "session/set_config_option" => self.handle_set_config(&id, &params),
            _ => {
                if is_request {
                    self.send(rpc_error(
                        &id,
                        -32601,
                        &format!("method not found: {method}"),
                    ));
                }
            }
        }
    }

    fn handle_load(&mut self, id: &Value, params: &Value) {
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let cwd = params.get("cwd").and_then(Value::as_str).unwrap_or("");
        if sid.is_empty() {
            self.send(rpc_error(id, -32602, "session/load requires sessionId"));
            return;
        }
        // Reuse an already-live session instead of spawning a second pi.
        if let Some(mut s) = self.sessions.remove(sid) {
            for update in s.history.clone() {
                self.notify_update(sid, update);
            }
            self.emit_usage(sid, &mut s);
            let result = self.load_result(&s);
            self.sessions.insert(sid.to_string(), s);
            self.send(rpc_result(id, result));
            return;
        }
        let mcp = params
            .get("mcpServers")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        match self.spawn_session(cwd, &mcp, Some(sid)) {
            Ok((new_sid, mut s)) => {
                // Replay persisted history as session/update notifications.
                if let Ok(data) =
                    s.pi.request(json!({ "type": "get_messages" }), Duration::from_secs(15))
                {
                    let messages = data
                        .get("messages")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    for m in &messages {
                        let role = m.get("role").and_then(Value::as_str).unwrap_or("");
                        let kind = match role {
                            "user" => "user_message_chunk",
                            "assistant" => "agent_message_chunk",
                            _ => continue,
                        };
                        let text = match m.get("content") {
                            Some(Value::String(t)) => t.clone(),
                            Some(Value::Array(parts)) => parts
                                .iter()
                                .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
                                .filter_map(|p| p.get("text").and_then(Value::as_str))
                                .collect::<Vec<_>>()
                                .join(""),
                            _ => String::new(),
                        };
                        if !text.is_empty() {
                            let update = translate::chunk_update(kind, &text);
                            s.history.push(update.clone());
                            self.notify_update(&new_sid, update);
                        }
                    }
                }
                self.emit_usage(&new_sid, &mut s);
                let result = self.load_result(&s);
                self.sessions.insert(new_sid, s);
                self.send(rpc_result(id, result));
            }
            Err(e) => self.send(rpc_error(id, -32000, &e)),
        }
    }

    fn handle_set_mode(&mut self, id: &Value, params: &Value) {
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mode = params.get("modeId").and_then(Value::as_str).unwrap_or("");
        let level = match validate_thinking(mode) {
            Ok(l) => l,
            Err(e) => {
                self.send(rpc_error(id, -32602, &e));
                return;
            }
        };
        let Some(mut s) = self.sessions.remove(sid) else {
            self.send(rpc_error(id, -32602, &format!("unknown session: {sid}")));
            return;
        };
        if !s.available_thinking.iter().any(|l| l == level) {
            let avail = s.available_thinking.join("|");
            self.sessions.insert(sid.to_string(), s);
            self.send(rpc_error(
                id,
                -32602,
                &format!(
                    "thinking level {level:?} not supported by this model; available: {avail}"
                ),
            ));
            return;
        }
        match s.pi.request(
            json!({ "type": "set_thinking_level", "level": level }),
            Duration::from_secs(10),
        ) {
            Ok(_) => {
                s.thinking = level.to_string();
                self.sessions.insert(sid.to_string(), s);
                self.notify_update(
                    sid,
                    json!({
                        "sessionUpdate": "current_mode_update",
                        "currentModeId": level
                    }),
                );
                self.send(rpc_result(id, json!({})));
            }
            Err(e) => {
                self.sessions.insert(sid.to_string(), s);
                self.send(rpc_error(id, -32000, &e));
            }
        }
    }

    fn handle_set_config(&mut self, id: &Value, params: &Value) {
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let config_id = params
            .get("configId")
            .or_else(|| params.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let value = params.get("value").and_then(Value::as_str).unwrap_or("");
        if config_id == "thought_level" {
            // Same validation as session/set_mode, configOptions reply.
            let level = match validate_thinking(value) {
                Ok(l) => l,
                Err(e) => {
                    self.send(rpc_error(id, -32602, &e));
                    return;
                }
            };
            let Some(mut s) = self.sessions.remove(sid) else {
                self.send(rpc_error(id, -32602, &format!("unknown session: {sid}")));
                return;
            };
            if !s.available_thinking.iter().any(|l| l == level) {
                let avail = s.available_thinking.join("|");
                self.sessions.insert(sid.to_string(), s);
                self.send(rpc_error(
                    id,
                    -32602,
                    &format!(
                        "thinking level {level:?} not supported by this model; available: {avail}"
                    ),
                ));
                return;
            }
            match s.pi.request(
                json!({ "type": "set_thinking_level", "level": level }),
                Duration::from_secs(10),
            ) {
                Ok(_) => {
                    s.thinking = level.to_string();
                    let result = json!({ "configOptions": self.config_options(&s) });
                    self.sessions.insert(sid.to_string(), s);
                    self.notify_update(
                        sid,
                        json!({
                            "sessionUpdate": "current_mode_update",
                            "currentModeId": level
                        }),
                    );
                    self.send(rpc_result(id, result));
                }
                Err(e) => {
                    self.sessions.insert(sid.to_string(), s);
                    self.send(rpc_error(id, -32000, &e));
                }
            }
            return;
        }
        if config_id != "model" {
            self.send(rpc_error(
                id,
                -32602,
                &format!("unknown config option: {config_id}"),
            ));
            return;
        }
        let Some(mut s) = self.sessions.remove(sid) else {
            self.send(rpc_error(id, -32602, &format!("unknown session: {sid}")));
            return;
        };
        // Validate against the catalogue first: bad model / missing key is
        // an explicit error, never a silent no-op.
        if !s.available_models.is_empty()
            && !s
                .available_models
                .iter()
                .any(|m| m["value"].as_str() == Some(value))
        {
            let known: String = s
                .available_models
                .iter()
                .filter_map(|m| m["value"].as_str())
                .collect::<Vec<_>>()
                .join(", ");
            self.sessions.insert(sid.to_string(), s);
            self.send(rpc_error(
                id,
                -32602,
                &format!(
                    "model {value:?} is not available (unknown model or missing API key); available: {known}"
                ),
            ));
            return;
        }
        let (provider, model_id) = match value.split_once('/') {
            Some((p, m)) => (p.to_string(), m.to_string()),
            None => (String::new(), value.to_string()),
        };
        let mut cmd = json!({ "type": "set_model", "modelId": model_id });
        if !provider.is_empty() {
            cmd["provider"] = json!(provider);
        }
        match s.pi.request(cmd, Duration::from_secs(15)) {
            Ok(data) => {
                s.model_value = value.to_string();
                if let Some(w) = data
                    .get("contextWindow")
                    .and_then(Value::as_u64)
                    .or_else(|| {
                        data.get("model")
                            .and_then(|m| m.get("contextWindow"))
                            .and_then(Value::as_u64)
                    })
                {
                    s.model_window = Some(w);
                } else if let Some(w) = s
                    .available_models
                    .iter()
                    .find(|m| m["value"].as_str() == Some(value))
                    .and_then(|m| m["contextWindow"].as_u64())
                {
                    s.model_window = Some(w);
                }
                let result = json!({ "configOptions": self.config_options(&s) });
                self.notify_update(
                    sid,
                    json!({
                        "sessionUpdate": "config_option_update",
                        "configOptions": self.config_options(&s)
                    }),
                );
                self.emit_usage(sid, &mut s);
                self.sessions.insert(sid.to_string(), s);
                self.send(rpc_result(id, result));
            }
            Err(e) => {
                self.sessions.insert(sid.to_string(), s);
                self.send(rpc_error(
                    id,
                    -32000,
                    &format!("set_model failed for {value:?} (bad model or missing API key?): {e}"),
                ));
            }
        }
    }
}

impl Agent {
    /// Ask the ACP client for permission; returns true only on an explicit
    /// allow selection. Cancel/error/timeout all deny (fail closed).
    fn request_permission(&mut self, session_id: &str, title: &str) -> bool {
        self.next_perm += 1;
        let req_id = format!("acp-perm-{}", self.next_perm);
        // Bundled extension encodes "tool: command-or-path" in the confirm
        // message; surface it structured so clients show the real target.
        let (tool, detail) = match title.split_once(": ") {
            Some((tool, detail)) if !tool.contains(' ') => (tool, detail),
            _ => ("tool", title),
        };
        let raw_input = if tool == "bash" {
            json!({ "command": detail })
        } else {
            json!({ "path": detail })
        };
        self.send(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "session/request_permission",
            "params": {
                "sessionId": session_id,
                "toolCall": {
                    "toolCallId": req_id,
                    "title": title,
                    "name": tool,
                    "kind": translate::tool_kind(tool),
                    "status": "pending",
                    "rawInput": raw_input
                },
                "options": [
                    { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                    { "optionId": "allow_always", "name": "Always allow", "kind": "allow_always" },
                    { "optionId": "reject_once", "name": "Reject", "kind": "reject_once" }
                ]
            }
        }));
        // Scan already-queued client messages first (without re-queueing
        // them in a loop), then block on the inbox.
        let mut queued: VecDeque<Value> = std::mem::take(&mut self.pending_client);
        let mut deferred: VecDeque<Value> = VecDeque::new();
        loop {
            let msg = match queued.pop_front() {
                Some(m) => Some(m),
                None => self.inbox.recv_timeout(Duration::from_secs(300)).ok(),
            };
            let Some(msg) = msg else {
                self.pending_client = queued;
                self.pending_client.extend(deferred);
                return false;
            };
            if msg.get("id").and_then(Value::as_str) == Some(req_id.as_str()) {
                let outcome = msg
                    .get("result")
                    .and_then(|r| r.get("outcome"))
                    .cloned()
                    .unwrap_or(Value::Null);
                self.pending_client = queued;
                self.pending_client.extend(deferred);
                if outcome.get("outcome").and_then(Value::as_str) != Some("selected") {
                    return false;
                }
                return outcome
                    .get("optionId")
                    .and_then(Value::as_str)
                    .map(|o| o.starts_with("allow"))
                    .unwrap_or(false);
            }
            if msg.get("method").and_then(Value::as_str) == Some("session/cancel") {
                self.pending_client = queued;
                self.pending_client.extend(deferred);
                return false;
            }
            deferred.push_back(msg);
        }
    }

    fn handle_prompt(&mut self, id: &Value, params: &Value) {
        let sid = params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let blocks = params
            .get("prompt")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let Some(mut s) = self.sessions.remove(&sid) else {
            self.send(rpc_error(id, -32602, &format!("unknown session: {sid}")));
            return;
        };
        let (text, images) = translate::flatten_prompt(&blocks);
        if !text.is_empty() {
            s.history
                .push(translate::chunk_update("user_message_chunk", &text));
        }
        let mut cmd = json!({ "type": "prompt", "message": text });
        if !images.is_empty() {
            cmd["images"] = json!(images);
        }
        if let Err(e) = s.pi.request(cmd, Duration::from_secs(30)) {
            self.sessions.insert(sid.clone(), s);
            self.send(rpc_error(id, -32000, &format!("pi prompt failed: {e}")));
            return;
        }

        let mut coalescer = DeltaCoalescer::new(512);
        let mut cancelled = false;
        let mut failure: Option<String> = None;
        let mut pi_stop: Option<String> = None;
        // agent_end is one low-level run; agent_settled ends the turn.
        // Older pi without agent_settled: grace period after agent_end.
        let mut agent_end_at: Option<std::time::Instant> = None;
        'turn: loop {
            // Drain client messages without blocking: cancel cuts the turn.
            loop {
                match self.inbox.try_recv() {
                    Ok(msg) => {
                        if msg.get("method").and_then(Value::as_str) == Some("session/cancel")
                            && msg
                                .get("params")
                                .and_then(|p| p.get("sessionId"))
                                .and_then(Value::as_str)
                                == Some(sid.as_str())
                        {
                            cancelled = true;
                            let _ = s.pi.send(&json!({ "type": "abort" }));
                            let _ = s.pi.send(&json!({ "type": "clear_queue" }));
                        } else {
                            self.pending_client.push_back(msg);
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        failure = Some("ACP client disconnected mid-turn".into());
                        break 'turn;
                    }
                }
            }
            let event = match s.pi.recv_event(Duration::from_millis(50)) {
                Ok(e) => e,
                Err(_) => {
                    if let Some(at) = agent_end_at {
                        if at.elapsed() > Duration::from_millis(300) {
                            break;
                        }
                    }
                    // Idle tick: flush coalesced deltas so text streams.
                    if let Some((kind, text)) = coalescer.flush() {
                        let update = translate::chunk_update(kind, &text);
                        s.history.push(update.clone());
                        self.notify_update(&sid, update);
                    }
                    continue;
                }
            };
            let v = match event {
                PiEvent::Exited(why) => {
                    failure = Some(format!("pi exited before completing the turn: {why}"));
                    break;
                }
                PiEvent::Line(v) => v,
            };
            match v.get("type").and_then(Value::as_str).unwrap_or("") {
                "message_update" => {
                    let ame = v
                        .get("assistantMessageEvent")
                        .cloned()
                        .unwrap_or(Value::Null);
                    let (kind, delta) = match ame.get("type").and_then(Value::as_str) {
                        Some("text_delta") => (
                            "agent_message_chunk",
                            ame.get("delta").and_then(Value::as_str),
                        ),
                        Some("thinking_delta") => (
                            "agent_thought_chunk",
                            ame.get("delta").and_then(Value::as_str),
                        ),
                        _ => continue,
                    };
                    if let Some(delta) = delta {
                        if let Some((k, text)) = coalescer.push(kind, delta) {
                            let update = translate::chunk_update(k, &text);
                            s.history.push(update.clone());
                            self.notify_update(&sid, update);
                        }
                    }
                }
                "tool_execution_start" => {
                    if let Some((k, text)) = coalescer.flush() {
                        let update = translate::chunk_update(k, &text);
                        s.history.push(update.clone());
                        self.notify_update(&sid, update);
                    }
                    let tool = v.get("toolName").and_then(Value::as_str).unwrap_or("tool");
                    let args = v.get("args").cloned().unwrap_or(json!({}));
                    // Snapshot pre-write content so diff oldText is truthful
                    // (null only for a genuinely new file).
                    let snapshot = if tool == "write" {
                        args.get("path").and_then(Value::as_str).and_then(|path| {
                            let full = if path.starts_with('/') {
                                path.to_string()
                            } else {
                                format!("{}/{}", s.cwd.trim_end_matches('/'), path)
                            };
                            std::fs::read_to_string(full).ok()
                        })
                    } else {
                        None
                    };
                    let update = json!({
                        "sessionUpdate": "tool_call",
                        "toolCallId": v.get("toolCallId").cloned().unwrap_or(json!("")),
                        "title": translate::tool_title(tool, &args),
                        "kind": translate::tool_kind(tool),
                        "status": "in_progress",
                        "content": translate::tool_diff_content_with_old(tool, &args, snapshot.as_deref()),
                        "locations": translate::tool_locations(&args, &s.cwd),
                        "rawInput": args
                    });
                    s.history.push(update.clone());
                    self.notify_update(&sid, update);
                }
                "tool_execution_update" => {
                    let text = extract_result_text(v.get("partialResult"));
                    self.notify_update(
                        &sid,
                        json!({
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": v.get("toolCallId").cloned().unwrap_or(json!("")),
                            "status": "in_progress",
                            "content": if text.is_empty() { vec![] } else {
                                vec![json!({ "type": "content",
                                              "content": { "type": "text", "text": text } })]
                            }
                        }),
                    );
                }
                "tool_execution_end" => {
                    let is_error = v.get("isError").and_then(Value::as_bool).unwrap_or(false);
                    let text = extract_result_text(v.get("result"));
                    let update = json!({
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": v.get("toolCallId").cloned().unwrap_or(json!("")),
                        "status": if is_error { "failed" } else { "completed" },
                        "content": if text.is_empty() { vec![] } else {
                            vec![json!({ "type": "content",
                                          "content": { "type": "text", "text": text } })]
                        }
                    });
                    s.history.push(update.clone());
                    self.notify_update(&sid, update);
                }
                "extension_ui_request" => {
                    if let Some((k, text)) = coalescer.flush() {
                        let update = translate::chunk_update(k, &text);
                        s.history.push(update.clone());
                        self.notify_update(&sid, update);
                    }
                    let ui_id = v.get("id").cloned().unwrap_or(Value::Null);
                    if v.get("method").and_then(Value::as_str) == Some("confirm") {
                        let title = v
                            .get("message")
                            .or_else(|| v.get("title"))
                            .and_then(Value::as_str)
                            .unwrap_or("tool call")
                            .to_string();
                        let allowed = self.request_permission(&sid, &title);
                        let _ = s.pi.send(&json!({
                            "type": "extension_ui_response",
                            "id": ui_id,
                            "confirmed": allowed
                        }));
                    } else if matches!(
                        v.get("method").and_then(Value::as_str),
                        Some("select" | "input" | "editor")
                    ) {
                        // Unsupported dialog: dismiss, never hang pi.
                        // Fire-and-forget methods (notify/setStatus/...) get
                        // no response at all.
                        let _ = s.pi.send(&json!({
                            "type": "extension_ui_response",
                            "id": ui_id,
                            "cancelled": true
                        }));
                    }
                }
                "message_end" | "turn_end" => {
                    if let Some(msg) = v.get("message") {
                        if let Some(sr) = msg.get("stopReason").and_then(Value::as_str) {
                            pi_stop = Some(sr.to_string());
                        }
                        if let Some(u) = translate::usage_from_value(msg) {
                            s.last_used = u.used;
                            if u.cost > 0.0 {
                                s.last_cost = u.cost;
                            }
                        }
                    }
                }
                "agent_end" => {
                    if v.get("willRetry").and_then(Value::as_bool) != Some(true) {
                        agent_end_at = Some(std::time::Instant::now());
                    }
                }
                "agent_settled" => break,
                _ => {}
            }
        }
        if let Some((k, text)) = coalescer.flush() {
            let update = translate::chunk_update(k, &text);
            s.history.push(update.clone());
            self.notify_update(&sid, update);
        }
        if let Some(why) = failure {
            let alive = s.pi.is_alive();
            if alive {
                self.sessions.insert(sid.clone(), s);
            }
            // Loud failure: a dead pi is an error, never a fake end_turn.
            self.send(rpc_error(id, -32000, &why));
            return;
        }
        self.emit_usage(&sid, &mut s);
        self.sessions.insert(sid.clone(), s);
        let stop_reason = if cancelled || pi_stop.as_deref() == Some("aborted") {
            "cancelled"
        } else if pi_stop.as_deref() == Some("length") {
            "max_tokens"
        } else {
            "end_turn"
        };
        self.send(rpc_result(id, json!({ "stopReason": stop_reason })));
    }
}

fn extract_result_text(result: Option<&Value>) -> String {
    let Some(result) = result else {
        return String::new();
    };
    if let Some(t) = result.as_str() {
        return t.to_string();
    }
    if let Some(parts) = result.get("content").and_then(Value::as_array) {
        return parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("");
    }
    String::new()
}

fn main() {
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[pi-acp-rust] config error: {e}");
            std::process::exit(2);
        }
    };
    eprintln!("[pi-acp-rust] starting: {cfg}");

    let (out_tx, out_rx) = sync_channel::<Value>(CLIENT_OUT_CAP);
    let writer = std::thread::spawn(move || {
        let stdout = std::io::stdout();
        let mut lock = stdout.lock();
        while let Ok(v) = out_rx.recv() {
            let line = v.to_string();
            if lock.write_all(line.as_bytes()).is_err()
                || lock.write_all(b"\n").is_err()
                || lock.flush().is_err()
            {
                break;
            }
        }
    });

    let (in_tx, in_rx) = sync_channel::<Value>(CLIENT_IN_CAP);
    let reader_out = out_tx.clone();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut reader = BufReader::new(stdin.lock());
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<Value>(trimmed) {
                        Ok(v) => {
                            if in_tx.send(v).is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = reader_out.send(rpc_error(
                                &Value::Null,
                                -32700,
                                &format!("parse error: {e}"),
                            ));
                        }
                    }
                }
                Err(_) => break,
            }
        }
    });

    let mut agent = Agent {
        cfg,
        out: out_tx,
        inbox: in_rx,
        pending_client: VecDeque::new(),
        sessions: HashMap::new(),
        next_perm: 0,
        next_session: 0,
    };
    agent.run();
    drop(agent);
    let _ = writer.join();
}

#[cfg(test)]
mod private_temp_tests {
    use super::*;

    #[test]
    fn session_dir_and_files_are_private_and_unique() {
        let a = create_private_session_dir(9001).unwrap();
        let b = create_private_session_dir(9001).unwrap();
        assert_ne!(a, b, "each session dir must be uniquely owned");
        // Synthetic fixture only: never a real credential or env value.
        let f = a.join("mcp.json");
        write_private_file(&f, "{\"mcpServers\":[{\"name\":\"synthetic-fixture\"}]}").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = std::fs::metadata(&a).unwrap().permissions().mode() & 0o777;
            let file_mode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
            assert_eq!(dir_mode, 0o700, "session dir must be 0700");
            assert_eq!(file_mode, 0o600, "mcp config must be 0600");
        }
        // create_new: a pre-planted file is never silently overwritten.
        assert!(write_private_file(&f, "synthetic-fixture").is_err());
        std::fs::remove_dir_all(&a).unwrap();
        std::fs::remove_dir_all(&b).unwrap();
        assert!(!a.exists() && !b.exists(), "cleanup removes session dirs");
    }
}
