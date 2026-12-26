//! Supervised `pi --mode rpc` child: bounded pipes, kill-on-drop,
//! loud failure when pi exits mid-turn.

use serde_json::Value;
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::time::Duration;

pub const PI_IN_CAP: usize = 64;
pub const PI_OUT_CAP: usize = 256;

#[derive(Debug)]
pub enum PiEvent {
    Line(Value),
    /// pi stdout closed / process exited. Carries a human reason.
    Exited(String),
}

pub struct PiChild {
    child: Child,
    stdin_tx: SyncSender<String>,
    events: Receiver<PiEvent>,
    pending: VecDeque<Value>,
    next_id: u64,
}

impl PiChild {
    pub fn spawn(
        pi_bin: &str,
        args: &[String],
        cwd: &str,
        envs: &[(String, String)],
    ) -> Result<Self, String> {
        let mut cmd = Command::new(pi_bin);
        cmd.args(args)
            .current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {pi_bin:?} --mode rpc: {e}"))?;
        let mut stdin = child.stdin.take().expect("stdin piped");
        let stdout = child.stdout.take().expect("stdout piped");
        let stderr = child.stderr.take().expect("stderr piped");

        let (stdin_tx, stdin_rx) = sync_channel::<String>(PI_IN_CAP);
        std::thread::spawn(move || {
            while let Ok(line) = stdin_rx.recv() {
                if stdin.write_all(line.as_bytes()).is_err()
                    || stdin.write_all(b"\n").is_err()
                    || stdin.flush().is_err()
                {
                    break;
                }
            }
        });

        let (ev_tx, events) = sync_channel::<PiEvent>(PI_OUT_CAP);
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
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
                        // Strict JSONL: LF is the only delimiter; serde_json
                        // handles U+2028/U+2029 inside strings correctly.
                        match serde_json::from_str::<Value>(trimmed) {
                            Ok(v) => {
                                if ev_tx.send(PiEvent::Line(v)).is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                eprintln!("[pi-acp-rust] non-JSON line from pi: {e}");
                            }
                        }
                    }
                    Err(e) => {
                        let _ = ev_tx.send(PiEvent::Exited(format!("pi stdout read error: {e}")));
                        return;
                    }
                }
            }
            let _ = ev_tx.send(PiEvent::Exited("pi exited (stdout closed)".into()));
        });

        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines() {
                match line {
                    Ok(l) => eprintln!("[pi] {l}"),
                    Err(_) => break,
                }
            }
        });

        Ok(Self {
            child,
            stdin_tx,
            events,
            pending: VecDeque::new(),
            next_id: 0,
        })
    }

    pub fn send(&self, value: &Value) -> Result<(), String> {
        let line = serde_json::to_string(value).map_err(|e| e.to_string())?;
        self.stdin_tx
            .send(line)
            .map_err(|_| "pi stdin closed (pi exited?)".to_string())
    }

    /// Send a command with an id; wait for its `response`, buffering any
    /// interleaved events for the prompt loop. Err is loud and explicit.
    pub fn request(&mut self, mut cmd: Value, timeout: Duration) -> Result<Value, String> {
        self.next_id += 1;
        let id = format!("req-{}", self.next_id);
        cmd["id"] = Value::String(id.clone());
        self.send(&cmd)?;
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!("pi command {:?} timed out", cmd["type"]));
            }
            // Read fresh events only: `pending` holds earlier buffered
            // events for the prompt loop. Re-reading them here would pop
            // and re-push the same unsolicited event until the timeout.
            // Newly buffered events append after `pending`, preserving
            // arrival order for the prompt loop.
            match self.events.recv_timeout(remaining) {
                Ok(PiEvent::Line(v)) => {
                    if v.get("type").and_then(Value::as_str) == Some("response")
                        && v.get("id").and_then(Value::as_str) == Some(id.as_str())
                    {
                        if v.get("success").and_then(Value::as_bool) == Some(false) {
                            let err = v
                                .get("error")
                                .and_then(Value::as_str)
                                .unwrap_or("pi command failed");
                            return Err(err.to_string());
                        }
                        return Ok(v.get("data").cloned().unwrap_or(Value::Null));
                    }
                    self.pending.push_back(v);
                }
                Ok(PiEvent::Exited(why)) => return Err(why),
                Err(_) => return Err(format!("pi command {:?} timed out", cmd["type"])),
            }
        }
    }

    pub fn recv_event(&mut self, timeout: Duration) -> Result<PiEvent, RecvTimeoutError> {
        if let Some(v) = self.pending.pop_front() {
            return Ok(PiEvent::Line(v));
        }
        self.events.recv_timeout(timeout)
    }

    /// Kill and reap the child now (idempotent; Drop does the same).
    pub fn shutdown(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

impl Drop for PiChild {
    fn drop(&mut self) {
        // kill_on_drop: never leave an orphan pi behind.
        self.shutdown();
    }
}
