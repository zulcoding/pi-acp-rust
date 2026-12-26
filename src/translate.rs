//! Pure pi-event -> ACP-update translation helpers (unit-tested, no I/O).

use serde_json::{json, Value};

/// Coalesces bursts of streaming deltas into fewer ACP frames.
/// Flush when the buffer reaches `max_bytes` or the stream kind changes.
#[derive(Debug, Default)]
pub struct DeltaCoalescer {
    kind: Option<&'static str>, // "agent_message_chunk" | "agent_thought_chunk"
    buf: String,
    pub max_bytes: usize,
}

impl DeltaCoalescer {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            kind: None,
            buf: String::new(),
            max_bytes,
        }
    }

    /// Push a delta; returns a flushed (kind, text) when one is ready.
    pub fn push(&mut self, kind: &'static str, delta: &str) -> Option<(&'static str, String)> {
        let mut flushed = None;
        if self.kind.is_some() && self.kind != Some(kind) {
            flushed = self.flush();
        }
        self.kind = Some(kind);
        self.buf.push_str(delta);
        if flushed.is_none() && self.buf.len() >= self.max_bytes {
            flushed = self.flush();
        }
        flushed
    }

    pub fn flush(&mut self) -> Option<(&'static str, String)> {
        let kind = self.kind.take()?;
        if self.buf.is_empty() {
            return None;
        }
        Some((kind, std::mem::take(&mut self.buf)))
    }
}

pub fn chunk_update(kind: &str, text: &str) -> Value {
    json!({
        "sessionUpdate": kind,
        "content": { "type": "text", "text": text }
    })
}

/// ACP tool kind from a pi tool name.
pub fn tool_kind(tool: &str) -> &'static str {
    match tool {
        "read" | "ls" | "glob" | "find" => "read",
        "grep" | "search" => "search",
        "write" | "edit" => "edit",
        "bash" | "shell" | "exec" => "execute",
        "fetch" | "web_search" | "web_fetch" => "fetch",
        _ => "other",
    }
}

/// Structured diff content for write/edit tool calls, when args carry it.
/// pi write args: {path, content}; edit args: {path, oldText/newText} or
/// {path, edits:[{oldText,newText}]} (tolerate both spellings).
#[cfg(test)]
pub fn tool_diff_content(tool: &str, args: &Value) -> Vec<Value> {
    tool_diff_content_with_old(tool, args, None)
}

/// `snapshot_old`: file content captured before a write (None = new file,
/// so oldText:null is truthful only then).
pub fn tool_diff_content_with_old(
    tool: &str,
    args: &Value,
    snapshot_old: Option<&str>,
) -> Vec<Value> {
    let path = args.get("path").and_then(Value::as_str).unwrap_or("");
    if path.is_empty() {
        return Vec::new();
    }
    match tool {
        "write" => match args.get("content").and_then(Value::as_str) {
            Some(content) => vec![json!({
                "type": "diff", "path": path,
                "oldText": snapshot_old, "newText": content
            })],
            None => Vec::new(),
        },
        "edit" => {
            let mut out = Vec::new();
            let mut one = |old: Option<&str>, new: Option<&str>| {
                if let (Some(old), Some(new)) = (old, new) {
                    out.push(json!({
                        "type": "diff", "path": path, "oldText": old, "newText": new
                    }));
                }
            };
            one(
                args.get("oldText")
                    .or_else(|| args.get("old_text"))
                    .and_then(Value::as_str),
                args.get("newText")
                    .or_else(|| args.get("new_text"))
                    .and_then(Value::as_str),
            );
            if let Some(edits) = args.get("edits").and_then(Value::as_array) {
                for e in edits {
                    one(
                        e.get("oldText")
                            .or_else(|| e.get("old_text"))
                            .and_then(Value::as_str),
                        e.get("newText")
                            .or_else(|| e.get("new_text"))
                            .and_then(Value::as_str),
                    );
                }
            }
            out
        }
        _ => Vec::new(),
    }
}

/// Human title for a tool call, carrying the command/path it will touch.
pub fn tool_title(tool: &str, args: &Value) -> String {
    for key in ["command", "path", "file_path", "pattern", "query", "url"] {
        if let Some(v) = args.get(key).and_then(Value::as_str) {
            if !v.is_empty() {
                let short: String = v.chars().take(120).collect();
                return format!("{tool}: {short}");
            }
        }
    }
    tool.to_string()
}

pub fn tool_locations(args: &Value, cwd: &str) -> Vec<Value> {
    match args.get("path").and_then(Value::as_str) {
        Some(p) if !p.is_empty() => {
            let abs = if p.starts_with('/') {
                p.to_string()
            } else {
                format!("{}/{}", cwd.trim_end_matches('/'), p)
            };
            vec![json!({ "path": abs })]
        }
        _ => Vec::new(),
    }
}

/// Token usage pulled from a pi assistant message / stats object.
/// pi usage shape (tolerated variants): {input, output, cacheRead,
/// cacheWrite, totalTokens, cost:{total}|cost:number}
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Usage {
    pub used: u64,
    pub cost: f64,
}

pub fn usage_from_value(v: &Value) -> Option<Usage> {
    let u = v.get("usage").unwrap_or(v);
    let get = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
    // Context occupancy estimate: prompt-side tokens (+ output, which joins
    // the next request). Never a cumulative session total.
    let summed = get("input") + get("output") + get("cacheRead") + get("cacheWrite");
    let used = if summed > 0 {
        summed
    } else {
        get("totalTokens")
    };
    if used == 0 {
        return None;
    }
    let cost = match u.get("cost") {
        Some(Value::Number(n)) => n.as_f64().unwrap_or(0.0),
        Some(c) => c.get("total").and_then(Value::as_f64).unwrap_or(0.0),
        None => 0.0,
    };
    Some(Usage { used, cost })
}

/// ACP usage_update: context occupancy. `size` is min(model window, cap)
/// when the window is known, else the cap. This is the differentiator:
/// clients can enforce a context cap from it.
pub fn usage_update(used: u64, model_window: Option<u64>, cap: u64, cost: f64) -> Value {
    let size = match model_window {
        Some(w) if w > 0 => w.min(cap),
        _ => cap,
    };
    let mut update = json!({
        "sessionUpdate": "usage_update",
        "used": used,
        "size": size,
    });
    if cost > 0.0 {
        update["cost"] = json!({ "amount": cost, "currency": "USD" });
    }
    update
}

/// Flatten ACP prompt content blocks to pi prompt text + image blocks.
/// Returns (text, images) where images are pi RPC image objects.
pub fn flatten_prompt(blocks: &[Value]) -> (String, Vec<Value>) {
    let mut text = String::new();
    let mut images = Vec::new();
    for b in blocks {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(t);
                }
            }
            Some("resource_link") => {
                if let Some(uri) = b.get("uri").and_then(Value::as_str) {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(uri);
                }
            }
            Some("resource") => {
                if let Some(t) = b
                    .get("resource")
                    .and_then(|r| r.get("text"))
                    .and_then(Value::as_str)
                {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(t);
                }
            }
            Some("image") => {
                if let (Some(data), Some(mime)) = (
                    b.get("data").and_then(Value::as_str),
                    b.get("mimeType").and_then(Value::as_str),
                ) {
                    images.push(json!({ "type": "image", "data": data, "mimeType": mime }));
                }
            }
            _ => {}
        }
    }
    (text, images)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalescer_merges_burst_and_flushes_on_kind_change() {
        let mut c = DeltaCoalescer::new(1024);
        assert!(c.push("agent_message_chunk", "hel").is_none());
        assert!(c.push("agent_message_chunk", "lo").is_none());
        let f = c.push("agent_thought_chunk", "hmm").unwrap();
        assert_eq!(f, ("agent_message_chunk", "hello".to_string()));
        assert_eq!(
            c.flush().unwrap(),
            ("agent_thought_chunk", "hmm".to_string())
        );
        assert!(c.flush().is_none());
    }

    #[test]
    fn coalescer_flushes_at_max_bytes() {
        let mut c = DeltaCoalescer::new(4);
        assert!(c.push("agent_message_chunk", "ab").is_none());
        assert_eq!(
            c.push("agent_message_chunk", "cd").unwrap().1,
            "abcd".to_string()
        );
    }

    #[test]
    fn write_and_edit_diffs_are_structured() {
        let w = tool_diff_content("write", &json!({"path": "/a.rs", "content": "x"}));
        assert_eq!(w[0]["type"], "diff");
        assert_eq!(w[0]["newText"], "x");
        let e = tool_diff_content(
            "edit",
            &json!({"path": "/a.rs", "edits": [{"oldText": "a", "newText": "b"}]}),
        );
        assert_eq!(e[0]["oldText"], "a");
        assert!(tool_diff_content("bash", &json!({"command": "ls"})).is_empty());
    }

    #[test]
    fn usage_prefers_total_and_caps_size() {
        let u = usage_from_value(&json!({"usage": {
            "input": 10, "output": 5, "cacheRead": 100, "totalTokens": 115,
            "cost": {"total": 0.25}
        }}))
        .unwrap();
        assert_eq!(u.used, 115);
        assert_eq!(u.cost, 0.25);
        let upd = usage_update(115, Some(1_000_000), 272_000, 0.25);
        assert_eq!(upd["sessionUpdate"], "usage_update");
        assert_eq!(upd["size"], 272_000);
        assert_eq!(usage_update(1, None, 272_000, 0.0)["size"], 272_000);
        assert_eq!(
            usage_update(1, Some(128_000), 272_000, 0.0)["size"],
            128_000
        );
    }

    #[test]
    fn prompt_flatten_text_link_image() {
        let (text, images) = flatten_prompt(&[
            json!({"type": "text", "text": "hi"}),
            json!({"type": "resource_link", "uri": "file:///a.rs"}),
            json!({"type": "image", "data": "AA==", "mimeType": "image/png"}),
        ]);
        assert_eq!(text, "hi\nfile:///a.rs");
        assert_eq!(images.len(), 1);
    }

    #[test]
    fn tool_title_carries_command() {
        assert_eq!(
            tool_title("bash", &json!({"command": "rm -rf /tmp/x"})),
            "bash: rm -rf /tmp/x"
        );
    }
}
