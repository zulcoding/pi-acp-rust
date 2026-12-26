# pi RPC → ACP v1 protocol audit (for a Rust adapter driving `pi --mode rpc`)

Date: 2026-12-26 (Asia/Jakarta). Research only, public web. No code copied from
pi-acpinator or any adapter; only protocol shapes/patterns, paraphrased.
pi-acpinator is MIT-licensed (README/repo metadata) — if its code is ever
reused, keep its copyright/license notice; this audit does not reuse it.

## 0. Version-drift warning (read first)

Both protocols are moving. Sources found span pi 0.83.0 (pi-acpinator's
verified version, ACP wire v1 via `agent-client-protocol` crate 2.0), pi
0.84/0.99/1.x docs, and ACP v1 pages updated Dec 2026 plus an ACP v2 preview
that removes `modes`/`session/set_mode` and makes `usage_update` fields
patch-style. **Pin a pi version and an ACP schema version, probe at runtime,
and make every Rust struct tolerant**: `#[serde(default)]`, ignore unknown
fields, ignore unknown event/`sessionUpdate` variants instead of failing.
Newer pi adds e.g. `agent_settled`, `clear_queue`, `get_entries`/`get_tree`,
delta-only `message_update` with a top-level `usage`; older pi may send a
cumulative `message`/`partial` in `message_update` and may lack
`contextUsage` in `get_session_stats` (added in pi 0.63.0 per its changelog).

Primary sources are cited inline; full list in §7.

## 1. Transports / framing

| Side | Framing |
|---|---|
| ACP client ↔ adapter | JSON-RPC 2.0, newline-delimited JSON over stdio. Requests have `id`, notifications don't. Adapter stdout must carry **only** ACP frames; log to stderr. |
| Adapter ↔ pi | `pi --mode rpc [options]`, strict JSONL on stdin/stdout, **LF (`\n`) only** as delimiter, strip optional trailing `\r`. Do not use a generic line reader that also splits on U+2028/U+2029 (valid inside JSON strings) — in Rust, split the byte stream on `b'\n'` yourself. No handshake; pi accepts commands immediately. `@file` prompt args are rejected in RPC mode. |

pi spawn options relevant to an adapter: `--provider`, `--model`
(`provider/id`, optional `:<thinking>` suffix), `--name/-n`, `--no-session`,
`--session-dir <path>`, `--session <path|id>`, `--session-id <id>`
(open exact project session or create), `-c/--continue`. The session's cwd
is the pi process's working directory — spawn pi with `current_dir = ACP cwd`.
Pattern used by existing adapters: **one persistent pi subprocess per ACP
session**, supervised, killed on session close/drop; bounded channels both
ways so a slow peer backpressures instead of buffering unboundedly.

## 2. pi RPC commands (adapter → pi stdin)

Every command is one JSON object `{"type": "<cmd>", ...}` with an optional
string `id` for correlation. The matching reply on stdout is
`{"id": <same, if given>, "type": "response", "command": "<cmd>",
"success": bool, "data": {...}?, "error": "..."?}`.
Parse failures reply `command: "parse", success: false`. Events (§3) are
interleaved on the same stdout; demultiplex by `type == "response"` + `id`,
`type == "extension_ui_request"`, else event.

### Prompting / control

| Command | Fields | Response `data` / semantics |
|---|---|---|
| `prompt` | `message: string`, `images?: [{type:"image", data: base64, mimeType}]`, `streamingBehavior?: "steer"\|"followUp"` | No data. `success:true` = accepted/queued/handled only; later failures arrive as events, never a second response. If already streaming and no `streamingBehavior`, error. Extension commands (`/foo`) run immediately even mid-stream; `/skill:name` and prompt templates expand before queueing. |
| `steer` | `message`, `images?` | Queued; delivered after current assistant turn's tool calls, before next LLM call. Extension commands not allowed. |
| `follow_up` | `message`, `images?` | Queued; delivered only when agent would stop. |
| `abort` | — | Aborts current operation. |
| `clear_queue` | — | (Newer pi) clears queued steer/follow-up, returns removed `{steering, followUp}` arrays. Probe/tolerate absence. |
| `new_session` | `parentSession?: path` | `{cancelled: bool}` (extension may veto). |

### State / model / thinking

| Command | Fields | Response `data` |
|---|---|---|
| `get_state` | — | `{model: Model\|null, thinkingLevel, isStreaming, isCompacting, steeringMode, followUpMode, sessionFile, sessionId, sessionName?, autoCompactionEnabled, messageCount, pendingMessageCount}` |
| `get_messages` | — | `{messages: AgentMessage[]}` — current-branch conversation (replay source). |
| `get_entries` | `since?: entryId` | `{entries: [{type,id,parentId,timestamp,message?}], leafId}` append-order tree incl. pre-compaction/abandoned branches; entry id = durable cursor; unknown `since` → `success:false`. (Newer pi.) |
| `get_tree` | — | `{tree: [{entry, children, label?, labelTimestamp?}], leafId}` |
| `get_last_assistant_text` | — | `{text: string\|null}` |
| `set_model` | `provider: string, modelId: string` | Full `Model` object. Error e.g. `Model not found: …` with `success:false`. |
| `cycle_model` | — | `{model, thinkingLevel, isScoped}` or `null` data if one model. |
| `get_available_models` | — | `{models: Model[]}` (configured models only). |
| `set_thinking_level` | `level: "off"\|"minimal"\|"low"\|"medium"\|"high"\|"xhigh"\|"max"` | No data. `xhigh`/`max` only when the model supports them. |
| `cycle_thinking_level` | — | `{level}` or `null` if unsupported. |
| `get_available_thinking_levels` | — | `{levels: [...]}`; `["off"]` for non-reasoning models. |
| `set_steering_mode` / `set_follow_up_mode` | `mode: "all"\|"one-at-a-time"` | — |
| `get_commands` | — | `{commands: [{name, description?, source: "extension"\|"prompt"\|"skill", location?, path?}]}`; invoke via `prompt` with `/name`. Built-in TUI commands excluded. |

`Model` object (from `get_state`/`set_model`/`get_available_models`):
`{id, name, api, provider, baseUrl, reasoning: bool, input: ["text","image"?],
contextWindow: number, maxTokens: number, cost: {input, output, cacheRead,
cacheWrite}}` — cost rates are per million tokens. Tolerate extra fields
(e.g. `thinkingLevelMap`, `compat`).

### Session / compaction / misc

| Command | Fields | Response `data` |
|---|---|---|
| `get_session_stats` | — | See §4 — the usage source. |
| `switch_session` | `sessionPath: string` | `{cancelled: bool}`. Loads a different session file into the same process (alternative to respawning with `--session`). |
| `fork` | `entryId` | `{text, cancelled}` |
| `clone` | — | `{cancelled}` |
| `get_fork_messages` | — | `{messages: [{entryId, text}]}` |
| `set_session_name` | `name` | — |
| `compact` | `customInstructions?` | `{summary, firstKeptEntryId, tokensBefore, estimatedTokensAfter, usage?, details}` |
| `set_auto_compaction` / `set_auto_retry` | `enabled: bool` | — |
| `abort_retry` | — | — |
| `bash` | `command: string` (+ `id` to tag stream) | `{output, exitCode, cancelled, truncated, fullOutputPath?}`; streams `bash_execution_update {id, delta}`; result enters LLM context on next prompt. |
| `abort_bash` | — | — |
| `export_html` | `outputPath?` | `{path}` |

## 3. pi RPC events (pi stdout → adapter)

Events generally have no `id` (exception: `bash_execution_update` carries the
originating `bash` command's `id`). Discriminator is `type`:

| Event | Fields | Adapter use |
|---|---|---|
| `agent_start` | — | Turn began. |
| `agent_end` | `messages: [...]`, `willRetry: bool` | One **low-level** run ended; retry/compaction/queued continuation may follow. **Do not** end the ACP prompt here. |
| `agent_settled` | — | Full session-level run settled; no auto-retry/compaction-retry/queued follow-up remains. **This** (or pi exit / abort completion on older pi without it) ends the ACP `session/prompt`. |
| `turn_start` / `turn_end` | `turn_end: {message, toolResults: [...]}` | One assistant response + its tool results. |
| `message_start` / `message_end` | `message: AgentMessage` | `message_end.message` is authoritative/final. |
| `message_update` | `assistantMessageEvent: {...}`, plus (newer pi) top-level `usage` | Streaming deltas, see below. Delta-only in current pi: no cumulative `message`, no `assistantMessageEvent.partial`. |
| `tool_execution_start` | `toolCallId, toolName, args: {...}` | → ACP `tool_call` (in_progress) / permission correlation. |
| `tool_execution_update` | `toolCallId, toolName, args, partialResult: {content: [...], details}` | `partialResult` is **cumulative** — replace display, don't append. → ACP `tool_call_update`. |
| `tool_execution_end` | `toolCallId, toolName, result: {content: [...], details}, isError: bool` | → ACP `tool_call_update` completed/failed. |
| `queue_update` | `steering: string[], followUp: string[]` | Optional UI state. |
| `compaction_start` / `compaction_end` | `reason: "manual"\|"threshold"\|"overflow"`; end: `result: {...}\|null, aborted, willRetry, errorMessage?` | After end, context usage may be temporarily unknown (§4). |
| `auto_retry_start` / `auto_retry_end` | `attempt, maxAttempts, delayMs, errorMessage` / `success, attempt, finalError?` | Keep ACP turn open across retries. |
| `summarization_retry_*` | `attempt/maxAttempts/delayMs/errorMessage`, `source: "compaction"\|"branchSummary"` | Informational. |
| `bash_execution_update` | `id, delta: string` | Only for direct RPC `bash`, not LLM bash tool. |
| `extension_error` | `extensionPath, event, error` | Surface/log; don't fail turn blindly. |
| `extension_ui_request` | `id, method, ...` | Sub-protocol, §3.2. |

### 3.1 `message_update.assistantMessageEvent` delta types

| `type` | Extra fields |
|---|---|
| `start` | — (provider stream started; may be folded into `message_start`) |
| `text_start` / `thinking_start` / `toolcall_start` | `contentIndex`; toolcall also `id`, `toolName` (newer docs) |
| `text_delta` / `thinking_delta` | `contentIndex, delta: string` → ACP `agent_message_chunk` / `agent_thought_chunk` |
| `toolcall_delta` | `contentIndex, delta: string` (serialized-args fragment; buffer it) |
| `text_end` / `thinking_end` | `contentIndex, content: string` (authoritative full block) |
| `toolcall_end` | `contentIndex, toolCall: {id, name, arguments}` (completed call) |
| `done` / `error` | terminal provider event in some versions (`reason`: stop/length/toolUse, or aborted/error); often folded into `message_end` — tolerate both |

Assemble live text by appending `delta`s per `contentIndex`; reconcile with
`text_end.content` / `message_end`. Coalescing delta bursts before emitting
ACP frames is a proven pattern (pi-acpinator reports ~30× fewer frames) —
but flush on block end, tool events, and turn end.

Message shapes (`get_messages`, `message_end`, replay):
- User: `{role:"user", content: string | blocks, timestamp, attachments?}`
- Assistant: `{role:"assistant", content: [{type:"text",text} |
  {type:"thinking",thinking} | {type:"toolCall",id,name,arguments}],
  api, provider, model, usage: {...}, stopReason:
  "stop"|"length"|"toolUse"|"error"|"aborted", timestamp, errorMessage?}`
- Tool result: `{role:"toolResult", toolCallId, toolName,
  content: [{type:"text",text}|image...], usage?, isError, timestamp}`
- Bash execution: `{role:"bashExecution", command, output, exitCode,
  cancelled, truncated, fullOutputPath, timestamp}`

### 3.2 Extension UI sub-protocol (the permission-gate hook)

Dialog methods emit `extension_ui_request` on stdout and **block pi** until
the adapter writes `extension_ui_response` with the matching `id` on stdin.
Fire-and-forget methods expect no response. A `timeout` (ms) field means pi
auto-resolves with a default (`undefined`/`false`) — adapter need not track it,
but must not answer late/double.

| `method` | Request fields | Response (stdin) |
|---|---|---|
| `select` | `title, options: string[], timeout?` | `{type:"extension_ui_response", id, value: string}` or `{..., cancelled:true}` |
| `confirm` | `title, message, timeout?` | `{..., confirmed: bool}` or `{..., cancelled:true}` (cancel ⇒ extension sees `false`) |
| `input` | `title, placeholder?, timeout?` | `{..., value}` / cancelled |
| `editor` | `title, prefill?` | `{..., value}` / cancelled |
| `notify` | `message, notifyType?: "info"\|"warning"\|"error"` | none |
| `setStatus` | `statusKey, statusText?` (absent clears) | none |
| `setWidget` | `widgetKey, widgetLines?, widgetPlacement?` | none |
| `setTitle` | `title` | none |
| `set_editor_text` | `text` | none |

Degraded in RPC: `custom()`→undefined, footer/header/working-message setters
are no-ops, `getEditorText()`→`""`, themes unavailable. `ctx.hasUI` is true,
`ctx.mode === "rpc"`.

**Key architectural fact:** pi RPC has no native tool-permission request.
A real ACP `session/request_permission` gate therefore needs a small bundled
pi extension that hooks tool execution (e.g. `tool_call` event) and calls
`ctx.ui.confirm(...)`; the adapter translates that `extension_ui_request`
into ACP `session/request_permission` and writes back
`confirmed: true/false`. This is the pattern pi-acpinator documents
(scope knob `off|mutating|all`). Caveat: the confirm payload is only
`{title, message, timeout?}` — no structured `toolCallId`/args — so your own
extension should encode tool name + command/path (and ideally toolCallId) in
`title`/`message` in a parseable way, and the adapter must synthesize or
correlate the ACP `toolCall` object from that, since `tool_execution_start`
has not fired yet (the hook blocks before execution).

## 4. Context / token usage from pi → ACP `usage_update` (the critical bit)

### 4.1 Authoritative source: `get_session_stats`

```jsonc
// → pi stdin
{"id":"stats-1","type":"get_session_stats"}
// ← pi stdout
{"id":"stats-1","type":"response","command":"get_session_stats","success":true,
 "data":{
   "sessionFile":"/path/to/session.jsonl","sessionId":"abc123",
   "userMessages":5,"assistantMessages":5,"toolCalls":12,"toolResults":12,
   "totalMessages":22,
   "tokens":{"input":50000,"output":10000,"cacheRead":40000,"cacheWrite":5000,"total":105000},
   "cost":0.45,
   "contextUsage":{"tokens":60000,"contextWindow":200000,"percent":30}}}
```

Semantics that matter:

- `tokens`/`cost` are **cumulative session totals** (assistant messages +
  tool-reported usage + compaction/branch-summary generation). Never use
  `tokens.total` as ACP `used` — it includes output/cache across the whole
  session and can exceed the window.
- `contextUsage` is pi's actual current context-window estimate (the same
  one used for compaction triggering and its footer). This is the ACP
  `used`/`size` source: `used = contextUsage.tokens`,
  `size = contextUsage.contextWindow`.
- `contextUsage` is **omitted** when no model/context window is available
  (also absent on pi < 0.63). `contextUsage.tokens` and `.percent` are
  **`null` immediately after compaction** until a fresh post-compaction
  assistant response provides valid usage. In both cases: emit nothing and
  keep the client's previous value (svkozak/pi-acp documents exactly this
  keep-previous behavior) rather than sending `used:0`.
- `cost` is cumulative session cost; pi prices models in USD, so ACP
  `cost:{amount: data.cost, currency:"USD"}`. Existing adapters omit `cost`
  while it is zero (mirroring pi's footer).

### 4.2 Secondary / fallback sources

- `get_state.data.model.contextWindow` — window size only, no occupancy.
- Per-message usage: `AssistantMessage.usage = {input, output, cacheRead,
  cacheWrite, totalTokens?, cost:{input,output,cacheRead,cacheWrite,total}}`
  (`totalTokens` present in some shapes, absent in others — make it
  optional). Tool-result messages may carry the same optional `usage` for
  nested LLM work. Newer pi also puts a top-level `usage` on
  `message_update` (latest cumulative provider-reported usage; may stay zero
  until completion).
- Fallback estimate if `contextUsage` is unavailable (old pi): last
  assistant message `usage.input + cacheRead + cacheWrite` (+ optionally
  `output`, since it joins the next request's context) over
  `model.contextWindow`. This is an approximation other ACP agents use;
  prefer emitting nothing over a wrong meter. Label it approximate if used.

### 4.3 When to emit ACP `usage_update`

Pattern corroborated by pi-acp and the ACP usage RFD: after `session/new`,
after `session/load`/`session/resume`, after each prompt turn settles
(call `get_session_stats` on `agent_settled`, before/around resolving
`session/prompt` — notification must precede the prompt response if sent
during the turn; sending right after the response is also accepted as
session state), after a model switch (`size` changes), and after
compaction (subject to the null rule above). Don't poll on a timer;
`get_session_stats` is a cheap in-process query but each call is a pi
round-trip that must be correlated amid streaming events.

## 5. ACP v1 wire shapes (adapter side)

All frames: `{"jsonrpc":"2.0", ...}`. Client→agent requests carry `id`
(int or string — echo verbatim); agent→client requests
(`session/request_permission`) need adapter-chosen ids that cannot collide
with client ids (use a string prefix, e.g. `"acp-perm-1"`);
`session/update` and `session/cancel` are notifications (no `id`).
Baseline methods: `initialize`, `session/new`, `session/prompt`,
`session/cancel`, plus sending `session/update`. Everything else is
capability-gated; omitted capability = unsupported.

### 5.1 `initialize`

```jsonc
// ← client
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{
  "protocolVersion":1,
  "clientCapabilities":{"fs":{"readTextFile":true,"writeTextFile":true},
                        "terminal":true /*, "session":{...} */},
  "clientInfo":{"name":"zed","title":"Zed","version":"x.y.z"}}}
// → adapter result
{"protocolVersion":1,
 "agentCapabilities":{
   "loadSession":true,
   "promptCapabilities":{"image":true,"audio":false,"embeddedContext":false},
   "mcpCapabilities":{"http":false,"sse":false}
   /* "sessionCapabilities":{"resume":{}, "close":{}, "list":{}, "options":{}} — only if implemented */},
 "agentInfo":{"name":"pi-acp-rust","title":"pi","version":"0.1.0"},
 "authMethods":[]}
```

Notes: `protocolVersion` is an integer; answer `1` if supported, else your
latest and the client disconnects if it can't speak it. Text and
`resource_link` prompt blocks are always accepted; `image`/`audio`/
embedded `resource` only if advertised. All agents must accept stdio MCP
servers in session setup; HTTP/SSE only if `mcpCapabilities` says so.
`authMethods: []` is correct when pi provider keys are configured outside
the adapter (pi-acpinator pattern); don't invent an auth flow.

### 5.2 `session/new` (+ modes/configOptions)

```jsonc
// ← params
{"cwd":"/abs/project","mcpServers":[
  {"name":"fs","command":"/abs/server","args":[],"env":[{"name":"K","value":"V"}]}
  /* http: {"type":"http","name":..,"url":..,"headers":[{"name":..,"value":..}]} */]}
// → result
{"sessionId":"<adapter-session-id>",
 "modes":{"currentModeId":"medium",
          "availableModes":[{"id":"off","name":"Thinking: off"},
                            {"id":"medium","name":"Thinking: medium","description":"..."}]},
 "configOptions":[
   {"id":"model","name":"Model","category":"model","type":"select",
    "currentValue":"anthropic/claude-sonnet-4-20250514",
    "options":[{"value":"anthropic/claude-sonnet-4-20250514","name":"Claude Sonnet 4"}]},
   {"id":"thought_level","name":"Thinking","category":"thought_level","type":"select",
    "currentValue":"medium",
    "options":[{"value":"off","name":"off"},{"value":"medium","name":"medium"}]}]}
```

- `cwd` must be absolute and used regardless of adapter spawn dir; spawn pi
  there. `mcpServers` may be `[]`; forwarding to pi needs a mechanism
  (pi-acpinator writes a per-session `--mcp-config` file — verify flag
  exists on pinned pi; otherwise accept-and-ignore only if honest, or error).
- Build `modes`/`configOptions` from live pi state: `get_state`
  (current model + `thinkingLevel`), `get_available_models`,
  `get_available_thinking_levels`. pi-acpinator pattern: thinking levels as
  `modes`, models as a config option. Modern-preferred: both as
  `configOptions` (`category:"model"` / `"thought_level"`; categories are
  UX hints only: `mode|model|model_config|speed|thought_level`, custom
  categories start with `_`) **and** mirror thinking into `modes` for older
  clients, keeping both in sync. If both are present, config-aware clients
  ignore `modes`.
- `SessionConfigOption`: `{id, name, description?, category?, type:
  "select"|"boolean", currentValue: string|boolean, options?:
  [{value,name,description?}] | [{group,name,options:[...]}]}`.
  `options` required for `select`, omitted for `boolean`; boolean options
  only if client advertised `clientCapabilities.session.configOptions.boolean:{}`.
- Model option `value` encoding `provider/modelId`: split on the **first**
  `/` only (model ids may contain slashes) for pi `set_model`.
- After the `session/new` response, send `available_commands_update`
  (from pi `get_commands`) and a first `usage_update` (§4.3) as
  `session/update` notifications. (Legacy unstable `models` field in the
  new-session response exists in older SDKs — superseded by configOptions;
  don't rely on it.)

### 5.3 `session/load` replay

Gate: only if `agentCapabilities.loadSession:true`.
Params: `{"sessionId":..., "cwd":"/abs", "mcpServers":[...]}`.
Procedure: resolve adapter sessionId → persisted pi `sessionFile`/`sessionId`
+ cwd (adapter must store this mapping; ACP id need not equal pi id — using
pi's `sessionId` from `get_state` as the ACP id is a valid simplification if
you also persist file path), spawn `pi --mode rpc --session <path|id>` in
`cwd` (or `switch_session {sessionPath}` on a live process; reuse an
already-live session instead of spawning a second pi for the same id),
then `get_messages` and **replay the whole conversation as `session/update`
notifications before responding**: user → `user_message_chunk`, assistant
text → `agent_message_chunk`, thinking → `agent_thought_chunk`, toolCall
blocks → `tool_call` (+ `tool_call_update` completed/failed from the matching
toolResult), all with the load `sessionId`. Optional stable `messageId` per
replayed message. Only after replay, respond with initial state:
`{"modes": {...}, "configOptions": [...]}` (no `sessionId` — client already
has it). Then emit `usage_update`. `session/resume` (capability
`sessionCapabilities.resume:{}`) is the same minus replay — must not replay.

### 5.4 `session/prompt`, updates, stop reasons, cancel

Params: `{"sessionId":..., "prompt":[ContentBlock...]}` where blocks are
`{"type":"text","text":...}`, `{"type":"image","data":base64,"mimeType":...}`,
`{"type":"resource_link","uri":...,"name":...}`,
`{"type":"resource","resource":{"uri":...,"mimeType":...,"text":...|"blob":...}}`
(last only if `embeddedContext` advertised). Map to pi `prompt {message:
joined text (+ resource_link URIs / embedded text inlined by your policy),
images:[{type:"image",data,mimeType}]}`.

Stream `session/update` notifications:
`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":...,"update":{...}}}`

| `update.sessionUpdate` | Shape |
|---|---|
| `agent_message_chunk` / `agent_thought_chunk` / `user_message_chunk` | `{sessionUpdate, content:{type:"text",text}, messageId?}` — same `messageId` = same message; changed id = new message |
| `tool_call` | `{sessionUpdate, toolCallId, title, name?, kind?, status?, content?, locations?, rawInput?, rawOutput?}` |
| `tool_call_update` | `{sessionUpdate, toolCallId, title?, name?, kind?, status?, content?, locations?, rawInput?, rawOutput?}` — all but `toolCallId` optional; `content` array **replaces** previous array wholesale |
| `usage_update` | `{sessionUpdate:"usage_update", used:u64, size:u64, cost?:{amount:f64, currency:"USD"}}` — v1: `used`/`size` required non-null on every update |
| `available_commands_update` | `{sessionUpdate, availableCommands:[{name, description, input?:{hint}}]}` |
| `current_mode_update` | `{sessionUpdate, currentModeId}` |
| `config_option_update` | `{sessionUpdate, configOptions:[...complete list...]}` |
| `session_info_update` | `{sessionUpdate, title?, updatedAt?}` |
| `plan` | `{sessionUpdate, entries:[{content, priority, status}]}` |

Tool `kind`: `read|edit|delete|move|search|execute|think|fetch|switch_mode|other`
(default `other`); `status`: `pending|in_progress|completed|failed`.
`locations: [{path: absolute, line?: u32}]` (follow-along display only).
`rawInput`/`rawOutput`: any JSON; omission ≡ null ≡ unchanged on update.

Tool content items (`content: ToolCallContent[]`):
```jsonc
{"type":"content","content":{"type":"text","text":"output..."}}
{"type":"diff","path":"/abs/file","oldText":"... or null for new file","newText":"..."}
{"type":"terminal","terminalId":"..."}        // only with terminal/create
{"type":"session","sessionId":"..."}          // only with subagents capability
```
Diff caveat for pi: `tool_execution_*` gives `args` + `result.content/details`
but no guaranteed whole-file `oldText/newText` in the documented shapes.
Robust pattern: snapshot the target file at `tool_execution_start` (or at
permission time) for write/edit-like tools, read it again at
`tool_execution_end`, emit the diff; or construct from args once you've
verified pinned pi's exact write/edit arg schemas (not documented in the RPC
page — do not assume). `oldText:null` claims "new file" — don't emit it for
an overwrite you didn't verify.

Turn end: respond to the original `session/prompt` id with
`{"stopReason":"end_turn"|"max_tokens"|"max_turn_requests"|"refusal"|"cancelled"}`.
Map pi assistant `stopReason`: `stop→end_turn`, `length→max_tokens`,
`aborted→cancelled` (when client cancelled), `error→` JSON-RPC error or an
agent message + `end_turn` (choose deliberately; never hang). Resolve only
on `agent_settled` (fallback: `agent_end` with `willRetry:false` + no queue
on old pi), and fail the turn loudly if pi exits mid-turn.

Cancel: client sends notification `session/cancel {sessionId}` (no response).
Adapter: pi `abort` (+ `clear_queue` if available), answer any pending ACP
permission as cancelled (client must too) and any pending pi
`extension_ui_response` as `{cancelled:true}` so pi unblocks, mark open tool
calls `failed`/cancelled per client expectations, then still answer the
pending `session/prompt` with `stopReason:"cancelled"` — never an error.

### 5.5 `session/request_permission` (agent → client request)

```jsonc
{"jsonrpc":"2.0","id":"acp-perm-1","method":"session/request_permission","params":{
  "sessionId":"...",
  "toolCall":{"toolCallId":"call_abc123","title":"Run: rm -rf build",
              "name":"bash","kind":"execute","status":"pending",
              "rawInput":{"command":"rm -rf build"},
              "locations":[{"path":"/abs/project"}]},
  "options":[
    {"optionId":"allow-once","name":"Allow once","kind":"allow_once"},
    {"optionId":"allow-always","name":"Always allow bash in this session","kind":"allow_always"},
    {"optionId":"reject-once","name":"Reject","kind":"reject_once"},
    {"optionId":"reject-always","name":"Always reject bash","kind":"reject_always"}]}}
// client result:
{"outcome":{"outcome":"selected","optionId":"allow-once"}}
// or, if turn cancelled:
{"outcome":{"outcome":"cancelled"}}
```

- `toolCall` is a `ToolCallUpdate` (only `toolCallId` strictly required;
  include title/kind/rawInput/locations so the user sees the real
  command/path — title is agent-authored text, clients show commands/paths
  in full from kind/locations/content).
- Option `kind` is a UI hint; the **agent owns** remembered
  `allow_always`/`reject_always` decisions, their scope (state it in `name`)
  and duration, applying them by not asking again. Unknown outcome ⇒ treat
  as refusal. Re-ask if command/target changes.
- Report the tool as `tool_call` with `status:"pending"` before/with the
  permission request, then `tool_call_update` `in_progress` after approval,
  `completed`/`failed` at pi `tool_execution_end`. On reject, pi extension
  returns `confirmed:false` and blocks the tool — expect no
  `tool_execution_start` (or an error result, depending on extension design);
  close the ACP tool call as `failed` yourself.
- Deadlock discipline: pi is blocked inside `ctx.ui.confirm` while ACP
  permission is outstanding. The adapter's ACP-reader, pi-reader, and
  per-session turn task must be separate async tasks/channels; a cancel must
  resolve both sides (§5.4).

### 5.6 `session/set_mode` / `session/set_config_option`

```jsonc
// set_mode params → pi set_thinking_level {level: modeId} (pi-acpinator mapping)
{"sessionId":"...","modeId":"high"}            // result: {}
// then notify: {"sessionUpdate":"current_mode_update","currentModeId":"high"}

// set_config_option params → pi set_model / set_thinking_level by configId
{"sessionId":"...","configId":"model","value":"openai/gpt-5"}
{"sessionId":"...","configId":"thought_level","value":"high"}
{"sessionId":"...","configId":"flag","type":"boolean","value":true}
// result: complete state (dependent options may change, e.g. thinking levels per model)
{"configOptions":[ /* full SessionConfigOption[] with new currentValues */ ]}
```

Field-name drift to defend against in Rust: the option object uses `id`,
the set request uses **`configId`** in current v1 (initial-values entries on
session setup likewise: `{configId, value, type?}` without `sessionId`);
older SDKs/examples used `id` and explicit `type:"value_id"`-style forms.
Accept `configId` plus serde aliases, emit `configId`. Validate the value
against advertised options before calling pi; surface pi `success:false`
(e.g. missing API key / unknown model) as a JSON-RPC error, and after a
model change re-emit `config_option_update` (thinking options may change),
sync `modes`/`current_mode_update`, and emit a fresh `usage_update`
(`size` changed). Both methods may be called idle or mid-generation.

## 6. Rust implementation checklist (patterns only)

- Serde: internally-tagged enums on pi `type` / ACP `method` /
  `sessionUpdate`; `#[serde(other)]` unknown variants; `Option`+`default`
  everywhere the docs say may-omit/null (`contextUsage`, `usage`,
  `totalTokens`, `sessionName`, `oldText`).
- One pi child per ACP session; tasks: ACP stdin reader, ACP stdout writer
  (single writer, bounded mpsc), per-session pi reader/writer; correlation
  maps for pi command ids, ACP client ids, permission ids, extension-ui ids.
- Turn state machine per session: idle → prompting (until `agent_settled`) →
  resolving; steer/follow-up only via explicit extension method if offered.
- Persist session map (ACP id → pi sessionFile/sessionId/cwd/model/thinking)
  for `session/load` across adapter restarts.
- Delta coalescing with flush points; cap tool output content size sent to
  client (keep `rawOutput` bounded) — pi `partialResult` is cumulative and
  can grow large.
- Fake-pi component test (scripted JSONL) before live-pi test; assert exact
  ACP frames for initialize/new/prompt/tool/permission/cancel/load/usage.
- Verify against pinned pi: `agent_settled`/`clear_queue`/`get_entries`
  presence, `message_update` shape (delta-only vs cumulative), write/edit
  tool arg schemas, `--mcp-config` flag, extension `tool_call` hook name.

## 7. Sources

Pi RPC (primary doc; mirror of pi.dev docs, crawled 2026-12-26):
- https://pi.docs-zh.com/en/docs/latest/rpc
- https://raw.githubusercontent.com/K-Dense-AI/scientific-agent-skills/991bd993aca4e90891d1f9908ba82ef45d77b6f0/skills/pi-agent/references/rpc.md (reviewed vs pi 0.99.2)
- https://staging.pi.dev/changelog/releases/0.63.0 (`contextUsage` added)
- https://gitea.reeseapps.com/ducoterra/pi/src/commit/b27a1efc91a3660606964d49524994cd78eaf170/packages/coding-agent/docs/cli.md (session flags)
- https://github.com/KrohEsteban/pi-kit/issues/235 (usage refresh points)

ACP v1 (primary spec):
- https://agentclientprotocol.com/protocol/v1/session-setup
- https://agentclientprotocol.com/protocol/v1/prompt-turn (incl. `usage_update`, stop reasons, cancel)
- https://agentclientprotocol.com/protocol/v1/tool-calls (incl. request_permission, diff content)
- https://agentclientprotocol.com/protocol/v1/session-config-options
- https://agentclientprotocol.com/protocol/v1/session-modes
- https://agentclientprotocol.com/rfds/session-usage (usage_update design, emit points)
- https://agentclientprotocol.com/protocol/v2/migration (what v2 removes — avoid depending on it)

Adapters (patterns/status only, no code copied):
- https://github.com/ahmadaccino/pi-acpinator (MIT; Rust, spawns pi, verified pi 0.83.0 + ACP wire v1; permission via bundled extension `ctx.ui.confirm`, thinking=modes, model=config option, load replay)
- https://@github.com/svkozak/pi-acp (usage_update from `get_session_stats.contextUsage`, keep-previous after compaction, cost USD omitted at zero)
- https://docs.agentafk.com/surfaces/acp (concrete v1 frame examples incl. usage_update)
- https://opencode.ai/docs/cli/acp (initialize/configOptions/permission behaviour of a mature ACP agent)
