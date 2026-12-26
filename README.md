# pi-acp-rust

A fast, tiny [ACP](https://agentclientprotocol.com) (Agent Client Protocol)
adapter for the [`pi`](https://github.com/earendil-works/pi) coding agent,
written in Rust. It speaks ACP JSON-RPC 2.0 over stdio to any ACP client
(e.g. Zed) and drives `pi --mode rpc` underneath.

**Differentiator: `usage_update`.** After every turn (and on session load)
the adapter emits ACP `usage_update` with context occupancy
(`used` / `size`, plus cumulative `cost` when pi reports it), so clients
can enforce a context cap. `size` is `min(model context window, cap)`;
the cap defaults to 272,000 tokens (`PI_ACP_RUST_CONTEXT_CAP`).

## Features

- `initialize` handshake (ACP wire v1), advertises `loadSession` + image prompts
- `session/new` — spawns/supervises a persistent `pi --mode rpc` child
  (kill-on-drop, bounded pipes/backpressure, loud failure if pi exits)
- `session/prompt` — streams `agent_message_chunk` and a separate
  `agent_thought_chunk` reasoning stream; delta bursts are coalesced
- Tool calls map to `tool_call` / `tool_call_update`; `write`/`edit`
  surface as structured diffs
- `session/request_permission` — a bundled pi extension gates tools via
  `ctx.ui.confirm`, surfaced to the client carrying the command/path.
  Scope: `off` | `mutating` (default) | `all`
- Thinking levels `off`..`max` as session modes (`session/set_mode`);
  model selection via `session/set_config_option`, validated — a bad model
  or missing API key surfaces as an explicit error
- `session/load` — replays history, reuses an already-live session
- `session/cancel` — aborts the turn, resolves `cancelled`
- ACP `mcpServers` forwarded per-session via a generated `--mcp-config` file

## Configuration (env)

| Variable | Default | Meaning |
|---|---|---|
| `PI_ACP_RUST_APPROVAL` | `mutating` | permission scope `off\|mutating\|all` |
| `PI_ACP_RUST_CONTEXT_CAP` | `272000` | cap for `usage_update.size` |
| `PI_ACP_RUST_PI_BIN` | `pi` | pi executable |
| `PI_ACP_RUST_MODEL` | — | initial model (`provider/id`) |
| `PI_ACP_RUST_THINKING` | — | initial thinking level `off`..`max` |

Invalid values fail loudly at startup; nothing is silently ignored.

## Develop

```bash
cargo test            # unit + component tests against tests/fake-pi.py
cargo clippy -- -D warnings
cargo fmt --check
cargo build --release
scripts/bench.sh      # initialize latency + RSS vs fake-pi
```

Component tests need no model or network: `tests/fake-pi.py` speaks the
pi RPC subset the adapter uses.

## Prior art / attribution

Patterns were studied from
[ahmadaccino/pi-acpinator](https://github.com/ahmadaccino/pi-acpinator)
(MIT) and the Node `pi-acp` adapter; this is an independent implementation,
not a copy. Any reused snippet would carry MIT attribution here — none so far.

## License

MIT
