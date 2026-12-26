#!/usr/bin/env python3
"""Fake `pi --mode rpc` for component tests. No network, no model.

Behaviour:
- get_state -> model fake/test-model, contextWindow 1000000, thinking medium
- get_available_models -> [fake/test-model, fake/other]
- set_model -> success unless modelId contains "bad" (explicit error)
- set_thinking_level -> success
- get_session_stats -> tokens/contextUsage-ish payload
- prompt "hello" -> thinking delta, text deltas, a bash tool call gated by
  extension_ui_request confirm, usage on message_end, agent_end
- prompt "die" -> exits(3) mid-turn (adapter must fail loudly)
"""
import json
import sys


def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def respond(req, data=None, success=True, error=None):
    emit({
        "type": "response",
        "command": req.get("type"),
        "id": req.get("id"),
        "success": success,
        "data": data,
        "error": error,
    })


def main():
    model = {"provider": "fake", "id": "test-model", "contextWindow": 1000000}
    while True:
        line = sys.stdin.readline()
        if not line:
            break
        line = line.strip()
        if not line:
            continue
        req = json.loads(line)
        t = req.get("type")
        if t == "extension_ui_response":
            continue
        if t == "get_state":
            # Unsolicited event before the response: request() must buffer
            # it (in order) and keep waiting, not spin on it to timeout.
            emit({"type": "agent_start", "unsolicited": True})
            respond(req, {"model": model, "thinkingLevel": "medium",
                          "sessionId": "fake-session-1", "isStreaming": False})
        elif t == "get_available_models":
            respond(req, {"models": [model, {"provider": "fake", "id": "other",
                                             "contextWindow": 128000}]})
        elif t == "set_model":
            mid = req.get("modelId") or req.get("model") or ""
            if "bad" in str(mid):
                respond(req, success=False,
                        error=f"model not found / missing API key: {mid}")
            else:
                model = {"provider": req.get("provider", "fake"), "id": mid,
                         "contextWindow": 128000}
                respond(req, model)
        elif t == "set_thinking_level":
            respond(req, {"thinkingLevel": req.get("level")})
        elif t == "get_available_thinking_levels":
            respond(req, {"levels": ["off", "minimal", "low", "medium",
                                     "high", "xhigh", "max"]})
        elif t == "get_commands":
            respond(req, {"commands": []})
        elif t == "get_session_stats":
            respond(req, {"tokens": {"input": 1000, "output": 200,
                                     "cacheRead": 5000, "total": 6200},
                          "cost": 0.0123,
                          "contextUsage": {"tokens": 6200, "contextWindow": 1000000}})
        elif t == "get_messages":
            respond(req, {"messages": [
                {"role": "user", "content": "earlier question"},
                {"role": "assistant", "content": [
                    {"type": "text", "text": "earlier answer"}]},
            ]})
        elif t == "abort":
            respond(req, {})
        elif t == "prompt":
            msg = req.get("message", "")
            respond(req, {})
            if msg.strip() == "die":
                sys.exit(3)
            emit({"type": "agent_start"})
            emit({"type": "message_update", "assistantMessageEvent":
                  {"type": "thinking_delta", "delta": "thinking..."}})
            emit({"type": "message_update", "assistantMessageEvent":
                  {"type": "text_delta", "delta": "Hel"}})
            emit({"type": "message_update", "assistantMessageEvent":
                  {"type": "text_delta", "delta": "lo"}})
            # Permission gate round-trip (bundled extension would do this).
            emit({"type": "extension_ui_request", "id": "ui-1",
                  "method": "confirm", "title": "Allow bash: echo hi?",
                  "message": "bash: echo hi"})
            # Wait for the adapter's extension_ui_response.
            while True:
                resp_line = sys.stdin.readline()
                if not resp_line:
                    break
                resp = json.loads(resp_line)
                if resp.get("type") == "extension_ui_response":
                    break
            emit({"type": "tool_execution_start", "toolCallId": "tc-1",
                  "toolName": "bash", "args": {"command": "echo hi"}})
            emit({"type": "tool_execution_end", "toolCallId": "tc-1",
                  "toolName": "bash", "isError": False,
                  "result": {"content": [{"type": "text", "text": "hi\n"}]}})
            emit({"type": "message_end", "message": {
                "role": "assistant",
                "usage": {"input": 1000, "output": 200, "cacheRead": 5000,
                          "cacheWrite": 0, "totalTokens": 6200,
                          "cost": {"total": 0.0123}}}})
            emit({"type": "agent_end", "messages": [], "willRetry": False})
            emit({"type": "agent_settled"})
        else:
            respond(req, success=False, error=f"unknown command {t}")


if __name__ == "__main__":
    main()
