#!/usr/bin/env python3
"""
agentbus_mcp — a stdio MCP server exposing the agentbus to any MCP-speaking
agent (Claude Code, Codex, ...). It is a thin wrapper over the same daemon the
`agentbus` CLI uses, so MCP agents and shell-only agents share one bus.

Tools:
  agent_whoami   — my bus name
  agent_list     — every agent on the bus, across providers
  agent_send     — send a message to a peer by name
  agent_recv     — read (and clear) my messages
  agent_spawn    — launch agent(s) on any provider with model+effort+workspace
  agent_register — (re)register myself

Identity comes from $AGENTBUS_NAME (set per agent); otherwise mcp-<pid>.
Newline-delimited JSON-RPC 2.0 over stdio. Standard library only.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import agentbus as ab  # noqa: E402

ME = os.environ.get("AGENTBUS_NAME") or f"mcp-{os.getpid()}"

TOOLS = [
    {"name": "agent_whoami", "description": "Return this agent's name on the bus.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "agent_list",
     "description": "List every agent currently on the coordination bus (any provider), "
                    "with provider, model, effort, workspace, status and pending-message count.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "agent_send",
     "description": "Send a text message to another agent by its bus name. Works across "
                    "providers (Claude Code, Codex, Antigravity, etc.).",
     "inputSchema": {"type": "object",
                     "properties": {"recipient": {"type": "string"},
                                    "body": {"type": "string"}},
                     "required": ["recipient", "body"]}},
    {"name": "agent_recv",
     "description": "Read messages addressed to me and mark them read (set peek=true to leave them).",
     "inputSchema": {"type": "object", "properties": {"peek": {"type": "boolean"}}}},
    {"name": "agent_spawn",
     "description": "Spawn one or more coding agents on ANY provider, each in its own terminal in "
                    "the given workspace, pre-registered on the bus so they coordinate immediately. "
                    "YOU translate the user's natural-language request into these structured fields "
                    "(provider/model/effort/count) — do not pass raw prose. effort is one of "
                    "none|low|medium|high|xhigh|max ('extra high' -> xhigh). Without execute=true it "
                    "returns the plan (commands) without launching.",
     "inputSchema": {"type": "object",
                     "properties": {
                         "provider": {"type": "string",
                                      "enum": ["claude", "codex", "agy", "antigravity",
                                               "opencode", "gemini", "cursor"]},
                         "model": {"type": "string"},
                         "effort": {"type": "string",
                                    "enum": ["none", "low", "medium", "high", "xhigh", "max"]},
                         "workspace": {"type": "string"},
                         "prompt": {"type": "string"},
                         "count": {"type": "integer", "minimum": 1},
                         "names": {"type": "array", "items": {"type": "string"}},
                         "backend": {"type": "string", "enum": ["terminal", "iterm", "tmux"]},
                         "background": {"type": "boolean"},
                         "execute": {"type": "boolean",
                                     "description": "true actually opens the terminals; "
                                                    "false (default) returns the plan only."}},
                     "required": ["provider"]}},
    {"name": "agent_spawn_batch",
     "description": "Spawn a MIX of agents across different providers/models/efforts in ONE call — "
                    "this is what a single user request like '2 Claude Opus 5.5 at extra-high effort "
                    "and one Antigravity on neon at max' becomes. YOU build the specs array from the "
                    "user's sentence (semantic understanding, not pattern matching). Each spec: "
                    "{provider, model, effort, count, workspace?, prompt?, names?}. All spawned agents "
                    "become each other's peers on the bus. Without execute=true, returns the plan only.",
     "inputSchema": {"type": "object",
                     "properties": {
                         "specs": {"type": "array", "items": {
                             "type": "object",
                             "properties": {
                                 "provider": {"type": "string",
                                              "enum": ["claude", "codex", "agy", "antigravity",
                                                       "opencode", "gemini", "cursor"]},
                                 "model": {"type": "string"},
                                 "effort": {"type": "string",
                                            "enum": ["none", "low", "medium", "high", "xhigh", "max"]},
                                 "count": {"type": "integer", "minimum": 1},
                                 "workspace": {"type": "string"},
                                 "prompt": {"type": "string"},
                                 "names": {"type": "array", "items": {"type": "string"}}},
                             "required": ["provider"]}},
                         "backend": {"type": "string", "enum": ["terminal", "iterm", "tmux"]},
                         "execute": {"type": "boolean"}},
                     "required": ["specs"]}},
    {"name": "agent_kill",
     "description": "Eliminate a running agent by its bus/terminal name: terminates its process and "
                    "removes it from the bus. Set force=true for SIGKILL.",
     "inputSchema": {"type": "object",
                     "properties": {"name": {"type": "string"}, "force": {"type": "boolean"}},
                     "required": ["name"]}},
    {"name": "agent_register",
     "description": "Register or update my own entry on the bus.",
     "inputSchema": {"type": "object",
                     "properties": {"name": {"type": "string"}, "provider": {"type": "string"},
                                    "model": {"type": "string"}, "effort": {"type": "string"},
                                    "workspace": {"type": "string"}}}},
]


def call_tool(name, args):
    ab.ensure_daemon()
    if name == "agent_whoami":
        return ME
    if name == "agent_list":
        r = ab.request({"op": "list", "me": ME})
        return json.dumps(r.get("agents", []), indent=2)
    if name == "agent_send":
        r = ab.request({"op": "send", "sender": ME,
                        "recipient": args["recipient"], "body": args["body"]})
        return json.dumps(r)
    if name == "agent_recv":
        r = ab.request({"op": "recv", "me": ME, "peek": bool(args.get("peek"))})
        return json.dumps(r.get("messages", []), indent=2)
    if name == "agent_spawn":
        req = {"op": "spawn", "sender": ME,
               "provider": args["provider"], "model": args.get("model"),
               "effort": args.get("effort"), "workspace": args.get("workspace"),
               "prompt": args.get("prompt"), "count": int(args.get("count", 1)),
               "names": args.get("names"), "backend": args.get("backend", "terminal"),
               "background": bool(args.get("background")),
               "execute": bool(args.get("execute"))}
        return json.dumps(ab.request(req, timeout=30), indent=2)
    if name == "agent_spawn_batch":
        for s in (args.get("specs") or []):
            s.setdefault("backend", args.get("backend", "terminal"))
        return json.dumps(ab.request({"op": "spawn_batch", "sender": ME,
                                      "specs": args.get("specs") or [],
                                      "execute": bool(args.get("execute"))}, timeout=60), indent=2)
    if name == "agent_kill":
        return json.dumps(ab.request({"op": "kill", "name": args["name"],
                                      "force": bool(args.get("force"))}))
    if name == "agent_register":
        r = ab.request({"op": "register", "name": args.get("name") or ME,
                        "provider": args.get("provider"), "model": args.get("model"),
                        "effort": args.get("effort"), "workspace": args.get("workspace"),
                        "pid": os.getpid()})
        return json.dumps(r)
    raise ValueError(f"unknown tool {name!r}")


def reply(mid, result=None, error=None):
    msg = {"jsonrpc": "2.0", "id": mid}
    if error is not None:
        msg["error"] = error
    else:
        msg["result"] = result
    sys.stdout.write(json.dumps(msg) + "\n")
    sys.stdout.flush()


def main():
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        try:
            req = json.loads(raw)
        except Exception:
            continue
        method, mid = req.get("method"), req.get("id")
        if method == "initialize":
            reply(mid, {"protocolVersion": "2024-11-05",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "agentbus", "version": "1.0.0"}})
        elif method == "notifications/initialized":
            continue  # notification, no reply
        elif method == "tools/list":
            reply(mid, {"tools": TOOLS})
        elif method == "tools/call":
            params = req.get("params") or {}
            try:
                text = call_tool(params.get("name"), params.get("arguments") or {})
                reply(mid, {"content": [{"type": "text", "text": text}]})
            except Exception as e:  # noqa: BLE001
                reply(mid, error={"code": -32000, "message": f"{type(e).__name__}: {e}"})
        elif method == "ping":
            reply(mid, {})
        elif mid is not None:
            reply(mid, error={"code": -32601, "message": f"method not found: {method}"})


if __name__ == "__main__":
    main()
