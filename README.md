# agentbus — one coordination bus for every coding agent

Lets Claude Code, Codex, Antigravity (`agy`), OpenCode, Gemini and cursor-agent
**talk to each other** and **spawn each other** — any provider, any model, any
effort — from a single request, and **kill** any of them by name.

Cross-platform agents couldn't coordinate before because each tool only knows its
own sessions. agentbus is the neutral ground they all meet on.

## How it works

```
  Claude Code ─┐                         ┌─ opens each new agent in its own
  Codex ───────┤   agentbus daemon       │  terminal, in the chosen workspace,
  agy/Antigrav ┼──▶ (one Unix socket,  ──┤  pre-registered on the bus so the
  OpenCode ────┤    SQLite registry +    │  whole group coordinates at once
  Gemini ──────┘    message queue)       └─ kill <name> ends one by name
```

Two ways in, same bus:
- **Shell CLI `agentbus`** — works in *any* agent that can run a shell command
  (the universal path, incl. `agy`).
- **MCP server** — `claude`/`codex` get native tools (`agent_list`, `agent_send`,
  `agent_recv`, `agent_spawn`, `agent_spawn_batch`, `agent_kill`).

**Semantics stay with the model.** The bus never parses prose. The calling agent
turns *"spin up 2 Claude Opus 5.5 at extra-high effort and one Antigravity on neon
at max"* into a structured `spawn_batch` call. No regex, anywhere — the code only
executes and bookkeeps structured requests. ("extra high" → `xhigh` is the model's
mapping.)

## Install

```bash
bash install.sh            # PATH + daemon + MCP for claude & codex + guidance
bash install.sh --cli-only # just the CLI + daemon, no config changes
```

## Use

```bash
agentbus list                                   # everyone on the bus, any provider
agentbus send reviewer "take the auth module"   # message a peer by name
agentbus recv                                    # read mine

# one provider:
agentbus spawn --provider claude --model opus-5.5 --effort xhigh --count 2 \
  --workspace ~/proj --prompt "refactor auth" --execute

# many providers in ONE request (what a single user sentence becomes):
agentbus spawn-batch '[
  {"provider":"claude","model":"opus-5.5","effort":"xhigh","count":2},
  {"provider":"agy","model":"neon","effort":"max","count":1}
]' --workspace ~/proj --prompt "work the auth module together" --execute

agentbus kill claude-979a                        # eliminate one by its name
```

Leave off `--execute` to see the exact commands first (dry-run).

## Model + effort per provider

`effort` is normalized to `none|low|medium|high|xhigh|max` and mapped to each CLI:

| provider | model flag | effort |
|----------|-----------|--------|
| claude   | `--model` | `--effort <lvl>` |
| codex    | `-m`      | `-c model_reasoning_effort=<lvl>` (xhigh/max → high) |
| agy      | `--model` | `--effort <lvl>` |
| opencode | `--model` | (its own config) |
| gemini   | `-m`      | — |
| cursor   | `--model` | — |

Model names (e.g. `neon`) pass straight through to the provider, which validates.

## Why it stays small and leak-free

- One long-lived daemon, one SQLite connection behind a lock; clients connect,
  make one request, disconnect. Worker threads are short-lived.
- The store is **bounded**: read messages past a TTL and long-gone agents are
  pruned (throttled, on writes), the WAL is checkpoint-truncated, and stale launch
  scripts are cleaned. Footprint stays flat no matter how many agents come and go.

## Killing is safe

A spawned agent runs in its own terminal **session** (it's its own process-group
leader), so `kill <name>` signals only that group — the agent and its children,
never the daemon or the caller. If an agent somehow isn't its own leader, the bus
signals just its pid.

## Files

| file | role |
|------|------|
| `agentbus.py`      | daemon + universal CLI + spawn adapters/launchers |
| `agentbus_mcp.py`  | stdio MCP server (thin wrapper over the daemon) |
| `install.sh`       | wiring |

State lives in `~/.agentbus/` (`bus.sock`, `bus.db`, `launch/`).
