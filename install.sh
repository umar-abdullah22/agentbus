#!/usr/bin/env bash
# Wire agentbus into every coding-agent provider on this machine.
#
#   bash install.sh            # full wiring (PATH + daemon + MCP for claude & codex + guidance)
#   bash install.sh --cli-only # just put `agentbus` on PATH and start the daemon (no config changes)
#
# Safe to re-run: each step is idempotent.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY="$(command -v python3)"
BIN="$HOME/.local/bin"
MCP="$DIR/agentbus_mcp.py"
CLI_ONLY=0; [ "${1:-}" = "--cli-only" ] && CLI_ONLY=1

echo "agentbus install (dir: $DIR, python: $PY)"
chmod +x "$DIR/agentbus.py" "$DIR/agentbus_mcp.py"

# 1) PATH: a thin wrapper so `agentbus ...` works in any shell / any agent.
mkdir -p "$BIN"
cat > "$BIN/agentbus" <<EOF
#!/usr/bin/env bash
exec "$PY" "$DIR/agentbus.py" "\$@"
EOF
chmod +x "$BIN/agentbus"
echo "  installed $BIN/agentbus"
case ":$PATH:" in *":$BIN:"*) : ;; *) echo "  NOTE: add $BIN to your PATH" ;; esac

# 2) start the shared daemon
"$BIN/agentbus" up

if [ "$CLI_ONLY" = "1" ]; then echo "cli-only: done."; exit 0; fi

# 3) MCP wiring for providers that load MCP servers (gives them native tools).
echo "wiring MCP server 'agentbus' into providers..."

if command -v claude >/dev/null 2>&1; then
  claude mcp remove agentbus -s user >/dev/null 2>&1 || true
  if claude mcp add -s user agentbus -- "$PY" "$MCP"; then
    echo "  claude: added (user scope)"
  else
    echo "  claude: 'claude mcp add' failed — add manually: claude mcp add -s user agentbus -- $PY $MCP"
  fi
fi

if command -v codex >/dev/null 2>&1; then
  codex mcp remove agentbus >/dev/null 2>&1 || true
  if codex mcp add agentbus -- "$PY" "$MCP"; then
    echo "  codex: added"
  else
    echo "  codex: 'codex mcp add' failed — add to ~/.codex/config.toml:"
    echo "         [mcp_servers.agentbus]"
    echo "         command = \"$PY\""
    echo "         args = [\"$MCP\"]"
  fi
fi

# 4) Providers reached via the universal shell CLI (they can all run shell commands):
cat <<EOF

Providers wired via the shell CLI (no MCP needed — they just run 'agentbus ...'):
  * agy / Antigravity : agentbus spawn/list/send/recv/kill all work from its shell.
                        (It also has 'agy acp' if you later want an ACP bridge.)
  * gemini, cursor-agent : same — shell CLI.
  * opencode : currently broken on this machine (postinstall not run). Fix with:
                 cd ~/.local/share/... /node_modules/opencode-ai && node postinstall.mjs
               then it works like the others.

Tell any agent, in plain words, to coordinate or spawn — it maps your request to:
  agentbus list
  agentbus send <name> "message"      agentbus recv
  agentbus spawn --provider claude --model opus-5.5 --effort xhigh --count 2 --execute
  agentbus spawn-batch '[{"provider":"claude","model":"opus-5.5","effort":"xhigh","count":2},
                         {"provider":"agy","model":"neon","effort":"max","count":1}]' --execute
  agentbus kill <name>

Done.
EOF
