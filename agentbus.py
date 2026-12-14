#!/usr/bin/env python3
"""
agentbus — a provider-neutral coordination bus for coding agents.

One small daemon holds shared state (a registry of live agents + a per-agent
message queue) behind a Unix socket. Every agent reaches it the same way, no
matter which tool it runs in:

  * the `agentbus` shell CLI (works in ANY agent that can run a shell command:
    Claude Code, Codex, Antigravity/agy, OpenCode, Gemini, cursor-agent, ...),
  * or the MCP wrapper (agentbus_mcp.py) for tools that prefer MCP tools
    (Claude Code, Codex).

It does two jobs:
  1. messaging   — agents send/receive messages to each other by name.
  2. spawning    — one agent asks the bus to launch other agents, on ANY
                   provider, with a chosen model + effort + workspace, each in
                   its own terminal, pre-registered so they coordinate at once.

The bus never *interprets* a natural-language request. The calling agent (an
LLM) turns "spin up 2 Claude Opus 5.5 at extra-high effort and one Antigravity
on neon at max effort" into structured spawn calls. The code here only executes
and bookkeeps those structured requests — semantics stay with the model.

Pure Python 3 standard library. No third-party deps.
"""
from __future__ import annotations

import argparse
import json
import os
import shlex
import socket
import socketserver
import sqlite3
import stat
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

HOME = Path(os.environ.get("AGENTBUS_HOME", Path.home() / ".agentbus"))
SOCK = HOME / "bus.sock"
DB = HOME / "bus.db"
LAUNCH = HOME / "launch"
STALE_SECONDS = 90          # an agent not seen within this is "stale"
MSG_TTL = 3600              # delivered (read) messages pruned after this long
GONE_TTL = 86400            # agents unseen this long are pruned from the registry
LAUNCH_TTL = 86400          # launch .command scripts cleaned up after this long
PRUNE_EVERY = 30            # at most one prune sweep per this many seconds

# When the Vochestra app is running a build that supports bus-spawned cards, it
# advertises a `.ready` marker in this inbox. We then drop spawn requests here so
# the agent opens as a real card in the active workspace, instead of a detached
# Terminal window. Falls back to a Terminal window when the marker is absent.
VOCHESTRA_INBOX = (
    Path.home() / "Library" / "Application Support" / "Vochestra" / "AgentbusInbox"
)
VOCHESTRA_RESULT_WAIT = 8.0  # seconds to await the card-created confirmation
PROTO = 1
import signal  # noqa: E402  (used by kill)

# ---------------------------------------------------------------------------
# provider adapters: structured spawn request -> argv for the provider CLI
# ---------------------------------------------------------------------------
# effort is normalized to: none|low|medium|high|xhigh|max  ("extra high" -> xhigh).
# Each adapter maps that onto whatever the provider actually accepts.

EFFORTS = ["none", "low", "medium", "high", "xhigh", "max"]

# codex reasoning efforts are coarser; map the 6-level scale onto what it takes.
_CODEX_EFFORT = {
    "none": "minimal", "low": "low", "medium": "medium",
    "high": "high", "xhigh": "high", "max": "high",
}


def _norm_effort(e: str | None) -> str | None:
    if not e:
        return None
    e = str(e).strip().lower().replace(" ", "")
    aliases = {
        "extrahigh": "xhigh", "extra-high": "xhigh", "veryhigh": "xhigh",
        "xh": "xhigh", "maximum": "max", "none": "none", "off": "none",
    }
    e = aliases.get(e, e)
    return e if e in EFFORTS else e  # pass through unknowns; provider validates


def adapter_claude(model, effort, workspace, prompt, background):
    argv = ["claude"]
    if model:
        argv += ["--model", model]
    if effort:
        argv += ["--effort", effort]
    if workspace:
        argv += ["--add-dir", workspace]
    if background:
        argv += ["--bg"]
    if prompt:
        # interactive session seeded with a first prompt (stays open to coordinate)
        argv += ["-i", prompt] if not background else ["--print", prompt]
    return argv


def adapter_codex(model, effort, workspace, prompt, background):
    # interactive codex seeded with a prompt; stays open for coordination.
    argv = ["codex"]
    if workspace:
        argv += ["-C", workspace]
    if model:
        argv += ["-m", model]
    if effort:
        argv += ["-c", f"model_reasoning_effort={_CODEX_EFFORT.get(effort, effort)}"]
    if prompt:
        argv += [prompt]
    return argv


def adapter_agy(model, effort, workspace, prompt, background):
    argv = ["agy"]
    if workspace:
        argv += ["--add-dir", workspace]
    if model:
        argv += ["--model", model]
    if effort:
        argv += ["--effort", effort]
    if prompt:
        argv += (["--print", prompt] if background else ["-i", prompt])
    return argv


def adapter_opencode(model, effort, workspace, prompt, background):
    # opencode: model as provider/model; effort via its own config (best effort).
    argv = ["opencode", "run"]
    if model:
        argv += ["--model", model]
    if prompt:
        argv += [prompt]
    return argv


def adapter_gemini(model, effort, workspace, prompt, background):
    argv = ["gemini"]
    if model:
        argv += ["-m", model]
    if prompt:
        argv += ["-p", prompt]
    return argv


def adapter_cursor(model, effort, workspace, prompt, background):
    argv = ["cursor-agent"]
    if model:
        argv += ["--model", model]
    if prompt:
        argv += [prompt]
    return argv


ADAPTERS = {
    "claude": adapter_claude,
    "codex": adapter_codex,
    "agy": adapter_agy,
    "antigravity": adapter_agy,
    "opencode": adapter_opencode,
    "gemini": adapter_gemini,
    "cursor": adapter_cursor,
    "cursor-agent": adapter_cursor,
}


def build_argv(provider, model, effort, workspace, prompt, background):
    provider = (provider or "").strip().lower()
    if provider not in ADAPTERS:
        raise ValueError(
            f"unknown provider {provider!r}; known: {', '.join(sorted(ADAPTERS))}"
        )
    return ADAPTERS[provider](model, _norm_effort(effort), workspace, prompt, background)


# ---------------------------------------------------------------------------
# terminal launchers
# ---------------------------------------------------------------------------

def _write_launch_script(name, workspace, argv, env):
    LAUNCH.mkdir(parents=True, exist_ok=True)
    path = LAUNCH / f"{name}.command"
    lines = ["#!/bin/bash", "set -e"]
    for k, v in env.items():
        lines.append(f"export {k}={shlex.quote(str(v))}")
    if workspace:
        lines.append(f"cd {shlex.quote(workspace)}")
    # register this spawned agent with the bus, recording THIS shell's pid ($$).
    # We then `exec` the agent, so the shell pid becomes the agent's pid — that is
    # what `agentbus kill <name>` signals, so eliminating by name hits the real agent.
    lines.append(
        f"{shlex.quote(sys.executable)} {shlex.quote(str(Path(__file__).resolve()))} "
        f"register --name {shlex.quote(name)} --pid \"$$\" "
        f"--provider {shlex.quote(env.get('AGENTBUS_PROVIDER',''))} "
        f"--model {shlex.quote(env.get('AGENTBUS_MODEL',''))} "
        f"--effort {shlex.quote(env.get('AGENTBUS_EFFORT',''))} "
        f"--workspace {shlex.quote(workspace or '')} >/dev/null 2>&1 || true"
    )
    lines.append('echo "[agentbus] agent \'%s\' starting — peers: %s"' % (name, env.get("AGENTBUS_PEERS", "")))
    lines.append("exec " + " ".join(shlex.quote(a) for a in argv))
    path.write_text("\n".join(lines) + "\n")
    path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
    return path


def launch_terminal(name, workspace, argv, env, backend="terminal"):
    """Open the composed command in a real terminal. Returns how it was launched."""
    script = _write_launch_script(name, workspace, argv, env)
    if backend == "tmux":
        subprocess.run(["tmux", "new-session", "-d", "-s", name, str(script)], check=True)
        return f"tmux session {name}"
    if backend == "iterm":
        subprocess.run(["open", "-a", "iTerm", str(script)], check=True)
        return f"iTerm window ({script.name})"
    # default: macOS Terminal.app
    subprocess.run(["open", "-a", "Terminal", str(script)], check=True)
    return f"Terminal window ({script.name})"


def _vochestra_ready():
    """True when a running Vochestra build can turn a spawn into a real card."""
    try:
        return (VOCHESTRA_INBOX / ".ready").exists()
    except OSError:
        return False


def launch_vochestra(name, item, seed, env):
    """Hand a spawn to Vochestra so it opens as a card in the active workspace.

    We write the request atomically (tmp then rename) and wait briefly for
    Vochestra to confirm the card (or report why it couldn't). The agent inside
    the card registers itself on the bus under `name` via the launch wrapper
    Vochestra runs, so name-targeted send/kill reach exactly that card."""
    VOCHESTRA_INBOX.mkdir(parents=True, exist_ok=True)
    req_id = uuid.uuid4().hex
    req = {
        "schema": 1, "id": req_id,
        "provider": item["provider"], "model": item.get("model") or "",
        "effort": item.get("effort") or "", "title": name, "busName": name,
        "prompt": seed, "workspace": item.get("workspace") or "",
        "agentbusHome": str(HOME), "peers": env.get("AGENTBUS_PEERS", ""),
    }
    tmp = VOCHESTRA_INBOX / f"{req_id}.json.tmp"
    tmp.write_text(json.dumps(req))
    tmp.rename(VOCHESTRA_INBOX / f"{req_id}.json")
    result = VOCHESTRA_INBOX / f"{req_id}.result.json"
    deadline = time.time() + VOCHESTRA_RESULT_WAIT
    while time.time() < deadline:
        if result.exists():
            try:
                res = json.loads(result.read_text())
            except (OSError, ValueError):
                res = {}
            try:
                result.unlink()
            except OSError:
                pass
            if res.get("status") == "created":
                tid = res.get("terminalId")
                return f"Vochestra card '{name}'" + (f" [{tid}]" if tid else "")
            return f"Vochestra declined '{name}': {res.get('error', 'unknown error')}"
        time.sleep(0.2)
    return f"Vochestra card '{name}' (requested; awaiting confirmation)"


# ---------------------------------------------------------------------------
# storage
# ---------------------------------------------------------------------------

def connect_db():
    HOME.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(DB, check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute(
        """CREATE TABLE IF NOT EXISTS agents(
            name TEXT PRIMARY KEY, provider TEXT, model TEXT, effort TEXT,
            workspace TEXT, pid INTEGER, started REAL, last_seen REAL, meta TEXT)"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS messages(
            id TEXT PRIMARY KEY, ts REAL, sender TEXT, recipient TEXT,
            body TEXT, delivered INTEGER DEFAULT 0, read_ts REAL)"""
    )
    db.commit()
    return db


def _pid_alive(pid):
    if not pid:
        return True
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError):
        return False


# ---------------------------------------------------------------------------
# daemon
# ---------------------------------------------------------------------------

class Bus:
    def __init__(self):
        self.db = connect_db()
        self.lock = threading.Lock()
        self._last_prune = 0.0

    def _prune(self, force=False):
        """Keep the store bounded so the daemon's footprint stays flat: drop read
        messages past their TTL, drop long-gone agents, checkpoint the WAL, and
        clean stale launch scripts. Throttled so it is cheap to call on every write."""
        now = time.time()
        if not force and (now - self._last_prune) < PRUNE_EVERY:
            return
        self._last_prune = now
        self.db.execute("DELETE FROM messages WHERE delivered=1 AND read_ts < ?",
                        (now - MSG_TTL,))
        self.db.execute("DELETE FROM agents WHERE last_seen < ?", (now - GONE_TTL,))
        self.db.commit()
        try:
            self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error:
            pass
        try:
            cutoff = now - LAUNCH_TTL
            for f in LAUNCH.glob("*.command"):
                if f.stat().st_mtime < cutoff:
                    f.unlink()
        except OSError:
            pass

    def handle(self, req: dict) -> dict:
        op = req.get("op")
        fn = getattr(self, f"op_{op}", None)
        if fn is None:
            return {"ok": False, "error": f"unknown op {op!r}"}
        try:
            with self.lock:
                return fn(req)
        except Exception as e:  # noqa: BLE001 — surface any error to the client
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    # ---- messaging + registry ----
    def op_ping(self, req):
        return {"ok": True, "proto": PROTO, "pid": os.getpid(), "time": time.time()}

    def op_register(self, req):
        now = time.time()
        name = req["name"]
        self.db.execute(
            """INSERT INTO agents(name,provider,model,effort,workspace,pid,started,last_seen,meta)
               VALUES(?,?,?,?,?,?,?,?,?)
               ON CONFLICT(name) DO UPDATE SET
                 provider=excluded.provider, model=excluded.model, effort=excluded.effort,
                 workspace=excluded.workspace, pid=excluded.pid, last_seen=excluded.last_seen,
                 meta=excluded.meta""",
            (name, req.get("provider"), req.get("model"), req.get("effort"),
             req.get("workspace"), req.get("pid"), now, now,
             json.dumps(req.get("meta") or {})),
        )
        self.db.commit()
        self._prune()
        return {"ok": True, "name": name}

    def op_deregister(self, req):
        self.db.execute("DELETE FROM agents WHERE name=?", (req["name"],))
        self.db.commit()
        return {"ok": True}

    def _touch(self, name):
        if name:
            self.db.execute("UPDATE agents SET last_seen=? WHERE name=?", (time.time(), name))

    def op_list(self, req):
        self._touch(req.get("me"))
        self.db.commit()
        now = time.time()
        out = []
        for r in self.db.execute("SELECT * FROM agents ORDER BY last_seen DESC"):
            # Liveness is heartbeat-based: agents touch last_seen via list/recv/send.
            # pid is only a hint (the registering process is often short-lived), so a
            # dead pid downgrades a stale agent to "gone" but never overrides freshness.
            age = now - (r["last_seen"] or 0)
            if age < STALE_SECONDS:
                status = "live"
            elif age < 4 * STALE_SECONDS and _pid_alive(r["pid"]):
                status = "stale"
            else:
                status = "gone"
            pend = self.db.execute(
                "SELECT COUNT(*) c FROM messages WHERE recipient=? AND delivered=0",
                (r["name"],)).fetchone()["c"]
            out.append({
                "name": r["name"], "provider": r["provider"], "model": r["model"],
                "effort": r["effort"], "workspace": r["workspace"], "pid": r["pid"],
                "status": status,
                "last_seen": round(age, 1), "pending": pend,
            })
        return {"ok": True, "agents": out}

    def op_send(self, req):
        mid = uuid.uuid4().hex[:12]
        self.db.execute(
            "INSERT INTO messages(id,ts,sender,recipient,body,delivered) VALUES(?,?,?,?,?,0)",
            (mid, time.time(), req.get("sender", "?"), req["recipient"], req["body"]),
        )
        self._touch(req.get("sender"))
        self.db.commit()
        self._prune()
        known = self.db.execute("SELECT 1 FROM agents WHERE name=?", (req["recipient"],)).fetchone()
        return {"ok": True, "id": mid, "recipient_known": bool(known)}

    def op_recv(self, req):
        me = req["me"]
        self._touch(me)
        rows = self.db.execute(
            "SELECT * FROM messages WHERE recipient=? AND delivered=0 ORDER BY ts", (me,)
        ).fetchall()
        msgs = [{"id": r["id"], "from": r["sender"], "ts": r["ts"], "body": r["body"]} for r in rows]
        if not req.get("peek"):
            for r in rows:
                self.db.execute("UPDATE messages SET delivered=1, read_ts=? WHERE id=?",
                                (time.time(), r["id"]))
        self.db.commit()
        return {"ok": True, "messages": msgs}

    def op_history(self, req):
        me = req["me"]
        rows = self.db.execute(
            """SELECT * FROM messages WHERE recipient=? OR sender=? ORDER BY ts DESC LIMIT ?""",
            (me, me, int(req.get("limit", 30))),
        ).fetchall()
        return {"ok": True, "messages": [
            {"id": r["id"], "from": r["sender"], "to": r["recipient"],
             "ts": r["ts"], "body": r["body"], "delivered": r["delivered"]} for r in rows]}

    # ---- spawning ----
    def _plan_spec(self, spec, requester, used_names):
        """Expand one structured spec into per-agent items (no launching yet).
        spec: provider, model, effort, workspace, prompt, count, names, backend,
        background. used_names collects names so a batch stays collision-free."""
        provider = spec["provider"]
        base = (provider or "agent").lower().replace("antigravity", "agy")
        model = spec.get("model")
        effort = _norm_effort(spec.get("effort"))
        workspace = str(Path(spec.get("workspace") or os.getcwd()).expanduser())
        prompt = spec.get("prompt") or ""
        count = max(1, int(spec.get("count", 1)))
        backend = spec.get("backend", "auto")
        background = bool(spec.get("background", False))
        names = list(spec.get("names") or [])
        items = []
        for i in range(count):
            name = names[i] if i < len(names) else f"{base}-{uuid.uuid4().hex[:4]}"
            while name in used_names:
                name = f"{base}-{uuid.uuid4().hex[:4]}"
            used_names.add(name)
            items.append({"name": name, "provider": base, "model": model,
                          "effort": effort, "workspace": workspace, "prompt": prompt,
                          "backend": backend, "background": background})
        return items

    def _launch_items(self, items, requester, execute):
        """Given planned items (possibly across providers), build commands and,
        when execute is true, open each in its own terminal pre-registered on the
        bus. All names in the batch become each other's peers."""
        all_names = [it["name"] for it in items]
        out = []
        for it in items:
            name = it["name"]
            peers = [n for n in all_names if n != name] + [requester]
            seed = (
                f"You are coordination agent '{name}' on the agentbus, spawned by "
                f"'{requester}'. Peers on this bus: {', '.join(peers)}. Coordinate with "
                f"`agentbus list`, `agentbus send <name> \"msg\"`, `agentbus recv`."
                + (f"\n\nTASK: {it['prompt']}" if it["prompt"] else "")
            )
            argv = build_argv(it["provider"], it["model"], it["effort"],
                              it["workspace"], seed, it["background"])
            # "auto" prefers a real Vochestra card when the app can serve one,
            # and otherwise opens a terminal window.
            backend = it["backend"]
            if backend == "auto":
                backend = "vochestra" if _vochestra_ready() else "terminal"
            rec = {"name": name, "provider": it["provider"], "model": it["model"],
                   "effort": it["effort"], "workspace": it["workspace"],
                   "target": backend,
                   "command": " ".join(shlex.quote(a) for a in argv)}
            if execute:
                env = {"AGENTBUS_NAME": name, "AGENTBUS_PROVIDER": it["provider"],
                       "AGENTBUS_MODEL": it["model"] or "", "AGENTBUS_EFFORT": it["effort"] or "",
                       "AGENTBUS_HOME": str(HOME), "AGENTBUS_PEERS": ",".join(peers)}
                if backend == "vochestra":
                    how = launch_vochestra(name, it, seed, env)
                else:
                    how = launch_terminal(name, it["workspace"], argv, env, backend)
                self.db.execute(
                    """INSERT OR REPLACE INTO agents
                       (name,provider,model,effort,workspace,pid,started,last_seen,meta)
                       VALUES(?,?,?,?,?,?,?,?,?)""",
                    (name, it["provider"], it["model"], it["effort"], it["workspace"],
                     None, time.time(), time.time(),
                     json.dumps({"spawned_by": requester, "launch": how})))
                rec["launched"] = how
            out.append(rec)
        if execute:
            self.db.commit()
            self._prune()
        return out

    def op_spawn(self, req):
        """Spawn one structured spec (one provider). Returns the plan; launches
        only when execute is true."""
        requester = req.get("sender", "?")
        items = self._plan_spec(req, requester, set())
        agents = self._launch_items(items, requester, bool(req.get("execute", False)))
        return {"ok": True, "executed": bool(req.get("execute", False)),
                "count": len(agents), "agents": agents}

    def op_spawn_batch(self, req):
        """Spawn a MIX of agents across providers/models/efforts in ONE call.
        req.specs: list of specs, each like op_spawn. This is what backs a single
        user request such as '2 Claude Opus xhigh + 1 Antigravity neon max'."""
        requester = req.get("sender", "?")
        execute = bool(req.get("execute", False))
        specs = req.get("specs") or []
        if not specs:
            return {"ok": False, "error": "specs list is empty"}
        used, items = set(), []
        for spec in specs:
            items += self._plan_spec(spec, requester, used)
        agents = self._launch_items(items, requester, execute)
        return {"ok": True, "executed": execute, "count": len(agents), "agents": agents}

    def op_kill(self, req):
        """Eliminate an agent by its bus name: signal its process (the terminal's
        agent runs as that pid via exec) and remove it from the registry."""
        name = req["name"]
        row = self.db.execute("SELECT pid FROM agents WHERE name=?", (name,)).fetchone()
        if row is None:
            return {"ok": False, "error": f"no agent named {name!r} on the bus"}
        pid = row["pid"]
        sig = signal.SIGKILL if req.get("force") else signal.SIGTERM
        killed = False
        detail = "no live pid recorded (agent registered without exec?)"
        if pid and _pid_alive(pid):
            # Spawned agents run in their own terminal session (Terminal.app / tmux),
            # so the agent is its own process-group leader (pgid == pid). ONLY then do
            # we signal the whole group (agent + its children). Otherwise we signal the
            # single pid — never a shared group, so we can't hit the daemon or caller.
            try:
                pgid = os.getpgid(pid)
            except OSError:
                pgid = None
            try:
                if pgid == pid:
                    os.killpg(pgid, sig)
                    detail = f"sent {sig.name} to process group {pgid}"
                else:
                    os.kill(pid, sig)
                    detail = f"sent {sig.name} to pid {pid}"
                killed = True
            except (OSError, ProcessLookupError) as e:
                detail = f"{type(e).__name__}: {e}"
        self.db.execute("DELETE FROM agents WHERE name=?", (name,))
        self.db.commit()
        return {"ok": True, "name": name, "killed": killed, "detail": detail,
                "deregistered": True}


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        bus: Bus = self.server.bus  # type: ignore[attr-defined]
        line = self.rfile.readline()
        if not line:
            return
        try:
            req = json.loads(line.decode("utf-8"))
        except Exception as e:  # noqa: BLE001
            self.wfile.write((json.dumps({"ok": False, "error": f"bad json: {e}"}) + "\n").encode())
            return
        resp = bus.handle(req)
        self.wfile.write((json.dumps(resp) + "\n").encode())


class ThreadedUnixServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


def serve():
    HOME.mkdir(parents=True, exist_ok=True)
    if SOCK.exists():
        # stale socket?  try to ping; if dead, remove.
        if _daemon_alive():
            print("agentbus daemon already running", file=sys.stderr)
            return 0
        SOCK.unlink()
    server = ThreadedUnixServer(str(SOCK), Handler)
    server.bus = Bus()  # type: ignore[attr-defined]
    os.chmod(SOCK, 0o600)
    print(f"agentbus daemon listening on {SOCK}", file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        if SOCK.exists():
            SOCK.unlink()
    return 0


# ---------------------------------------------------------------------------
# client
# ---------------------------------------------------------------------------

def _daemon_alive():
    try:
        return request({"op": "ping"}, timeout=1.5).get("ok") is True
    except Exception:
        return False


def request(req: dict, timeout=10.0) -> dict:
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.connect(str(SOCK))
    s.sendall((json.dumps(req) + "\n").encode("utf-8"))
    buf = b""
    while not buf.endswith(b"\n"):
        chunk = s.recv(65536)
        if not chunk:
            break
        buf += chunk
    s.close()
    return json.loads(buf.decode("utf-8"))


def ensure_daemon():
    if _daemon_alive():
        return
    # start the daemon detached
    subprocess.Popen(
        [sys.executable, str(Path(__file__).resolve()), "serve"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    for _ in range(40):
        if _daemon_alive():
            return
        time.sleep(0.1)
    raise SystemExit("agentbus: daemon did not come up")


def _me(args):
    return getattr(args, "name", None) or os.environ.get("AGENTBUS_NAME") or f"cli-{os.getpid()}"


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main(argv=None):
    p = argparse.ArgumentParser(prog="agentbus", description=__doc__.strip().splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("serve", help="run the bus daemon (usually auto-started)")
    sub.add_parser("up", help="ensure the daemon is running")

    sp = sub.add_parser("register", help="register/update this agent")
    for f in ("name", "provider", "model", "effort", "workspace"):
        sp.add_argument(f"--{f}", default=None)
    sp.add_argument("--pid", type=int, default=None, help="pid to record (default: this process)")

    sub.add_parser("whoami", help="print this agent's bus identity")

    sl = sub.add_parser("list", help="list all agents on the bus")
    sl.add_argument("--json", action="store_true")

    ss = sub.add_parser("send", help="send a message to an agent")
    ss.add_argument("recipient")
    ss.add_argument("body")
    ss.add_argument("--name", default=None, help="my name (else $AGENTBUS_NAME)")

    sr = sub.add_parser("recv", help="read (and clear) my messages")
    sr.add_argument("--name", default=None)
    sr.add_argument("--peek", action="store_true", help="do not mark as read")
    sr.add_argument("--json", action="store_true")

    sh = sub.add_parser("history", help="recent messages to/from me")
    sh.add_argument("--name", default=None)
    sh.add_argument("--limit", type=int, default=30)

    spa = sub.add_parser("spawn", help="spawn agent(s) on any provider")
    spa.add_argument("--provider", required=True,
                     help="claude|codex|agy|opencode|gemini|cursor")
    spa.add_argument("--model", default=None)
    spa.add_argument("--effort", default=None, help="none|low|medium|high|xhigh|max")
    spa.add_argument("--workspace", default=None, help="working dir (default: cwd)")
    spa.add_argument("--prompt", default=None, help="initial task for the spawned agent")
    spa.add_argument("--count", type=int, default=1)
    spa.add_argument("--names", default=None, help="comma-separated names")
    spa.add_argument("--backend", default="auto",
                     help="auto|vochestra|terminal|iterm|tmux "
                          "(auto: a Vochestra card when the app is running, else a Terminal window)")
    spa.add_argument("--background", action="store_true")
    spa.add_argument("--execute", action="store_true",
                     help="actually launch (without this, prints the plan only)")
    spa.add_argument("--name", default=None, help="my name (the requester)")

    spb = sub.add_parser("spawn-batch",
                         help="spawn a MIX of agents across providers in ONE call (JSON specs)")
    spb.add_argument("specs", help='JSON list, e.g. \'[{"provider":"claude","model":"opus-5.5",'
                                    '"effort":"xhigh","count":2},{"provider":"agy","model":"neon",'
                                    '"effort":"max","count":1}]\'  (or a path to a .json file)')
    spb.add_argument("--workspace", default=None, help="default workspace for specs that omit one")
    spb.add_argument("--prompt", default=None, help="default prompt for specs that omit one")
    spb.add_argument("--backend", default="auto",
                     help="auto|vochestra|terminal|iterm|tmux")
    spb.add_argument("--execute", action="store_true")
    spb.add_argument("--name", default=None, help="my name (the requester)")

    sk = sub.add_parser("kill", help="eliminate an agent by its bus/terminal name")
    sk.add_argument("target", help="the agent name to kill")
    sk.add_argument("--force", action="store_true", help="SIGKILL instead of SIGTERM")

    sd = sub.add_parser("deregister", help="remove an agent from the bus")
    sd.add_argument("--name", default=None)

    args = p.parse_args(argv)

    if args.cmd == "serve":
        return serve()
    if args.cmd == "up":
        ensure_daemon()
        print("agentbus daemon is up")
        return 0

    ensure_daemon()

    if args.cmd == "register":
        r = request({"op": "register", "name": _me(args), "provider": args.provider,
                     "model": args.model, "effort": args.effort,
                     "workspace": args.workspace, "pid": args.pid or os.getpid()})
        print(json.dumps(r) if not r.get("ok") else f"registered {r['name']}")
    elif args.cmd == "whoami":
        print(_me(args))
    elif args.cmd == "deregister":
        print(request({"op": "deregister", "name": _me(args)}))
    elif args.cmd == "list":
        r = request({"op": "list", "me": os.environ.get("AGENTBUS_NAME")})
        if args.json:
            print(json.dumps(r, indent=2)); return 0
        if not r.get("ok"):
            print(r); return 1
        if not r["agents"]:
            print("(no agents on the bus)"); return 0
        for a in r["agents"]:
            pend = f"  {a['pending']} msg" if a["pending"] else ""
            print(f"  {a['status']:5} {a['name']:22} {a['provider'] or '?':11} "
                  f"{(a['model'] or '-'):16} {a['effort'] or '-':6} "
                  f"seen {a['last_seen']}s ago{pend}")
    elif args.cmd == "send":
        r = request({"op": "send", "sender": _me(args),
                     "recipient": args.recipient, "body": args.body})
        if r.get("ok"):
            warn = "" if r.get("recipient_known") else "  (recipient not registered yet)"
            print(f"sent {r['id']} -> {args.recipient}{warn}")
        else:
            print(r); return 1
    elif args.cmd == "recv":
        r = request({"op": "recv", "me": _me(args), "peek": args.peek})
        if args.json:
            print(json.dumps(r, indent=2)); return 0
        if not r["messages"]:
            print("(no messages)"); return 0
        for m in r["messages"]:
            print(f"[{m['from']}] {m['body']}")
    elif args.cmd == "history":
        r = request({"op": "history", "me": _me(args), "limit": args.limit})
        for m in reversed(r.get("messages", [])):
            arrow = "->" if m["from"] == _me(args) else "<-"
            other = m["to"] if m["from"] == _me(args) else m["from"]
            print(f"{arrow} {other}: {m['body']}")
    elif args.cmd == "spawn":
        names = [n.strip() for n in args.names.split(",")] if args.names else None
        r = request({"op": "spawn", "sender": _me(args), "provider": args.provider,
                     "model": args.model, "effort": args.effort,
                     "workspace": args.workspace, "prompt": args.prompt,
                     "count": args.count, "names": names, "backend": args.backend,
                     "background": args.background, "execute": args.execute}, timeout=30)
        if not r.get("ok"):
            print(json.dumps(r, indent=2)); return 1
        head = "LAUNCHED" if r["executed"] else "PLAN (dry-run; pass --execute to launch)"
        print(f"{head}: {r['count']} agent(s)")
        for a in r["agents"]:
            line = f"  {a['name']}  [{a['provider']} {a.get('model') or '-'} " \
                   f"effort={a.get('effort') or '-'}]  ws={a['workspace']}"
            if a.get("launched"):
                line += f"  -> {a['launched']}"
            print(line)
            print(f"      $ {a['command']}")
    elif args.cmd == "spawn-batch":
        raw = args.specs
        if os.path.isfile(raw):
            raw = Path(raw).read_text()
        try:
            specs = json.loads(raw)
        except Exception as e:  # noqa: BLE001
            print(f"bad specs JSON: {e}"); return 1
        if isinstance(specs, dict):
            specs = [specs]
        for s in specs:  # apply shared defaults
            s.setdefault("workspace", args.workspace)
            s.setdefault("prompt", args.prompt)
            s.setdefault("backend", args.backend)
        r = request({"op": "spawn_batch", "sender": _me(args), "specs": specs,
                     "execute": args.execute}, timeout=60)
        if not r.get("ok"):
            print(json.dumps(r, indent=2)); return 1
        head = "LAUNCHED" if r["executed"] else "PLAN (dry-run; pass --execute to launch)"
        print(f"{head}: {r['count']} agent(s) across {len(specs)} spec(s)")
        for a in r["agents"]:
            line = f"  {a['name']}  [{a['provider']} {a.get('model') or '-'} " \
                   f"effort={a.get('effort') or '-'}]  ws={a['workspace']}"
            if a.get("launched"):
                line += f"  -> {a['launched']}"
            print(line)
            print(f"      $ {a['command']}")
    elif args.cmd == "kill":
        r = request({"op": "kill", "name": args.target, "force": args.force})
        if not r.get("ok"):
            print(json.dumps(r)); return 1
        print(f"killed {r['name']}: {r['detail']}; removed from bus")
    return 0


if __name__ == "__main__":
    sys.exit(main())
