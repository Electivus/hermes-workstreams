"""Check cross-profile workstreams on a scratch Hermes root. No call reaches a real model.

A new folder of this run's own inside ``--dir`` holds everything: ``HOME``, ``HERMES_HOME`` (the root),
``HERMES_GATEWAY_LOCK_DIR`` and the projects, so the real Hermes, its gateway and its profiles are never touched.
``hermes profile create`` makes two profiles in the scratch root, matching a multiplexed installation:

- ``worker``, cloned from the root, with a SOUL and a memory of its own, and its ``plugins/workstreams`` a link to
  the root's;
- ``standalone``, cloned too, with ``gateway.standalone: true``, so the multiplexed gateway doesn't serve it.

The plugin folder given by ``--plugin`` (this checkout's by default) is installed in the root. The root's config sets
``plugins.entries.workstreams.settings.profile: worker``. One gateway serves the root and ``worker``, with a
stand-in model on loopback.

The coordinator chat in the root asks its model for a workstream; the stand-in model answers with a ``work_start``
call without ``profile``, which the root's copy of the plugin runs inside the gateway with the real setting. The
workstream's brief asks for ``printenv HERMES_HOME``, which the stand-in model runs with the terminal tool. The script
then drives the coordinator's tools from this process (as ``live_trust.py`` does) and checks: where the session is
stored, which SOUL and memory its prompt carries, the HERMES_HOME its tools see, that its turn reaches the coordinator
chat as an update, the refusals (a profile that doesn't exist, one the gateway doesn't serve), a workstream kept in
the coordinator's profile, a compaction of the workstream and a gateway restart.

Run it with Hermes's Python and dependencies, network denied but loopback (``sandbox-exec`` on macOS), e.g.:

    sandbox-exec -f loopback.sb <hermes python> -I -c "import sys, runpy; sys.path.insert(0, '<hermes-agent>');
      import hermes_bootstrap; sys.argv = ['live_profiles.py', '--dir', '<scratch>']; runpy.run_path(
      'scripts/live_profiles.py', run_name='__main__')"
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
REPLY = "Scratch turn finished.\nSTATUS: done"
START = "START-A-WORKSTREAM"
PRINT_HOME = "PRINT-HERMES-HOME"
SOUL = {"default": "SOUL-MARKER-COORDINATOR", "worker": "SOUL-MARKER-WORKER"}
MEMORY = {"default": "MEMORY-MARKER-COORDINATOR", "worker": "MEMORY-MARKER-WORKER"}
FILLER = "synthetic long context. " * 140


def _text(message: dict) -> str:
    content = message.get("content")
    if isinstance(content, list):
        return "\n".join(str(part.get("text", "")) for part in content if isinstance(part, dict))
    return str(content or "")


class Model(BaseHTTPRequestHandler):
    """A stand-in for an OpenAI-compatible model: plain replies, a ``work_start`` call when the coordinator is asked to
    START, and a ``terminal`` call when a workstream is asked to PRINT its HERMES_HOME."""

    requests: list[dict] = []
    project = ""

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _send(self, body: bytes, kind: str) -> None:
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        self._send(json.dumps({"object": "list", "data": [{"id": "fake-model", "object": "model"}]}).encode(),
                   "application/json")

    def _call(self, body: dict) -> tuple[str, dict] | None:
        messages = body.get("messages") or []
        if not messages or messages[-1].get("role") != "user":
            return None
        tools = {(t.get("function") or {}).get("name") for t in body.get("tools") or ()}
        text = _text(messages[-1])
        if START in text and "work_start" in tools:
            return "work_start", {"title": "in worker", "cwd": Model.project,
                                  "instructions": f"{PRINT_HOME}: run printenv HERMES_HOME, then report."}
        if PRINT_HOME in text and "terminal" in tools:
            return "terminal", {"command": "printenv HERMES_HOME"}
        return None

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        Model.requests.append(body)
        call = self._call(body)
        usage = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        now = int(time.time())
        if call is not None:
            tool_call = {"id": f"call-{len(Model.requests)}", "type": "function",
                         "function": {"name": call[0], "arguments": json.dumps(call[1])}}
            message, finish = {"role": "assistant", "content": None, "tool_calls": [tool_call]}, "tool_calls"
            delta = {"role": "assistant", "content": None, "tool_calls": [{"index": 0, **tool_call}]}
        else:
            user = next((_text(m) for m in reversed(body.get("messages") or []) if m["role"] == "user"), "")
            tag = next((s for s in ("after the compaction", "after the restart") if s in user), "")
            reply = f"Receipt {tag}.\n{REPLY}" if tag and not user.startswith("[workstreams update:") else REPLY
            message, finish = {"role": "assistant", "content": reply}, "stop"
            delta = {"role": "assistant", "content": reply}
        try:
            if not body.get("stream"):
                self._send(json.dumps({"id": "c1", "object": "chat.completion", "created": now, "model": "fake-model",
                                       "usage": usage, "choices": [{"index": 0, "finish_reason": finish,
                                                                    "message": message}]}).encode(),
                           "application/json")
                return
            events = [{"delta": delta, "finish_reason": None}, {"delta": {}, "finish_reason": finish}]
            chunks = [{"id": "c1", "object": "chat.completion.chunk", "created": now, "model": "fake-model",
                       "choices": [{"index": 0, **e}], **({"usage": usage} if i else {})} for i, e in enumerate(events)]
            self._send(b"".join(f"data: {json.dumps(c)}\n\n".encode() for c in chunks) + b"data: [DONE]\n\n",
                       "text/event-stream")
        except OSError:  # the client hung up
            pass


def hermes(*args: str, home: Path | None = None, timeout: float = 180) -> subprocess.CompletedProcess:
    env = {**os.environ, **({"HERMES_HOME": str(home)} if home else {})}
    return subprocess.run(["hermes", *args], capture_output=True, text=True, timeout=timeout,
                          stdin=subprocess.DEVNULL, env=env)


def config(port: int, *, profile: str = "", standalone: bool = False) -> str:
    return (f"model:\n  default: fake-model\n  provider: custom\n  base_url: http://127.0.0.1:{port}/v1\n"
            "  api_key: scratch\nauxiliary:\n  title_generation:\n    enabled: false\n"
            "tools:\n  tool_search:\n    enabled: 'off'\n"
            "platform_toolsets:\n  desktop: [workstreams, terminal]\n  cli: [workstreams, terminal]\n"
            "compression:\n  in_place: false\n  protect_first_n: 1\n  protect_last_n: 2\n"
            + ("gateway:\n  standalone: true\n" if standalone else "")
            + "plugins:\n  enabled:\n    - workstreams\n  entries:\n    workstreams:\n      settings:\n"
            "        batch_seconds: 1\n        busy_hold_seconds: 5\n"
            + (f"        profile: {profile}\n" if profile else ""))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True, help="the folder to make this run's own folder in")
    ap.add_argument("--plugin", default=str(ROOT), help="the plugin folder to install (default: this checkout's)")
    args = ap.parse_args()
    parent = Path(os.path.expanduser(args.dir)).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="live-profiles-", dir=parent))  # new: nothing in --dir is touched
    print("run folder:", work, flush=True)
    root, locks = work / "hermes", work / "locks"
    for folder in (work / "home", root, locks, work / "coord", work / "proj-worker", work / "proj-here"):
        folder.mkdir()
    os.environ.update(HOME=str(work / "home"), HERMES_HOME=str(root), HERMES_GATEWAY_LOCK_DIR=str(locks))
    Model.project = str(work / "proj-worker")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    (root / "config.yaml").write_text(config(port, profile="worker"))
    (root / "SOUL.md").write_text(f"You are the default profile. {SOUL['default']}\n")
    (root / "memories").mkdir()
    (root / "memories" / "MEMORY.md").write_text(f"{MEMORY['default']}\n")
    shutil.copytree(args.plugin, root / "plugins" / "workstreams", ignore=shutil.ignore_patterns("__pycache__"))

    worker, standalone = root / "profiles" / "worker", root / "profiles" / "standalone"
    for name in ("worker", "standalone"):
        made = hermes("profile", "create", name, "--clone-from", "default", "--no-alias", home=root)
        print(f"     hermes profile create {name}: exit {made.returncode} {made.stdout.strip()[-200:]!r}"
              f" {made.stderr.strip()[-300:]!r}", flush=True)
        if made.returncode != 0:
            raise SystemExit(f"hermes profile create {name} failed")
    (worker / "config.yaml").write_text(config(port))
    (worker / "SOUL.md").write_text(f"You are the worker profile. {SOUL['worker']}\n")
    (worker / "memories").mkdir(exist_ok=True)
    (worker / "memories" / "MEMORY.md").write_text(f"{MEMORY['worker']}\n")
    (standalone / "config.yaml").write_text(config(port, standalone=True))
    for home in (worker, standalone):
        plugin = home / "plugins" / "workstreams"
        if plugin.is_symlink() or plugin.is_file():
            plugin.unlink()
        elif plugin.exists():
            shutil.rmtree(plugin)
        plugin.parent.mkdir(parents=True, exist_ok=True)
        plugin.symlink_to(root / "plugins" / "workstreams", target_is_directory=True)
    for home in (root, worker):
        listed = hermes("plugins", "list", home=home).stdout.splitlines()
        print(f"     plugins in {home.name}: {[' '.join(r.split()) for r in listed if 'workstreams' in r]}", flush=True)

    try:
        start_gateway(work, root, worker)
        return check(work, root, worker, standalone, Path(args.plugin),
                     lambda: restart(gateway_box, work, root, worker))
    finally:
        if gateway_box:
            stop_gateway(gateway_box[0])
        server.shutdown()


gateway_box: list[subprocess.Popen] = []


def start_gateway(work: Path, root: Path, worker: Path) -> subprocess.Popen:
    # Start the real CLI with a private lifetime pipe. EOF ends only our child, without a system signal.
    cmd = json.loads(hermes("--print-runtime-command", home=root).stdout)
    i = cmd.index("-c") + 1
    cmd[i] = ("import os, threading; "
              "threading.Thread(target=lambda: (os.read(0, 1), os._exit(0)), daemon=True).start(); " + cmd[i])
    with open(work / "gateway.log", "a") as log:
        gateway = subprocess.Popen([*cmd, "gateway", "run"], stdout=log, stderr=subprocess.STDOUT,
                                   stdin=subprocess.PIPE, env={**os.environ, "HERMES_HOME": str(root)})
    gateway_box[:] = [gateway]
    deadline = time.time() + 180
    for home in (root, worker):
        while hermes("gateway", "attach", "--json", home=home, timeout=60).returncode != 0:
            if gateway.poll() is not None or time.time() > deadline:
                raise SystemExit(f"the scratch gateway didn't serve {home.name}; see {work / 'gateway.log'}")
            time.sleep(1)
    return gateway


def stop_gateway(gateway: subprocess.Popen) -> None:
    """Stop the scratch gateway this script started (its own child, never another process)."""
    assert gateway.stdin is not None
    gateway.stdin.close()
    gateway.wait(90)


def restart(box: list[subprocess.Popen], work: Path, root: Path, worker: Path) -> None:
    stop_gateway(box[0])
    start_gateway(work, root, worker)


def check(work: Path, root: Path, worker: Path, standalone: Path, plugin: Path, restart_gateway: Any) -> int:
    spec = importlib.util.spec_from_file_location("hermes_workstreams", plugin / "__init__.py",
                                                  submodule_search_locations=[str(plugin)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_workstreams"] = pkg
    spec.loader.exec_module(pkg)
    from hermes_workstreams import texts
    from hermes_workstreams.gateway_client import Gateway, GatewayError
    from hermes_workstreams.runtime import Runtime, data_dir
    from hermes_workstreams.tools import Tools

    failures: list[str] = []

    def expect(ok: bool, what: str, seen: object = "") -> None:
        print(f"{'ok  ' if ok else 'FAIL'} {what}: {json.dumps(seen, default=str)[:500]}", flush=True)
        if not ok:
            failures.append(what)

    def until(what: str, probe: Any, timeout: float = 180) -> Any:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if value := probe():
                return value
            time.sleep(0.5)
        print(f"     timed out waiting for {what}", flush=True)
        return None

    def bodies_of(cwd: Path) -> list[dict]:
        """The model requests of the chat whose folder is ``cwd`` (its system prompt names it)."""
        out = []
        for body in list(Model.requests):
            system = "\n".join(_text(m) for m in body.get("messages") or () if m.get("role") == "system")
            if body.get("tools") and str(cwd) in system:
                out.append(body)
        return out

    def system_of(cwd: Path) -> str:
        bodies = bodies_of(cwd)
        return "\n".join(_text(m) for m in bodies[-1].get("messages") or () if m.get("role") == "system") \
            if bodies else ""

    def markers(system: str) -> list[str]:
        return [line.strip() for line in system.splitlines() if "MARKER" in line]

    def homes_printed(cwd: Path, since: int = 0) -> list[str]:
        """What ``printenv HERMES_HOME`` gave the chat at ``cwd``, from the tool results its model was sent."""
        seen: list[str] = []
        for body in bodies_of(cwd)[since:]:
            m = (body.get("messages") or [{}])[-1]
            if m.get("role") == "tool":
                result = json.loads(_text(m))
                if result.get("exit_code") == 0:
                    seen.append(result["output"].strip())
        return seen

    def stored(home: Path, sid: str) -> bool:
        if not (home / "state.db").exists():
            return False
        with sqlite3.connect(f"file:{home / 'state.db'}?mode=ro", uri=True) as db:
            return db.execute("SELECT 1 FROM sessions WHERE id = ?", (sid,)).fetchone() is not None

    def updates_for(ref: str, title: str, kind: str = "finished a turn") -> list[str]:
        head = f"## {ref} {title!r} {kind}"
        found: list[str] = []
        for body in bodies_of(work / "coord"):
            for m in body.get("messages") or ():
                text = _text(m)
                if m.get("role") == "user" and text.startswith(texts.UPDATE_HEAD) and head in text \
                        and text not in found:
                    found.append(text)
        return found

    def registry(home: Path, sql: str, *params: object) -> list[tuple]:
        path = data_dir(home) / "workstreams.db"
        if not path.exists():
            return []
        with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as db:
            try:
                return db.execute(sql, params).fetchall()
            except sqlite3.OperationalError:
                return []

    def idle(home: Path, sid: str) -> bool:
        with Gateway(home).connection() as conn:
            return not conn.resume(sid).get("running")

    # -- the coordinator's model starts a workstream; the plugin setting sends it to worker -------------------
    with Gateway(worker).connection() as conn:
        previous = conn.create_session(cwd=str(work / "proj-here"), title="W1 · in worker")
        previous_sid = str(previous.get("stored_session_id") or previous.get("session_id"))
    with Gateway(root).connection() as conn:
        made = conn.create_session(cwd=str(work / "coord"), title="coordinator")
        coord = str(made.get("stored_session_id") or made.get("session_id"))
        conn.submit(coord, f"{START}: start a workstream for this.", "live-start-1")
    rt = Runtime(root, settings=lambda k, d: d, start_thread=False)
    tools = Tools(lambda: rt, lambda: "")

    def call(name: str, **kw: object) -> dict:
        out = json.loads(getattr(tools, name)(kw, session_id=coord))
        print(f"     {name}({json.dumps(kw)[:100]}) -> {json.dumps(out, default=str)[:300]}", flush=True)
        return out

    w1 = until("W1 in the coordinator's registry", lambda: (ws := rt.store.get("W1")) and ws.session_id and ws)
    if w1 is None:
        print(f"FAILED: no workstream; see {work / 'gateway.log'}", flush=True)
        return 1
    started = until("work_start tool result", lambda: [
        _text(m) for b in bodies_of(work / "coord") for m in b.get("messages") or ()
        if m.get("role") == "tool" and '"started"' in _text(m)]) or []
    if not hasattr(w1, "home"):
        expect(False, "the coordinator setting sends W1 to worker", {"stored in root": stored(root, w1.session_id)})
        return 1
    expect(w1.home == str(worker.resolve()) and any('"profile": "worker"' in s for s in started),
           "the coordinator's work_start, run in the gateway, read profile: worker from the plugin setting",
           {"home": w1.home, "tool result": started[:1]})
    expect(previous_sid != w1.session_id and stored(worker, previous_sid),
           "a chat with the same title in worker was not reused", previous_sid != w1.session_id)
    expect(stored(worker, w1.session_id) and not stored(root, w1.session_id),
           "W1's session is stored in worker's state.db, not the root's", w1.session_id)
    expect(registry(worker, "SELECT session_id, home FROM links") == [(w1.session_id, str(root.resolve()))]
           and registry(worker, "SELECT COUNT(*) FROM workstreams") == [(0,)],
           "worker's registry links W1's session to the coordinator's home and holds no workstream row",
           registry(worker, "SELECT session_id, home FROM links"))

    ended = until("W1's first turn in the coordinator's registry",
                  lambda: (ws := rt.store.get("W1")) and ws.turns >= 1 and ws.status == "idle" and ws)
    expect(bool(ended) and ended.reported_status == "done" and ended.tool_calls >= 1,
           "worker's copy of the plugin wrote W1's turn into the coordinator's registry",
           ended and {"status": ended.status, "turns": ended.turns, "tool_calls": ended.tool_calls,
                      "last_tool": ended.last_tool})
    system = system_of(work / "proj-worker")
    expect(SOUL["worker"] in system and SOUL["default"] not in system, "W1's system prompt carries worker's SOUL",
           markers(system))
    expect(MEMORY["worker"] in system and MEMORY["default"] not in system,
           "W1 reads worker's memory, not the coordinator's", markers(system))
    printed = homes_printed(work / "proj-worker")
    expect(str(worker.resolve()) in printed,
           "W1's terminal sees worker's HERMES_HOME", printed)
    update = until("W1's update in the coordinator chat", lambda: updates_for("W1", "in worker"))
    expect(bool(update), "W1's turn end reached the coordinator chat (root) as an update", (update or [""])[0][:300])
    coord_system = system_of(work / "coord")
    expect(SOUL["default"] in coord_system and SOUL["worker"] not in coord_system,
           "the coordinator chat runs with the root's SOUL", markers(coord_system))

    read = call("work_read", ref="W1", transcript=True)
    seen = read.get("workstream", {})
    expect(read.get("ok") and seen.get("profile") == "worker" and seen.get("running") is False
           and bool(seen.get("last_messages")), "work_read reads W1's transcript through a worker ticket",
           {k: seen.get(k) for k in ("profile", "running", "transcript_error")})

    # -- refusals: never a start in the coordinator's profile instead -------------------------------------------
    rows = rt.store.for_coordinator(coord, include_closed=True)
    nope = call("work_start", title="nowhere", instructions="x", cwd=str(work / "proj-here"), profile="nope")
    expect(not nope["ok"] and "no Hermes profile 'nope'" in nope["error"] and not (root / "profiles" / "nope").exists(),
           "a profile that doesn't exist is refused", nope.get("error"))
    unserved = call("work_start", title="unserved", instructions="x", cwd=str(work / "proj-here"), profile="standalone")
    expect(not unserved["ok"] and "in profile 'standalone'" in unserved["error"],
           "a profile the gateway doesn't serve is refused", unserved.get("error"))
    expect(rt.store.for_coordinator(coord, include_closed=True) == rows,
           "neither refusal wrote a row in the coordinator's registry", [w.ref for w in rows])

    # -- a workstream kept in the coordinator's profile (profile=""), as in earlier schemas --------------------
    here = call("work_start", title="kept here", instructions="Say done.", cwd=str(work / "proj-here"), profile="")
    w2 = rt.store.get(here["started"]["ref"]) if here.get("ok") else None
    expect(bool(w2) and w2.home == "" and "profile" not in here["started"] and stored(root, w2.session_id)
           and not stored(worker, w2.session_id), "work_start with profile=\"\" runs in the root", here.get("started"))
    if w2 is not None:
        until("W2's turn", lambda: (ws := rt.store.get(w2.ref)) and ws.turns >= 1 and ws.status == "idle")
        system = system_of(work / "proj-here")
        expect(SOUL["default"] in system and SOUL["worker"] not in system, "W2 carries the root's SOUL",
               markers(system))
        expect(bool(until("W2's update", lambda: updates_for(w2.ref, "kept here"))),
               "W2's turn end reached the coordinator chat", "")

    # -- a compaction of W1 in worker ------------------------------------------------------------------------
    for n in range(2):  # grows W1 so there is something to compact
        until("W1 idle", lambda: idle(worker, w1.session_id))
        turns = rt.store.get("W1").turns
        call("work_send", ref="W1", text=f"round {n}: {FILLER}")
        until(f"W1's round {n}", lambda t=turns: rt.store.get("W1").turns > t)
    until("W1 idle", lambda: idle(worker, w1.session_id))
    newer = ""
    for _ in range(20):
        try:
            with Gateway(worker).connection() as conn:
                done = conn.mutate(w1.session_id, "compress", conn.resume(w1.session_id), {"focus": ""})
            newer = str(done.get("target_session_id") or "")
            break
        except GatewayError as exc:
            if "session_busy" not in str(exc):
                raise
            time.sleep(1)
    expect(bool(newer) and newer != w1.session_id, "compress gave W1 a new id", newer)
    alias = until("the alias in worker's registry",
                  lambda: registry(worker, "SELECT previous FROM aliases WHERE session_id = ?", newer), 30)
    expect(alias == [(w1.session_id,)] and rt.store.get("W1").session_id == w1.session_id,
           "worker's registry records the new id as an alias; the coordinator's row keeps the first id",
           {"alias": alias, "row": rt.store.get("W1").session_id})
    before = rt.store.get("W1").turns
    call("work_send", ref="W1", text="the turn after the compaction")
    counted = until("W1's turn after the compaction", lambda: rt.store.get("W1").turns > before)
    expect(bool(counted), "W1's turn after the compaction reaches the coordinator's registry", rt.store.get("W1").turns)
    more = until("its update",
                 lambda: any("Receipt after the compaction." in u for u in updates_for("W1", "in worker")))
    expect(bool(more), "and its update reaches the coordinator chat", len(updates_for("W1", "in worker")))

    # -- a gateway restart -------------------------------------------------------------------------------------
    until("W1 idle", lambda: idle(worker, w1.session_id))
    until("the coordinator idle", lambda: idle(root, coord))
    restart_gateway()
    before = rt.store.get("W1").turns
    bodies_before = len(bodies_of(work / "proj-worker"))
    sent = call("work_send", ref="W1", text=f"{PRINT_HOME} again after the restart")
    expect(bool(sent.get("ok")), "work_send reaches W1 after the restart", sent.get("outcome"))
    counted = until("W1's turn after the restart", lambda: rt.store.get("W1").turns > before)
    expect(bool(counted), "W1's turn after the restart reaches the coordinator's registry", rt.store.get("W1").turns)
    more = until("its update", lambda: any("Receipt after the restart." in u for u in updates_for("W1", "in worker")))
    expect(bool(more), "and its update reaches the coordinator chat", len(updates_for("W1", "in worker")))
    printed = homes_printed(work / "proj-worker", since=bodies_before)
    system = system_of(work / "proj-worker")
    expect(SOUL["worker"] in system and SOUL["default"] not in system and str(worker.resolve()) in printed,
           "after the restart W1 still runs with worker's SOUL and HERMES_HOME", {"souls": markers(system),
                                                                                  "printed": printed[-1:]})
    closed = call("work_close", ref="W1")
    expect(bool(closed.get("ok")), "work_close closes W1", closed.get("closed", {}).get("status"))
    print("PASSED" if not failures else f"FAILED: {failures}", flush=True)
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
