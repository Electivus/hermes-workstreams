"""Live check that a rotating compaction leaves a workstream and its coordinator themselves.

No call reaches a real model. A scratch Hermes home with ``compression.in_place: false`` (a compaction gives the
session a new id) is served by a scratch gateway, kept apart from the real one by its own HERMES_HOME and
HERMES_GATEWAY_LOCK_DIR, with a stand-in model on loopback. The plugin folder given by ``--plugin`` (this checkout's
by default) is installed and enabled. The script starts a workstream from a coordinator chat, grows both chats,
compacts the workstream and then the coordinator with ``session.mutate compress``, and checks what the plugin does
afterwards: the registry keeps the first ids, a work_send reaches the workstream, the turn after the compaction
counts, the workstream's own work_start is refused, and the coordinator still steers it and gets its update.

    <hermes python> scripts/live_compaction.py --dir ~/.hermes/cache/scratch/ws-compaction [--plugin <dir>]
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
REPLY = "Noted.\nSTATUS: done"
FILLER = "synthetic long context. " * 140


class Model(BaseHTTPRequestHandler):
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

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        usage = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        if not body.get("stream"):
            self._send(json.dumps({"id": "c1", "object": "chat.completion", "created": int(time.time()),
                                   "model": "fake-model", "usage": usage, "choices": [{
                                       "index": 0, "finish_reason": "stop",
                                       "message": {"role": "assistant", "content": REPLY}}]}).encode(),
                       "application/json")
            return
        events = [{"delta": {"role": "assistant", "content": REPLY}, "finish_reason": None},
                  {"delta": {}, "finish_reason": "stop"}]
        chunks = [{"id": "c1", "object": "chat.completion.chunk", "created": int(time.time()), "model": "fake-model",
                   "choices": [{"index": 0, **e}], **({"usage": usage} if i else {})} for i, e in enumerate(events)]
        self._send(b"".join(f"data: {json.dumps(c)}\n\n".encode() for c in chunks) + b"data: [DONE]\n\n",
                   "text/event-stream")


def hermes(home: Path, *args: str, timeout: float = 120) -> subprocess.CompletedProcess:
    return subprocess.run(["hermes", *args], capture_output=True, text=True, timeout=timeout,
                          stdin=subprocess.DEVNULL, env={**os.environ, "HERMES_HOME": str(home)})


def until(what: str, probe: Any, timeout: float = 120) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if value := probe():
            return value
        time.sleep(0.5)
    print(f"     timed out waiting for {what}", flush=True)
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True, help="the folder to make this run's own folder in")
    ap.add_argument("--plugin", default=str(ROOT), help="the plugin folder to install (default: this checkout's)")
    args = ap.parse_args()
    parent = Path(os.path.expanduser(args.dir)).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="live-compaction-", dir=parent))  # new: nothing in --dir is touched
    print("run folder:", work, flush=True)
    home, locks = work / "home", work / "locks"
    for folder in (home, locks, work / "coord", work / "project"):
        folder.mkdir()
    os.environ["HERMES_HOME"], os.environ["HERMES_GATEWAY_LOCK_DIR"] = str(home), str(locks)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    (home / "config.yaml").write_text(
        f"model:\n  default: fake-model\n  provider: custom\n"
        f"  base_url: http://127.0.0.1:{server.server_address[1]}/v1\n  api_key: scratch\n"
        "auxiliary:\n  title_generation:\n    enabled: false\n"
        "compression:\n  in_place: false\n  protect_first_n: 1\n  protect_last_n: 2\n"
        "plugins:\n  enabled:\n    - workstreams\n  entries:\n    workstreams:\n      settings:\n"
        "        batch_seconds: 1\n        busy_hold_seconds: 5\n")
    shutil.copytree(args.plugin, home / "plugins" / "workstreams", ignore=shutil.ignore_patterns("__pycache__"))

    spec = importlib.util.spec_from_file_location("hermes_workstreams", Path(args.plugin) / "__init__.py",
                                                  submodule_search_locations=[str(args.plugin)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_workstreams"] = pkg
    spec.loader.exec_module(pkg)
    from hermes_workstreams.gateway_client import Gateway, GatewayError
    from hermes_workstreams.runtime import Runtime, data_dir
    from hermes_workstreams.tools import Tools

    with open(work / "gateway.log", "w") as log:
        gateway = subprocess.Popen(["hermes", "gateway", "run"], stdout=log, stderr=subprocess.STDOUT,
                                   stdin=subprocess.DEVNULL)
    failures: list[str] = []

    def expect(ok: bool, what: str, seen: object = "") -> None:
        print(f"{'ok  ' if ok else 'FAIL'} {what}: {json.dumps(seen, default=str)[:400]}", flush=True)
        if not ok:
            failures.append(what)

    try:
        deadline = time.time() + 120
        while hermes(home, "gateway", "attach", "--json").returncode != 0:
            if gateway.poll() is not None or time.time() > deadline:
                raise SystemExit(f"the scratch gateway didn't start; see {work / 'gateway.log'}")
            time.sleep(1)

        with Gateway(home).connection() as conn:
            made = conn.create_session(cwd=str(work / "coord"), title="coordinator")
        coord = str(made.get("stored_session_id") or made.get("session_id"))
        rt = Runtime(home, settings=lambda k, d: d, start_thread=False)
        tools = Tools(lambda: rt, lambda: "")

        def call(name: str, sid: str = coord, **kw: object) -> dict:
            out = json.loads(getattr(tools, name)(kw, session_id=sid))
            print(f"     {name} from {sid[:16]}: {json.dumps(out, default=str)[:300]}", flush=True)
            return out

        def idle(sid: str) -> bool:
            with Gateway(home).connection() as conn:
                return not conn.resume(sid).get("running")

        def compress(sid: str) -> str:
            for _ in range(20):  # an update turn can start between the idle check and the compress
                until("the chat idle", lambda: idle(sid))
                try:
                    with Gateway(home).connection() as conn:
                        done = conn.mutate(sid, "compress", conn.resume(sid), {"focus": ""})
                    break
                except GatewayError as exc:
                    if "session_busy" not in str(exc):
                        raise
                    time.sleep(1)
            else:
                raise SystemExit(f"{sid} stayed busy")
            print(f"     compress {sid[:16]}: {json.dumps(done, default=str)[:300]}", flush=True)
            return str(done.get("target_session_id") or "")

        def aliases() -> dict[str, str]:
            with sqlite3.connect(data_dir(home) / "workstreams.db") as db:
                try:
                    return dict(db.execute("SELECT session_id, previous FROM aliases"))
                except sqlite3.OperationalError:  # a registry without the table (before 0.2.14)
                    return {}

        started = call("work_start", cwd=str(work / "project"), title="compaction check", instructions="Begin.")
        if not started.get("ok"):
            raise SystemExit("work_start failed")
        worker = rt.store.get("W1").session_id
        until("the brief's turn", lambda: rt.store.get("W1").turns >= 1)
        for n in range(6):  # grows the workstream, and the coordinator through the updates it wakes with
            until("the workstream idle", lambda: idle(worker))
            call("work_send", ref="W1", text=f"round {n}: {FILLER}")
            until(f"turn {n + 2}", lambda n=n: rt.store.get("W1").turns >= n + 2)
        until("the workstream idle", lambda: idle(worker))
        until("the coordinator idle", lambda: idle(coord))

        newer = compress(worker)
        expect(bool(newer) and newer != worker, "compress gave the workstream a new id", newer)
        until("the alias", lambda: aliases().get(newer), 30)
        ws = rt.store.get("W1")
        expect(ws.session_id == worker and aliases().get(newer) == worker,
               "the registry keeps the workstream's first id and records the new one as its alias",
               {"row": ws.session_id, "aliases": aliases()})
        before = ws.turns
        sent = call("work_send", ref="W1", text="turn after the compaction")
        expect(bool(sent.get("ok")), "work_send reaches the compacted workstream", sent)
        counted = until("the turn after the compaction", lambda: rt.store.get("W1").turns > before)
        expect(bool(counted), "the turn after the compaction counts", rt.store.get("W1").turns)
        nested = call("work_start", sid=newer, cwd=str(work / "project"), title="nested", instructions="x")
        expect(not nested.get("ok") and "can't start workstreams" in str(nested.get("error"))
               and rt.store.get("W2") is None, "the compacted workstream's own work_start is refused", nested)

        until("the workstream idle", lambda: idle(worker))
        until("the coordinator idle", lambda: idle(coord))
        newer_coord = compress(coord)
        expect(bool(newer_coord) and newer_coord != coord, "compress gave the coordinator a new id", newer_coord)
        until("the coordinator's alias", lambda: aliases().get(newer_coord), 30)
        expect(rt.store.get("W1").coordinator_sid == coord, "the registry keeps the coordinator's first id",
               rt.store.get("W1").coordinator_sid)
        listed = call("work_list", sid=newer_coord)
        expect([w["ref"] for w in listed.get("workstreams", [])] == ["W1"],
               "the compacted coordinator lists its workstream", listed)
        def outbox(after: int) -> list[dict]:
            with sqlite3.connect(data_dir(home) / "workstreams.db") as db:
                db.row_factory = sqlite3.Row
                return [dict(r) for r in db.execute("SELECT id, coordinator_sid, delivered_at, attempts, last_error"
                                                    " FROM outbox WHERE id > ? ORDER BY id", (after,))]

        before, mark = rt.store.get("W1").turns, max((r["id"] for r in outbox(0)), default=0)
        sent = call("work_send", sid=newer_coord, ref="W1", text="from the compacted coordinator")
        expect(bool(sent.get("ok")), "the compacted coordinator steers its workstream", sent)
        until("that turn", lambda: rt.store.get("W1").turns > before)

        def last_update() -> dict | None:
            rows = outbox(mark)
            return rows[-1] if rows and (rows[-1]["delivered_at"] or rows[-1]["attempts"]) else None

        update = until("the update of that turn", last_update, 90)
        expect(bool(update and update["delivered_at"] and not update["attempts"]),
               "that turn's update reaches the compacted coordinator at the first attempt", update)
        print("PASSED" if not failures else f"FAILED: {failures}", flush=True)
        return 0 if not failures else 1
    finally:
        gateway.terminate()
        try:
            gateway.wait(60)
        except subprocess.TimeoutExpired:
            gateway.kill()
            gateway.wait()
        server.shutdown()


if __name__ == "__main__":
    sys.exit(main())
