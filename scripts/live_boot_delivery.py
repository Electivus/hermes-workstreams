"""Live check that an update left in the outbox across a gateway restart goes out once the gateway is back.

No call reaches a real model. A scratch Hermes home with two more profiles (``second``, ``third``) is served by one
multiplexed scratch gateway, kept apart from the real one by its own HERMES_HOME and HERMES_GATEWAY_LOCK_DIR,
with a stand-in model on loopback. The plugin folder given by ``--plugin`` (this checkout's by default) is
installed in every profile. The default profile and ``second`` each get a coordinator chat and a workstream row;
``third`` gets nothing. With the gateway stopped, one update per coordinator goes into its profile's outbox; the
gateway starts again and nobody opens a chat. The script reports when each update was delivered, and checks that
``third`` still has no registry.

    <hermes python> scripts/live_boot_delivery.py --dir ~/.hermes/cache/scratch/ws-boot [--plugin <dir>]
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

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
REPLY = "Noted.\nSTATUS: done"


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


class ScratchGateway:
    def __init__(self, work: Path, homes: list[Path]) -> None:
        self.work, self.homes, self.proc, self.runs = work, homes, None, 0

    def start(self) -> float:
        self.runs += 1
        log = open(self.work / f"gateway-{self.runs}.log", "w")  # closed with the process
        started = time.time()
        self.proc = subprocess.Popen(["hermes", "gateway", "run"], stdout=log, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL)
        return started

    def wait_ready(self) -> None:
        deadline = time.time() + 120
        for home in self.homes:
            while hermes(home, "gateway", "attach", "--json", timeout=60).returncode != 0:
                if self.proc.poll() is not None or time.time() > deadline:
                    raise SystemExit(f"the scratch gateway didn't serve {home}; see {self.work}")
                time.sleep(1)

    def stop(self) -> None:
        if self.proc is None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(60)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc = None


def pending(db: Path) -> list[dict]:
    with sqlite3.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(
            "SELECT id, coordinator_sid, created_at, delivered_at, attempts, last_error FROM outbox")]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True, help="the folder to make this run's own folder in")
    ap.add_argument("--plugin", default=str(ROOT), help="the plugin folder to install (default: this checkout's)")
    ap.add_argument("--wait", type=float, default=90.0, help="seconds to wait for delivery after the restart")
    args = ap.parse_args()
    parent = Path(os.path.expanduser(args.dir)).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="live-boot-", dir=parent))  # new: nothing in --dir is touched
    print("run folder:", work, flush=True)
    home, locks = work / "home", work / "locks"
    homes = {"default": home, "second": home / "profiles" / "second", "third": home / "profiles" / "third"}
    locks.mkdir()
    os.environ["HERMES_HOME"], os.environ["HERMES_GATEWAY_LOCK_DIR"] = str(home), str(locks)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    for profile_home in homes.values():
        profile_home.mkdir(parents=True)
        (profile_home / "config.yaml").write_text(
            f"model:\n  default: fake-model\n  provider: custom\n"
            f"  base_url: http://127.0.0.1:{server.server_address[1]}/v1\n  api_key: scratch\n")
        shutil.copytree(args.plugin, profile_home / "plugins" / "workstreams",
                        ignore=shutil.ignore_patterns("__pycache__"))
        done = hermes(profile_home, "plugins", "enable", "workstreams")
        assert done.returncode == 0, done.stdout + done.stderr

    spec = importlib.util.spec_from_file_location("hermes_workstreams", Path(args.plugin) / "__init__.py",
                                                  submodule_search_locations=[str(args.plugin)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_workstreams"] = pkg
    spec.loader.exec_module(pkg)
    from hermes_workstreams.gateway_client import Gateway
    from hermes_workstreams.runtime import data_dir
    from hermes_workstreams.store import Store

    gateway = ScratchGateway(work, [homes["default"], homes["second"]])
    gateway.start()
    try:
        gateway.wait_ready()
        coords = {}
        for name in ("default", "second"):
            with Gateway(homes[name]).connection() as conn:
                coords[name] = conn.create_session(cwd=str(work), title=f"coordinator {name}")["session_id"]
        gateway.stop()

        for name, coord in coords.items():
            store = Store(data_dir(homes[name]) / "workstreams.db")
            ws = store.create(coordinator_sid=coord, title=f"left over in {name}", instructions="i", cwd=str(work))
            store.update(ws.ref, session_id=f"local-gone-{name}", status="running")
            store.enqueue(coordinator_sid=coord, ref=ws.ref, kind="interrupted")

        booted = gateway.start()
        gateway.wait_ready()
        ready = time.time() - booted
        results: dict[str, dict] = {}
        while time.time() - booted < args.wait:
            for name in coords:
                [row] = pending(data_dir(homes[name]) / "workstreams.db")
                results[name] = {**row, "delivered_after_boot_s": None if row["delivered_at"] is None
                                 else round(row["delivered_at"] - booted, 1)}
            if all(r["delivered_at"] is not None for r in results.values()):
                break
            time.sleep(0.5)
        third = data_dir(homes["third"]).exists()
        print(json.dumps({"plugin": str(args.plugin), "gateway_ready_after_boot_s": round(ready, 1),
                          "profiles": {k: {"coordinator": coords[k], **{f: v[f] for f in (
                              "delivered_after_boot_s", "attempts", "last_error")}} for k, v in results.items()},
                          "third_has_registry": third}, indent=2), flush=True)
        ok = all(r["delivered_at"] is not None for r in results.values()) and not third
        print("PASSED" if ok else "FAILED", flush=True)
        return 0 if ok else 1
    finally:
        gateway.stop()
        server.shutdown()


if __name__ == "__main__":
    sys.exit(main())
