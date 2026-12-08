"""Live check of project-skill trust for worktrees on a scratch Hermes home. Costs no model calls.

The scratch home gets its own gateway, kept apart from the real one by its own HERMES_HOME and
HERMES_GATEWAY_LOCK_DIR (the one-gateway-per-host lock), and a stand-in model on loopback that answers every
request with the same text. The script makes two git repos holding the project skill ``verify-scratch``,
trusts one with ``hermes skills trust``, and drives the real tools: a worktree workstream in each repo, then
work_close and work_cleanup, then a third workstream whose worktree is removed by hand. It checks the system
prompt each session sent to the model, its ``/verify`` completions, and the trust list, and stops the gateway.

    <hermes python> scripts/live_trust.py --dir ~/.hermes/cache/scratch/ws-trust
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
SKILL = "verify-scratch"
REPLY = "Scratch turn finished.\nSTATUS: done"
COORD = "local-ws-trust-coord"


class Model(BaseHTTPRequestHandler):
    requests: list[dict] = []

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
        Model.requests.append(body)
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


def git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args], check=True,
                   capture_output=True)


def make_repo(path: Path) -> Path:
    git(path.parent, "init", "-q", "-b", "main", str(path))
    skill = path / ".agents" / "skills" / SKILL / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text(f"---\nname: {SKILL}\ndescription: Use to verify the scratch project.\n---\n\nRun it.\n")
    git(path, "add", ".")
    git(path, "commit", "-q", "-m", "init")
    return path.resolve()


def hermes(*args: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(["hermes", *args], capture_output=True, text=True, timeout=timeout,
                          stdin=subprocess.DEVNULL)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True, help="the folder to make this run's own folder in")
    parent = Path(os.path.expanduser(ap.parse_args().dir)).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="live-trust-", dir=parent))  # new: nothing in --dir is touched
    print("run folder:", work, flush=True)
    (work / "repos").mkdir()
    home, locks = work / "home", work / "locks"
    home.mkdir()
    locks.mkdir()
    os.environ["HERMES_HOME"], os.environ["HERMES_GATEWAY_LOCK_DIR"] = str(home), str(locks)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    (home / "config.yaml").write_text(
        f"model:\n  default: fake-model\n  provider: custom\n"
        f"  base_url: http://127.0.0.1:{server.server_address[1]}/v1\n  api_key: scratch\n")
    trusted, untrusted = make_repo(work / "repos" / "trusted"), make_repo(work / "repos" / "untrusted")
    assert hermes("skills", "trust", str(trusted)).returncode == 0

    with open(work / "gateway.log", "w") as log:
        gateway = subprocess.Popen(["hermes", "gateway", "run"], stdout=log, stderr=subprocess.STDOUT,
                                   stdin=subprocess.DEVNULL)
    try:
        deadline = time.time() + 90
        while hermes("gateway", "attach", "--json").returncode != 0:
            if gateway.poll() is not None or time.time() > deadline:
                raise SystemExit(f"the scratch gateway didn't start; see {work / 'gateway.log'}")
            time.sleep(2)
        return check(home, trusted, untrusted)
    finally:
        gateway.terminate()
        try:
            gateway.wait(30)
        except subprocess.TimeoutExpired:
            gateway.kill()
        server.shutdown()


def check(home: Path, trusted: Path, untrusted: Path) -> int:
    spec = importlib.util.spec_from_file_location("hermes_workstreams", ROOT / "__init__.py",
                                                  submodule_search_locations=[str(ROOT)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_workstreams"] = pkg
    spec.loader.exec_module(pkg)
    from hermes_cli.config import load_config

    from hermes_workstreams.runtime import Runtime
    from hermes_workstreams.tools import Tools

    rt = Runtime(home, settings=lambda k, d: {"cleanup_after_hours": 0}.get(k, d), start_thread=False)
    tools = Tools(lambda: rt, lambda: "")
    failures: list[str] = []

    def expect(ok: bool, what: str, seen: object) -> None:
        print(f"{'ok  ' if ok else 'FAIL'} {what}: {json.dumps(seen, default=str)[:400]}", flush=True)
        if not ok:
            failures.append(what)

    def listed() -> list[str]:
        return list((load_config().get("skills") or {}).get("trusted_project_dirs") or [])

    def call(name: str, **args: object) -> dict:
        out = json.loads(getattr(tools, name)(args, session_id=COORD))
        assert out["ok"], out
        return out

    def first_prompt(cwd: str, timeout: float = 180) -> str:
        deadline = time.time() + timeout
        while time.time() < deadline:
            for body in list(Model.requests):
                system = "\n".join(str(m.get("content")) for m in body.get("messages") or ()
                                   if m.get("role") == "system")
                if body.get("tools") and cwd in system:
                    return system
            time.sleep(1)
        raise SystemExit(f"no model request came from a session in {cwd}")

    def settle(sid: str) -> list[str]:
        deadline = time.time() + 120
        with rt.gateway.connection() as conn:
            while conn.resume(sid).get("running") and time.time() < deadline:
                time.sleep(1)
            items = (conn.call("complete.slash", {"text": "/verify", "session_id": sid}) or {}).get("items", [])
        return [str(i.get("text") or i.get("display") or "") for i in items]

    before = listed()
    expect(before == [str(trusted)], "the trust list starts with the trusted checkout only", before)
    w1 = rt.store.get(call("work_start", title="trusted repo", instructions="Say done.", cwd=str(trusted),
                           worktree=True)["started"]["ref"])
    own = os.path.realpath(w1.worktree) + os.sep + "."  # the plugin's spelling of its own entry
    expect(listed() == [str(trusted), own], "work_start put the trusted repo's worktree on the list", listed())
    w2 = rt.store.get(call("work_start", title="untrusted repo", instructions="Say done.", cwd=str(untrusted),
                           worktree=True)["started"]["ref"])
    expect(w2.worktree not in listed(), "work_start left the untrusted repo's worktree off the list", listed())
    for ws, want in ((w1, True), (w2, False)):
        prompt = first_prompt(ws.worktree)
        expect((SKILL in prompt) == want, f"{ws.ref}'s system prompt {'lists' if want else 'lacks'} {SKILL}",
               ws.worktree)
        completions = settle(ws.session_id)
        expect((SKILL in completions) == want, f"{ws.ref}'s /verify completions", completions)
    for ws in (w1, w2):
        call("work_close", ref=ws.ref)
    dry = {r["ref"]: r for r in call("work_cleanup")["workstreams"]}
    expect(dry[w1.ref].get("trust") == "would untrust" and own in listed(),
           "the dry run says it would untrust and changes nothing", dry[w1.ref])
    done = {r["ref"]: r for r in call("work_cleanup", confirm=True)["workstreams"]}
    expect(done[w1.ref]["action"] == "removed" and done[w1.ref].get("trust") == "untrusted",
           f"cleanup removed {w1.ref}'s worktree and its trust", done[w1.ref])
    expect(done[w2.ref]["action"] == "removed" and "trust" not in done[w2.ref],
           f"cleanup removed {w2.ref}'s worktree, which was never trusted", done[w2.ref])
    expect(listed() == [str(trusted)], "the list is back to the trusted checkout", listed())

    w3 = rt.store.get(call("work_start", title="removed by hand", instructions="Say done.", cwd=str(trusted),
                           worktree=True)["started"]["ref"])
    settle(w3.session_id)
    git(trusted, "worktree", "remove", w3.worktree)
    call("work_close", ref=w3.ref)
    [item] = call("work_cleanup", ref=w3.ref, confirm=True)["workstreams"]
    expect(item["action"] == "none" and item.get("trust") == "untrusted",
           f"cleanup untrusted {w3.ref}'s worktree, removed by hand", item)
    expect(listed() == before, "the trust list ends as it began", listed())
    print(f"{'PASSED' if not failures else 'FAILED: ' + '; '.join(failures)}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
