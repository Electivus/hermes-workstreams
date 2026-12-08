"""Live smoke test against the running Hermes gateway (costs a few model calls).

1. Creates a coordinator chat (a normal Desktop session) in a scratch git repo and asks it to call
   ``work_start``.
2. Waits for the workstream to finish, for its update to reach the coordinator as a hidden turn,
   and for the coordinator to answer it.
3. Prints what the registry, both transcripts and the scratch repo show, then (with --cleanup)
   deletes the two sessions and the registry rows of its own coordinator chat.

``HERMES_HOME`` must name the profile the test chats go to (one kept for tests); the script never falls back to
one. Each run makes a folder of its own inside ``--dir`` and prints it (``run folder:``); nothing that existed before
the run is deleted or written over, so the same command can run again, also while an earlier run still goes on.
``--clean <run folder>`` deletes the chats and registry rows of the run that made that folder, on the profile it
recorded, and no file; it changes nothing while the run or a chat of it still works, and it can be repeated.

Run with the Python that runs Hermes (it has ``websockets``):
    HERMES_HOME=<test profile> <hermes python> scripts/live_smoke.py --dir <parent folder> [--cleanup]
    HERMES_HOME=<test profile> <hermes python> scripts/live_smoke.py --clean <run folder>
"""

from __future__ import annotations

import argparse
import fcntl
import importlib.util
import json
import os
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
spec = importlib.util.spec_from_file_location("hermes_workstreams", ROOT / "__init__.py",
                                              submodule_search_locations=[str(ROOT)])
assert spec and spec.loader
pkg = importlib.util.module_from_spec(spec)
sys.modules["hermes_workstreams"] = pkg
spec.loader.exec_module(pkg)
from hermes_workstreams.gateway_client import Gateway, GatewayError, lost_turns, refusal_reason  # noqa: E402
from hermes_workstreams.store import PurgeDeferred, Store  # noqa: E402

RUN_PREFIX = "live-smoke-"
RUN_RECORD = "run.json"
RUN_LOCK = "run.lock"  # held by the run's process from start to end
CLEANUP_PATIENCE = 12  # a run's own cleanup waits up to 2 minutes for its coordinator to answer the last update
held_locks: list[int] = []  # open until the process ends


def profile_home() -> Path:
    home = os.environ.get("HERMES_HOME")
    if not home:
        raise SystemExit("set HERMES_HOME to the home of the profile the test chats go to; this script picks none")
    return Path(home).expanduser().resolve()


def new_run(parent: Path) -> Path:
    """A folder of this run's own inside ``parent`` (made if missing). ``mkdtemp`` creates it under a name nothing
    has, in one step that fails if the name is taken, so nothing that existed before is deleted or written over."""
    parent.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix=RUN_PREFIX, dir=parent))
    hold_lock(os.open(run / RUN_LOCK, os.O_RDONLY | os.O_CREAT | os.O_EXCL, 0o600))
    print("run folder:", run, flush=True)
    return run


def hold_lock(fd: int) -> None:
    """Lock ``fd`` until this process ends. The system lets go of the lock when the process exits or dies, so a
    ``--clean`` from another process can tell a run that still goes on from one that is over."""
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    held_locks.append(fd)


def record_run(run: Path, home: Path, coordinator: str) -> None:
    """Write down where this run's chats are as soon as the first one exists, for a later ``--clean``, with the lock
    file this run holds: a copy of the folder has another one."""
    lock = os.stat(run / RUN_LOCK)
    with open(run / RUN_RECORD, "x") as out:
        json.dump({"hermes_home": str(home), "coordinator": coordinator, "lock": [lock.st_dev, lock.st_ino]}, out)


def recorded_coordinator(run: Path, home: Path) -> str:
    """The coordinator chat the run in folder ``run`` recorded, when that run used ``home``'s profile and its process
    has ended. From here on this process holds the run's lock, so no other ``--clean`` of it runs at the same time."""
    path = run.expanduser().resolve() / RUN_RECORD
    if not path.is_file():
        raise SystemExit(f"{path} is missing: pass the folder a run printed as 'run folder:'. A run that stopped"
                         " before it made its first chat left none to clean")
    record = json.loads(path.read_text())
    if Path(record["hermes_home"]).resolve() != home:
        raise SystemExit(f"that run's chats are on the profile at {record['hermes_home']}; set HERMES_HOME to it")
    try:
        fd = os.open(path.with_name(RUN_LOCK), os.O_RDONLY)
    except FileNotFoundError:
        raise SystemExit(f"{path.parent} has no {RUN_LOCK}: pass the folder a run printed as 'run folder:'") from None
    lock = os.fstat(fd)
    if [lock.st_dev, lock.st_ino] != record.get("lock"):
        os.close(fd)
        raise SystemExit(f"{path.parent} is a copy of a run folder, not the folder its run locks: pass the folder"
                         " the run printed as 'run folder:'")
    try:
        hold_lock(fd)
    except BlockingIOError:
        os.close(fd)
        raise SystemExit("nothing deleted: the run that made this folder is still going (its process holds"
                         f" {path.with_name(RUN_LOCK)}), or another --clean of it is. Let it end, or stop it,"
                         " then run --clean <run folder> again") from None
    return record["coordinator"]


def hermes_argv(home: Path, *args: str) -> list[str]:
    """``hermes`` on ``home``'s profile, pinned as the gateway client pins its attach: a root home gets ``-p default``,
    or the CLI follows the root's sticky ``active_profile`` to another profile."""
    pin = [] if home.parent.name == "profiles" else ["-p", "default"]
    return ["hermes", *pin, *args]


def hermes(home: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(hermes_argv(home, *args), capture_output=True, text=True, stdin=subprocess.DEVNULL,
                          env={**os.environ, "HERMES_HOME": str(home)})


def command_line(home: Path, *args: str) -> str:
    """``hermes <args>`` for a person to run in a shell, on the profile of this run's chats: its HERMES_HOME, pinned
    as ``hermes_argv`` pins this run's own calls."""
    return f"HERMES_HOME={shlex.quote(str(home))} {shlex.join(hermes_argv(home, *args))}"


def rows(path: Path, sql: str, *args):
    if not path.exists():
        return []
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in db.execute(sql, args).fetchall()]
    finally:
        db.close()


def transcript(gw: Gateway, sid: str, limit: int = 20) -> list[dict]:
    with gw.connection() as conn:
        page = conn.transcript(sid, limit=limit, order="latest")
    return [r for r in (page or {}).get("rows", []) if r.get("row_kind") == "message"]


def chat_gone(gw: Gateway, sid: str) -> bool:
    """The gateway says there is no such chat: an earlier cleanup already deleted it."""
    try:
        with gw.connection() as conn:
            conn.resume(sid)
    except GatewayError as exc:
        return refusal_reason(exc) == "not_found"
    except Exception:  # noqa: BLE001 - unknown counts as still there
        return False
    return False


def busy(home: Path, gw: Gateway, chats: list[str]) -> list[str]:
    """What among ``chats`` still works, asked as ``work_cleanup`` asks it: a chat whose ``session.resume`` says it
    runs a turn, waits for an answer or holds a turn a gateway restart lost (``hermes sessions delete`` refuses that one
    too), or one the gateway could not answer about. A chat it no longer has is done."""
    found = []
    for sid in chats:
        try:
            with gw.connection() as conn:
                snap = conn.resume(sid)
        except Exception as exc:  # noqa: BLE001 - any answer but "no such chat" counts as busy
            if not (isinstance(exc, GatewayError) and refusal_reason(exc) == "not_found"):
                found.append(f"{sid}: couldn't confirm it is idle ({exc})")
            continue
        if snap.get("running"):
            found.append(f"{sid} is running a turn")
        elif lost_turns(snap):
            found.append(f"{sid} holds a turn a gateway restart lost"
                         f" (`{command_line(home, 'sessions', 'discard', sid)}` acknowledges it)")
        elif snap.get("prompts"):
            found.append(f"{sid} is waiting for an answer")
    return found


def clean(home: Path, gw: Gateway, coord: str, patience: int = 0) -> int:
    """Delete the chats of the run whose coordinator is ``coord``, then its registry rows. It first reads every chat of
    the run and changes nothing while one still works; ``patience`` is how many times it waits 10 s for them first.
    A chat the gateway no longer has counts as deleted, so a second call finds nothing left and succeeds."""
    registry = home / "plugin-data" / "workstreams" / "workstreams.db"
    store = Store(registry)
    for waited in range(patience + 1):
        registered = store.for_coordinator(coord, include_closed=True, limit=1000)
        chats = [sid for sid in dict.fromkeys([coord, *(w.session_id for w in registered)]) if sid]
        active = busy(home, gw, chats)  # every chat of this run, also a half-started one
        if not active or waited == patience:
            break
        time.sleep(10)
    if active:
        print("nothing deleted: a chat of this run still works or the gateway can't tell (" + "; ".join(active)
              + "). Wait for its turns to end or stop them, or start that profile's gateway again, then run --clean"
              " <run folder> again")
        return 1
    store.begin_test_cleanup(coord)
    deleted = True
    for sid in chats:
        done = hermes(home, "sessions", "delete", sid, "--yes")
        gone = done.returncode == 0 or chat_gone(gw, sid)
        print("delete", sid, "ok" if done.returncode == 0 else "already gone" if gone
              else f"FAILED: {(done.stderr or done.stdout).strip()[:200]}")
        deleted = deleted and gone
    if not deleted:
        print("registry rows kept: a chat of this run could not be deleted")
        return 1
    for row in store.for_coordinator(coord, include_closed=True, limit=1000):
        print("registry rows removed:", row.ref, store.purge(row.ref, coordinator_sid=coord))
    print("cleaned up sessions")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    which = ap.add_mutually_exclusive_group(required=True)
    which.add_argument("--dir", help="the folder to make this run's own folder in")
    which.add_argument("--clean", metavar="RUN_FOLDER", help="delete the chats and registry rows of an earlier run")
    ap.add_argument("--timeout", type=int, default=600)
    ap.add_argument("--cleanup", action="store_true")
    ap.add_argument("--worktree", action="store_true", help="ask for worktree=true")
    a = ap.parse_args()
    home = profile_home()
    if a.clean:
        coord = recorded_coordinator(Path(a.clean), home)
        return clean(home, Gateway(home), coord)
    registry = home / "plugin-data" / "workstreams" / "workstreams.db"
    run = new_run(Path(a.dir).expanduser().resolve())
    work = run / "repo"
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    subprocess.run(["git", "-C", str(work), "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q",
                    "--allow-empty", "-m", "init"], check=True)
    gw = Gateway(home)
    stamp = time.strftime("%H%M%S")
    prompt = (
        "This is an automated test of the workstreams plugin. Call the work_start tool (search for it with"
        " tool_search if it is not in your tool list) with title 'Live smoke " + stamp + "', cwd '" + str(work) + "'"
        " and these instructions: 'Create a file hello.txt containing exactly the word workstreams, run"
        " `cat hello.txt`, and report what it printed.'"
        + (" Pass worktree=true." if a.worktree else "")
        + " Then reply with one line saying it started. When the"
        " workstream's update arrives later, answer it in one line that includes the word SMOKE-DONE.")
    with gw.connection() as conn:  # titled after the run folder: Hermes reuses a chat by title
        created = conn.create_session(cwd=str(work), title=f"{run.name} coordinator")
        coord = created["stored_session_id"]
        record_run(run, home, coord)
        conn.submit(coord, prompt, f"smoke-{stamp}", queued=True)
    print("coordinator:", coord, flush=True)

    deadline = time.time() + a.timeout
    ws = None
    while time.time() < deadline:
        found = rows(registry, "SELECT * FROM workstreams WHERE coordinator_sid = ? ORDER BY id DESC", coord)
        if found:
            ws = found[0]
            delivered = rows(registry, "SELECT * FROM outbox WHERE coordinator_sid = ? AND delivered_at IS NOT NULL",
                             coord)
            if ws["status"] in ("idle", "failed", "interrupted") and delivered:
                msgs = transcript(gw, coord)
                if any("SMOKE-DONE" in (m.get("text") or "") for m in msgs if m.get("role") == "assistant"):
                    break
        time.sleep(5)
    print("registry:", json.dumps(ws, indent=1, default=str)[:3000])
    print("outbox:", json.dumps(rows(registry, "SELECT id, ref, kind, attempts, delivered_at, dropped_at, last_error"
                                     " FROM outbox WHERE coordinator_sid = ?", coord), default=str))
    print("\n--- coordinator transcript (latest) ---")
    for m in transcript(gw, coord):
        print(f"[{m.get('role')}] {(m.get('text') or '')[:600]}")
    if ws and ws.get("session_id"):
        print("\n--- workstream transcript (latest) ---")
        for m in transcript(gw, ws["session_id"], 8):
            print(f"[{m.get('role')}] {(m.get('text') or '')[:600]}")
    hello = Path(ws["worktree"] or ws["cwd"]) / "hello.txt" if ws else None
    print("\nhello.txt:", hello.read_text() if hello and hello.exists() else "(missing)")
    if a.cleanup:
        return clean(home, gw, coord, patience=CLEANUP_PATIENCE)
    print(f"chats kept; to delete them: --clean {run}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except PurgeDeferred as exc:
        raise SystemExit(f"registry cleanup deferred: {exc}") from None
