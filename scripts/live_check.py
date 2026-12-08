"""Live check of send outcomes, progress, worktree cleanup and launch options against the real gateway.

Drives the plugin's tools directly from this checkout, as live_tools.py does, with an empty real
coordinator chat, in a scratch git repo with a bare local origin (costs a few model calls). Covers:
brief lines, the merge note, progress (and that it stops counting when the turn ends), the end of an
idle session, transcript rows,
steered/queued/started outcomes, work_close deleting nothing and saying when the worktree is gone,
work_cleanup keep/would-remove/remove, the -r2 re-creation on reopen, and a second workstream started
with a reasoning effort and a skill (``--skill``, one the profile has). The workstreams it starts
belong to its own coordinator chat, so work_cleanup never reaches anyone else's work.

It cleans up after itself, also when a step raises: it closes its main workstream, deletes its chats and
then removes its own registry rows. If a delivery lacks an acknowledgement, it retains the chats and
registry rows and fails the cleanup check. If a chat can't be deleted, its rows stay and the run fails.

``HERMES_HOME`` must name the profile the test chats go to (one kept for tests); the script never falls back to
one. Each run makes a folder of its own inside ``--dir`` and prints it (``run folder:``); nothing that existed before
the run is deleted or written over, so the same command can run again, also while an earlier run still goes on.
``--clean <run folder>`` deletes the chats and registry rows of the run that made that folder, on the profile it
recorded, and no file; it changes nothing while the run or a chat of it still works, and it can be repeated.

Run with the Python that runs Hermes (it has ``websockets``), after installing and reloading:
    HERMES_HOME=<test profile> <hermes python> scripts/live_check.py --dir <parent folder>
    HERMES_HOME=<test profile> <hermes python> scripts/live_check.py --clean <run folder>
"""

from __future__ import annotations

import argparse
import fcntl
import importlib.util
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
if "hermes_workstreams" not in sys.modules:  # a test imports this file with the package already loaded
    spec = importlib.util.spec_from_file_location("hermes_workstreams", ROOT / "__init__.py",
                                                  submodule_search_locations=[str(ROOT)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_workstreams"] = pkg
    spec.loader.exec_module(pkg)
from hermes_workstreams.gateway_client import GatewayError, lost_turns, refusal_reason  # noqa: E402
from hermes_workstreams.runtime import Runtime  # noqa: E402
from hermes_workstreams.store import PurgeDeferred  # noqa: E402
from hermes_workstreams.tools import Tools  # noqa: E402

RUN_PREFIX = "live-check-"
RUN_RECORD = "run.json"
RUN_LOCK = "run.lock"  # held by the run's process from start to end
CLEANUP_PATIENCE = 12  # a run's own cleanup waits up to 2 minutes for its coordinator to answer the last update
held_locks: list[int] = []  # open until the process ends
GIT_ID = ["-c", "user.name=live-check", "-c", "user.email=live-check@example.invalid"]
LAUNCH_SKILL = "github"  # a small skill Hermes bundles; --skill names another
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(("PASS " if ok else "FAIL ") + name + (f" :: {detail}" if detail else ""), flush=True)


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()


def wait(rt: Runtime, ref: str, turns: int, timeout: float = 600) -> Any:
    deadline = time.time() + timeout
    while time.time() < deadline:
        ws = rt.store.get(ref)
        if ws and ws.turns >= turns and ws.status in ("idle", "failed", "interrupted"):
            return ws
        time.sleep(3)
    raise SystemExit(f"timeout waiting on {ref}: {rt.store.get(ref)}")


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


def scratch_repo(run: Path) -> Path:
    """A repo with a bare local origin, both new, inside this run's folder."""
    origin, repo = run / "origin.git", run / "repo"
    git(run, "init", "-q", "--bare", "-b", "main", str(origin))
    git(run, "clone", "-q", str(origin), str(repo))
    (repo / "README.md").write_text("scratch\n")
    git(repo, "add", ".")
    git(repo, *GIT_ID, "commit", "-q", "-m", "init")
    git(repo, "push", "-q", "-u", "origin", "main")
    return repo


def delete_session(rt: Runtime, sid: str) -> str:
    """Delete one of this run's chats from ``rt``'s profile; ``""`` when it went or the gateway no longer has it, else
    why not. A failed delete of a chat that is still there is retried for a while; one that is gone is not."""
    for attempt in range(12):
        done = hermes(rt.home, "sessions", "delete", sid, "--yes")
        if done.returncode == 0 or chat_gone(rt, sid):
            return ""
        if attempt < 11:
            time.sleep(10)
    return (done.stderr or done.stdout).strip()[:200] or "failed"


def chat_gone(rt: Runtime, sid: str) -> bool:
    """The gateway says there is no such chat (a half-started one work_start already discarded)."""
    try:
        with rt.gateway.connection() as conn:
            conn.resume(sid)
    except GatewayError as exc:
        return refusal_reason(exc) == "not_found"
    except Exception:  # noqa: BLE001 - unknown counts as still there
        return False
    return False


def busy(rt: Runtime, chats: list[str]) -> list[str]:
    """What among ``chats`` still works, asked as ``work_cleanup`` asks it: a chat whose ``session.resume`` says it
    runs a turn, waits for an answer or holds a turn a gateway restart lost (``hermes sessions delete`` refuses that one
    too), or one the gateway could not answer about. A chat it no longer has is done."""
    found = []
    for sid in chats:
        try:
            with rt.gateway.connection() as conn:
                snap = conn.resume(sid)
        except Exception as exc:  # noqa: BLE001 - any answer but "no such chat" counts as busy
            if not (isinstance(exc, GatewayError) and refusal_reason(exc) == "not_found"):
                found.append(f"{sid}: couldn't confirm it is idle ({exc})")
            continue
        if snap.get("running"):
            found.append(f"{sid} is running a turn")
        elif lost_turns(snap):
            found.append(f"{sid} holds a turn a gateway restart lost"
                         f" (`{command_line(rt.home, 'sessions', 'discard', sid)}` acknowledges it)")
        elif snap.get("prompts"):
            found.append(f"{sid} is waiting for an answer")
    return found


def _state(rt: Runtime, ref: str) -> tuple:
    """What a session teardown must leave alone: state, owed report, turn times, and the updates queued."""
    ws = rt.store.get(ref)
    con = sqlite3.connect(f"file:{rt.store.path}?mode=ro", uri=True)
    queued = con.execute("SELECT COUNT(*) FROM outbox WHERE ref = ?", (ref,)).fetchone()[0]
    con.close()
    return ws.status, ws.reported_status, ws.expect_turn, ws.turn_started_at, ws.turn_ended_at, queued


def end_idle_session(rt: Runtime, ref: str) -> None:
    """End the live session of the idle workstream and see that the plugin takes it for no interruption.

    Hermes calls ``on_session_end(interrupted=True)`` when it tears a session down. ``session.close`` is the
    documented way to ask for that (the TUI's live-session control); whether this socket serves it for a
    chat this script only resumed is for the run to tell, so a refusal is a SKIP with the manual check, not
    a failure. A PASS proves the plugin ignored a teardown only if Hermes did tear the session down."""
    before = _state(rt, ref)
    sid = rt.store.get(ref).session_id
    try:
        with rt.gateway.connection() as conn:
            conn.resume(sid)
            closed = (conn.call("session.close", {"session_id": sid}) or {}).get("closed")
    except GatewayError as exc:
        closed = None
        print(f"SKIP ending an idle session: the gateway refused session.close ({exc}). By hand: quit and reopen"
              " the Desktop app with this workstream idle; its state must stay and no 'was interrupted' arrives.",
              flush=True)
    if closed is None:
        return
    time.sleep(20)
    after = _state(rt, ref)
    check("ending an idle workstream's session is no interruption", after == before,
          f"session.close closed={closed}; {before} then {after}")


def session_info(rt: Runtime, sid: str) -> dict:
    """``info`` of the chat's ``session.resume`` snapshot (``CanonicalSnapshotInfo``)."""
    with rt.gateway.connection() as conn:
        return conn.resume(sid).get("info") or {}


def chats_in(rt: Runtime, folder: Path) -> set[str] | None:
    """The ids of every chat of ``folder``, hidden ones too: the live ones and the stored ones, because
    ``session.list`` keeps a chat that is still open out of the stored feed. None when the gateway refuses
    either question."""
    found: set[str] = set()
    try:
        with rt.gateway.connection() as conn:
            for scope in ("live", "stored"):
                page = conn.call("session.list", {"scope": scope, "workspace": str(folder), "include_hidden": True,
                                                  "limit": 200}) or {}
                found |= {str(row.get("session_id") or row.get("id")) for row in page.get("sessions") or []}
    except GatewayError as exc:
        print(f"SKIP counting the chats of {folder}: the gateway refused session.list ({exc}). By hand: run"
              f" `{command_line(rt.home, 'sessions', 'list')}` before and after; the refused start must add"
              " no chat.", flush=True)
        return None
    return found


def launch_options(rt: Runtime, call: Any, tools: Tools, repo: Path, coord: str, skill: str) -> None:
    """Start a workstream with a reasoning effort and a skill, and read both back off the wire.

    ``session.resume`` returns ``info.reasoning_effort``, the level the session's next turn runs at, and
    ``info.launch_request``, the create request its policy was frozen with. The effort asked is one the
    coordinator chat (created without one, so on the profile's) does not run at, and it is read again
    after a second turn, because it must hold for the whole session.

    Which skills the gateway loaded is not on the wire. It skips a name it can't find when another one
    loads, and refuses the create only when none loads. So this asks for one skill, where a session that
    exists means the skill loaded. To see a loaded skill by hand: open the workstream's chat and ask it to
    name the skills preloaded in its prompt.

    Last, a start with ``worktree=true`` and a skill no profile has: the gateway refuses it at work_start's
    launch check, so no worktree, branch, registry row or chat may appear."""
    profiles = session_info(rt, coord).get("reasoning_effort")
    effort = "medium" if profiles == "low" else "low"
    stamp = time.strftime("%H%M%S")
    out = call(tools.work_start, {"title": f"live check launch {stamp}", "cwd": str(repo),
                                  "reasoning": effort, "skills": [skill],
                                  "instructions": "Scratch test, no judgment needed. Reply with the single word"
                                                  " launch-ok and STATUS: done."})
    check("work_start with a reasoning effort and a skill starts", bool(out.get("ok")), json.dumps(out)[:300])
    if not out.get("ok"):
        return
    ref = out["started"]["ref"]
    sid = rt.store.get(ref).session_id
    info = session_info(rt, sid)
    request = info.get("launch_request") or {}
    check("the session runs at the reasoning effort asked", info.get("reasoning_effort") == effort,
          f"asked {effort!r} (the profile's is {profiles!r}); reasoning_effort={info.get('reasoning_effort')!r},"
          f" sent to the model as {info.get('reasoning_effort_wire')!r}")
    check("the session was created with the effort and the skill",
          request.get("reasoning") == effort and request.get("skills") == [skill],
          json.dumps({k: request.get(k) for k in ("reasoning", "skills", "model", "provider")}))
    read = call(tools.work_read, {"ref": ref})["workstream"]
    check("work_read shows the effort and the skill",
          read.get("reasoning") == effort and read.get("skills") == [skill], json.dumps(read)[:300])
    wait(rt, ref, 1)
    call(tools.work_send, {"ref": ref, "text": "Reply with the word again-ok and STATUS: done."})
    wait(rt, ref, 2)
    later = session_info(rt, sid).get("reasoning_effort")
    check("the reasoning effort holds on the next turn", later == effort, f"reasoning_effort={later!r}")
    call(tools.work_close, {"ref": ref})

    def left() -> tuple:
        folder = repo / ".worktrees"
        return (sorted(p.name for p in folder.iterdir()) if folder.is_dir() else [],
                git(repo, "for-each-ref", "--format=%(refname:short)", "refs/heads/ws/"),
                sorted(w.ref for w in rt.store.for_coordinator(coord, include_closed=True, limit=1000)))

    before, chats = left(), chats_in(rt, repo)
    out = call(tools.work_start, {"title": f"live check no skill {stamp}", "cwd": str(repo), "worktree": True,
                                  "skills": [f"no-such-skill-{stamp}"], "instructions": "This never runs."})
    check("a worktree start the gateway refuses leaves no worktree, branch or registry row",
          not out.get("ok") and left() == before, json.dumps(out)[:400])
    after = chats_in(rt, repo) if chats is not None else None
    if chats is not None and after is not None:  # a count that couldn't be read is a SKIP, never a PASS
        check("a worktree start the gateway refuses leaves no chat", after <= chats,
              f"new chats: {sorted(after - chats)}")


def forget(rt: Runtime, coord: str) -> None:
    """Remove from the registry what this run created: the workstreams of the coordinator chat it made
    (one normally; a failed start leaves a row too) with their activity, outbox and digest rows. Rows of
    any other chat are out of reach: ``Store.purge`` deletes only a ref that belongs to ``coord``."""
    removed: dict[str, int] = {}
    for ws in rt.store.for_coordinator(coord, include_closed=True, limit=1000):
        for table, n in rt.store.purge(ws.ref, coordinator_sid=coord).items():
            removed[table] = removed.get(table, 0) + n
    left = [ws.ref for ws in rt.store.for_coordinator(coord, include_closed=True, limit=1000)]
    check("registry rows of this run removed", not left and not rt.store.is_coordinator(coord),
          ", ".join(f"{t}={n}" for t, n in removed.items()) + (f"; left: {left}" if left else ""))


def cleanup_run(rt: Runtime, coord: str, sessions: list[str], patience: int = 0) -> None:
    """Delete the run's chats, then its registry rows; the last check says whether the rows went. It first reads every
    chat of the run and changes nothing while one still works; ``patience`` is how many times it waits 10 s for them
    first. A chat the gateway no longer has counts as deleted, so a second call for the same run finds nothing left
    and passes."""
    for waited in range(patience + 1):
        registered = rt.store.for_coordinator(coord, include_closed=True, limit=1000)
        chats = [sid for sid in dict.fromkeys([*sessions, *(row.session_id for row in registered)]) if sid]
        active = busy(rt, chats)
        if not active or waited == patience:
            break
        time.sleep(10)
    if active:
        check("registry rows of this run removed", False, "nothing deleted: a chat of this run still works or the"
              " gateway can't tell (" + "; ".join(active) + "). Wait for its turns to end or stop them, or start"
              " that profile's gateway again, then run --clean <run folder> again")
        return
    try:
        rt.store.begin_test_cleanup(coord)
    except PurgeDeferred as exc:
        check("registry rows of this run removed", False, f"cleanup deferred; chats and rows kept: {exc}")
        return
    alive = []
    for sid in chats:
        reason = delete_session(rt, sid)
        print("delete session", "ok" if not reason else f"FAILED: {reason}")
        if reason:
            alive.append(f"{sid}: {reason}")
    if alive:
        check("registry rows of this run removed", False,
              "kept, because a chat of this run could not be deleted (" + "; ".join(alive) + ")")
    else:
        forget(rt, coord)


def run(rt: Runtime, rt24: Runtime, repo: Path, skill: str = LAUNCH_SKILL) -> int:
    """The checks, against ``rt``'s gateway and registry (``rt`` waits 0 h before cleanup, ``rt24`` 24 h)."""
    with rt.gateway.connection() as conn:  # titled after the run folder: Hermes reuses a chat by title
        coord = conn.create_session(cwd=str(repo), title=f"{repo.parent.name} coordinator")["stored_session_id"]
    record_run(repo.parent, rt.home, coord)
    tools = Tools(lambda: rt, lambda: str(repo))
    tools24 = Tools(lambda: rt24, lambda: str(repo))

    def call(fn, args: dict) -> dict:
        return json.loads(fn(args, session_id=coord))

    sessions, ref = [coord], ""
    try:
        steps = "\n".join(f"{i}. `sleep 12 && echo step{i} >> steps.txt`" for i in range(1, 9))
        brief = ("Scratch test, no judgment needed. In your working folder run these terminal commands ONE PER "
                 f"TOOL CALL, in order, never batched:\n{steps}\nThen `git add steps.txt` and commit it with "
                 "message `test: steps`. Do not push. Report in one line.")
        out = call(tools.work_start, {"title": f"live check {time.strftime('%H%M%S')}", "cwd": str(repo),
                                      "worktree": True, "instructions": brief})
        ref = out["started"]["ref"]
        ws = rt.store.get(ref)
        sessions.append(ws.session_id)
        print("started", ref, ws.worktree, ws.branch, flush=True)
        check("work_start says how to merge a worktree branch",
              any("--delete-branch" in n for n in out.get("notes", [])), json.dumps(out.get("notes"))[:300])

        with rt.gateway.connection() as conn:
            first = conn.transcript(ws.session_id, limit=5, order="oldest")
        first_user = next((r.get("text", "") for r in first.get("rows", []) if r.get("role") == "user"), "")
        check("brief has the 3-round rule", bool(re.search(r"3 rounds|three rounds", first_user, re.I)))
        check("brief names [from the coordinator chat]", "[from the coordinator chat]" in first_user)

        time.sleep(45)
        line = json.dumps([w for w in call(tools.work_list, {})["workstreams"] if w["ref"] == ref][0])
        check("work_list shows progress", "tool call" in line, line[:300])
        read = call(tools.work_read, {"ref": ref, "transcript": True})["workstream"]
        rows = read.get("last_messages", [])
        tool_rows = [r for r in rows if r.get("tool") or r.get("call") or r.get("calls")]
        empty_rows = [r for r in rows if not any(v for k, v in r.items() if k != "role")]
        check("work_read running true", read.get("running") is True, str(read.get("running")))
        check("transcript has tool rows, no empty rows", bool(tool_rows) and not empty_rows, json.dumps(rows)[:400])

        out = call(tools.work_send, {"ref": ref, "text": "Also run `echo steered-ok >> steps.txt` next."})
        check("send while running (no how) -> steered", out.get("outcome") == "steered", json.dumps(out)[:300])
        out = call(tools.work_send, {"ref": ref, "how": "queue", "text": "When done, reply with the word queued-ok."})
        check("send how=queue while running -> queued", out.get("outcome") == "queued", json.dumps(out)[:300])
        time.sleep(40)
        log_lines = (rt.home / "logs" / "agent.log").read_text(errors="replace")[-400000:].splitlines()
        check("log shows Delivered /steer", any(ws.session_id in ln and "Delivered /steer" in ln for ln in log_lines))

        wait(rt, ref, 2, timeout=900)
        steps_file = Path(ws.worktree) / "steps.txt"
        text = steps_file.read_text() if steps_file.exists() else ""
        check("steer landed mid-turn", "steered-ok" in text, text.replace("\n", ","))
        ws2 = rt.store.get(ref)
        check("queued text ran as its own turn", ws2.turns >= 2, f"turns={ws2.turns} {ws2.last_report[-80:]!r}")

        out = call(tools.work_send, {"ref": ref, "text": "Reply with the word started-ok and STATUS: done."})
        check("send to idle -> started", out.get("outcome") == "started", json.dumps(out)[:300])
        ended = wait(rt, ref, 3)
        # Hermes may run its memory and skill review on the session now; its tool calls are not the turn's.
        time.sleep(75)
        later = rt.store.get(ref)
        after = "seen" if (later.last_activity_at or 0) > (ended.turn_ended_at or 0) else "none seen in 75 s"
        check("the turn's tool count stays as it ended",
              (later.tool_calls, later.last_tool, later.status) == (ended.tool_calls, ended.last_tool, ended.status),
              f"{ended.tool_calls} then {later.tool_calls} tool calls; activity after the turn: {after}")

        end_idle_session(rt, ref)

        # squash-merge the (never pushed) branch into main on origin
        git(repo, "merge", "--squash", ws.branch)
        git(repo, *GIT_ID, "commit", "-q", "-m", "squash: steps")
        git(repo, "push", "-q", "origin", "main")

        out = call(tools.work_close, {"ref": ref})
        kept = Path(ws.worktree).exists() and "stays" in json.dumps(out.get("notes"))
        check("work_close deletes nothing", kept, json.dumps(out)[:300])

        def cleanup_item(tool_set: Tools, confirm: bool = False) -> dict:
            args = {"ref": ref, "confirm": True} if confirm else {"ref": ref}
            items = call(tool_set.work_cleanup, args).get("workstreams", [])
            return next((w for w in items if w.get("ref") == ref), {})

        item = cleanup_item(tools24)
        in_window = item.get("action") == "keep" and any("cleanup_after_hours" in r for r in item.get("reasons", []))
        check("cleanup within the window keeps it", in_window, json.dumps(item)[:400])
        item = cleanup_item(tools)
        check("cleanup dry run lists it as merged", item.get("action") == "would remove" and bool(item.get("merged")),
              json.dumps(item)[:400])
        item = cleanup_item(tools, confirm=True)
        branch_left = git(repo, "branch", "--list", ws.branch)
        removed = (item.get("action") == "removed" and not Path(ws.worktree).exists() and not branch_left
                   and (repo / "README.md").exists())
        check("cleanup confirm removes only its worktree and branch", removed, json.dumps(item)[:400])
        out = call(tools.work_close, {"ref": ref})
        said = json.dumps(out.get("notes"))
        check("work_close says the worktree is already gone", "already gone" in said and "stays" not in said
              and bool(out.get("closed", {}).get("worktree_note")), said[:300])

        out = call(tools.work_send, {"ref": ref, "text": "Reply with the word reopened-ok and STATUS: done."})
        ws3 = rt.store.get(ref)
        recreated = Path(ws3.worktree).exists() and ws3.branch.endswith("-r2")
        check("reopen recreates the worktree on -r2", recreated, f"{ws3.branch} {json.dumps(out)[:300]}")
        wait(rt, ref, 4)
        check("reopened turn reported", "reopened-ok" in rt.store.get(ref).last_report)

        con = sqlite3.connect(f"file:{rt.store.path}?mode=ro", uri=True)
        tables = {r[0] for r in con.execute("select name from sqlite_master where type='table'")}
        con.close()
        check("registry has the activity and launch tables", {"activity", "launch"} <= tables, str(sorted(tables)))

        launch_options(rt, call, tools, repo, coord, skill)
    finally:
        if ref:
            try:
                call(tools.work_close, {"ref": ref, "archive": True})
            except Exception as exc:  # noqa: BLE001 - printed; the cleanup below still runs
                print("close failed:", exc)
        time.sleep(10)
        try:
            cleanup_run(rt, coord, sessions, patience=CLEANUP_PATIENCE)
        except PurgeDeferred as exc:
            check("registry rows of this run removed", False, f"registry cleanup deferred: {exc}")
        except Exception as exc:  # noqa: BLE001 - the check fails; the run still ends
            check("registry rows of this run removed", False, f"{type(exc).__name__}: {exc}")
    fails = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(fails)}/{len(results)} passed")
    return 1 if fails else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    which = ap.add_mutually_exclusive_group(required=True)
    which.add_argument("--dir", help="the folder to make this run's own folder in")
    which.add_argument("--clean", metavar="RUN_FOLDER", help="delete the chats and registry rows of an earlier run")
    ap.add_argument("--skill", default=LAUNCH_SKILL, help="a skill of this profile for the launch step to preload")
    args = ap.parse_args()
    home = profile_home()
    if args.clean:
        coord = recorded_coordinator(Path(args.clean), home)
        try:
            cleanup_run(Runtime(home, settings=lambda k, d: d, start_thread=False), coord, [coord])
        except PurgeDeferred as exc:
            check("registry rows of this run removed", False, f"registry cleanup deferred: {exc}")
        return 0 if results[-1][1] else 1
    repo = scratch_repo(new_run(Path(args.dir).expanduser().resolve()))

    def hours_zero(key: str, default: object) -> object:
        return 0 if key == "cleanup_after_hours" else default

    rt = Runtime(home, settings=hours_zero, start_thread=False)  # delivery stays with the gateway's copy
    rt24 = Runtime(home, settings=lambda k, d: d, start_thread=False)
    return run(rt, rt24, repo, args.skill)


if __name__ == "__main__":
    raise SystemExit(main())
