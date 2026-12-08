"""A run of ``scripts/live_check.py``, ``live_smoke.py`` or ``live_tools.py`` reaches only its own chats: a second
run with the same ``--dir`` leaves the first run's files and chats alone, and ``--clean <run folder>`` removes the
chats and registry rows of that run only, deletes no file, and can be repeated.

Offline: the gateway is the fake from ``conftest``, ``hermes sessions delete`` is a stand-in that deletes from it, and
an interrupted run is one whose cleanup never ran. Like ``hermes sessions delete``, the stand-in refuses a chat that
runs a turn. Like Hermes, the fake hands a titled ``session.create`` the chat that already holds the title. A script's
``main`` runs as if in a process of its own: when it returns or raises, the files it holds open are closed, as the
system closes them when a process ends, and its locks go with them."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shlex
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import host_get_config
from test_live_scratch import run_script, sandbox, snapshot

from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.runtime import Runtime

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
NAMES = ["check", "smoke", "tools"]


class Harness:
    """Runs one script's ``main`` against ``rt``'s profile and the fake gateway."""

    def __init__(self, name, rt, fake_gateway, tmp_path, monkeypatch):
        self.name, self.rt, self.gw, self.monkeypatch = name, rt, fake_gateway, monkeypatch
        self.home = rt.home.resolve()
        self.parent = tmp_path / "scratch"
        self.deletes: list[str] = []
        self.failing: dict[str, int] = {}  # chat -> how many more deletes of it fail with the chat still there
        monkeypatch.setitem(sys.modules, "hermes_workstreams", sys.modules["hermes_workstreams"])
        spec = importlib.util.spec_from_file_location(f"live_{name}_under_test", SCRIPTS / f"live_{name}.py")
        assert spec and spec.loader
        self.script = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.script)
        monkeypatch.setenv("HERMES_HOME", str(rt.home))
        monkeypatch.setattr(self.script, "subprocess", SimpleNamespace(run=self._run, DEVNULL=subprocess.DEVNULL))
        if name == "check":
            monkeypatch.setattr(self.script.time, "sleep", lambda _s: None)
            monkeypatch.setattr(self.script, "Runtime", lambda *_a, **_k: rt)
            self.cleanup_run = self.script.cleanup_run
        elif name == "smoke":
            monkeypatch.setattr(self.script, "Gateway", lambda _home: fake_gateway)
            conn = type(fake_gateway.connection().__enter__())
            deliver = conn.submit

            def submit(conn_self, sid, text, submission_id, *, queued=True, hidden=False):
                if hidden:  # an update the delivery thread sends the coordinator
                    return deliver(conn_self, sid, text, submission_id, queued=queued, hidden=hidden)
                return self._start_workstream(sid) or {}

            monkeypatch.setattr(conn, "submit", submit)
        else:
            def work_start(_args, session_id):
                return json.dumps({"started": {"ref": self._start_workstream(session_id)}})

            stub = SimpleNamespace(
                work_start=work_start,
                work_send=lambda *_a, **_k: '{"outcome": "started"}', work_read=lambda *_a, **_k: "{}",
                work_stop=lambda *_a, **_k: "{}", work_close=lambda *_a, **_k: "{}")
            monkeypatch.setattr(self.script, "Runtime", lambda *_a, **_k: rt)
            monkeypatch.setattr(self.script, "Tools", lambda *_a: stub)
            clock = SimpleNamespace(strftime=lambda _f: "fixture", sleep=lambda _s: None)
            monkeypatch.setattr(self.script, "time", clock)

    def _run(self, command, **kwargs):
        if command[0] == "git":
            return subprocess.run(command, **kwargs)
        assert command[0] == "hermes" and command[-3:-1] == ["delete", command[-2]] and command[-1] == "--yes", command
        assert kwargs["env"]["HERMES_HOME"] == str(self.home)  # the profile the run's chats are in, never another
        sid = command[-2]
        self.deletes.append(sid)
        if sid not in self.gw.sessions:
            return SimpleNamespace(returncode=1, stdout="", stderr=f"Session '{sid}' not found.")
        if self.gw.sessions[sid].get("running"):
            return SimpleNamespace(returncode=1, stdout="", stderr=f"Cannot delete session '{sid}': it has a queued"
                                   " or running turn. Wait for it to finish (or stop it), then retry.")
        if self.gw.sessions[sid].get("pending"):
            return SimpleNamespace(returncode=1, stdout=f"Cannot delete session '{sid}': a turn was lost across a"
                                   f" gateway restart. Acknowledge it first with: hermes sessions discard {sid}",
                                   stderr="")
        if self.failing.get(sid):
            self.failing[sid] -= 1
            return SimpleNamespace(returncode=1, stdout="", stderr=f"Cannot delete '{sid}': storage_unavailable")
        self.gw.sessions.pop(sid)
        self.gw.deleted.add(sid)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    def _start_workstream(self, coordinator: str) -> str:
        ws = self.rt.store.create(coordinator_sid=coordinator, title="fixture", instructions="i", cwd="/fixture")
        with self.gw.connection() as conn:  # titled as work_start titles it
            sid = conn.create_session(cwd="/fixture", title=f"{ws.ref} · fixture")["stored_session_id"]
        self.rt.store.update(ws.ref, session_id=sid, status="running" if self.busy_workers else "idle", turns=2)
        self.gw.sessions[sid]["running"] = self.busy_workers
        return ws.ref

    busy_workers = False  # a workstream the run starts is still in its turn

    def worker_in_turn(self, coordinator: str, running: bool) -> str:
        [ws] = self.rt.store.for_coordinator(coordinator, include_closed=True)
        self.gw.sessions[ws.session_id]["running"] = running
        self.rt.store.update(ws.ref, status="running" if running else "idle")
        return ws.ref

    def finish_worker(self, coordinator: str) -> None:
        """The run's workstream ends its turn and its update reaches the coordinator."""
        ref = self.worker_in_turn(coordinator, False)
        self.rt.store.enqueue(coordinator_sid=coordinator, ref=ref, kind="turn")
        assert self.rt.deliver_due(now=10**12) == 1, "the update did not reach the run's coordinator"

    def main(self, *args: str):
        self.monkeypatch.setattr(sys, "argv", [f"live_{self.name}.py", *args])
        locks = getattr(self.script, "held_locks", [])
        held = len(locks)
        try:
            return self.script.main()
        finally:  # the process ends
            while len(locks) > held:
                os.close(locks.pop())

    def interrupted_run(self) -> None:
        """A run stopped by a kill after it started its workstream: its cleanup never ran."""
        if self.name == "check":
            self.gw.errors["transcript"] = GatewayError("session.transcript: storage_unavailable", code=4001)
            self.monkeypatch.setattr(self.script, "cleanup_run", lambda *_a: None)
            with pytest.raises(GatewayError):
                self.main("--dir", str(self.parent))
            self.monkeypatch.setattr(self.script, "cleanup_run", self.cleanup_run)
        elif self.name == "smoke":
            self.gw.errors["transcript"] = KeyboardInterrupt()
            with pytest.raises(KeyboardInterrupt):
                self.main("--dir", str(self.parent), "--timeout", "0", "--cleanup")
        else:
            def killed(*_a):
                raise KeyboardInterrupt

            self.monkeypatch.setattr(self.script, "wait_idle", killed)
            with pytest.raises(KeyboardInterrupt):
                self.main("--dir", str(self.parent), "--cleanup")
        self.gw.errors.clear()

    def kept_run(self) -> None:
        """A run that ended and kept its chats: ``live_check.py`` always cleans up as it ends, so it is interrupted."""
        if self.name == "check":
            self.interrupted_run()
        elif self.name == "smoke":
            assert self.main("--dir", str(self.parent), "--timeout", "0") == 0
        else:
            self.monkeypatch.setattr(self.script, "wait_idle", lambda rt, ref, _turns: rt.store.get(ref).__dict__)
            assert self.main("--dir", str(self.parent)) == 0

    def run_that_cleans_up(self) -> None:
        if self.name == "check":
            self.gw.errors["transcript"] = GatewayError("session.transcript: storage_unavailable", code=4001)
            with pytest.raises(GatewayError):
                self.main("--dir", str(self.parent))
            self.gw.errors.clear()
        elif self.name == "smoke":
            assert self.main("--dir", str(self.parent), "--timeout", "0", "--cleanup") == 0
        else:
            self.monkeypatch.setattr(self.script, "wait_idle", lambda rt, ref, _turns: rt.store.get(ref).__dict__)
            assert self.main("--dir", str(self.parent), "--cleanup") == 0

    def retired(self) -> list[str]:
        with sqlite3.connect(self.rt.store.path) as db:
            return [sid for (sid,) in db.execute("SELECT coordinator_sid FROM test_cleanup")]

    def chats_by_coordinator(self) -> dict[str, set[str]]:
        with sqlite3.connect(self.rt.store.path) as db:
            rows = db.execute("SELECT coordinator_sid, session_id FROM workstreams ORDER BY id").fetchall()
        chats: dict[str, set[str]] = {}
        for coordinator, sid in rows:
            chats.setdefault(coordinator, {coordinator}).add(sid)
        return chats

    def run_folder(self, coordinator: str) -> Path:
        [run] = [p.parent for p in self.parent.glob("*/run.json")
                 if json.loads(p.read_text())["coordinator"] == coordinator]
        return run


@pytest.fixture(params=NAMES)
def harness(request, rt, fake_gateway, tmp_path, monkeypatch):
    return Harness(request.param, rt, fake_gateway, tmp_path, monkeypatch)


def test_a_second_run_leaves_the_first_runs_files_and_chats_alone(harness):
    harness.interrupted_run()
    [(first, first_chats)] = harness.chats_by_coordinator().items()
    files = snapshot(harness.parent)
    harness.run_that_cleans_up()
    second = set(harness.chats_by_coordinator()) - {first}
    assert snapshot(harness.parent).items() >= files.items(), "the second run deleted or wrote over the first's files"
    assert first_chats <= set(harness.gw.sessions) and not first_chats & set(harness.deletes)
    assert {w.ref for w in harness.rt.store.for_coordinator(first, include_closed=True)} == {"W1"}
    assert not second, "the second run left registry rows"
    assert set(harness.deletes) and not set(harness.deletes) & set(first_chats)


def test_two_runs_that_keep_their_chats_have_a_coordinator_each_and_clean_apart(harness, capsys):
    harness.kept_run()
    harness.kept_run()
    (first, first_chats), (second, second_chats) = harness.chats_by_coordinator().items()
    assert harness.main("--clean", str(harness.run_folder(second))) == 0, capsys.readouterr().out
    assert set(harness.deletes) == second_chats and not second_chats & set(harness.gw.sessions)
    assert harness.rt.store.for_coordinator(second, include_closed=True) == []
    assert first_chats <= set(harness.gw.sessions), "cleaning one run deleted the other's chats"
    assert len(harness.rt.store.for_coordinator(first, include_closed=True)) == 1
    assert harness.retired() == [second], "cleaning one run retired delivery to the other's coordinator"
    harness.finish_worker(first)


def test_clean_removes_that_runs_chats_and_rows_only_and_can_be_repeated(harness, capsys):
    harness.interrupted_run()
    harness.interrupted_run()  # another run, still going
    (first, first_chats), (second, second_chats) = harness.chats_by_coordinator().items()
    run = harness.run_folder(first)
    files = snapshot(harness.parent)
    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert set(harness.deletes) == first_chats and not first_chats & set(harness.gw.sessions)
    assert harness.rt.store.for_coordinator(first, include_closed=True) == []
    assert second_chats <= set(harness.gw.sessions)
    assert len(harness.rt.store.for_coordinator(second, include_closed=True)) == 1
    assert snapshot(harness.parent) == files, "clean deleted or wrote a file"

    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert set(harness.deletes) == first_chats and second_chats <= set(harness.gw.sessions)
    assert snapshot(harness.parent) == files


def test_clean_changes_nothing_while_the_run_still_works_and_cleans_once_it_ends(harness, capsys):
    harness.interrupted_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    [worker] = chats - {coord}
    harness.worker_in_turn(coord, True)
    run = harness.run_folder(coord)
    files = snapshot(harness.parent)
    capsys.readouterr()
    assert harness.main("--clean", str(run)) == 1
    out = capsys.readouterr().out
    assert harness.deletes == [] and chats <= set(harness.gw.sessions), "a chat of the working run was deleted"
    assert harness.retired() == [], "delivery to the working run's coordinator was retired"
    assert f"{worker} is running a turn" in out and "nothing deleted" in out and "--clean" in out, out
    assert len(harness.rt.store.for_coordinator(coord, include_closed=True)) == 1
    harness.finish_worker(coord)
    assert snapshot(harness.parent) == files

    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert set(harness.deletes) == chats and not chats & set(harness.gw.sessions)
    assert harness.rt.store.for_coordinator(coord, include_closed=True) == []
    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert snapshot(harness.parent) == files


@pytest.mark.parametrize("held", ["question", "lost turn"])
def test_clean_changes_nothing_while_a_chat_of_the_run_waits_on_a_person(harness, held, capsys):
    harness.interrupted_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    [worker] = chats - {coord}
    harness.gw.sessions[worker].update({"prompts": [{"kind": "approval"}]} if held == "question" else
                                       {"pending": [{"admission_id": "fixture-admission", "status": "unknown"}]})
    capsys.readouterr()
    assert harness.main("--clean", str(harness.run_folder(coord))) == 1
    out = capsys.readouterr().out
    assert harness.deletes == [] and chats <= set(harness.gw.sessions) and harness.retired() == []
    assert len(harness.rt.store.for_coordinator(coord, include_closed=True)) == 1
    assert ("waiting for an answer" if held == "question" else f"sessions discard {worker}") in out, out


def _cli_home(env_home: Path, argv: list[str]) -> Path:
    """The home ``hermes <argv>`` works on with ``HERMES_HOME=env_home``, chosen as Hermes's CLI chooses it
    (``hermes_cli/main.py``, ``_apply_profile_override``): ``-p`` names a profile of the home's root, a home under
    ``profiles/`` is taken as it is, and a root follows its sticky ``active_profile``."""
    root = env_home.parent.parent if env_home.parent.name == "profiles" else env_home
    if argv[:1] == ["-p"]:
        return root if argv[1] == "default" else root / "profiles" / argv[1]
    if env_home.parent.name == "profiles":
        return env_home
    sticky = root / "active_profile"
    name = sticky.read_text().strip() if sticky.exists() else ""
    return root / "profiles" / name if name and name != "default" else root


def _run_profile(tmp_path: Path, layout: str) -> Path:
    """A run's ``HERMES_HOME``: the root, or a profile of it. Another profile of the root is the active one
    (``hermes profile use``)."""
    root = tmp_path / "hermes"
    (root / "profiles" / "other").mkdir(parents=True)
    (root / "active_profile").write_text("other\n")
    return root if layout == "root" else root / "profiles" / "ws-test"


def _assert_reaches(out: str, home: Path, *args: str) -> None:
    """The ``hermes <args>`` line ``out`` prints, run in a shell with the run's ``HERMES_HOME``, works on ``home``."""
    [command] = re.findall(rf"`([^`]*{' '.join(args[:2])}[^`]*)`", out)
    words = shlex.split(command)
    env_home = home
    if words[0].startswith("HERMES_HOME="):
        env_home = Path(words.pop(0).split("=", 1)[1])
    assert words[0] == "hermes" and words[-len(args):] == list(args), command
    assert _cli_home(env_home, words[1:-len(args)]).resolve() == home.resolve(), command


@pytest.mark.parametrize("layout", ["root", "profile"])
@pytest.mark.parametrize("name", NAMES)
def test_the_lost_turn_refusal_prints_a_discard_that_reaches_the_runs_profile(name, layout, fake_gateway, tmp_path,
                                                                            monkeypatch, capsys):
    """The discard the refusal prints works on the profile the run's chats are in, as the run's cleanup does."""
    home = _run_profile(tmp_path, layout)
    rt = Runtime(home, settings=host_get_config({"batch_seconds": 0}), gateway=fake_gateway, start_thread=False)
    harness = Harness(name, rt, fake_gateway, tmp_path, monkeypatch)
    harness.interrupted_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    [worker] = chats - {coord}
    fake_gateway.sessions[worker]["pending"] = [{"admission_id": "fixture-admission", "status": "unknown"}]
    capsys.readouterr()
    assert harness.main("--clean", str(harness.run_folder(coord))) == 1
    _assert_reaches(capsys.readouterr().out, home, "sessions", "discard", worker)


@pytest.mark.parametrize("layout", ["root", "profile"])
def test_the_skipped_chat_count_prints_a_list_that_reaches_the_runs_profile(layout, fake_gateway, tmp_path,
                                                                           monkeypatch, capsys):
    """When the gateway refuses ``session.list``, the count by hand ``live_check.py`` prints lists the chats of the
    run's profile."""
    home = _run_profile(tmp_path, layout)
    rt = Runtime(home, settings=host_get_config({"batch_seconds": 0}), gateway=fake_gateway, start_thread=False)
    harness = Harness("check", rt, fake_gateway, tmp_path, monkeypatch)
    fake_gateway.fail_on.add("session.list")
    capsys.readouterr()
    assert harness.script.chats_in(rt, tmp_path) is None
    _assert_reaches(capsys.readouterr().out, home, "sessions", "list")


def test_a_clean_that_fails_halfway_is_finished_by_the_next(harness, capsys):
    harness.interrupted_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    [worker] = chats - {coord}
    run = harness.run_folder(coord)
    harness.failing[worker] = 100  # the gateway fails every delete of it for now
    assert harness.main("--clean", str(run)) == 1
    assert coord not in harness.gw.sessions and worker in harness.gw.sessions
    assert len(harness.rt.store.for_coordinator(coord, include_closed=True)) == 1, "rows went before the chats"
    harness.failing.clear()
    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert not chats & set(harness.gw.sessions)
    assert harness.rt.store.for_coordinator(coord, include_closed=True) == []


def test_clean_waits_on_a_chat_that_is_still_there_and_never_on_one_that_is_gone(rt, fake_gateway, tmp_path,
                                                                                monkeypatch, capsys):
    harness = Harness("check", rt, fake_gateway, tmp_path, monkeypatch)
    harness.interrupted_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    [worker] = chats - {coord}
    fake_gateway.sessions.pop(coord)  # an earlier clean deleted the coordinator, then stopped
    fake_gateway.deleted.add(coord)
    harness.failing[worker] = 2  # two passing gateway errors
    sleeps: list[float] = []
    monkeypatch.setattr(harness.script.time, "sleep", sleeps.append)
    assert harness.main("--clean", str(harness.run_folder(coord))) == 0, capsys.readouterr().out
    assert harness.deletes.count(coord) == 1, "a chat the gateway no longer has was asked for again"
    assert harness.deletes.count(worker) == 3 and sleeps == [10, 10]
    assert rt.store.for_coordinator(coord, include_closed=True) == []


def test_the_smoke_run_clean_refused_still_gets_its_final_answer(rt, fake_gateway, tmp_path, monkeypatch, capsys):
    """``--clean`` with the folder a smoke run printed while that run waits on its
    workstream; the run then ends normally with the coordinator's answer, and ``--clean`` after it removes it all."""
    harness = Harness("smoke", rt, fake_gateway, tmp_path, monkeypatch)
    harness.busy_workers = True
    real_sleep = time.sleep
    monkeypatch.setattr(harness.script, "time", SimpleNamespace(time=time.time, strftime=time.strftime,
                                                                 sleep=lambda _s: real_sleep(0.01)))
    conn = type(fake_gateway.connection().__enter__())
    started = conn.submit

    def answered(conn_self, sid, text, submission_id, *, queued=True, hidden=False):
        if hidden:
            fake_gateway.transcript_rows = [{"role": "assistant", "text": "SMOKE-DONE", "row_kind": "message"}]
        return started(conn_self, sid, text, submission_id, queued=queued, hidden=hidden)

    monkeypatch.setattr(conn, "submit", answered)
    ended: list[int] = []
    smoke = threading.Thread(target=lambda: ended.append(harness.main("--dir", str(harness.parent),
                                                                      "--timeout", "20")))
    smoke.start()
    try:
        def worker_started() -> bool:  # its row names its chat and the gateway runs its turn
            found = harness.chats_by_coordinator()
            return bool(found) and all(fake_gateway.sessions.get(sid, {}).get("running")
                                       for coord, chats in found.items() for sid in chats - {coord})

        deadline = time.time() + 10
        while not worker_started() and time.time() < deadline:
            real_sleep(0.01)
        [(coord, chats)] = harness.chats_by_coordinator().items()
        run = harness.run_folder(coord)
        with pytest.raises(SystemExit, match="still going"):
            harness.main("--clean", str(run))
        assert harness.deletes == [] and harness.retired() == []
        harness.finish_worker(coord)
    finally:
        smoke.join(30)
    assert ended == [0] and "[assistant] SMOKE-DONE" in capsys.readouterr().out
    assert harness.main("--clean", str(run)) == 0
    assert set(harness.deletes) == chats and harness.rt.store.for_coordinator(coord, include_closed=True) == []


def test_clean_during_the_last_wait_of_a_tools_run_changes_nothing_and_the_run_ends_well(rt, fake_gateway, tmp_path,
                                                                                        monkeypatch, capsys):
    """While ``live_tools.py`` waits its last 8 s for the updates, with both chats idle and an
    update still to send, ``--clean`` with the folder it printed refuses and changes nothing; the run ends normally and
    its update goes out, and ``--clean`` after it removes it all. The ``--clean`` opens the lock file on its own, as
    another process does, and the system refuses it the run's lock the same way."""
    harness = Harness("tools", rt, fake_gateway, tmp_path, monkeypatch)
    monkeypatch.setattr(harness.script, "wait_idle", lambda rt, ref, _turns: rt.store.get(ref).__dict__)
    waiting, go_on = threading.Event(), threading.Event()

    def sleep(seconds: float) -> None:
        if seconds == 8:
            waiting.set()
            assert go_on.wait(10)

    monkeypatch.setattr(harness.script, "time", SimpleNamespace(strftime=lambda _f: "fixture", sleep=sleep))
    ended: list[int] = []
    tools_run = threading.Thread(target=lambda: ended.append(harness.main("--dir", str(harness.parent))))
    tools_run.start()
    try:
        assert waiting.wait(10)
        [(coord, chats)] = harness.chats_by_coordinator().items()
        [ws] = rt.store.for_coordinator(coord, include_closed=True)
        rt.store.enqueue(coordinator_sid=coord, ref=ws.ref, kind="turn")
        assert not any(fake_gateway.sessions[sid]["running"] for sid in chats)
        run = harness.run_folder(coord)
        files = snapshot(harness.parent)
        with pytest.raises(SystemExit, match="still going"):
            harness.main("--clean", str(run))
        assert harness.deletes == [] and harness.retired() == [] and chats <= set(fake_gateway.sessions)
        assert len(rt.store.for_coordinator(coord, include_closed=True)) == 1
        assert snapshot(harness.parent) == files
    finally:
        go_on.set()
        tools_run.join(30)
    assert ended == [0], capsys.readouterr().out
    assert rt.deliver_due(now=10**12) == 1, "the run's last update did not reach its coordinator"
    assert harness.main("--clean", str(run)) == 0, capsys.readouterr().out
    assert set(harness.deletes) == chats and rt.store.for_coordinator(coord, include_closed=True) == []


def test_clean_with_a_link_to_the_run_folder_cleans_it_and_with_a_copy_refuses(harness, tmp_path, capsys):
    harness.kept_run()
    [(coord, chats)] = harness.chats_by_coordinator().items()
    run = harness.run_folder(coord)
    copy, link = tmp_path / "copy", tmp_path / "link"
    shutil.copytree(run, copy)
    link.symlink_to(run, target_is_directory=True)
    with pytest.raises(SystemExit, match="copy"):
        harness.main("--clean", str(copy))
    assert harness.deletes == [] and harness.retired() == [] and chats <= set(harness.gw.sessions)
    assert harness.main("--clean", str(link)) == 0, capsys.readouterr().out
    assert set(harness.deletes) == chats and harness.rt.store.for_coordinator(coord, include_closed=True) == []


HOLD_RUN = """
import json, os, pathlib, runpy, sys
script = runpy.run_path(sys.argv[1])
run = script["new_run"](pathlib.Path(sys.argv[2]))
script["record_run"](run, pathlib.Path(os.environ["HERMES_HOME"]).resolve(), "local-held")
print("recorded", flush=True)
sys.stdin.readline()
os._exit(1)
"""


@pytest.mark.parametrize("script", NAMES)
def test_clean_from_another_process_waits_for_the_runs_process_to_end_however_it_ends(tmp_path, script):
    """A real second process: while the run's process lives, ``--clean`` refuses before it calls ``hermes``, also
    through a link, and a copy of the folder is refused as a copy. Once that process dies without running any cleanup
    of its own, the lock is gone and ``--clean`` goes on to ask the gateway (here a ``hermes`` that fails, so it then
    refuses for that reason)."""
    env, calls = sandbox(tmp_path)
    path = SCRIPTS / f"live_{script}.py"
    with subprocess.Popen([sys.executable, "-c", HOLD_RUN, str(path), str(tmp_path / "scratch")], env=env,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd=env["TMPDIR"]) as held:
        assert held.stdout
        run = Path(held.stdout.readline().removeprefix("run folder: ").strip())
        assert held.stdout.readline() == "recorded\n"
        copy, link = tmp_path / "copy", tmp_path / "link"
        shutil.copytree(run, copy)
        link.symlink_to(run, target_is_directory=True)
        for folder, said in ((run, "still going"), (link, "still going"), (copy, "is a copy")):
            done = run_script(path, env, "--clean", str(folder))
            assert done.returncode == 1 and said in done.stderr, done.stderr[-2000:]
        assert not calls.exists(), "a --clean refused for a live run still called hermes"
        held.stdin.write("die\n")
        held.stdin.close()
        assert held.wait(30) == 1
    done = run_script(path, env, "--clean", str(run))
    assert "still going" not in done.stderr and "gateway attach" in calls.read_text(), done.stderr[-2000:]
    assert done.returncode != 0
