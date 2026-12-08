"""scripts/live_check.py leaves no registry rows behind, also when it fails halfway, and never touches a
row another chat owns. Offline: the gateway is the fake, ``hermes sessions delete`` is replaced, and the
run is cut short at its first transcript read."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import subprocess
from pathlib import Path

import pytest
from conftest import host_get_config

from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.tools import Tools

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "live_check.py"


@pytest.fixture()
def live_check(monkeypatch: pytest.MonkeyPatch):
    spec = importlib.util.spec_from_file_location("live_check_under_test", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    deleted: list[str] = []
    homes: set = set()
    monkeypatch.setattr(module, "delete_session", lambda run, sid: homes.add(run.home) or deleted.append(sid) or "")
    monkeypatch.setattr(module.time, "sleep", lambda s: None)

    def no_hermes(cmd, *args, **kwargs):  # the real CLI must never run from a test
        assert cmd[0] == "git", cmd
        return real_run(cmd, *args, **kwargs)

    real_run = subprocess.run
    monkeypatch.setattr(module.subprocess, "run", no_hermes)
    module.deleted, module.homes = deleted, homes
    return module


def _counts(rt) -> dict[str, int]:
    with sqlite3.connect(rt.store.path) as db:
        return {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("workstreams", "activity", "launch", "outbox", "seen")}


def _someone_elses_work(rt) -> None:
    ws = rt.store.create(coordinator_sid="real-coord", title="Real work", instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id="local-real", status="idle")
    rt.store.note_turn_start("local-real")
    rt.store.note_tool("local-real", "terminal")
    rt.store.enqueue(coordinator_sid="real-coord", ref=ws.ref, kind="turn")
    rt.store.set_digest("real-coord", "W1:idle")


def test_a_run_that_fails_halfway_removes_its_registry_rows_and_no_others(rt, fake_gateway, tmp_path, live_check):
    _someone_elses_work(rt)
    before = _counts(rt)
    rt24 = Runtime(rt.home, settings=host_get_config({}), gateway=fake_gateway, start_thread=False)
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    fake_gateway.errors["transcript"] = GatewayError("session.transcript: storage_unavailable", code=4001)
    with pytest.raises(GatewayError):
        live_check.run(rt, rt24, repo)
    assert live_check.deleted == ["local-fake1", "local-fake2"]  # its coordinator and its workstream
    assert live_check.homes == {rt.home}  # deleted on the profile the run used, never another
    assert _counts(rt) == before
    real = rt.store.get("W1")
    assert real.title == "Real work" and real.tool_calls == 1 and rt.store.last_digest("real-coord") == "W1:idle"
    assert rt.store.get("W2") is None and not rt.store.is_coordinator("local-fake1")
    assert ("registry rows of this run removed", True) in [(name, ok) for name, ok, _ in live_check.results]
    # The number it used stays used: the next workstream is W3, never a second W2.
    assert rt.store.create(coordinator_sid="real-coord", title="Next", instructions="i", cwd="/x").ref == "W3"


def test_rows_stay_while_a_chat_of_the_run_could_not_be_deleted(rt, fake_gateway, tmp_path, live_check, monkeypatch):
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    monkeypatch.setattr(live_check, "delete_session",
                        lambda _run, sid: "session is running" if sid == "local-fake2" else "")
    fake_gateway.errors["transcript"] = GatewayError("session.transcript: storage_unavailable", code=4001)
    with pytest.raises(GatewayError):
        live_check.run(rt, rt, repo)
    assert rt.store.get("W1") is not None and rt.store.is_coordinator("local-fake1")  # still a workstream
    [(name, ok, detail)] = [r for r in live_check.results if r[0] == "registry rows of this run removed"]
    assert not ok and "local-fake2: session is running" in detail


def test_cleanup_reports_deferral_and_completes_after_ack(rt, fake_gateway, live_check):
    coord = "local-synthetic-coord"
    for title in ("First fixture", "Second fixture"):
        ws = rt.store.create(coordinator_sid=coord, title=title, instructions="i", cwd="/fixture")
        rt.store.update(ws.ref, session_id=f"local-worker-{ws.ref}")
        rt.store.enqueue(coordinator_sid=coord, ref=ws.ref, kind="waiting")
    fake_gateway.errors["submit"] = GatewayError("synthetic timeout", code="timeout")
    assert rt.deliver_due() == 0
    live_check.cleanup_run(rt, coord, [coord])
    name, ok, detail = live_check.results[-1]
    assert name == "registry rows of this run removed" and not ok and "unconfirmed delivery" in detail
    assert {ws.ref for ws in rt.store.for_coordinator(coord, include_closed=True)} == {"W1", "W2"}
    assert live_check.deleted == []
    fake_gateway.errors.clear()
    assert rt.deliver_due(now=10**12) == 1
    live_check.cleanup_run(rt, coord, [coord])
    assert live_check.results[-1][:2] == (name, True)
    assert not rt.store.is_coordinator(coord)
    assert set(live_check.deleted) == {coord, "local-worker-W1", "local-worker-W2"}


def test_a_half_started_chat_that_survives_keeps_its_row(rt, fake_gateway, tmp_path, live_check, monkeypatch):
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    fake_gateway.fail_on.update({"submit", "mutate"})  # the brief is refused and the discard fails too
    monkeypatch.setattr(live_check, "delete_session", lambda _run, sid: "busy" if sid == "local-fake2" else "")
    with pytest.raises(KeyError):
        live_check.run(rt, rt, repo)
    assert rt.store.get("W1") is not None and rt.store.get("W1").session_id == "local-fake2"
    assert ("registry rows of this run removed", False) in [(n, ok) for n, ok, _ in live_check.results]


def test_a_chat_the_gateway_no_longer_has_counts_as_deleted(rt, fake_gateway, tmp_path, live_check, monkeypatch):
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    fake_gateway.fail_on.add("submit")  # work_start discards the half-started chat itself
    monkeypatch.setattr(live_check, "delete_session", lambda _run, sid: "not found" if sid == "local-fake2" else "")
    real_resume = type(fake_gateway.connection().__enter__()).resume

    def resume(self, session_id):
        if session_id == "local-fake2":
            raise GatewayError("session.resume: not_found", code=4001, data={"reason": "not_found"})
        return real_resume(self, session_id)

    monkeypatch.setattr(type(fake_gateway.connection().__enter__()), "resume", resume)
    with pytest.raises(KeyError):
        live_check.run(rt, rt, repo)
    assert rt.store.get("W1") is None
    assert ("registry rows of this run removed", True) in [(n, ok) for n, ok, _ in live_check.results]


def test_a_start_that_fails_still_leaves_no_row(rt, fake_gateway, tmp_path, live_check):
    _someone_elses_work(rt)
    before = _counts(rt)
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    fake_gateway.fail_on.add("submit")  # work_start writes its row, then the brief is refused
    with pytest.raises(KeyError):
        live_check.run(rt, rt, repo)
    assert _counts(rt) == before and rt.store.get("W2") is None
    assert "local-fake1" in live_check.deleted


def test_the_idle_session_step_skips_when_the_gateway_refuses_and_checks_when_it_closes(rt, fake_gateway, live_check,
                                                                                         monkeypatch):
    ws = rt.store.create(coordinator_sid="local-coord", title="live check", instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id="local-a", status="idle", reported_status="done")
    conn_cls = type(fake_gateway.connection().__enter__())
    asked: list = []

    def refuse(self, method, params):
        raise GatewayError(f"{method}: method_not_found", code=-32601)

    monkeypatch.setattr(conn_cls, "call", refuse, raising=False)
    live_check.end_idle_session(rt, ws.ref)
    assert live_check.results == []  # a SKIP line, neither PASS nor FAIL
    monkeypatch.setattr(conn_cls, "call", lambda self, method, params: asked.append((method, params)) or
                        {"closed": True, "messages": []}, raising=False)
    live_check.end_idle_session(rt, ws.ref)
    assert asked == [("session.close", {"session_id": "local-a"})]
    assert [(n, ok) for n, ok, _ in live_check.results] == [("ending an idle workstream's session is no interruption",
                                                             True)]


LAUNCH_STEPS = ["work_start with a reasoning effort and a skill starts",
                "the session runs at the reasoning effort asked",
                "the session was created with the effort and the skill",
                "work_read shows the effort and the skill",
                "the reasoning effort holds on the next turn",
                "a worktree start the gateway refuses leaves no worktree, branch or registry row",
                "a worktree start the gateway refuses leaves no chat"]


def _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch, *, keeps_the_refused_chat: bool = False
                 ) -> list[tuple[str, bool]]:
    """Run the launch step offline: turns end at once, and the gateway has every skill but ``no-such-skill-*``."""
    repo = live_check.scratch_repo(live_check.new_run(tmp_path / "scratch"))
    conn_cls = type(fake_gateway.connection().__enter__())
    real_create = conn_cls.create_session

    def create(self, **kw):
        if any(name.startswith("no-such-skill") for name in kw.get("skills") or ()):
            if keeps_the_refused_chat:  # a gateway that would create the chat and refuse afterwards
                real_create(self, **kw)
            raise GatewayError("session.create: unknown_skill", code=4001, data={"reason": "unknown_skill"})
        return real_create(self, **kw)

    def turn_ends(rt, ref, turns, timeout=600):
        return rt.store.update(ref, status="idle", turns=turns)

    monkeypatch.setattr(conn_cls, "create_session", create)
    monkeypatch.setattr(live_check, "wait", turn_ends)
    with fake_gateway.connection() as conn:
        coord = conn.create_session(cwd=str(repo), title="coordinator")["stored_session_id"]
    tools = Tools(lambda: rt, lambda: str(repo))
    live_check.launch_options(rt, lambda fn, args: json.loads(fn(args, session_id=coord)), tools, repo, coord,
                              "github")
    assert not (repo / ".worktrees").exists()
    return [(name, ok) for name, ok, _ in live_check.results]


def test_the_launch_step_reads_the_effort_and_the_skill_off_the_wire(rt, fake_gateway, tmp_path, live_check,
                                                                      monkeypatch):
    assert _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch) == [(name, True) for name in LAUNCH_STEPS]
    create = [kw for name, kw in fake_gateway.calls if name == "create_session"][1]
    assert create["reasoning"] == "low" and list(create["skills"]) == ["github"]  # not the profile's "medium"


def test_the_launch_step_asks_for_an_effort_the_profile_does_not_run_at(rt, fake_gateway, tmp_path, live_check,
                                                                         monkeypatch):
    fake_gateway.profile_effort = "low"
    assert all(ok for _, ok in _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch))
    assert [kw for name, kw in fake_gateway.calls if name == "create_session"][1]["reasoning"] == "medium"


def test_the_launch_step_fails_when_the_session_does_not_run_at_the_effort(rt, fake_gateway, tmp_path, live_check,
                                                                            monkeypatch):
    conn_cls = type(fake_gateway.connection().__enter__())
    real_resume = conn_cls.resume

    def resume_on_the_profiles_effort(self, session_id):
        snap = real_resume(self, session_id)
        return {**snap, "info": {**snap.get("info", {}), "reasoning_effort": "medium"}}

    monkeypatch.setattr(conn_cls, "resume", resume_on_the_profiles_effort)
    failed = [name for name, ok in _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch) if not ok]
    assert failed == ["the session runs at the reasoning effort asked", "the reasoning effort holds on the next turn"]


def test_the_launch_step_fails_when_the_refused_start_left_a_chat(rt, fake_gateway, tmp_path, live_check, monkeypatch):
    results = _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch, keeps_the_refused_chat=True)
    assert [name for name, ok in results if not ok] == ["a worktree start the gateway refuses leaves no chat"]


@pytest.mark.parametrize("reads_that_work", [0, 2])  # the count before the start fails, or the one after it
def test_the_launch_step_never_passes_a_chat_count_it_could_not_read(rt, fake_gateway, tmp_path, live_check,
                                                                     monkeypatch, reads_that_work):
    fake_gateway.fail_after["session.list"] = reads_that_work
    results = _launch_step(rt, fake_gateway, tmp_path, live_check, monkeypatch, keeps_the_refused_chat=True)
    assert results == [(name, True) for name in LAUNCH_STEPS[:-1]]  # a SKIP line, neither PASS nor FAIL
