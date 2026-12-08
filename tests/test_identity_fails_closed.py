"""A read that fails in a decision of identity or permission never becomes a default.

The registry can't be read for a moment (another process holds it under an exclusive lock): a session's compaction
aliases are written, but this process can't see them. Whatever a tool or hook then decides, it is either what it
decides with a readable registry, or nothing: a tool refuses and says to try again, a hook logs and changes nothing.
Nobody is taken for another session: a workstream for a coordinator, a coordinator for an unknown chat.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager

import pytest
from conftest import host_get_config

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import Store
from hermes_workstreams.tools import Tools

COORD, WORKER = "local-coord", "local-fake1"
COORD_NOW, WORKER_NOW = "coord-b", "compacted-1"  # the ids a compaction gave them; the aliases are on disk
RETRY = "try again"


def _setup(rt, tmp_path):
    rt.test_settings["batch_seconds"] = 0
    tools = Tools(lambda: rt, lambda: str(tmp_path))
    started = json.loads(tools.work_start({"title": "Fixture", "instructions": "Begin", "cwd": str(tmp_path)},
                                          session_id=COORD))
    assert started["ok"], started
    rt.store.add_alias(WORKER_NOW, WORKER)
    rt.store.add_alias(COORD_NOW, COORD)
    return tools, Hooks(lambda: rt)


@contextmanager
def reads_fail(store, times):
    """The next ``times`` registry connections fail as a locked database does after its busy timeout; then it reads."""
    real = store._db
    left = [times]

    def flaky(**kwargs):
        if left[0] > 0:
            left[0] -= 1
            raise sqlite3.OperationalError("database is locked")
        return real(**kwargs)

    store._db = flaky
    try:
        yield
    finally:
        del store._db


def _rows(rt):
    with sqlite3.connect(rt.store.path) as db:
        return db.execute("SELECT ref, coordinator_sid, session_id, status, turns, expect_turn, closed_at"
                          " FROM workstreams ORDER BY id").fetchall()


CALLS = [
    # (caller, tool, args)
    (WORKER_NOW, "work_start", {"title": "Nested", "instructions": "x"}),
    (WORKER_NOW, "work_send", {"ref": "W1", "text": "more"}),
    (WORKER_NOW, "work_stop", {"ref": "W1"}),
    (WORKER_NOW, "work_close", {"ref": "W1"}),
    (WORKER_NOW, "work_cleanup", {}),
    (WORKER_NOW, "work_read", {"ref": "W1"}),
    (WORKER_NOW, "work_list", {}),
    (COORD_NOW, "work_start", {"title": "Second", "instructions": "y"}),
    (COORD_NOW, "work_send", {"ref": "W1", "text": "more"}),
    (COORD_NOW, "work_read", {"ref": "W1"}),
    (COORD_NOW, "work_list", {}),
    (COORD_NOW, "work_cleanup", {}),
]


def _call(rt, fake_gateway, tmp_path, caller, tool, args, failures):
    tools, _ = _setup(rt, tmp_path)
    if tool == "work_start":
        args = {**args, "cwd": str(tmp_path)}
    fake_gateway.calls.clear()
    before = _rows(rt)
    try:
        with reads_fail(rt.store, failures):
            out = json.loads(getattr(tools, tool)(args, session_id=caller))
    except sqlite3.Error as exc:  # a read that raises is no decision either
        out = {"ok": False, "error": f"raised {exc}"}
    out.pop("workstream", None)
    for w in out.get("workstreams") or ():
        for key in ("progress", "last_activity", "registry_updated"):
            w.pop(key, None)
    out = json.loads(json.dumps(out).replace(str(tmp_path), "<tmp>"))
    calls = [(name, kw.get("session_id")) for name, kw in fake_gateway.calls]
    return before, out, _rows(rt), calls


@pytest.mark.parametrize("caller, tool, args", CALLS)
@pytest.mark.parametrize("failures", [1, 2, 3, 4])
def test_a_tool_decides_as_with_a_readable_registry_or_refuses(rt, fake_gateway, tmp_path, caller, tool, args,
                                                                failures, tmp_path_factory):
    """For any number of failed reads in a row, the tool's answer is the one a readable registry gives, or a refusal
    that changed nothing. The workstream's own work_start with two failures must not create W2."""
    readable = tmp_path_factory.mktemp("readable")
    other_gw = type(fake_gateway)()
    other = Runtime(readable / "home", settings=host_get_config({"batch_seconds": 0}), gateway=other_gw,
                    start_thread=False)
    other.test_settings = {}
    _, expected, expected_rows, expected_calls = _call(other, other_gw, readable, caller, tool, args, 0)

    before, out, rows, calls = _call(rt, fake_gateway, tmp_path, caller, tool, args, failures)
    if out.get("ok") is False and (RETRY in out["error"] or out["error"].startswith("raised")):
        assert (rows, calls) == (before, [])
    else:
        assert out == expected
        assert [r[:3] for r in rows] == [r[:3] for r in expected_rows]
        assert [name for name, _ in calls] == [name for name, _ in expected_calls]


def test_an_exclusive_reader_lock_refuses_the_nested_start(rt, fake_gateway, tmp_path, monkeypatch):
    """The alias is on disk, another connection holds the registry with an
    exclusive lock (a real SQLite lock, reads fail too) and lets go after this process's second failed read."""
    tools, _ = _setup(rt, tmp_path)
    holder = sqlite3.connect(rt.store.path, isolation_level=None)
    holder.execute("PRAGMA locking_mode=EXCLUSIVE")
    holder.execute("BEGIN EXCLUSIVE")
    holder.execute("SELECT COUNT(*) FROM aliases").fetchone()
    real, failed = Store._db, []

    def short(self, *, wait_s=10):
        try:
            return real(self, wait_s=min(wait_s, 0.05))
        except sqlite3.OperationalError:
            failed.append(1)
            if len(failed) == 2:
                holder.close()
            raise

    monkeypatch.setattr(Store, "_db", short)
    fake_gateway.calls.clear()
    try:
        out = json.loads(tools.work_start({"title": "Nested", "instructions": "x", "cwd": str(tmp_path)},
                                          session_id=WORKER_NOW))
    finally:
        holder.close()
    assert failed, "the real lock was not reached"
    assert not out["ok"] and RETRY in out["error"], out
    assert rt.store.get("W2") is None and fake_gateway.calls == []
    monkeypatch.setattr(Store, "_db", real)
    again = json.loads(tools.work_start({"title": "Nested", "instructions": "x", "cwd": str(tmp_path)},
                                        session_id=WORKER_NOW))
    assert not again["ok"] and "can't start workstreams" in again["error"]


def _state(rt):
    ws = rt.store.get("W1")
    with sqlite3.connect(rt.store.path) as db:
        outbox = [k for (k,) in db.execute("SELECT kind FROM outbox ORDER BY id")]
        seen = db.execute("SELECT coordinator_sid FROM seen ORDER BY 1").fetchall()
    return (ws.status, ws.turns, ws.tool_calls, ws.reported_status, ws.expect_turn, ws.waiting_on,
            ws.turn_started_at is not None, outbox, seen)


EVENTS = [
    ("pre_llm_call", {"session_id": WORKER_NOW}),
    ("post_tool_call", {"session_id": WORKER_NOW, "tool_name": "terminal"}),
    ("post_llm_call", {"session_id": WORKER_NOW, "assistant_response": "Done.\nSTATUS: done"}),
    ("on_session_end", {"session_id": WORKER_NOW, "completed": True, "failed": False, "interrupted": False}),
    ("on_human_input_request", {"session_id": WORKER_NOW, "kind": "approval", "prompt": "ls", "request_id": "r2"}),
    ("on_human_input_resolved", {"session_id": WORKER_NOW, "request_id": "r1"}),
    ("pre_llm_call", {"session_id": COORD_NOW}),
]


def _fire(rt, tmp_path, hook, payload, failures):
    _, hooks = _setup(rt, tmp_path)
    hooks.on_human_input_request(session_id=WORKER, kind="approval", prompt="ls", request_id="r1")
    before = _state(rt)
    with reads_fail(rt.store, failures):
        returned = getattr(hooks, hook)(**payload)
    return before, bool(returned), _state(rt)


@pytest.mark.parametrize("hook, payload", EVENTS)
@pytest.mark.parametrize("failures", [1, 2, 3])
def test_a_hook_acts_as_with_a_readable_registry_or_logs_and_changes_nothing(rt, fake_gateway, tmp_path,
                                                                             tmp_path_factory, hook, payload, failures,
                                                                             caplog):
    readable = tmp_path_factory.mktemp("readable")
    other = Runtime(readable / "home", settings=host_get_config({"batch_seconds": 0}),
                    gateway=type(fake_gateway)(), start_thread=False)
    other.test_settings = {}
    _, expected_return, expected = _fire(other, readable, hook, payload, 0)

    with caplog.at_level(logging.WARNING, logger="hermes.plugins.workstreams"):
        before, returned, after = _fire(rt, tmp_path, hook, payload, failures)
    if (returned, after) != (expected_return, expected):
        assert (returned, after) == (False, before)
        assert f"{hook} failed" in caplog.text


def test_the_workstreams_command_says_to_try_again_when_the_registry_cannot_be_read(rt, tmp_path, monkeypatch):
    import hermes_workstreams

    class Ctx:
        def register_tool(self, **_):
            pass

        def register_hook(self, *_, **__):
            pass

        def register_command(self, name, handler, **_):
            self.command = handler

        def on_unload(self, callback):
            pass

    _setup(rt, tmp_path)
    monkeypatch.setattr(hermes_workstreams, "current_home", lambda: tmp_path)
    monkeypatch.setattr(hermes_workstreams, "runtime_for", lambda home, settings: rt)
    ctx = Ctx()
    hermes_workstreams.register(ctx)
    assert "W1" in ctx.command("", session_id=COORD_NOW)
    for failures in (1, 2, 3):
        with reads_fail(rt.store, failures):
            text = ctx.command("", session_id=COORD_NOW)
        assert "W1" in text or RETRY in text, text


# -- what a tool decides with: the chat's folder, settings -------------------------------------------------------


def test_work_start_refuses_when_the_chat_folder_cannot_be_read(rt, tmp_path, monkeypatch, fake_gateway):
    """Without ``cwd``, work_start runs in the chat's folder; a failed read of it is no folder (the home), but a
    refusal."""
    import hermes_workstreams

    class Ctx:
        def __init__(self):
            self.tools = {}

        def register_tool(self, name, handler, **_):
            self.tools[name] = handler

        def register_hook(self, *_, **__):
            pass

        def register_command(self, *_, **__):
            pass

        def on_unload(self, callback):
            pass

        def session_cwd(self):
            raise OSError("no session context")

    monkeypatch.setattr(hermes_workstreams, "current_home", lambda: tmp_path)
    monkeypatch.setattr(hermes_workstreams, "runtime_for", lambda home, settings: rt)
    ctx = Ctx()
    hermes_workstreams.register(ctx)
    out = json.loads(ctx.tools["work_start"]({"title": "T", "instructions": "x"}, session_id=COORD))
    assert not out["ok"] and RETRY in out["error"], out
    assert rt.store.get("W1") is None and fake_gateway.calls == []


def _runtime_whose_setting_fails(tmp_path, fake_gateway, broken):
    host = host_get_config({"batch_seconds": 0})

    def settings(key, default):
        if key == broken:
            raise OSError("config.yaml can't be read")
        return host(key, default)

    return Runtime(tmp_path / "home", settings=settings, gateway=fake_gateway, start_thread=False)


def test_work_start_refuses_when_its_limit_cannot_be_read(tmp_path, fake_gateway):
    """A failed read of the limit is no default: the start waits."""
    rt = _runtime_whose_setting_fails(tmp_path, fake_gateway, "max_running")
    out = json.loads(Tools(lambda: rt, lambda: "").work_start(
        {"title": "T", "instructions": "x", "cwd": str(tmp_path)}, session_id=COORD))
    assert not out["ok"] and "max_running" in out["error"] and RETRY in out["error"], out
    assert rt.store.get("W1") is None and fake_gateway.calls == []


def test_work_start_takes_the_profiles_reasoning_when_its_setting_cannot_be_read(tmp_path, fake_gateway):
    """What the session runs on decides no identity or permission: a failed read leaves it to the profile, as an
    unset setting does, and the start goes on."""
    rt = _runtime_whose_setting_fails(tmp_path, fake_gateway, "reasoning")
    out = json.loads(Tools(lambda: rt, lambda: "").work_start(
        {"title": "T", "instructions": "x", "cwd": str(tmp_path)}, session_id=COORD))
    assert out["ok"], out
    [create] = [kw for name, kw in fake_gateway.calls if name == "create_session" and not kw.get("hidden")]
    assert not create.get("reasoning")
    ws = rt.store.get("W1")
    assert ws.turns == 0 and (ws.model, ws.provider, ws.reasoning) == ("", "", "")


def test_work_send_refuses_to_wake_a_workstream_when_the_limit_cannot_be_read(rt, tmp_path, fake_gateway):
    tools, hooks = _setup(rt, tmp_path)
    hooks.pre_llm_call(session_id=WORKER)
    hooks.post_llm_call(session_id=WORKER, assistant_response="Done.\nSTATUS: done")
    hooks.on_session_end(session_id=WORKER, completed=True, failed=False, interrupted=False)
    assert rt.store.get("W1").status == "idle"
    broken = _runtime_whose_setting_fails(tmp_path, fake_gateway, "max_running")
    fake_gateway.calls.clear()
    out = json.loads(Tools(lambda: broken, lambda: "").work_send({"ref": "W1", "text": "more"}, session_id=COORD))
    assert not out["ok"] and "max_running" in out["error"] and RETRY in out["error"], out
    assert fake_gateway.calls == [] and rt.store.get("W1").status == "idle"


def test_work_cleanup_refuses_when_its_wait_cannot_be_read(rt, tmp_path, fake_gateway):
    _setup(rt, tmp_path)
    broken = _runtime_whose_setting_fails(tmp_path, fake_gateway, "cleanup_after_hours")
    out = json.loads(Tools(lambda: broken, lambda: "").work_cleanup({"confirm": True}, session_id=COORD))
    assert not out["ok"] and "cleanup_after_hours" in out["error"] and RETRY in out["error"], out


# -- the failed alias write: what writes it again ---------------------------------------------------------------


def test_a_failed_alias_write_is_written_by_the_next_resolve_in_the_process_not_by_any_access(rt, tmp_path):
    """README and AGENTS.md: the next ``resolve`` (or compaction hook) in the same process writes it; a plain read of
    the registry or a delivery pass doesn't."""
    _, hooks = _setup(rt, tmp_path)

    def locked(**_):
        raise sqlite3.OperationalError("database is locked")

    rt.store._db = locked
    hooks.post_compaction(session_id="compacted-2", old_session_id=WORKER_NOW)
    del rt.store._db

    def on_disk():
        with sqlite3.connect(rt.store.path) as db:
            return dict(db.execute("SELECT session_id, previous FROM aliases"))

    assert "compacted-2" not in on_disk()
    rt.store.get("W1")
    rt.deliver_due()
    rt.store.next_due_at()
    assert "compacted-2" not in on_disk()
    assert rt.store.resolve("compacted-2") == WORKER
    assert on_disk()["compacted-2"] == WORKER_NOW
