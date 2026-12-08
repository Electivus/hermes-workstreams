"""A compaction that rotates a session id keeps the session the same workstream or coordinator.

Only ``post_compaction`` says that the old id became the new one, and Hermes does not send it again. These tests make
that hook's registry write fail (the registry is locked), let later compactions go through, and check what the
coordinator and the workstream can observe: turns counted, the update delivered, the refusal of a nested work_start,
and which session id each gateway call names.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import threading
import types
from contextlib import closing, contextmanager, nullcontext

import pytest
from conftest import host_get_config

from hermes_workstreams import texts
from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import PurgeDeferred, Store
from hermes_workstreams.tools import Tools

COORD = "local-coord"
WORKER = "local-fake1"


@contextmanager
def registry_locked(store):
    """Every registry connection of ``store`` fails as a locked database does after its busy timeout."""

    def locked(**_):
        raise sqlite3.OperationalError("database is locked")

    store._db = locked
    try:
        yield
    finally:
        del store._db


def _start(rt, tmp_path):
    tools = Tools(lambda: rt, lambda: str(tmp_path))
    started = json.loads(tools.work_start({"title": "Fixture", "instructions": "Begin", "cwd": str(tmp_path)},
                                          session_id=COORD))
    assert started["ok"], started
    return tools, Hooks(lambda: rt)


def _compact(rt, hooks, chain, failing=()):
    for i, (old, new) in enumerate(zip(chain, chain[1:], strict=False)):
        with registry_locked(rt.store) if i in failing else nullcontext():
            hooks.post_compaction(session_id=new, old_session_id=old)


def _turn(hooks, sid, report="Done.\nSTATUS: done"):
    hooks.pre_llm_call(session_id=sid)
    hooks.post_tool_call(session_id=sid, tool_name="terminal")
    hooks.post_llm_call(session_id=sid, assistant_response=report)
    hooks.on_session_end(session_id=sid, completed=True, failed=False, interrupted=False)


def _submits(fake_gateway, sid):
    return [kw for name, kw in fake_gateway.calls if name == "submit" and kw["session_id"] == sid]


def _nested_start(tools, sid, tmp_path):
    return json.loads(tools.work_start({"title": "Nested", "instructions": "x", "cwd": str(tmp_path)}, session_id=sid))


@pytest.mark.parametrize("compactions, failing", [
    (2, {0}),        # the first write fails, the second compaction goes through
    (2, {1}),
    (3, {1}),        # a failure in the middle of three
    (3, {0, 1}),
    (3, {0, 2}),
    (3, {0, 1, 2}),  # no write lands: the process still knows
])
def test_a_workstream_stays_itself_across_compactions_whose_write_failed(rt, fake_gateway, tmp_path, compactions,
                                                                          failing):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    chain = [WORKER] + [f"compacted-{n}" for n in range(1, compactions + 1)]
    _compact(rt, hooks, chain, failing)
    now = chain[-1]

    _turn(hooks, now)
    ws = rt.store.get("W1")
    assert (ws.turns, ws.status, ws.tool_calls, ws.reported_status) == (1, "idle", 1, "done")
    assert rt.deliver_due() == 1
    update, = _submits(fake_gateway, COORD)
    assert "W1" in update["text"] and "STATUS: done" in update["text"]

    refused = _nested_start(tools, now, tmp_path)
    assert not refused["ok"] and "can't start workstreams" in refused["error"]
    assert rt.store.get("W2") is None


def test_a_coordinator_stays_itself_across_compactions_whose_write_failed(rt, fake_gateway, tmp_path):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    chain = [COORD, "coord-b", "coord-c"]
    _compact(rt, hooks, chain, failing={0})
    now = chain[-1]

    listed = json.loads(tools.work_list({}, session_id=now))
    assert [w["ref"] for w in listed["workstreams"]] == ["W1"]
    digest = hooks.pre_llm_call(session_id=now)
    assert digest and "W1 'Fixture'" in digest["context"]
    sent = json.loads(tools.work_send({"ref": "W1", "text": "more"}, session_id=now))
    assert sent["ok"], sent

    _turn(hooks, WORKER)
    assert rt.deliver_due() == 1
    update, = _submits(fake_gateway, COORD)  # the chat's own id, the one the gateway keeps for it
    hooks.post_llm_call(session_id=now, user_message=update["text"], assistant_response=texts.COMPACTION_SKIP)
    assert rt.deliver_due() == 1
    assert len(_submits(fake_gateway, COORD)) == 2 and texts.RESENT_NOTE in _submits(fake_gateway, COORD)[-1]["text"]

    second = json.loads(tools.work_start({"title": "Second", "instructions": "y", "cwd": str(tmp_path)},
                                         session_id=now))
    assert second["ok"], second
    assert rt.store.get("W2").coordinator_sid == rt.store.get("W1").coordinator_sid
    assert {w["ref"] for w in json.loads(tools.work_list({}, session_id=COORD))["workstreams"]} == {"W1", "W2"}


def test_the_gateway_is_addressed_by_the_id_it_keeps_after_a_compaction(rt, fake_gateway, tmp_path):
    """A rotating compaction keeps the chat's socket-facing id; ``prompt.submit`` on the new segment's id answers
    ``permission_denied`` (measured on a scratch gateway)."""
    tools, hooks = _start(rt, tmp_path)
    _compact(rt, hooks, [WORKER, "compacted-1", "compacted-2"])
    fake_gateway.calls.clear()

    sent = json.loads(tools.work_send({"ref": "W1", "text": "more"}, session_id=COORD))
    assert sent["ok"], sent
    json.loads(tools.work_read({"ref": "W1", "transcript": True}, session_id=COORD))
    json.loads(tools.work_stop({"ref": "W1"}, session_id=COORD))
    addressed = {kw["session_id"] for _, kw in fake_gateway.calls if "session_id" in kw}
    assert addressed == {WORKER}


def test_test_cleanup_sees_a_batch_after_the_coordinator_compacted(rt, fake_gateway, tmp_path):
    """A batch whose acknowledgement was lost still holds cleanup off after the coordinator's id rotated."""
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _turn(hooks, WORKER)
    fake_gateway.errors["submit"] = GatewayError("synthetic lost acknowledgement", code="timeout")
    assert rt.deliver_due() == 0
    _compact(rt, hooks, [COORD, "coord-b"])
    with pytest.raises(PurgeDeferred, match="unconfirmed delivery"):
        rt.store.begin_test_cleanup(COORD)
    fake_gateway.errors.clear()
    assert rt.deliver_due(now=10**12) == 1
    assert len(_submits(fake_gateway, COORD)) == 2 and not _submits(fake_gateway, "coord-b")


def test_the_same_compaction_seen_twice_and_by_another_process(rt, fake_gateway, tmp_path):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _compact(rt, hooks, [WORKER, "compacted-1"])
    _compact(rt, hooks, [WORKER, "compacted-1"])  # Hermes sent it again, or a second hook saw it
    _compact(rt, hooks, ["compacted-1", "compacted-2"])

    # Another process on the same registry (a CLI chat, or the gateway after a restart) sees the session's turn.
    other = Runtime(rt.home, settings=host_get_config({"batch_seconds": 0}), gateway=fake_gateway,
                    start_thread=False)
    other_hooks = Hooks(lambda: other)
    _turn(other_hooks, "compacted-2")
    ws = other.store.get("W1")
    assert (ws.turns, ws.status, ws.session_id) == (1, "idle", WORKER)
    refused = _nested_start(Tools(lambda: other, lambda: ""), "compacted-2", tmp_path)
    assert not refused["ok"] and "can't start workstreams" in refused["error"]
    assert other.deliver_due() == 1 and len(_submits(fake_gateway, COORD)) == 1


def test_a_compaction_write_that_failed_lands_with_the_next_hook(rt, tmp_path):
    """The hook keeps a failed write in memory and the next registry access writes it: another process knows it."""
    _, hooks = _start(rt, tmp_path)
    _compact(rt, hooks, [WORKER, "compacted-1"], failing={0})
    assert _aliases_on_disk(rt) == {}
    hooks.post_tool_call(session_id="compacted-1", tool_name="terminal")
    assert _aliases_on_disk(rt) == {"compacted-1": WORKER}


def _aliases_on_disk(rt):
    """What another process reads: the registry file, without this process's memory."""
    with closing(sqlite3.connect(rt.store.path)) as db:
        return dict(db.execute("SELECT session_id, previous FROM aliases"))


@contextmanager
def registry_held(rt, monkeypatch):
    """Another process holds the registry's write lock (a real SQLite lock); this process's waits are cut short."""
    real = Store._db
    monkeypatch.setattr(Store, "_db", lambda self, *, wait_s=10: real(self, wait_s=min(wait_s, 0.05)))
    holder = sqlite3.connect(rt.store.path, isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        yield
    finally:
        holder.execute("ROLLBACK")
        holder.close()
        monkeypatch.setattr(Store, "_db", real)


def test_a_compaction_reaching_a_runtime_whose_registry_cannot_open_yet_is_kept(rt, fake_gateway, tmp_path,
                                                                                  monkeypatch):
    """The process's runtime for the profile isn't built yet (as ``runtime_for`` builds it on first use)
    and the registry is locked when the compaction arrives. The link must not depend on the registry opening: once
    the lock is gone and another compaction follows, the workstream is still itself, with no restart in between."""
    _start(rt, tmp_path)
    kept = []

    def runtime():  # what runtime_for does: a runtime is kept once it was built, and built again until then
        if not kept:
            kept.append(Runtime(rt.home, settings=host_get_config({"batch_seconds": 0}), gateway=fake_gateway,
                                start_thread=False))
        return kept[0]

    cold = Hooks(runtime)
    with registry_held(rt, monkeypatch):
        cold.post_compaction(session_id="compacted-1", old_session_id=WORKER)
    cold.post_compaction(session_id="compacted-2", old_session_id="compacted-1")

    _turn(cold, "compacted-2")
    assert rt.store.get("W1").turns == 1
    refused = _nested_start(Tools(runtime, lambda: ""), "compacted-2", tmp_path)
    assert not refused["ok"] and "can't start workstreams" in refused["error"]
    assert rt.store.get("W2") is None
    assert _aliases_on_disk(rt) == {"compacted-1": WORKER, "compacted-2": "compacted-1"}


def test_memory_never_overrides_a_link_the_registry_already_has(rt, monkeypatch):
    """A link kept in memory for an id the registry already links elsewhere loses, as its write would: the answer is
    the registry's before the write, after it, and in another process."""
    rt.store.add_alias("collision", "W0")
    with registry_held(rt, monkeypatch):
        with pytest.raises(sqlite3.OperationalError):
            rt.store.add_alias("collision", "other")
        assert rt.store.resolve("collision") == "W0"
    assert rt.store.resolve("collision") == "W0"
    assert _aliases_on_disk(rt) == {"collision": "W0"}


def _row_named(rt, sid, *, as_coordinator=False):
    ws = rt.store.create(coordinator_sid=sid if as_coordinator else "someone-else", title="T", instructions="i",
                         cwd="/")
    if not as_coordinator:
        rt.store.update(ws.ref, session_id=sid)
    return ws.ref


def _loop(rt, monkeypatch, in_memory):
    links = {"b": "a", "a": "b", "x": "b"}
    for new, previous in links.items():
        with registry_held(rt, monkeypatch) if new in in_memory else nullcontext():
            try:
                rt.store.add_alias(new, previous)
            except sqlite3.OperationalError:
                assert new in in_memory
    return links


@pytest.mark.parametrize("in_memory", [(), ("a",), ("b",), ("a", "b")])
@pytest.mark.parametrize("first, as_coordinator", [("b", False), ("a", False), ("b", True)])
def test_links_that_loop_end_at_the_id_a_row_names(rt, monkeypatch, in_memory, first, as_coordinator):
    """Hermes never sends a loop, but the registry can't refuse one written by two processes. Every id of it, and an
    id leading into it, resolves to the one id of the loop that a row names (a workstream's session or a coordinator):
    the session's first id, which the gateway takes ``prompt.submit`` on. The smallest id may be a later segment."""
    ref = _row_named(rt, first, as_coordinator=as_coordinator)
    links = _loop(rt, monkeypatch, in_memory)
    assert {sid: rt.store.resolve(sid) for sid in links} == dict.fromkeys(links, first)
    if not as_coordinator:
        assert rt.store.by_session("x").ref == ref


@pytest.mark.parametrize("named", [(), ("a", "b")])
def test_links_that_loop_with_no_single_first_id_refuse(rt, monkeypatch, fake_gateway, tmp_path, named):
    """With no id of the loop in a row, or two, nothing tells which is the first: every lookup refuses, and a tool
    called from that session starts nothing."""
    for sid, as_coordinator in zip(named, (False, True), strict=False):
        _row_named(rt, sid, as_coordinator=as_coordinator)
    links = _loop(rt, monkeypatch, ())
    for sid in links:
        with pytest.raises(RuntimeError, match="loop"):
            rt.store.resolve(sid)
    out = json.loads(Tools(lambda: rt, lambda: "").work_start(
        {"title": "From a loop", "instructions": "x", "cwd": str(tmp_path)}, session_id="x"))
    assert not out["ok"] and "loop" in out["error"], out
    assert fake_gateway.calls == [] and [w.title for w in rt.store.all_open()] == ["T"] * len(named)


@pytest.mark.parametrize("tool", ["work_start", "work_send", "work_read", "work_list", "work_stop", "work_close",
                                  "work_cleanup"])
def test_a_refused_caller_never_opens_the_registry(tool):
    """A call with no chat session, or from a delegated subagent, is refused before the runtime is asked for."""

    def no_runtime():
        raise AssertionError("the registry was opened for a refused call")

    tools = Tools(no_runtime, lambda: "")
    subagent = types.SimpleNamespace(_delegate_depth=1)
    assert "needs a chat session" in json.loads(getattr(tools, tool)({"ref": "W1"}, session_id=""))["error"]
    assert "delegated subagent" in json.loads(getattr(tools, tool)({"ref": "W1"}, session_id="local-x",
                                                                    parent_agent=subagent))["error"]


def test_the_delivery_thread_outlives_a_registry_it_cannot_read(tmp_path, fake_gateway, monkeypatch):
    """A locked registry when the thread asks for its next due time costs that pass, not the thread: a dead thread
    leaves every later update undelivered until a restart."""
    constants = types.ModuleType("hermes_constants")
    constants.set_hermes_home_override = lambda home: None
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    asked = threading.Semaphore(0)
    real = Store.next_due_at
    calls = []

    def flaky(self):
        calls.append(1)
        asked.release()
        if len(calls) == 1:
            raise sqlite3.OperationalError("database is locked")
        return real(self)

    monkeypatch.setattr(Store, "next_due_at", flaky)
    runtime = Runtime(tmp_path / "home", settings=host_get_config({}), gateway=fake_gateway)
    try:
        assert asked.acquire(timeout=5)
        runtime.kick()
        assert asked.acquire(timeout=5), "the delivery thread died with the failed read"
    finally:
        runtime.stop()
