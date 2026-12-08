"""A workstream that waits for the user: the coordinator hears it without waiting for an idle turn, and ahead of
the updates that wait for one."""

from __future__ import annotations

import sys
import threading
import time
from contextvars import ContextVar
from types import ModuleType

import pytest
from conftest import host_get_config

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime


@pytest.fixture()
def make_rt(tmp_path, fake_gateway):
    def make(**settings) -> Runtime:
        settings.setdefault("batch_seconds", 0)
        return Runtime(tmp_path / "home", settings=host_get_config(settings), gateway=fake_gateway,
                       start_thread=False)
    return make


def _ws(rt, coord="c1", sid="local-a", title="Fix the login"):
    ws = rt.store.create(coordinator_sid=coord, title=title, instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id=sid, status="running", expect_turn=1)
    rt.store.note_turn_start(sid)
    return rt.store.get(ws.ref)


def _ask(hooks, sid="local-a", kind="approval", prompt="<write to AGENTS.md>", request_id="r1"):
    hooks.on_human_input_request(session_id=sid, kind=kind, prompt=prompt, request_id=request_id,
                                 session_key="k", platform="desktop")


def _end(hooks, sid="local-a", report="Done.\nSTATUS: done"):
    hooks.post_llm_call(session_id=sid, assistant_response=report)
    hooks.on_session_end(session_id=sid, completed=True, failed=False, interrupted=False)


def _submits(gw):
    return [kw["text"] for name, kw in gw.calls if name == "submit"]


def test_a_waiting_notice_reaches_a_busy_coordinator_while_other_updates_wait(make_rt, fake_gateway):
    rt = make_rt()
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    fake_gateway.sessions["c1"] = {"running": True, "execution_generation": 3, "revision": 1}
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    _ask(hooks, sid="local-b")

    assert rt.deliver_due() == 1
    [text] = _submits(fake_gateway)
    assert "W2 'B' is waiting for the user" in text and "<write to AGENTS.md>" in text
    assert "W1 'A'" not in text
    assert [i.ref for i in rt.store.due(now=10**12)] == ["W1"]  # the finished turn still waits for an idle coordinator

    fake_gateway.sessions["c1"]["running"] = False
    assert rt.deliver_due(now=time.time() + 60) == 1
    assert "W1 'A' finished a turn" in _submits(fake_gateway)[1]


def test_the_last_wake_of_the_hour_goes_to_the_waiting_notice(make_rt, fake_gateway):
    rt = make_rt(wakes_per_hour=1)
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    _ask(hooks, sid="local-b")

    assert rt.deliver_due() == 1
    [text] = _submits(fake_gateway)
    assert "W2 'B' is waiting for the user" in text and "W1 'A'" not in text


def test_a_retried_waiting_notice_also_goes_first(make_rt, fake_gateway):
    rt = make_rt(wakes_per_hour=1)
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    _ask(hooks, sid="local-b")
    fake_gateway.fail_on.add("submit")
    assert rt.deliver_due() == 0  # both pinned, to be retried with the same ids and texts
    fake_gateway.fail_on.clear()

    assert rt.deliver_due(now=time.time() + 10_000) == 1
    assert "W2 'B' is waiting for the user" in _submits(fake_gateway)[-1]


def test_a_turn_that_ends_needing_input_reaches_a_busy_coordinator(make_rt, fake_gateway):
    rt = make_rt()
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    fake_gateway.sessions["c1"] = {"running": True, "execution_generation": 3, "revision": 1}
    _end(hooks, sid="local-a")
    _end(hooks, sid="local-b", report="Which API?\nSTATUS: needs-input")

    assert rt.deliver_due() == 1
    [text] = _submits(fake_gateway)
    assert "W2 'B' finished a turn" in text and "W1 'A'" not in text


def test_the_last_wake_of_the_hour_goes_to_a_turn_that_needs_input(make_rt, fake_gateway):
    rt = make_rt(wakes_per_hour=1)
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    _end(hooks, sid="local-a")
    _end(hooks, sid="local-b", report="Which API?\nSTATUS: needs-input")

    assert rt.deliver_due() == 1
    [text] = _submits(fake_gateway)
    assert "W2 'B' finished a turn" in text and "W1 'A'" not in text


def test_hooks_do_not_wait_on_the_config(tmp_path, fake_gateway):
    config = {"batch_seconds": 7}
    saving = threading.Event()

    def settings(key, default):
        if saving.is_set():
            time.sleep(2)  # a config save holds Hermes's config lock
        return config.get(key, default)

    rt = Runtime(tmp_path / "home", settings=settings, gateway=fake_gateway, start_thread=False)
    hooks = Hooks(lambda: rt)
    _ws(rt)
    saving.set()
    started = time.monotonic()
    _ask(hooks)
    _end(hooks)
    assert time.monotonic() - started < 1

    items = rt.store.due(now=time.time() + 3600)
    assert len(items) == 2 and all(round(i.due_at - i.created_at) == 7 for i in items)


def test_the_delivery_thread_brings_a_changed_setting_to_the_hooks(tmp_path, monkeypatch, fake_gateway):
    override = ContextVar("hermes_home_override", default=tmp_path)
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    config = {"batch_seconds": 0}
    rt = Runtime(tmp_path / "home", settings=host_get_config(config), gateway=fake_gateway,
                 start_thread=False)
    hooks = Hooks(lambda: rt)
    _ws(rt)
    config["batch_seconds"] = 42
    rt.start()
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            _ask(hooks, request_id=f"r{time.monotonic()}")
            if any(round(i.due_at - i.created_at) == 42 for i in rt.store.due(now=time.time() + 3600)):
                break
            rt.kick()
            time.sleep(0.05)
        else:
            pytest.fail("the hooks never saw the new batch_seconds")
    finally:
        rt.stop()
        rt._thread.join(timeout=5)
