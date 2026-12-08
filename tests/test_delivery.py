from __future__ import annotations

import json
import sys
import time
from contextvars import ContextVar
from types import ModuleType

import pytest

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime, current_home


def _ws(rt, coord="c1", sid="local-a", title="A"):
    ws = rt.store.create(coordinator_sid=coord, title=title, instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id=sid, status="running")
    return rt.store.get(ws.ref)


def test_batches_one_turn_per_coordinator(rt, fake_gateway):
    rt.test_settings["batch_seconds"] = 0
    hooks = Hooks(lambda: rt)
    _ws(rt, sid="local-a", title="A")
    _ws(rt, sid="local-b", title="B")
    _ws(rt, coord="c2", sid="local-c", title="C")
    for sid in ("local-a", "local-b", "local-c"):
        hooks.on_session_end(session_id=sid, completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 2
    submits = [kw for name, kw in fake_gateway.calls if name == "submit"]
    by_coord = {kw["session_id"]: kw for kw in submits}
    assert set(by_coord) == {"c1", "c2"}
    assert "W1 'A'" in by_coord["c1"]["text"] and "W2 'B'" in by_coord["c1"]["text"]
    assert all(kw["hidden"] and kw["queued"] for kw in submits)


def test_failed_delivery_retries_with_same_submission_id(rt, fake_gateway):
    rt.test_settings["batch_seconds"] = 0
    hooks = Hooks(lambda: rt)
    _ws(rt)
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    fake_gateway.fail_on.add("submit")
    assert rt.deliver_due() == 0
    fake_gateway.fail_on.clear()
    assert rt.deliver_due(now=time.time() + 10_000) == 1
    ids = [kw["submission_id"] for name, kw in fake_gateway.calls if name == "submit"]
    assert len(ids) == 2 and ids[0] == ids[1]  # the gateway admits a repeated id once


def test_wake_cap_holds_updates(rt, fake_gateway):
    rt.test_settings["batch_seconds"] = 0
    rt.test_settings["wakes_per_hour"] = 1
    hooks = Hooks(lambda: rt)
    _ws(rt)
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 1
    rt.store.update("W1", expect_turn=1)
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 0
    assert [name for name, _ in fake_gateway.calls].count("submit") == 1


def _submits(fake_gateway):
    return fake_gateway.names().count("submit")


def test_wake_cap_counts_one_wake_for_updates_sent_together(rt, fake_gateway):
    """Five updates sent in one message wake the coordinator once: one wake of ``wakes_per_hour`` (#103)."""
    rt.test_settings.update(batch_seconds=0, wakes_per_hour=2)
    hooks = Hooks(lambda: rt)
    for n in range(5):
        _ws(rt, sid=f"local-{n}", title=f"T{n}")
        hooks.on_session_end(session_id=f"local-{n}", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 1

    rt.store.update("W1", expect_turn=1)
    hooks.on_session_end(session_id="local-0", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 1
    rt.store.update("W1", expect_turn=1)
    hooks.on_session_end(session_id="local-0", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 0
    assert _submits(fake_gateway) == 2
    [held] = rt.store.due(now=10**12)
    assert (held.attempts, rt.store.delivered_since("c1", 0)) == (0, 2)


def test_wake_cap_counts_each_message_sent_apart(rt, fake_gateway):
    """Five updates sent in five messages spend five wakes, and the cap holds the sixth (#103)."""
    rt.test_settings.update(batch_seconds=0, wakes_per_hour=5)
    hooks = Hooks(lambda: rt)
    _ws(rt)
    for _ in range(6):
        rt.store.update("W1", expect_turn=1)
        hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
        rt.deliver_due()
    assert _submits(fake_gateway) == 5
    assert rt.store.delivered_since("c1", 0) == 5
    assert len(rt.store.due(now=10**12)) == 1


def test_wake_cap_counts_each_update_delivered_without_a_pinned_message(rt):
    """A row delivered before 0.2.8 pinned batches carries no ``delivery_id``: each such row counts as one wake."""
    ws = _ws(rt)
    for _ in range(3):
        rt.store.mark_delivered([rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done")])
    pinned = [rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done") for _ in range(2)]
    fence = rt.store.take_lease("test", 600)
    assert rt.store.pin_delivery("c1", pinned, "wsu-together", "text", fence=fence)
    rt.store.release_lease(fence)
    rt.store.mark_delivered(pinned)
    assert rt.store.delivered_since("c1", 0) == 4


def test_wake_cap_hold_leaves_every_delivery_attempt(rt, fake_gateway, monkeypatch):
    """An update held over ``wakes_per_hour`` still gets ``max_attempts`` real submits once the cap lifts (#36)."""
    clock = [1_800_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    rt.test_settings.update(batch_seconds=0, wakes_per_hour=1, max_attempts=3)
    hooks = Hooks(lambda: rt)
    _ws(rt)
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 1
    rt.store.update("W1", expect_turn=1)
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    for _ in range(3):
        clock[0] += 600
        assert rt.deliver_due() == 0
    assert fake_gateway.names().count("submit") == 1

    clock[0] += 3600
    fake_gateway.fail_on.add("submit")
    for _ in range(10):
        if rt.store.oldest_pending_at("c1") is None:
            break
        clock[0] += 600
        assert rt.deliver_due() == 0
    assert rt.store.oldest_pending_at("c1") is None
    assert fake_gateway.names().count("submit") - 1 == 3


def test_busy_coordinator_holds_update(rt, fake_gateway):
    rt.test_settings["batch_seconds"] = 0
    hooks = Hooks(lambda: rt)
    _ws(rt)
    fake_gateway.sessions["c1"] = {"running": True, "execution_generation": 3, "revision": 1}
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    assert rt.deliver_due() == 0
    item = rt.store.due(now=10**12)[0]
    assert item.attempts == 0  # holding costs no attempt
    fake_gateway.sessions["c1"]["running"] = False
    assert rt.deliver_due(now=time.time() + 60) == 1


def test_digest_shows_oldest_pending_update_even_before_it_is_due(rt, monkeypatch):
    hooks = Hooks(lambda: rt)
    ws = _ws(rt)
    other = _ws(rt, coord="c2", sid="local-b")
    clock = [1_800_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    sent = rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done")
    rt.store.mark_delivered([sent])
    dropped = rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done")
    fence = rt.store.take_lease("test", 600)
    rt.store.mark_failed([dropped], "abandoned", retry_in=0, max_attempts=1, fence=fence)
    rt.store.release_lease(fence)
    rt.store.enqueue(coordinator_sid="c2", ref=other.ref, kind="done")
    assert "update pending" not in hooks.pre_llm_call(session_id="c1")["context"]

    clock[0] += 60
    oldest = rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done", delay=600)
    clock[0] += 60
    rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done")
    digest = hooks.pre_llm_call(session_id="c1")
    assert digest and "Oldest workstream update pending since 2027-01-15 08:01 UTC" in digest["context"]
    assert "Oldest workstream update pending since 2027-01-15 08:00 UTC" in (
        hooks.pre_llm_call(session_id="c2")["context"]
    )
    assert hooks.pre_llm_call(session_id="c1") is None

    rt.store.mark_delivered([oldest])
    assert "Oldest workstream update pending since 2027-01-15 08:02 UTC" in (
        hooks.pre_llm_call(session_id="c1")["context"]
    )
    assert rt.deliver_due() == 2
    assert "update pending" not in hooks.pre_llm_call(session_id="c1")["context"]


def test_digest_shows_pending_update_for_a_closed_workstream(rt):
    ws = _ws(rt)
    rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="done")
    rt.store.update(ws.ref, closed_at=time.time())

    digest = Hooks(lambda: rt).pre_llm_call(session_id="c1")

    assert digest and "Oldest workstream update pending since" in digest["context"]
    assert f"{ws.ref} 'A'" not in digest["context"]


@pytest.mark.parametrize("process_cap, served_cap", [(0, 1), (1, 0)])
def test_delivery_thread_uses_its_runtime_home(tmp_path, monkeypatch, fake_gateway, process_cap, served_cap):
    process, served = tmp_path / "process", tmp_path / "served"
    for home, cap in ((process, process_cap), (served, served_cap)):
        home.mkdir()
        config = {"plugins": {"entries": {"workstreams": {"settings": {"wakes_per_hour": cap}}}}}
        (home / "config.yaml").write_text(json.dumps(config), encoding="utf-8")
    override = ContextVar("hermes_home_override", default=process)
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)

    def settings(key, default):
        config = json.loads((current_home() / "config.yaml").read_text(encoding="utf-8"))
        return config["plugins"]["entries"]["workstreams"]["settings"].get(key, default)

    rt = Runtime(served, settings=settings, gateway=fake_gateway, start_thread=False)
    ws = _ws(rt)
    rt.store.enqueue(coordinator_sid=ws.coordinator_sid, ref=ws.ref, kind="done")
    initial_due = rt.store.next_due_at()

    rt.start()
    try:
        deadline = time.monotonic() + 5
        while rt.store.next_due_at() == initial_due:
            assert time.monotonic() < deadline, "delivery thread did not process the update"
            time.sleep(0.01)
        assert fake_gateway.names().count("submit") == served_cap
        assert rt.store.delivered_since(ws.coordinator_sid, 0) == served_cap
        assert current_home() == process
    finally:
        rt.stop()
        rt._thread.join(timeout=5)
        assert not rt._thread.is_alive()
