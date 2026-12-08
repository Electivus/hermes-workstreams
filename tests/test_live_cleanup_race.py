from __future__ import annotations

import importlib.util
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import PurgeDeferred

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
COORD, A, B = "local-test-coordinator", "local-test-a", "local-test-b"
OTHER_COORD, OTHER_WORKER = "local-test-neighbor", "local-test-other-worker"
COMPACTED = "local-test-compacted"


class Peer:
    def __init__(self, *, lose_ack=False):
        self.chats = {COORD, A, B, OTHER_COORD, OTHER_WORKER}
        self.lose_ack = lose_ack
        self.fail = True
        self.attempts = []
        self.accepted = {}
        self.during_submit: Callable[[], None] | None = None

    @contextmanager
    def connection(self):
        yield self

    def create_session(self, **_):
        return {"stored_session_id": COORD}

    def transcript(self, *_args, **_kwargs):
        return {"rows": []}

    def resume(self, sid):
        if sid not in self.chats:
            raise GatewayError("session.resume: not_found", code=4001, data={"reason": "not_found"})
        return {"running": False}

    def submit(self, sid, text, submission_id, *, queued=True, hidden=False):
        assert sid in self.chats and queued
        if not hidden:
            return {"status": "queued"}
        key = sid, submission_id
        self.attempts.append((key, text))
        if self.during_submit:
            interleave, self.during_submit = self.during_submit, None
            interleave()
        if self.fail and not self.lose_ack:
            raise BrokenPipeError("fixture: receiver did not get the send")
        assert self.accepted.setdefault(key, text) == text
        if self.fail:
            raise TimeoutError("fixture: receiver accepted, acknowledgement lost")
        return {"status": "queued"}


def _load_script(name, monkeypatch):
    monkeypatch.setitem(sys.modules, "hermes_workstreams", sys.modules["hermes_workstreams"])
    spec = importlib.util.spec_from_file_location("cleanup_script_under_test", SCRIPTS / f"live_{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _drive_cleanup(name, rt, peer, tmp_path, monkeypatch, delete):
    script = _load_script(name, monkeypatch)
    if name == "check":
        monkeypatch.setattr(script, "delete_session", lambda run, sid: delete(sid) if run.home == rt.home else "home")
        script.cleanup_run(rt, COORD, [COORD])
        return script.results[-1][1]

    def fake_subprocess(command, **kwargs):
        if command[0] == "git":
            return SimpleNamespace(returncode=0, stderr="", stdout="")
        assert command[:5] == ["hermes", "-p", "default", "sessions", "delete"] and command[6:] == ["--yes"]
        assert kwargs["env"]["HERMES_HOME"] == str(rt.home.resolve())  # the profile the run's chats are in
        reason = delete(command[5])
        return SimpleNamespace(returncode=bool(reason), stderr=reason, stdout="")

    monkeypatch.setattr(script, "subprocess", SimpleNamespace(run=fake_subprocess, DEVNULL=subprocess.DEVNULL))
    monkeypatch.setenv("HERMES_HOME", str(rt.home))
    args = [f"live_{name}.py", "--dir", str(tmp_path / "scratch"), "--cleanup"]
    if name == "smoke":
        monkeypatch.setattr(script, "Gateway", lambda *_: peer)
        args += ["--timeout", "0"]
    else:
        noop = lambda *_args, **_kwargs: "{}"  # noqa: E731
        stub = SimpleNamespace(work_start=lambda *_args, **_kwargs: '{"started":{"ref":"W1"}}',
                               work_send=lambda *_args, **_kwargs: '{"outcome":"started"}',
                               work_read=noop, work_stop=noop, work_close=noop)
        monkeypatch.setattr(script, "Runtime", lambda *_args, **_kwargs: rt)
        monkeypatch.setattr(script, "Tools", lambda *_: stub)
        monkeypatch.setattr(script, "wait_idle", lambda *_: rt.store.get("W1").__dict__)
        monkeypatch.setattr(script, "time", SimpleNamespace(strftime=lambda _: "fixture", sleep=lambda _: None))
    monkeypatch.setattr(sys, "argv", args)
    try:
        return script.main() == 0
    except PurgeDeferred:
        return False


@pytest.mark.parametrize("script", ["check", "smoke", "tools"])
@pytest.mark.parametrize("winner", ["cleanup", "delivery", "lost_ack", "exhausted", "incomplete_cleanup"])
def test_cleanup_and_delivery_serialize_for_the_whole_coordinator(script, winner, tmp_path, monkeypatch):
    peer = Peer(lose_ack=winner in ("lost_ack", "exhausted"))
    home = tmp_path / "hermes"
    settings = {"batch_seconds": 0, "max_attempts": 1 if winner == "exhausted" else 5}

    def runtime():
        return Runtime(home, settings=settings.get, gateway=peer, start_thread=False)

    rt, dispatch = runtime(), runtime()
    for title, sid in (("First fixture", A), ("Second fixture", B), ("Unrelated fixture", OTHER_WORKER)):
        coord = OTHER_COORD if sid == OTHER_WORKER else COORD
        ws = rt.store.create(coordinator_sid=coord, title=title, instructions="fixture", cwd=str(tmp_path))
        rt.store.update(ws.ref, session_id=sid)
        if coord == COORD:
            rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting", note=title)
    foreign = rt.store.get("W3")

    cleanup_first = winner in ("cleanup", "incomplete_cleanup")
    if not cleanup_first:
        assert dispatch.deliver_due() == 0
        assert len(peer.accepted) == int(peer.lose_ack)
    else:
        stale = dispatch.store.due(10**12)
        assert {item.ref for item in stale} == {"W1", "W2"}
        monkeypatch.setattr(dispatch.store, "due", lambda _now: stale)

    removed = []

    def delete(sid):
        assert sid in (COORD, A, B)
        if not removed and cleanup_first:
            assert dispatch.deliver_due() == 0
        if winner == "incomplete_cleanup" and sid == B:
            return "synthetic deletion refused"
        peer.chats.remove(sid)
        removed.append(sid)
        return ""

    cleaned = _drive_cleanup(script, rt, peer, tmp_path, monkeypatch, delete)
    assert rt.store.get("W3") == foreign and {OTHER_COORD, OTHER_WORKER} <= peer.chats
    if cleanup_first:
        assert peer.attempts == [], (f"a batch was reserved between cleanup and delete; {removed=}; "
                                     f"{peer.chats=}; {peer.attempts=}")
        assert cleaned == (winner == "cleanup")
        if cleaned:
            assert set(removed) == {COORD, A, B}
            assert not rt.store.is_coordinator(COORD)
            with sqlite3.connect(rt.store.path) as db:
                assert "First fixture" not in "\n".join(db.iterdump())
        else:
            assert set(removed) == {COORD, A} and B in peer.chats
            assert {w.ref for w in rt.store.for_coordinator(COORD, include_closed=True)} == {"W1", "W2"}
        restarted = runtime()
        assert restarted.store.next_due_at() is None
        assert restarted.deliver_due(now=10**12) == 0
        assert peer.attempts == []
    else:
        assert not cleaned and not removed and {COORD, A, B} <= peer.chats
        assert {w.ref for w in rt.store.for_coordinator(COORD, include_closed=True)} == {"W1", "W2"}
        original, = peer.attempts
        peer.fail = False
        if winner == "exhausted":
            assert runtime().deliver_due(now=10**12) == 0
            assert peer.attempts == [original]
        else:
            assert runtime().deliver_due(now=10**12) == 1
            assert peer.attempts == [original, original] and len(peer.accepted) == 1
            assert "First fixture" in original[1] and "Second fixture" in original[1]

    peer.fail = False
    rt.store.enqueue(coordinator_sid=OTHER_COORD, ref="W3", kind="waiting", note="Unrelated fixture")
    assert runtime().deliver_due(now=10**12) == 1
    assert peer.attempts[-1][0][0] == OTHER_COORD


def _runtime(home, peer):
    return Runtime(home, settings={"batch_seconds": 0}.get, gateway=peer, start_thread=False)


def _batch_with_lost_ack(home, peer, tmp_path):
    """W1 and W2 of COORD in one batch: its first attempt reached the receiver, the acknowledgement did not."""
    rt = _runtime(home, peer)
    for title, sid in (("First fixture", A), ("Second fixture", B)):
        ws = rt.store.create(coordinator_sid=COORD, title=title, instructions="fixture", cwd=str(tmp_path))
        rt.store.update(ws.ref, session_id=sid)
        rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting", note=title)
    assert rt.deliver_due() == 0
    assert len(peer.attempts) == len(peer.accepted) == 1
    peer.fail = False
    return rt


@pytest.mark.parametrize("script", ["check", "smoke", "tools"])
def test_a_stale_copy_of_a_confirmed_batch_is_not_sent_after_cleanup_begins(script, tmp_path, monkeypatch):
    peer = Peer(lose_ack=True)
    home = tmp_path / "hermes"
    rt = _batch_with_lost_ack(home, peer, tmp_path)
    late = _runtime(home, peer)
    stale = late.store.due(10**12)
    monkeypatch.setattr(late.store, "due", lambda _now: stale)
    assert _runtime(home, peer).deliver_due(now=10**12) == 1
    attempts_at_confirmation = len(peer.attempts)
    late_sent = []

    def delete(sid):
        if not late_sent:
            late_sent.append(late.deliver_due())
        peer.chats.remove(sid)
        return ""

    assert _drive_cleanup(script, rt, peer, tmp_path, monkeypatch, delete)
    assert late_sent == [0]
    assert len(peer.attempts) == attempts_at_confirmation == 2
    assert len(peer.accepted) == 1


@pytest.mark.parametrize("compacted", [False, True])
def test_cleanup_waits_for_an_attempt_already_in_flight(compacted, tmp_path):
    peer = Peer(lose_ack=True)
    peer.chats.add(COMPACTED)
    home = tmp_path / "hermes"
    rt = _batch_with_lost_ack(home, peer, tmp_path)
    owner = COORD  # a compaction leaves the coordinator's rows under the id the script holds
    deferred_at = []

    def nobody_else_sends_then_clean():
        if compacted:
            rt.store.add_alias(COMPACTED, COORD)
        assert _runtime(home, peer).deliver_due(now=10**12) == 0  # one deliverer per registry
        with pytest.raises(PurgeDeferred, match="in flight"):
            rt.store.begin_test_cleanup(COORD)
        with pytest.raises(PurgeDeferred, match="in flight"):
            rt.store.purge("W1", coordinator_sid=owner)
        deferred_at.append(len(peer.attempts))

    peer.during_submit = nobody_else_sends_then_clean
    assert _runtime(home, peer).deliver_due(now=10**12) == 1
    assert deferred_at == [2]
    rt.store.begin_test_cleanup(owner)
    assert _runtime(home, peer).deliver_due(now=10**12) == 0
    assert len(peer.attempts) == 2
    assert len({submission_id for _sid, submission_id in peer.accepted}) == 1
    assert {sid for (sid, _), _ in peer.attempts} == {COORD}


HOLD_SEND = """
import importlib.util, sys
spec = importlib.util.spec_from_file_location("held_store", sys.argv[1])
store = sys.modules["held_store"] = importlib.util.module_from_spec(spec)
spec.loader.exec_module(store)
with store.Store(sys.argv[2]).sending(sys.argv[3], sys.argv[4]) as owed:
    print("held" if owed else "refused", flush=True)
    sys.stdin.read()
"""


def test_a_deliverer_that_dies_mid_send_stops_holding_cleanup_off(tmp_path):
    peer = Peer(lose_ack=True)
    home = tmp_path / "hermes"
    rt = _batch_with_lost_ack(home, peer, tmp_path)
    (delivery_id,) = {item.delivery_id for item in rt.store.due(10**12)}
    store_py = Path(__file__).resolve().parents[1] / "workstreams" / "store.py"
    with subprocess.Popen([sys.executable, "-c", HOLD_SEND, str(store_py), str(rt.store.path), COORD, delivery_id],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as sender:
        assert sender.stdout and sender.stdout.readline() == "held\n"
        with pytest.raises(PurgeDeferred, match="in flight"):
            rt.store.begin_test_cleanup(COORD)
        sender.kill()
        sender.wait()
    assert _runtime(home, peer).deliver_due(now=10**12) == 1
    rt.store.begin_test_cleanup(COORD)
    assert len(peer.attempts) == 2 and len(peer.accepted) == 1


def test_an_acknowledgement_settles_every_row_of_its_batch(tmp_path):
    peer = Peer(lose_ack=True)
    home = tmp_path / "hermes"
    rt = _batch_with_lost_ack(home, peer, tmp_path)
    first, _second = rt.store.due(10**12)
    fence = rt.store.take_lease("test", 600)
    rt.store.postpone([first.id], until=0, fence=fence)
    rt.store.release_lease(fence)
    assert rt.deliver_due(now=1) == 1
    assert rt.store.next_due_at() is None
    assert rt.deliver_due(now=10**12) == 0
    assert len(peer.attempts) == 2 and len(peer.accepted) == 1


def test_a_registry_from_0_2_10_settles_the_row_its_acknowledgement_left_due(tmp_path):
    """0.2.10 confirmed W1 and emptied the batch's text while W2, read by no pass, stayed due with nothing to
    send (``fixtures/make_partial_ack_0_2_10.py``)."""
    home = tmp_path / "hermes"
    db_path = home / "plugin-data" / "workstreams" / "workstreams.db"
    db_path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(db_path)) as db:
        db.executescript((Path(__file__).parent / "fixtures" / "partial_ack_0_2_10.sql").read_text())
    peer = Peer()
    peer.fail = False
    rt = _runtime(home, peer)
    assert rt.store.due(10**12) == []
    assert rt.store.next_due_at() is None
    assert rt.deliver_due(now=10**12) == 0 and peer.attempts == []
    with closing(sqlite3.connect(db_path)) as db:
        (settled,) = {at for (at,) in db.execute("SELECT delivered_at FROM outbox")}
    assert settled is not None


@pytest.mark.parametrize("reader", [False, True], ids=["idle", "reader"])
def test_a_send_gate_in_wal_mode_allows_neither_a_send_nor_cleanup(reader, tmp_path):
    peer = Peer(lose_ack=True)
    rt = _batch_with_lost_ack(tmp_path / "hermes", peer, tmp_path)
    gate_path = rt.store.path.with_name("send-gate.db")
    with closing(sqlite3.connect(gate_path, isolation_level=None)) as gate:
        assert gate.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        if reader:
            gate.execute("BEGIN")
            gate.execute("SELECT COUNT(*) FROM gate").fetchone()
        with closing(sqlite3.connect(rt.store.path)) as db:
            before = db.execute("SELECT attempts FROM outbox ORDER BY id").fetchall()
        assert rt.deliver_due(now=10**12) == 0  # the refusal defers the batch, uncounted; the pass goes on
        with closing(sqlite3.connect(rt.store.path)) as db:
            after = db.execute("SELECT attempts, last_error, delivered_at, dropped_at FROM outbox ORDER BY id"
                               ).fetchall()
        assert [a for a, _e, _d, _x in after] == [b for b, in before]
        assert all("wal mode" in e and d is None and x is None for _a, e, d, x in after)
        for clean in (lambda: rt.store.begin_test_cleanup(COORD), lambda: rt.store.purge("W1", coordinator_sid=COORD)):
            with pytest.raises(PurgeDeferred, match="wal mode"):
                clean()
    assert len(peer.attempts) == 1
    assert rt.store.get("W1") is not None
    with closing(sqlite3.connect(rt.store.path)) as db:
        assert db.execute("SELECT * FROM test_cleanup").fetchall() == []
    with closing(sqlite3.connect(gate_path)) as gate:
        assert gate.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_the_registry_opens_and_records_while_cleanup_holds_the_send_gate(tmp_path):
    peer = Peer()
    rt = _runtime(tmp_path / "hermes", peer)
    with rt.store._no_send_in_flight():
        cold = _runtime(tmp_path / "hermes", peer)
        cold.store.enqueue(coordinator_sid=COORD, ref="W1", kind="waiting")
    assert rt.store.oldest_pending_at(COORD) is not None


def test_purging_a_retired_coordinator_does_not_wait_on_another_chats_send(tmp_path):
    rt = _runtime(tmp_path / "hermes", Peer())
    ws = rt.store.create(coordinator_sid=COORD, title="First fixture", instructions="fixture", cwd=str(tmp_path))
    rt.store.begin_test_cleanup(COORD)
    with rt.store.sending(OTHER_COORD, "fixture-delivery") as owed:
        assert not owed
        assert rt.store.purge(ws.ref, coordinator_sid=COORD)["workstreams"] == 1
        with pytest.raises(PurgeDeferred, match="in flight"):
            rt.store.begin_test_cleanup(OTHER_COORD)


def test_compaction_does_not_move_a_claimed_coordinators_queue(rt):
    ws = rt.store.create(coordinator_sid=COORD, title="First fixture", instructions="fixture", cwd="/fixture")
    rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting")
    rt.store.begin_test_cleanup(COORD)
    rt.store.add_alias(COMPACTED, COORD)
    assert rt.store.get(ws.ref).coordinator_sid == COORD
    assert rt.store.due(now=10**12) == []
    assert rt.store.purge(ws.ref, coordinator_sid=COORD)["outbox"] == 1
