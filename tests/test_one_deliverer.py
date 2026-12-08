"""One deliverer per registry. An attempt the gateway admitted but answered late used to meet other deliverers'
failures on the same rows: the update ended up delivered and dropped at once, and a resend after a compaction was
refused. Only the runtime that holds the registry's delivery (a lease, ``test_delivery_lease.py``) sends now; the
others only write the outbox. And an update is pending, delivered or dropped, never two of them, whoever writes it."""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from contextlib import closing, contextmanager, suppress
from contextvars import ContextVar
from pathlib import Path
from queue import Queue
from types import ModuleType

import pytest
from websockets.exceptions import ConnectionClosedError

from hermes_workstreams import gateway_client
from hermes_workstreams import runtime as runtime_mod
from hermes_workstreams.gateway_client import Attach, Connection, Gateway, GatewayError
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import Store

COORD = "local-test-coordinator"
WORKER = "local-test-worker"


@pytest.fixture(autouse=True)
def hermes_constants(tmp_path, monkeypatch):
    """A delivery thread pins the home it serves through ``hermes_constants``."""
    override = ContextVar("hermes_home_override", default=tmp_path / "home")
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)


@pytest.fixture()
def home(tmp_path):
    return tmp_path / "home"


class Peer:
    """A gateway that admits a submission id once and can hold an attempt, admitted, before it answers."""

    def __init__(self, name="peer", *, fail=False):
        self.name = name
        self.fail = fail
        self.attempts: list[tuple[str, str]] = []
        self.admitted: dict[str, str] = {}
        self.hold: threading.Event | None = None
        self.held = threading.Event()
        self.during_submit = None
        self.after_hold = None
        self.raise_for: dict[str, BaseException] = {}  # coordinator -> what its submit raises
        self.lock = threading.Lock()

    @contextmanager
    def connection(self):
        yield self

    def resume(self, session_id):
        return {"running": False}

    def submit(self, session_id, text, submission_id, *, queued=True, hidden=False):
        with self.lock:
            self.attempts.append((self.name, submission_id))
        if self.fail:
            raise GatewayError(f"{self.name}: synthetic transport failure")
        if session_id in self.raise_for:
            raise self.raise_for[session_id]
        with self.lock:
            self.admitted.setdefault(submission_id, text)
        if self.during_submit is not None:
            interleave, self.during_submit = self.during_submit, None
            interleave()
        if self.hold is not None:
            self.held.set()
            assert self.hold.wait(30), "the test never released the held attempt"
            if self.after_hold is not None:
                self.after_hold()
        return {"status": "queued"}


def _runtime(home, peer, *, thread=False, **settings):
    settings = {"batch_seconds": 0, **settings}
    return Runtime(home, settings=lambda k, d: settings.get(k, d), gateway=peer, start_thread=thread)


def _workstream(rt):
    ws = rt.store.create(coordinator_sid=COORD, title="Fixture", instructions="fixture", cwd="/fixture")
    rt.store.update(ws.ref, session_id=WORKER, status="running")
    return ws


def _rows(store):
    with closing(sqlite3.connect(store.path)) as db:
        return db.execute("SELECT id, delivered_at, dropped_at, attempts FROM outbox ORDER BY id").fetchall()


def _wait(predicate, what, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, what
        time.sleep(0.02)


def _owning_thread(home, peer):
    """A runtime whose delivery thread has delivered a first update, so it holds the registry's delivery."""
    rt = _runtime(home, peer, thread=True)
    ws = _workstream(rt)
    rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    rt.kick()
    _wait(lambda: peer.admitted, "the first delivery thread did not deliver")
    return rt, ws


def _stop(*runtimes):
    for rt in runtimes:
        rt.stop()
    for rt in runtimes:
        rt._thread.join(timeout=10)
        assert not rt._thread.is_alive()


def test_a_late_confirmation_leaves_the_update_delivered_and_resendable(home, monkeypatch):
    """A's attempt is admitted, and its answer comes late, within A's lease. B and C, which
    ran out the attempts before, send nothing. (Past A's lease: ``test_delivery_lease.py``.)"""
    now = [2000.0]
    monkeypatch.setattr(runtime_mod.time, "time", lambda: now[0])
    monkeypatch.setattr(runtime_mod, "STEP_LEASE_S", 90.0)
    a, b, c = Peer("A"), Peer("B", fail=True), Peer("C", fail=True)
    first, second, third = _runtime(home, a, max_attempts=2), _runtime(home, b, max_attempts=2), \
        _runtime(home, c, max_attempts=2)
    ws = _workstream(first)
    first.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done", note="fixture")

    def others_run_while_a_waits():
        now[0] += 30
        second.deliver_due()
        now[0] = max(now[0], first.store.next_due_at() or now[0])
        third.deliver_due()

    a.during_submit = others_run_while_a_waits
    assert first.deliver_due() == 1
    assert b.attempts == c.attempts == []
    (_, delivered, dropped, attempts), = _rows(first.store)
    assert delivered is not None and dropped is None and attempts == 0
    (_, submission_id), = a.attempts
    assert first.store.resend(COORD, submission_id, "compacted", 0)


def test_a_confirmation_wins_over_a_drop_in_either_order(home):
    store = _runtime(home, Peer()).store
    ws = store.create(coordinator_sid=COORD, title="Fixture", instructions="fixture", cwd="/fixture")
    dropped_first = store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    delivered_first = store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")

    fence = store.take_lease("test", 600)
    store.mark_failed([dropped_first], "synthetic", retry_in=0, max_attempts=1, fence=fence)
    store.mark_delivered([dropped_first])
    store.mark_delivered([delivered_first])
    store.mark_failed([delivered_first], "synthetic late failure", retry_in=0, max_attempts=1, fence=fence)

    for _id, delivered, dropped, _attempts in _rows(store):
        assert delivered is not None and dropped is None
    assert [r[3] for r in _rows(store)] == [1, 0]  # a failure after the confirmation counts nothing


# What 0.2.13 (and earlier) writes: no version that predates the trigger checks delivered_at or dropped_at.
OLD_DROP = "UPDATE outbox SET dropped_at = ? WHERE id = ? AND attempts >= ?"
OLD_CONFIRM = ("UPDATE outbox SET delivered_at = ? WHERE id = ? OR delivered_at IS NULL AND delivery_id ="
               " (SELECT delivery_id FROM outbox WHERE id = ?)")


def test_an_older_writer_cannot_leave_an_update_delivered_and_dropped(home):
    store = _runtime(home, Peer()).store
    ws = store.create(coordinator_sid=COORD, title="Fixture", instructions="fixture", cwd="/fixture")
    late_drop = store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    late_confirm = store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    store.mark_delivered([late_drop])
    store.mark_failed([late_confirm], "synthetic", retry_in=0, max_attempts=1, fence=store.take_lease("test", 600))

    with closing(sqlite3.connect(store.path, isolation_level=None)) as db:
        db.execute(OLD_DROP, (1.0, late_drop, 0))
        db.execute(OLD_CONFIRM, (2.0, late_confirm, late_confirm))

    for _id, delivered, dropped, _attempts in _rows(store):
        assert delivered is not None and dropped is None


def test_a_registry_with_both_marks_opens_with_the_confirmation_kept(home):
    store = _runtime(home, Peer()).store
    ws = store.create(coordinator_sid=COORD, title="Fixture", instructions="fixture", cwd="/fixture")
    row = store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    with closing(sqlite3.connect(store.path, isolation_level=None)) as db:
        db.execute("DROP TRIGGER IF EXISTS outbox_one_end")  # as a registry 0.2.13 wrote
        db.execute("UPDATE outbox SET delivered_at = 1, dropped_at = 2 WHERE id = ?", (row,))
    (_, delivered, dropped, _), = _rows(Store(store.path))
    assert delivered == 1 and dropped is None


def test_a_running_delivery_thread_holds_off_every_other_deliverer_until_it_stops(home, monkeypatch):
    owner_peer, other_peer = Peer("owner"), Peer("other")
    owner = _runtime(home, owner_peer)
    waiting = _runtime(home, other_peer)
    direct = _runtime(home, other_peer)
    ws = _workstream(owner)
    commits: Queue[tuple[int, ...]] = Queue()
    denied = threading.Event()
    mark_delivered = Store.mark_delivered
    take_lease = waiting.store.take_lease

    def record_commit(store, ids):
        ids = tuple(ids)
        mark_delivered(store, ids)
        commits.put(ids)

    def record_denial(holder, seconds):
        fence = take_lease(holder, seconds)
        if fence is None:
            denied.set()
        return fence

    monkeypatch.setattr(Store, "mark_delivered", record_commit)
    monkeypatch.setattr(waiting.store, "take_lease", record_denial)
    owner.start()
    try:
        first = owner.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
        owner.kick()
        assert commits.get(timeout=10) == (first,)

        waiting.start()
        second = direct.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
        direct.kick(), waiting.kick()
        assert direct.deliver_due(now=10**12) == 0
        assert commits.get(timeout=10) == (second,)
        assert denied.wait(10), "the waiting thread was not refused the lease while the owner was active"
        assert other_peer.attempts == []

        _stop(owner)
        third = direct.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
        assert commits.get(timeout=10) == (third,)
        assert len(owner_peer.attempts) == 2 and len(other_peer.attempts) == 1
        rows = _rows(direct.store)
        assert [row[0] for row in rows] == [first, second, third]
        assert all(d is not None and x is None for _i, d, x, _a in rows)
    finally:
        _stop(*(rt for rt in (owner, waiting) if rt._thread is not None))


def test_the_owner_sees_a_row_written_while_it_reads_its_next_due_time(home, monkeypatch):
    """Another process writes right after the owner read when the next row is due: polling still sees it."""
    peer = Peer("owner")
    owner, ws = _owning_thread(home, peer)
    elsewhere = Store(owner.store.path)
    read_next_due = owner.store.next_due_at
    written = []

    def write_right_after(*args):
        nxt = read_next_due(*args)
        if not written:
            written.append(elsewhere.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done"))
        return nxt

    try:
        monkeypatch.setattr(owner.store, "next_due_at", write_right_after)
        owner.kick()
        _wait(lambda: written, "the owner did not read its next due time")
        _wait(lambda: len(peer.admitted) == 2, "the owner slept past a row written as it read the next due time",
              timeout=5)
    finally:
        _stop(owner)


def test_stopping_the_owner_keeps_the_delivery_until_a_pass_under_way_ends(home):
    """A pass another thread runs on the owning runtime is under way when the runtime stops: the registry stays
    held until that pass ends."""
    peer, other_peer = Peer("owner"), Peer("other")
    owner, ws = _owning_thread(home, peer)
    owner.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting")
    peer.hold = threading.Event()
    direct = []
    passing = threading.Thread(target=lambda: direct.append(owner.deliver_due(now=10**12)))
    try:
        passing.start()
        _wait(peer.held.is_set, "the direct pass did not start its attempt")
        owner.stop()
        time.sleep(0.5)
        assert _runtime(home, other_peer).deliver_due(now=10**12) == 0
        assert other_peer.attempts == []
    finally:
        peer.hold.set()
        passing.join(timeout=10)
        owner._thread.join(timeout=10)
    assert direct == [1] and not owner._thread.is_alive()


@pytest.mark.parametrize("answer", ["admitted", "admitted_ack_lost"])
def test_a_stuck_owner_holds_the_delivery_and_no_one_sends_in_its_place(home, answer):
    """The owner's attempt was admitted and is stuck past its retry time; another runtime's delivery thread runs
    meanwhile. Only the owner sends, first that batch, then a row written while it was stuck."""
    owner_peer, other_peer = Peer("owner"), Peer("other")
    owner, ws = _owning_thread(home, owner_peer)
    owner_peer.hold = threading.Event()
    if answer == "admitted_ack_lost":
        def lose_the_answer():
            owner_peer.after_hold = None
            raise TimeoutError("synthetic acknowledgement lost")
        owner_peer.after_hold = lose_the_answer
    other = _runtime(home, other_peer, thread=True)
    try:
        other.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
        _wait(owner_peer.held.is_set, "the owner did not start its attempt")
        later = Store(other.store.path)
        later.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting")
        other.kick()
        assert _runtime(home, other_peer).deliver_due(now=10**12) == 0
        time.sleep(1.5)
        assert other_peer.attempts == []

        owner_peer.hold.set()
        owner_peer.hold = None
        if answer == "admitted_ack_lost":
            _wait(lambda: any(r[3] for r in _rows(later)), "the lost answer was not counted")
            assert owner.deliver_due(now=10**12) >= 1  # the retry: same id, admitted once
        _wait(lambda: all(r[1] is not None for r in _rows(later)), "the owner did not deliver every row")
        assert other_peer.attempts == []
        assert len(owner_peer.admitted) == 3
        assert all(x is None for _i, _d, x, _a in _rows(later))
    finally:
        if owner_peer.hold is not None:
            owner_peer.hold.set()
        _stop(owner, other)


CHILD = textwrap.dedent("""
    import importlib.util, os, sys, threading, types
    from contextlib import contextmanager
    root, home = sys.argv[1], sys.argv[2]
    constants = types.ModuleType("hermes_constants")
    constants.get_hermes_home = lambda: home
    constants.set_hermes_home_override = lambda _home: None
    sys.modules["hermes_constants"] = constants
    spec = importlib.util.spec_from_file_location("hermes_workstreams", root + "/__init__.py",
                                                  submodule_search_locations=[root])
    package = sys.modules["hermes_workstreams"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(package)
    from hermes_workstreams import runtime
    from hermes_workstreams.runtime import Runtime

    runtime.STEP_LEASE_S = 3.0  # each step it may block on holds the delivery this long

    class Stuck:
        @contextmanager
        def connection(self):
            print("stuck", flush=True)
            sys.stdin.readline()
            os._exit(9)  # dies holding everything it held: no finally, no release
            yield

    Runtime(home, settings=lambda k, d: {"batch_seconds": 0}.get(k, d), gateway=Stuck())
    threading.Event().wait()
""")


def test_another_process_that_owns_the_delivery_holds_it_while_its_lease_lasts(home):
    """Stuck and within its lease, the other process keeps the delivery; once it dies, the lease runs out and a
    waiting thread takes over."""
    root = Path(__file__).resolve().parents[1] / "workstreams"
    peer = Peer("parent")
    rt = _runtime(home, peer)
    ws = _workstream(rt)
    rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
    with subprocess.Popen([sys.executable, "-c", CHILD, str(root), str(home)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as child:
        assert child.stdout is not None and child.stdin is not None
        assert child.stdout.readline() == "stuck\n"
        waiting = _runtime(home, peer, thread=True)
        try:
            assert rt.deliver_due(now=10**12) == 0
            time.sleep(1.5)
            assert peer.attempts == []
            child.stdin.write("die\n")
            child.stdin.flush()
            assert child.wait(10) == 9
            _wait(lambda: peer.admitted, "nobody took over the delivery after the owner died")
        finally:
            _stop(waiting)
    (_, delivered, dropped, attempts), = _rows(rt.store)
    assert delivered is not None and dropped is None and attempts == 0 and len(peer.attempts) == 1


# -- an owner that holds the delivery must keep it moving -------------------------------------------------------------

COORD2 = "local-test-coordinator-two"


def _two_coordinators(rt):
    """One update due for each of two coordinators: a pass has two batches, COORD's first."""
    first = _workstream(rt)
    second = rt.store.create(coordinator_sid=COORD2, title="Fixture two", instructions="fixture", cwd="/fixture")
    rt.store.update(second.ref, session_id=WORKER + "-two", status="running")
    return (rt.store.enqueue(coordinator_sid=COORD, ref=first.ref, kind="done"),
            rt.store.enqueue(coordinator_sid=COORD2, ref=second.ref, kind="done"))


def _row(store, row_id):
    return next(r for r in _rows(store) if r[0] == row_id)


@pytest.mark.parametrize("failure", [ConnectionClosedError(None, None), json.JSONDecodeError("synthetic", "", 0),
                                     RuntimeError("synthetic")], ids=["disconnect", "bad_frame", "any_exception"])
def test_a_batch_that_raises_counts_and_the_owner_still_sends_the_next(home, failure):
    """The gateway drops the connection on the first batch (or anything else raises there): that attempt counts, and
    the owner's delivery thread goes on to the second batch instead of retrying the first for good."""
    peer = Peer("owner")
    owner, _ws = _owning_thread(home, peer)
    try:
        peer.raise_for[COORD] = failure
        failing, healthy = _two_coordinators(owner)
        owner.kick()
        _wait(lambda: _row(owner.store, healthy)[1] is not None, "the second batch never went out")
        _wait(lambda: _row(owner.store, failing)[3] == 1, "the failed attempt was not counted")
        _id, delivered, dropped, _attempts = _row(owner.store, failing)
        assert delivered is None and dropped is None
    finally:
        _stop(owner)


def _stalled_websocket():
    """A client WebSocket whose peer reads nothing, with the send buffer already full: its next send blocks."""
    from websockets.client import ClientProtocol
    from websockets.protocol import OPEN
    from websockets.sync.connection import Connection as WebSocket
    from websockets.uri import parse_uri

    ours, theirs = socket.socketpair()
    ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    ours.setblocking(False)
    with suppress(BlockingIOError):
        while True:
            ours.send(b"x" * 65536)
    ours.setblocking(True)
    ws = WebSocket(ours, ClientProtocol(parse_uri("ws://localhost/"), state=OPEN), ping_interval=None,
                   close_timeout=0.05)
    return ws, theirs


class Answering:
    """A gateway socket that answers every call at once."""

    def __init__(self):
        self.methods = []

    def send(self, raw):
        call = json.loads(raw)
        self.methods.append(call["method"])
        result = {"running": False} if call["method"] == "session.resume" else {"status": "queued"}
        self.reply = json.dumps({"jsonrpc": "2.0", "id": call["id"], "result": result})

    def recv(self, timeout):
        return self.reply

    def close(self):
        pass


def test_a_send_the_gateway_never_reads_fails_at_the_call_timeout_and_the_next_batch_goes(home, monkeypatch):
    """The gateway stops reading and the first batch's send blocks in the socket. At the call's timeout the socket is
    shut down, the attempt counts, and the second batch goes out in the same pass."""
    monkeypatch.setattr(gateway_client, "CALL_TIMEOUT_S", 0.5)
    stalled, their_end = _stalled_websocket()
    answering = Answering()
    sockets = [stalled, answering]
    gateway = Gateway(home, attach_fn=lambda _home, _timeout: Attach("ws://fixture.invalid", []),
                      connect_fn=lambda _target, _timeout: sockets.pop(0))
    rt = Runtime(home, settings=lambda k, d: {"batch_seconds": 0}.get(k, d), gateway=gateway, start_thread=False)
    failing, healthy = _two_coordinators(rt)
    result = []
    began = time.monotonic()
    passing = threading.Thread(target=lambda: result.append(rt.deliver_due()), daemon=True)
    try:
        passing.start()
        passing.join(timeout=5)
        assert not passing.is_alive(), "the pass is still blocked in a send"
    finally:
        their_end.close()  # releases a send that the deadline did not end
        passing.join(timeout=10)
    assert 0.5 <= time.monotonic() - began < 5
    assert result == [1] and answering.methods == ["session.resume", "prompt.submit"]
    assert _row(rt.store, failing)[1:] == (None, None, 1)
    assert _row(rt.store, healthy)[1] is not None


@pytest.mark.parametrize("answer_first", [False, True], ids=["call", "reply_to_a_server_request"])
def test_a_call_whose_send_blocks_fails_at_its_timeout(answer_first):
    """Every send of a call, the request or the reply to a server request, ends by the call's timeout."""
    stalled, their_end = _stalled_websocket()
    if answer_first:  # the gateway asks something first: the reply is the send that blocks
        frames = iter([json.dumps({"jsonrpc": "2.0", "id": "srv-1", "method": "approval.request", "params": {}})])
        sends = []
        real_send = stalled.send
        stalled.recv = lambda timeout=None: next(frames)
        stalled.send = lambda raw: sends.append(raw) if not sends else real_send(raw)
    outcome = []

    def call():
        try:
            Connection(stalled).call("prompt.submit", {"text": "fixture"}, timeout=0.3)
        except Exception as exc:  # noqa: BLE001 - the test reads it
            outcome.append(exc)

    began = time.monotonic()
    calling = threading.Thread(target=call, daemon=True)
    try:
        calling.start()
        calling.join(timeout=5)
        assert not calling.is_alive(), "the send is still blocked"
    finally:
        their_end.close()
        calling.join(timeout=10)
    assert time.monotonic() - began < 5
    (error,) = outcome
    assert isinstance(error, GatewayError) and error.code == "timeout"


# -- a fork that runs no other program --------------------------------------------------------------------------------

def _delivered(store):
    return [r for r in _rows(store) if r[1] is not None]


@pytest.mark.filterwarnings("ignore::DeprecationWarning")  # fork() in a process with threads
def test_a_forked_child_delivers_nothing_through_the_runtime_it_inherited(home):
    """The child of a fork that runs no other program inherits the owner's runtime, its holding of the delivery
    included. It must deliver nothing with it: neither a direct pass nor a delivery thread it starts."""
    peer = Peer("parent")
    owner, ws = _owning_thread(home, peer)
    _wait(lambda: _delivered(owner.store), "the first update was not marked delivered")
    owner.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done", delay=3600)  # pending, not due for the owner
    time.sleep(0.3)  # the owner's pass for that write ends
    report_r, report_w = os.pipe()
    pid = os.fork()
    if pid == 0:  # the child: report and leave, whatever happens
        code = 3
        try:
            os.close(report_r)
            peer.attempts.clear()
            direct = []
            attempt = threading.Thread(target=lambda: direct.append(owner.deliver_due(now=10**12)), daemon=True)
            attempt.start()
            attempt.join(5)
            owner.start()
            Store(owner.store.path).enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting")  # due now
            owner.kick()
            time.sleep(1.5)
            os.write(report_w, json.dumps({"direct": direct, "attempts": len(peer.attempts)}).encode())
            code = 0
        finally:
            os._exit(code)
    os.close(report_w)
    try:
        with os.fdopen(report_r, "rb") as report:
            child = json.loads(report.read() or b"null")
        assert os.waitpid(pid, 0)[1] == 0
        assert child == {"direct": [0], "attempts": 0}
        _wait(lambda: len(_delivered(owner.store)) == 2, "the parent's owner did not deliver the child's row")
    finally:
        _stop(owner)


@pytest.mark.filterwarnings("ignore::DeprecationWarning")  # fork() in a process with threads
def test_a_forked_child_does_not_keep_the_delivery_once_the_owner_lets_go(home):
    """A child forked from the owner lives on. When the owner's runtime stops, another runtime takes the delivery:
    nothing the child inherited keeps it."""
    peer = Peer("parent")
    owner, ws = _owning_thread(home, peer)
    ready_r, ready_w = os.pipe()
    hold_r, hold_w = os.pipe()
    pid = os.fork()
    if pid == 0:  # the child: say it runs, then live until the parent closes its pipe
        try:
            os.close(ready_r), os.close(hold_w)
            os.write(ready_w, b"1")
            os.read(hold_r, 1)
        finally:
            os._exit(0)
    os.close(ready_w), os.close(hold_r)
    try:
        assert os.read(ready_r, 1) == b"1"
        _stop(owner)
        other_peer = Peer("other")
        other = _runtime(home, other_peer)
        other.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="done")
        assert other.deliver_due(now=10**12) == 1
        assert len(other_peer.admitted) == 1
    finally:
        os.close(hold_w), os.close(ready_r)
        assert os.waitpid(pid, 0)[1] == 0
