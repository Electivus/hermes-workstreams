"""The registry's delivery is a lease with a fencing token.

A deliverer delivers only while its lease holds, and renews it before each step it may block on. One that is stuck
(a socket that never closes, a pass that never ends) or dead loses the delivery when its lease runs out, and the next
takes over; no copy of a descriptor keeps it. Every write that decides for the delivery (pin, postpone, count, drop)
names the lease's fence, so the old holder's late writes land nowhere. The gateway's confirmation is a fact and lands
from anyone. A registry that can't record something is not a failed delivery: the update waits, uncounted."""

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
from types import ModuleType

import pytest

from hermes_workstreams import gateway_client
from hermes_workstreams import runtime as runtime_mod
from hermes_workstreams.gateway_client import Attach, Gateway
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import Store

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
COORD, COORD2 = "local-test-coordinator", "local-test-coordinator-two"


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
    """A gateway that admits a submission id once and records every attempt by coordinator."""

    def __init__(self, name="peer"):
        self.name = name
        self.attempts: list[tuple[str, str]] = []
        self.admitted: dict[str, str] = {}
        self.lock = threading.Lock()

    @contextmanager
    def connection(self):
        yield self

    def resume(self, session_id):
        return {"running": False}

    def submit(self, session_id, text, submission_id, *, queued=True, hidden=False):
        with self.lock:
            self.attempts.append((session_id, submission_id))
            self.admitted.setdefault(submission_id, text)
        return {"status": "queued"}


def _runtime(home, peer, *, thread=False, **settings):
    settings = {"batch_seconds": 0, **settings}
    return Runtime(home, settings=lambda k, d: settings.get(k, d), gateway=peer, start_thread=thread)


def _registry(home):
    """A registry with one workstream per coordinator."""
    store = Store(runtime_mod.data_dir(home) / "workstreams.db")
    refs = {}
    for coord, worker in ((COORD, "local-test-worker"), (COORD2, "local-test-worker-two")):
        ws = store.create(coordinator_sid=coord, title="Fixture", instructions="fixture", cwd="/fixture")
        store.update(ws.ref, session_id=worker, status="running")
        refs[coord] = ws.ref
    return store, refs


def _row(store, row_id):
    with closing(sqlite3.connect(store.path)) as db:
        return db.execute("SELECT delivered_at, dropped_at, attempts, delivery_id FROM outbox WHERE id = ?",
                          (row_id,)).fetchone()


def _wait(predicate, what, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, what
        time.sleep(0.02)


def _stop(*runtimes):
    for rt in runtimes:
        rt.stop()
    for rt in runtimes:
        rt._thread.join(timeout=10)
        assert not rt._thread.is_alive()


def _busy_once(rt, name):
    """``rt.store.<name>`` fails once with SQLite's own SQLITE_BUSY: another connection holds the write lock while it
    runs, and that call alone doesn't wait for it."""
    real, opens = getattr(rt.store, name), rt.store._db

    @contextmanager
    def without_waiting(*args, **kwargs):
        with opens(*args, **kwargs) as db:
            db.execute("PRAGMA busy_timeout=0")
            yield db

    def busy(*args, **kwargs):
        setattr(rt.store, name, real)
        with closing(sqlite3.connect(rt.store.path, isolation_level=None)) as holder:
            holder.execute("BEGIN IMMEDIATE")
            rt.store._db = without_waiting
            try:
                return real(*args, **kwargs)
            except sqlite3.OperationalError as exc:
                assert exc.sqlite_errorcode == sqlite3.SQLITE_BUSY
                raise
            finally:
                del rt.store._db
                holder.execute("ROLLBACK")

    setattr(rt.store, name, busy)


# -- a registry that can't record something is not a failed delivery, nor is a send gate in WAL mode -------------------

def test_a_confirmation_the_registry_could_not_record_costs_no_attempt(home):
    """The gateway admitted the last attempt, and the registry was busy when the confirmation was written. The update
    is neither counted nor dropped: the next pass records the confirmation without sending it again, and a resend
    after a compaction is still accepted."""
    store, refs = _registry(home)
    peer = Peer()
    rt = _runtime(home, peer, max_attempts=1)
    first = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
    other = store.enqueue(coordinator_sid=COORD2, ref=refs[COORD2], kind="done")
    _busy_once(rt, "mark_delivered")

    rt.deliver_due(now=10**12)
    delivered, dropped, attempts, submission = _row(store, first)
    assert (dropped, attempts) == (None, 0)
    assert _row(store, other)[0] is not None  # the next batch went out

    rt.deliver_due(now=10**12)
    delivered, dropped, attempts, _ = _row(store, first)
    assert delivered is not None and (dropped, attempts) == (None, 0)
    assert [sid for sid, _id in peer.attempts].count(COORD) == 1  # recorded, not sent again
    assert store.resend(COORD, submission, "compacted", 0)


def test_a_busy_registry_before_the_send_defers_the_update_without_counting(home):
    """The registry is busy as the batch is pinned: nothing went to the gateway, so no attempt is spent, even the
    last one; the next pass delivers."""
    store, refs = _registry(home)
    peer = Peer()
    rt = _runtime(home, peer, max_attempts=1)
    first = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
    _busy_once(rt, "pin_delivery")

    assert rt.deliver_due(now=10**12) == 0
    assert _row(store, first)[:3] == (None, None, 0) and peer.attempts == []
    assert rt.deliver_due(now=10**12) == 1
    assert _row(store, first)[0] is not None and _row(store, first)[1:3] == (None, 0)


def test_a_send_gate_in_wal_mode_defers_the_update_without_spending_attempts(home):
    """A send gate someone put in WAL mode refuses every send. That is the registry's state, not a failed delivery:
    at the last attempt the update stays pending, and it goes out once the gate is back in rollback-journal mode."""
    store, refs = _registry(home)
    peer = Peer()
    rt = _runtime(home, peer, max_attempts=1)
    first = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
    with closing(sqlite3.connect(store.path.with_name("send-gate.db"), isolation_level=None)) as gate:
        assert gate.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        assert rt.deliver_due(now=10**12) == 0
        assert _row(store, first)[:3] == (None, None, 0) and peer.attempts == []
        assert gate.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
    assert rt.deliver_due(now=10**12) == 1
    assert _row(store, first)[0] is not None and len(peer.admitted) == 1


# -- the lease: a stalled holder loses it, and its late writes land nowhere --------------------------------------------

def test_a_holder_stalled_past_its_lease_is_replaced_and_its_late_confirmation_still_wins(home, monkeypatch):
    """The holder stalls past its lease: the next deliverers take over and retry the same
    submission id until they run out of attempts; the stalled holder's confirmation then still marks it delivered."""
    now = [2000.0]
    monkeypatch.setattr(runtime_mod.time, "time", lambda: now[0])
    monkeypatch.setattr(runtime_mod, "STEP_LEASE_S", 90.0, raising=False)
    store, refs = _registry(home)
    a, b, c = Peer("A"), Peer("B"), Peer("C")
    first, second, third = (_runtime(home, p, max_attempts=2) for p in (a, b, c))
    row = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")

    def failing(peer):
        def submit(session_id, _text, submission_id, **_kwargs):
            peer.attempts.append((session_id, submission_id))
            raise gateway_client.GatewayError("synthetic transport failure")
        return submit

    b.submit, c.submit = failing(b), failing(c)

    while_stalled = []

    def others_run_while_a_is_stalled():
        now[0] += 300  # well past A's lease
        second.deliver_due()
        now[0] = max(now[0], store.next_due_at() or now[0])
        third.deliver_due()
        while_stalled.append(_row(store, row))

    real_submit = a.submit

    def submit(*args, **kwargs):
        result = real_submit(*args, **kwargs)
        others_run_while_a_is_stalled()
        return result

    a.submit = submit
    assert first.deliver_due() == 1
    (_, submission), = a.attempts
    assert b.attempts == c.attempts == [(COORD, submission)]  # the same pinned update, retried
    (stalled_row,) = while_stalled
    assert stalled_row[1] is not None and stalled_row[2] == 2  # B and C each counted a failure; C's dropped it
    delivered, dropped, _attempts, _ = _row(store, row)
    assert delivered is not None and dropped is None
    assert store.resend(COORD, submission, "compacted", 0)


# -- closing a socket ends by its deadline, in the client -------------------------------------------------------------

def test_leaving_a_connection_whose_reader_is_stuck_ends_by_the_close_timeout(home, monkeypatch):
    """websockets' reader holds the connection's lock while it answers a ping into a full send buffer; ``close()``
    waits for that lock before its own timeout starts. Leaving the connection still ends by the close timeout."""
    from websockets.client import ClientProtocol
    from websockets.frames import Frame, Opcode
    from websockets.protocol import OPEN
    from websockets.sync.connection import Connection as WebSocket
    from websockets.uri import parse_uri

    monkeypatch.setattr(gateway_client, "CLOSE_TIMEOUT_S", 0.3, raising=False)
    ours, theirs = socket.socketpair()
    ours.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
    theirs.settimeout(5)
    web = WebSocket(ours, ClientProtocol(parse_uri("ws://fixture/"), state=OPEN), ping_interval=None,
                    close_timeout=0.05)
    gateway = Gateway(home, attach_fn=lambda _home, _timeout: Attach("ws://fixture.invalid", []),
                      connect_fn=lambda _t, _timeout: web)
    reader_blocked = threading.Event()
    raw_send_data = web.send_data

    def send_data():
        if threading.current_thread() is web.recv_events_thread:
            reader_blocked.set()
        raw_send_data()

    web.send_data = send_data
    left = threading.Event()
    errors = []

    def use_then_leave():
        try:
            with gateway.connection():
                ours.setblocking(False)
                with suppress(BlockingIOError):
                    while True:
                        ours.send(b"x" * 4096)
                ours.setblocking(True)
                theirs.sendall(Frame(Opcode.PING, b"p" * 125).serialize(mask=False))
                assert reader_blocked.wait(2), "the reader never tried to answer the ping"
        except BaseException as exc:  # noqa: BLE001 - the test reads it
            errors.append(exc)
        finally:
            left.set()

    worker = threading.Thread(target=use_then_leave, daemon=True)
    began = time.monotonic()
    try:
        worker.start()
        assert left.wait(3), "leaving the connection is still blocked in close()"
    finally:
        theirs.close()  # releases a close that the deadline did not end
        worker.join(5)
    assert time.monotonic() - began < 3
    assert not [e for e in errors if not isinstance(e, OSError)], errors


# -- two real deliverers in separate processes ------------------------------------------------------------------------

CHILD = textwrap.dedent("""
    import importlib.util, json, os, subprocess, sys, threading, types
    root, home, role, log_path, config = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], json.loads(sys.argv[5])
    constants = types.ModuleType("hermes_constants")
    constants.get_hermes_home = lambda: home
    constants.set_hermes_home_override = lambda _home: None
    sys.modules["hermes_constants"] = constants
    spec = importlib.util.spec_from_file_location("hermes_workstreams", root + "/__init__.py",
                                                  submodule_search_locations=[root])
    package = sys.modules["hermes_workstreams"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(package)
    from hermes_workstreams import runtime
    from hermes_workstreams.gateway_client import Attach, Gateway

    for name, value in config.get("constants", {}).items():
        setattr(runtime, name, value)
    written = threading.Lock()

    def log(event, **fields):
        with written, open(log_path, "a") as out:
            out.write(json.dumps({"role": role, "event": event, **fields}) + "\\n")

    gates = {"close-go": threading.Event(), "submit-go": threading.Event()}
    once = set()

    class Socket:
        \"\"\"The gateway's socket, as the real ``Gateway.connection()`` and ``Connection.call`` use it.\"\"\"

        def send(self, raw):
            call = json.loads(raw)
            method, params = call["method"], call["params"]
            log("call", method=method, session_id=params.get("session_id"),
                submission_id=params.get("submission_id"))
            self.method, answer = method, {"jsonrpc": "2.0", "id": call["id"]}
            if method == "prompt.submit" and config.get("submit") == "refuse":
                answer["error"] = {"code": 4001, "message": "fixture refusal"}
            else:
                answer["result"] = {"running": False} if method == "session.resume" else {"status": "queued"}
            self.answer = json.dumps(answer)

        def recv(self, timeout=None):
            if self.method == "prompt.submit" and config.get("submit") == "hold" and "hold" not in once:
                once.add("hold")
                log("submit-held")
                gates["submit-go"].wait()
            return self.answer

        def close(self):
            if config.get("close") == "stuck" and "close" not in once:
                once.add("close")
                log("close-stuck")
                gates["close-go"].wait()  # a close that never ends until the test says so
                log("close-released")

    gateway = Gateway(home, attach_fn=lambda _home, _timeout: Attach("ws://fixture.invalid", []),
                      connect_fn=lambda _t, _timeout: Socket())
    settings = {"batch_seconds": 0, **config.get("settings", {})}
    rt = runtime.Runtime(home, settings=lambda k, d: settings.get(k, d), gateway=gateway)
    log("ready", pid=os.getpid())

    def spawn_holder(stdin_fd):
        \"\"\"A process holding a copy of every descriptor this one has open, as the child of a fork would.\"\"\"
        fds = []
        for name in os.listdir("/dev/fd"):
            fd = int(name)
            if fd > 2 and fd != stdin_fd:
                try:
                    os.fstat(fd)
                except OSError:
                    continue
                fds.append(fd)
        holder = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.buffer.read()"], stdin=stdin_fd,
                                  pass_fds=fds)
        os.close(stdin_fd)
        log("holder-spawned", pid=holder.pid, fds=len(fds))

    for line in sys.stdin:
        word, *rest = line.split()
        if word in gates:
            gates[word].set()
        elif word == "spawn-holder":
            spawn_holder(int(rest[0]))
        elif word == "stop":
            rt.stop()
            rt._thread.join(10)
            log("stopped", alive=rt._thread.is_alive())
            os._exit(0)
        elif word == "die":
            os._exit(9)  # no finally, no release: the process ends holding whatever it held
    os._exit(0)  # the test closed our stdin
""")


class Child:
    """A deliverer in a process of its own: a runtime with its delivery thread, on the real gateway client."""

    def __init__(self, tmp_path, home, role, config, pass_fds=()):
        self.log = tmp_path / f"{role}.jsonl"
        self.proc = subprocess.Popen([sys.executable, "-c", CHILD, str(ROOT), str(home), role, str(self.log),
                                      json.dumps(config)], stdin=subprocess.PIPE, text=True, pass_fds=pass_fds)
        self.wait_for("ready", f"{role} did not start")

    def events(self, event=None):
        if not self.log.exists():
            return []
        rows = [json.loads(line) for line in self.log.read_text().splitlines() if line.strip()]
        return [r for r in rows if event is None or r["event"] == event]

    def submits(self):
        return [e["submission_id"] for e in self.events("call") if e["method"] == "prompt.submit"]

    def wait_for(self, event, what, timeout=10.0):
        _wait(lambda: self.events(event) or self.proc.poll() is not None, what, timeout)
        assert self.events(event), f"{what}: the process ended ({self.proc.returncode})"
        return self.events(event)[-1]

    def tell(self, line):
        assert self.proc.stdin is not None
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def close(self):
        if self.proc.stdin is not None and not self.proc.stdin.closed:
            with suppress(BrokenPipeError):
                self.proc.stdin.close()
        self.proc.wait(10)


SHORT = {"STEP_LEASE_S": 1.0, "IDLE_LEASE_S": 1.0, "OWNER_POLL_S": 0.1}
LONG = {"STEP_LEASE_S": 30.0, "IDLE_LEASE_S": 30.0, "OWNER_POLL_S": 0.1}


def test_a_deliverer_stuck_closing_its_socket_loses_the_delivery_and_its_late_failure_counts_nothing(home, tmp_path):
    """Two deliverers in two processes. The first is refused by the gateway and then stuck closing its socket for
    good. At its lease's end the second takes over and sends the same pinned update. When the first comes unstuck, the
    failure it counts lands nowhere: the update isn't dropped (max_attempts is 1) and the second delivers it."""
    store, refs = _registry(home)
    children = []
    try:
        stuck = Child(tmp_path, home, "stuck", {"constants": SHORT, "submit": "refuse", "close": "stuck",
                                                 "settings": {"max_attempts": 1}})
        children.append(stuck)
        first = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
        stuck.wait_for("close-stuck", "the first deliverer did not get stuck closing its socket")
        (submission,) = set(stuck.submits())

        healthy = Child(tmp_path, home, "healthy", {"constants": LONG, "submit": "hold"})
        children.append(healthy)
        healthy.wait_for("submit-held", "nobody took over from the deliverer stuck closing its socket", timeout=15)
        assert healthy.submits() == [submission]

        stuck.tell("close-go")
        stuck.wait_for("close-released", "the stuck close did not end")
        time.sleep(1.0)  # its pass goes on to count the refused attempt
        assert _row(store, first)[:3] == (None, None, 0)

        healthy.tell("submit-go")
        _wait(lambda: _row(store, first)[0] is not None, "the new holder did not deliver the update")
        second = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
        _wait(lambda: _row(store, second)[0] is not None, "the new holder did not deliver a later update")
        assert len(healthy.submits()) == 2 and stuck.submits() == [submission]
        assert [_row(store, r)[1:3] for r in (first, second)] == [(None, 0), (None, 0)]
    finally:
        for child in children:
            child.close()


@pytest.mark.parametrize("end", ["stop", "die"])
def test_a_process_holding_copies_of_the_owners_descriptors_does_not_keep_the_delivery(home, tmp_path, monkeypatch,
                                                                                         end):
    """The owner leaves behind a process holding a copy of every descriptor it had open, as the child of a fork that
    closes nothing would. Once the owner stops (or dies, with its lease running out), another runtime delivers."""
    store, refs = _registry(home)
    holder_stdin, release_holder = os.pipe()
    owner = successor = None
    try:
        owner = Child(tmp_path, home, "owner", {"constants": SHORT}, pass_fds=(holder_stdin,))
        os.close(holder_stdin)
        first = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
        _wait(lambda: _row(store, first)[0] is not None, "the owner did not deliver")
        owner.tell(f"spawn-holder {holder_stdin}")
        assert owner.wait_for("holder-spawned", "the owner did not leave a holder")["fds"] > 0
        owner.tell(end)
        assert owner.proc.wait(10) == (0 if end == "stop" else 9)

        monkeypatch.setattr(runtime_mod, "OWNER_POLL_S", 0.1)
        peer = Peer("successor")
        successor = _runtime(home, peer, thread=True)
        second = store.enqueue(coordinator_sid=COORD, ref=refs[COORD], kind="done")
        _wait(lambda: _row(store, second)[0] is not None,
              "the process holding the owner's descriptors kept the delivery from everyone else")
        assert len(peer.attempts) == 1
    finally:
        os.close(release_holder)  # the holder reads EOF and leaves
        if owner is not None:
            owner.close()
        if successor is not None:
            _stop(successor)
