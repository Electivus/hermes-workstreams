"""An update left in the outbox when the gateway stopped goes out once the gateway is back, with no turn and no
tool call in that profile. Only the gateway process delivers it, once that gateway serves the profile."""

from __future__ import annotations

import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
from conftest import host_get_config

import hermes_workstreams
from hermes_workstreams import gateway_client
from hermes_workstreams import runtime as runtime_mod
from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime, data_dir


class Ctx:
    def __init__(self, settings: dict) -> None:
        self.unload: list = []
        self.settings = settings

    def register_tool(self, **_):
        pass

    def register_hook(self, *_, **__):
        pass

    def register_command(self, *_, **__):
        pass

    def on_unload(self, callback):
        self.unload.append(callback)

    def get_config(self, key, default=None):
        return self.settings.get(key, default)

    def session_cwd(self):
        return ""

    def unload_now(self) -> None:
        """As Hermes runs them: last registered first (``plugins_ledger._dispose_registrations``)."""
        while self.unload:
            self.unload.pop()()


@pytest.fixture()
def boot(tmp_path, monkeypatch, fake_gateway):
    """A profile home served by a process whose gateway lock, gateway pid and readiness the test sets. The readiness
    probe (``ready``) and the gateway connections (each one a ticket) are recorded apart; a connection to a gateway
    that does not serve yet fails."""
    home = tmp_path / "home"
    home.mkdir()
    override = ContextVar("hermes_home_override", default=home)
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    b = SimpleNamespace(home=home, owns=threading.Event(), ready=threading.Event(), pid=os.getpid(), connects=[],
                        probes=[], on_probe=None, refuse=threading.Event(), ctx=Ctx({}))
    status = ModuleType("gateway.status")
    status.owns_gateway_runtime_lock = b.owns.is_set  # type: ignore[attr-defined]
    status.read_runtime_status = lambda path=None: {"pid": b.pid}  # type: ignore[attr-defined]
    package = ModuleType("gateway")
    package.status = status  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "gateway", package)
    monkeypatch.setitem(sys.modules, "gateway.status", status)

    class Gateway:
        def __init__(self, home):
            self.home = home

        @contextmanager
        def connection(self):
            b.connects.append((self.home, b.ready.is_set()))
            if not b.ready.is_set():
                raise GatewayError("no gateway to attach to (state='starting', reason=None)")
            if b.refuse.is_set():  # ``attach`` refuses what the readiness probe accepted
                raise GatewayError("no gateway to attach to (state='inaccessible', reason='unsafe_control_pointer')")
            with fake_gateway.connection() as conn:
                yield conn

    def ready(home):
        b.probes.append(home)
        if b.on_probe is not None:
            b.on_probe()
        return b.ready.is_set()

    monkeypatch.setattr(runtime_mod, "Gateway", Gateway)
    monkeypatch.setattr(runtime_mod, "ready", ready, raising=False)
    monkeypatch.setattr(runtime_mod, "BOOT_POLL_S", 0.01, raising=False)
    yield b
    b.ctx.unload_now()
    runtime_mod.shutdown_all()


def _pending_update(home, fake_gateway) -> int:
    rt = Runtime(home, settings=host_get_config({}), gateway=fake_gateway, start_thread=False)
    ws = rt.store.create(coordinator_sid="c1", title="A", instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id="local-a", status="running")
    return rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="interrupted")


def _row(home) -> tuple:
    with sqlite3.connect(data_dir(home) / "workstreams.db") as db:
        return db.execute("SELECT delivered_at, dropped_at, attempts FROM outbox").fetchone()


def _submits(fake_gateway) -> list[dict]:
    return [kw for name, kw in fake_gateway.calls if name == "submit"]


def _wait(predicate, what: str, timeout: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline, what
        time.sleep(0.01)


def _boot_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith("workstreams-boot:")]


def test_gateway_delivers_a_pending_update_after_a_restart_without_a_turn(boot, fake_gateway):
    _pending_update(boot.home, fake_gateway)
    boot.ready.set()

    hermes_workstreams.register(boot.ctx)
    boot.owns.set()  # the gateway takes its runtime lock after plugin discovery

    _wait(lambda: _submits(fake_gateway), "the pending update was not delivered without a turn")
    assert _submits(fake_gateway)[0]["session_id"] == "c1"


def test_waiting_for_the_gateway_to_serve_costs_no_delivery_attempt(boot, fake_gateway):
    """The lock comes seconds before the gateway serves; with one attempt allowed, the update must not be spent
    on a gateway that still answers ``starting``."""
    boot.ctx.settings["max_attempts"] = 1
    _pending_update(boot.home, fake_gateway)

    hermes_workstreams.register(boot.ctx)
    boot.owns.set()
    _wait(lambda: len(boot.probes) >= 3 or _row(boot.home)[2], "nothing probed or delivered")
    time.sleep(0.1)
    assert _row(boot.home) == (None, None, 0)

    boot.ready.set()
    _wait(lambda: _row(boot.home)[0] is not None, "the update was not delivered once the gateway served")
    assert _row(boot.home)[1:] == (None, 0)


def test_the_readiness_probe_opens_no_gateway_connection(boot, fake_gateway):
    """Each gateway connection costs a ticket the gateway counts as a client attaching: until the gateway is
    ready, the probe opens none, and afterwards only the delivery connects."""
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()

    hermes_workstreams.register(boot.ctx)
    _wait(lambda: len(boot.probes) >= 3 or boot.connects, "nothing probed")
    time.sleep(0.1)
    assert boot.connects == []

    boot.ready.set()
    _wait(lambda: _submits(fake_gateway), "the update was not delivered once the gateway was ready")
    assert boot.connects and all(was_ready for _home, was_ready in boot.connects)


def _attach_calls(boot) -> int:
    return sum(1 for _home, was_ready in boot.connects if was_ready)


def test_a_ready_probe_attach_refutes_costs_one_attempt_and_the_normal_wait(boot, fake_gateway):
    """Accepted limit: ``resolve-profile`` says attachable and ``attach`` refuses. The boot delivery counts
    one attempt like any other, waits ``min(600, 15 * 2 ** n)`` s, does not call ``attach`` again before that, and
    with the default of 5 attempts the update stays pending and goes out once the gateway serves."""
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    boot.refuse.set()

    started = time.time()
    hermes_workstreams.register(boot.ctx)
    _wait(lambda: _row(boot.home)[2] == 1, "the refused delivery counted no attempt")
    time.sleep(0.5)
    assert _row(boot.home)[:2] == (None, None)
    assert _attach_calls(boot) == 1, "attach was called again before the wait"
    [rt] = runtime_mod._runtimes.values()
    assert rt.store.next_due_at() >= started + 30

    boot.refuse.clear()
    with sqlite3.connect(data_dir(boot.home) / "workstreams.db") as db:  # the wait has passed
        db.execute("UPDATE outbox SET due_at = 0")
    rt.kick()
    _wait(lambda: _row(boot.home)[0] is not None, "the update was not delivered once the gateway served")
    assert _row(boot.home)[2] == 1 and _attach_calls(boot) == 2


def test_with_one_attempt_a_refuted_ready_probe_drops_the_update_but_the_digest_keeps_it(boot, fake_gateway):
    """Accepted limit: with ``max_attempts: 1`` the refused boot delivery drops the update; the coordinator
    still sees the workstream in its digest."""
    boot.ctx.settings["max_attempts"] = 1
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    boot.refuse.set()

    hermes_workstreams.register(boot.ctx)
    _wait(lambda: _row(boot.home)[1] is not None, "the update was not dropped")
    assert _row(boot.home)[2] == 1 and _attach_calls(boot) == 1
    [rt] = runtime_mod._runtimes.values()
    digest = Hooks(lambda: rt).pre_llm_call(session_id="c1")
    assert "W1" in str(digest)


def test_after_a_delivery_connection_opened_failures_count_again(boot, fake_gateway):
    """After a delivery connection opened, a later failure spends attempts as any delivery does."""
    boot.ctx.settings["max_attempts"] = 1
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    hermes_workstreams.register(boot.ctx)
    _wait(lambda: _submits(fake_gateway), "nothing delivered")
    [rt] = runtime_mod._runtimes.values()
    ws = rt.store.get("W1")
    rt.store.enqueue(coordinator_sid="c1", ref=ws.ref, kind="interrupted", note="second")
    boot.refuse.set()
    rt.kick()
    _wait(lambda: rt.store.next_due_at() is None, "the failed update was not dropped")


def test_register_does_not_wait_on_a_locked_registry(boot, fake_gateway):
    _pending_update(boot.home, fake_gateway)
    holder = sqlite3.connect(data_dir(boot.home) / "workstreams.db", isolation_level=None)
    holder.execute("PRAGMA locking_mode=EXCLUSIVE")
    holder.execute("BEGIN EXCLUSIVE")
    try:
        started = time.monotonic()
        hermes_workstreams.register(boot.ctx)
        took = time.monotonic() - started
    finally:
        boot.ctx.unload_now()
        holder.close()
    assert took < 0.5, f"register waited {took:.2f}s on the registry"


def test_a_process_that_is_not_the_gateway_delivers_nothing(boot, fake_gateway, monkeypatch):
    monkeypatch.setattr(runtime_mod, "BOOT_WAIT_S", 0.2, raising=False)
    _pending_update(boot.home, fake_gateway)
    boot.ready.set()

    hermes_workstreams.register(boot.ctx)
    time.sleep(0.5)

    assert not fake_gateway.calls
    assert not runtime_mod._runtimes


def test_a_child_forked_from_the_gateway_delivers_nothing(boot, fake_gateway, monkeypatch):
    """A child forked without exec inherits the lock's handles, so the lock alone says yes; the pid says no."""
    monkeypatch.setattr(runtime_mod, "BOOT_WAIT_S", 0.2, raising=False)
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    boot.pid = os.getpid() + 1  # the gateway's runtime status names the parent

    hermes_workstreams.register(boot.ctx)
    time.sleep(0.5)

    assert not fake_gateway.calls and not boot.connects and not boot.probes
    assert not runtime_mod._runtimes


def test_an_unload_during_the_readiness_probe_leaves_no_delivery_running(boot, fake_gateway):
    """Hermes runs the unload callbacks last registered first, on its own thread: the first one runs while the
    probe is under way, the rest after the boot thread got its answer."""
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    boot.on_probe = lambda: boot.ctx.unload.pop()()

    hermes_workstreams.register(boot.ctx)
    _wait(lambda: boot.probes and not _boot_threads(), "the boot thread did not end")
    boot.ctx.unload_now()

    assert not runtime_mod._runtimes
    assert not _submits(fake_gateway)
    assert not [t for t in threading.enumerate() if t.name.startswith("workstreams-delivery")]


def test_a_failed_registry_read_is_read_again(boot, fake_gateway, monkeypatch):
    """A busy registry is "don't know", not "nothing pending"."""
    _pending_update(boot.home, fake_gateway)
    boot.owns.set()
    boot.ready.set()
    answers = [None, True]
    monkeypatch.setattr(runtime_mod, "has_pending", lambda _home: answers.pop(0))

    hermes_workstreams.register(boot.ctx)

    _wait(lambda: _submits(fake_gateway), "the update was not delivered after a failed read")


def test_a_failure_in_the_boot_thread_is_logged_not_raised(boot, fake_gateway, monkeypatch, caplog):
    _pending_update(boot.home, fake_gateway)
    raised: list = []
    monkeypatch.setattr(threading, "excepthook", raised.append)
    monkeypatch.setattr(runtime_mod, "has_pending", lambda _home: 1 / 0)

    hermes_workstreams.register(boot.ctx)
    _wait(lambda: not _boot_threads(), "the boot thread did not end")

    assert not raised
    assert "boot delivery" in caplog.text


def test_a_profile_without_pending_updates_gets_no_delivery(boot, fake_gateway):
    boot.owns.set()
    boot.ready.set()
    before = set(threading.enumerate())

    hermes_workstreams.register(boot.ctx)

    assert set(threading.enumerate()) == before
    assert not data_dir(boot.home).exists()

    Runtime(boot.home, settings=host_get_config({}), gateway=fake_gateway, start_thread=False)  # a registry, empty
    hermes_workstreams.register(boot.ctx)
    _wait(lambda: not _boot_threads(), "the boot thread did not end")
    assert not runtime_mod._runtimes and not boot.connects and not boot.probes


@pytest.mark.parametrize(("profile", "pinned"), [(False, True), (True, False)])
def test_attach_names_the_default_profile_for_a_root_home(tmp_path, monkeypatch, profile, pinned):
    """Without a flag, ``hermes`` on a root home follows the root's sticky ``active_profile``."""
    home = tmp_path / "root" / "profiles" / "second" if profile else tmp_path / "root"
    seen: list = []

    def run(argv, **kw):
        seen.append((argv, kw["env"]["HERMES_HOME"]))
        return subprocess.CompletedProcess(argv, 0, '{"url": "ws://x", "protocols": ["p"]}', "")

    monkeypatch.setattr(gateway_client.subprocess, "run", run)
    gateway_client.attach(home)
    [(argv, env_home)] = seen
    assert env_home == str(home)
    assert (argv[-5:-3] == ["-p", "default"]) is pinned and "-p" not in argv[:-5]


def test_ready_asks_resolve_profile_on_the_control_socket(tmp_path):
    """The documented rendezvous: ``<home>/gateway.sock`` or the ``gateway.sock.path`` pointer; a named profile
    without a socket of its own, or whose socket answers ``profile_mismatch``, asks its root's multiplexer."""
    root = tmp_path / "root"
    named = root / "profiles" / "second"
    named.mkdir(parents=True)
    answers = {"state": "starting", "attachable": False}
    seen: list = []
    short = Path(tempfile.mkdtemp(prefix="ws"))  # AF_UNIX paths are short on macOS
    server = socket.socket(socket.AF_UNIX)
    server.bind(str(short / "control.sock"))
    server.listen()

    def serve():
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            with conn, conn.makefile("rb") as reader:
                seen.append(json.loads(reader.readline()))
                conn.sendall(json.dumps({"ok": True, "protocol": 1, "id": 1, "result": dict(answers)}).encode() + b"\n")

    threading.Thread(target=serve, daemon=True).start()
    try:
        assert gateway_client.ready(root) is False  # no socket yet
        (root / "gateway.sock.path").write_text(str(short / "control.sock"))
        assert gateway_client.ready(root) is False
        answers.update(state="ready", attachable=True)
        assert gateway_client.ready(root) is True
        assert gateway_client.ready(named) is True
        assert seen[-1] == {"protocol": 1, "id": 1, "verb": "resolve-profile", "params": {"home": str(named.resolve())}}
        (named / "gateway.sock.path").write_text(str(short / "control.sock"))
        answers.update(reason_code="profile_mismatch", attachable=False)
        assert gateway_client.ready(named) is False  # both candidates answer profile_mismatch
        assert len(seen) == 5
    finally:
        server.close()
        shutil.rmtree(short)
