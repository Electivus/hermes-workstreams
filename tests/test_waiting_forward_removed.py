"""``waiting_forward`` and ``waiting_forward_url`` are gone: a workstream's wait goes to its coordinator and nowhere
else. A config that still has either key loads, and neither is read (``hermes send`` is never launched: the launcher
is a stand-in that records every call)."""

from __future__ import annotations

import sqlite3
import sys
import threading
import time
from contextlib import closing
from contextvars import ContextVar
from pathlib import Path
from types import ModuleType

import pytest

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import Store

FIXTURES = Path(__file__).parent / "fixtures"
LEFTOVER = {"waiting_forward": "telegram:-100123:7", "waiting_forward_url": "https://webapp.example.ts.net"}


@pytest.fixture()
def served(tmp_path, monkeypatch):
    """``hermes_constants`` as threads.start needs it, and ``hermes send``'s launcher as a recorder."""
    override = ContextVar("hermes_home_override", default=tmp_path)
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    launched: list[list[str]] = []
    chat_launch = ModuleType("hermes_cli.chat_launch")
    chat_launch.hermes_command = lambda args=(): launched.append(list(args)) or ["/usr/bin/true", *args]  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "hermes_cli.chat_launch", chat_launch)
    return launched


def _submits(gw):
    return [kw["text"] for name, kw in gw.calls if name == "submit"]


def _workstream(rt):
    ws = rt.store.create(coordinator_sid="c1", title="Fix the login", instructions="i", cwd="/x")
    rt.store.update(ws.ref, session_id="local-a", status="running", expect_turn=1)
    rt.store.note_turn_start("local-a")
    return ws


def _wait_for(condition, what, seconds=10.0):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.02)
    pytest.fail(what)


def test_the_runtime_starts_no_thread_but_the_delivery_one(tmp_path, fake_gateway, served):
    rt = Runtime(tmp_path / "home", settings=lambda key, default: default, gateway=fake_gateway, start_thread=False)
    rt.start()
    try:
        names = [t.name for t in threading.enumerate() if t.name.startswith("workstreams-")]
        assert names == [f"workstreams-delivery:{rt.home.name}"]
    finally:
        rt.stop()
        rt._thread.join(timeout=5)


def test_a_leftover_waiting_forward_config_is_never_read_and_nothing_is_sent_out(tmp_path, fake_gateway, served):
    read: list[str] = []

    def settings(key, default):
        read.append(key)
        return {**LEFTOVER, "batch_seconds": 0}.get(key, default)

    rt = Runtime(tmp_path / "home", settings=settings, gateway=fake_gateway, start_thread=False)
    hooks = Hooks(lambda: rt)
    _workstream(rt)
    rt.start()
    try:
        hooks.on_human_input_request(session_id="local-a", kind="approval", prompt="<write to AGENTS.md>",
                                     request_id="r1")
        _wait_for(lambda: _submits(fake_gateway), "the coordinator never heard the wait")
        hooks.on_human_input_resolved(session_id="local-a", kind="approval", request_id="r1")
        hooks.post_llm_call(session_id="local-a", assistant_response="Which API?\nSTATUS: needs-input")
        hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
        _wait_for(lambda: len(_submits(fake_gateway)) == 2, "the coordinator never heard the needs-input turn")
    finally:
        rt.stop()
        rt._thread.join(timeout=5)

    assert served == []  # hermes send was never launched
    assert "batch_seconds" in read  # the stand-in saw the plugin's reads
    assert not {"waiting_forward", "waiting_forward_url"} & set(read)
    waiting, finished = _submits(fake_gateway)
    assert "W1 'Fix the login' is waiting for the user" in waiting
    assert "W1 'Fix the login' finished a turn" in finished and "needs-input" in finished
    assert [t.name for t in threading.enumerate() if "forward" in t.name] == []


def test_a_new_registry_has_no_forwards_table(tmp_path):
    store = Store(tmp_path / "workstreams.db")
    with closing(sqlite3.connect(store.path)) as db:
        tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert "forwards" not in tables and {"workstreams", "outbox", "lease"} <= tables


# What 0.2.23 stored for the table (``sqlite_master.sql``, as ``CREATE TABLE IF NOT EXISTS`` leaves it) and the rows
# its notice thread wrote: pending (``add_forward``), claimed and not yet settled (``claim_forward``), settled as
# sent, failed, stale and skipped (``settle_forward``, ``drop_forward``), for two refs.
_FORWARDS = """CREATE TABLE forwards (
    key TEXT PRIMARY KEY,
    ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    asks TEXT NOT NULL,
    turn TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    claimed_at REAL,
    outcome TEXT NOT NULL DEFAULT ''
)"""
_LEGACY_ROWS = [
    ("W1:r1", "W1", "approval", "needs approval: write AGENTS.md", "1796551100.5:1", 1796551101.25, None, ""),
    ("W1:r2", "W1", "needs-input", "asks: which API?", "1796551100.5:1", 1796551102.5, 1796551103.5, ""),
    ("W1:r3", "W1", "approval", "needs approval: run rm", "1796551100.5:2", 1796551104.0, 1796551105.0, "sent"),
    ("W1:r4", "W1", "needs-input", "asks: which port?", "1796551100.5:3", 1796551106.0, 1796551107.0,
     "failed: TimeoutExpired"),
    ("W2:r1", "W2", "approval", "needs approval: push", "1796551108.0:1", 1796551109.0, None, ""),
    ("W2:r2", "W2", "approval", "needs approval: merge", "1796551108.0:1", 1796551110.0, 1796551130.0,
     "skipped: stale"),
    ("W2:r3", "W2", "needs-input", "asks: ok?", "1796551108.0:2", 1796551111.0, 1796551112.0,
     "skipped: no longer waiting"),
]
_INSERT = ("INSERT INTO forwards(key, ref, kind, asks, turn, created_at, claimed_at, outcome)"
           " VALUES (?, ?, ?, ?, ?, ?, ?, ?)")


def _seed_forwards(path, *, create=True):
    with closing(sqlite3.connect(path)) as db:
        if create:
            db.execute(_FORWARDS)
        db.executemany(_INSERT, _LEGACY_ROWS)
        db.commit()


def _forwards_state(path):
    """The table's definition and indexes as SQLite stores them, and every row whole."""
    with closing(sqlite3.connect(path)) as db:
        schema = db.execute("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE tbl_name = 'forwards'"
                            " ORDER BY type, name").fetchall()
        return schema, db.execute("SELECT * FROM forwards ORDER BY key").fetchall()


def _seed_matches_0_2_23(state):
    schema, rows = state
    assert [(kind, name, sql) for kind, name, _, sql in schema if kind == "table"] == [("table", "forwards", _FORWARDS)]
    assert rows == sorted(_LEGACY_ROWS)


@pytest.mark.parametrize("origin", ["main", "trigger"])
def test_a_registry_that_still_has_its_forwards_table_opens_and_keeps_it(origin, tmp_path):
    path = tmp_path / "workstreams.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript((FIXTURES / f"registry_7_{origin}.sql").read_text())
    _seed_forwards(path, create=False)
    before = _forwards_state(path)
    _seed_matches_0_2_23(before)

    store = Store(path)

    assert [w.ref for w in store.for_coordinator("fixture-coordinator")] == ["W2", "W1"]
    assert _forwards_state(path) == before
    Store(path)
    assert _forwards_state(path) == before


def test_purge_leaves_the_rows_of_a_forwards_table_nothing_reads_any_more(tmp_path):
    path = tmp_path / "workstreams.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute(_FORWARDS)
    store = Store(path)
    ws = store.create(coordinator_sid="c1", title="T", instructions="i", cwd="/x")
    other = store.create(coordinator_sid="c1", title="U", instructions="i", cwd="/x")
    assert (ws.ref, other.ref) == ("W1", "W2")
    _seed_forwards(path, create=False)
    before = _forwards_state(path)
    _seed_matches_0_2_23(before)

    assert store.purge(ws.ref, coordinator_sid="c1")["workstreams"] == 1

    assert store.get(ws.ref) is None and store.get(other.ref) is not None
    assert _forwards_state(path) == before
    Store(path)
    assert _forwards_state(path) == before
