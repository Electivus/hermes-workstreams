"""Schema 8 (0.2.15) opens the schema 7 registries the two versions before it wrote: 0.2.14's (the compaction
aliases) and an unreleased build that added the outbox trigger. Each fixture is what that version's own ``Store`` wrote
(``fixtures/make_registry_7.py``). Opening one keeps every row and state, adds the delivery's lease, keeps the aliases
and the trigger, and delivers what was pending."""

from __future__ import annotations

import sqlite3
import sys
from contextlib import closing, contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import ModuleType

import pytest

from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import SCHEMA_VERSION, Store

FIXTURES = Path(__file__).parent / "fixtures"
COORD = "fixture-coordinator"


@pytest.fixture(autouse=True)
def hermes_constants(tmp_path, monkeypatch):
    override = ContextVar("hermes_home_override", default=tmp_path / "hermes")
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)


class Peer:
    def __init__(self):
        self.sent: list[tuple[str, str, str]] = []

    @contextmanager
    def connection(self):
        yield self

    def resume(self, session_id):
        return {"running": False}

    def submit(self, session_id, text, submission_id, *, queued=True, hidden=False):
        self.sent.append((session_id, submission_id, text))
        return {"status": "queued"}


def _states(path):
    with closing(sqlite3.connect(path)) as db:
        return db.execute("SELECT id, note, delivered_at IS NOT NULL, dropped_at IS NOT NULL, attempts, delivery_id"
                          " FROM outbox ORDER BY id").fetchall()


def _schema(path):
    with closing(sqlite3.connect(path)) as db:
        version = db.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0]
        objects = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger')")}
        lease = db.execute("SELECT id, fence, holder, expires_at FROM lease").fetchall() if "lease" in objects else None
    return version, objects, lease


@pytest.mark.parametrize("origin", ["main", "trigger"])
def test_a_schema_7_registry_opens_as_8_and_delivers_what_was_pending(origin, tmp_path):
    home = tmp_path / "hermes"
    path = home / "plugin-data" / "workstreams" / "workstreams.db"
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path)) as db:
        db.executescript((FIXTURES / f"registry_7_{origin}.sql").read_text())
    version, objects, _ = _schema(path)
    assert version == "7" and "lease" not in objects
    assert ("aliases" in objects, "outbox_one_end" in objects) == ((True, False) if origin == "main" else (False, True))
    before = _states(path)
    assert [row[1:5] for row in before] == [("delivered", 1, 0, 0), ("dropped", 0, 1, 1), ("pinned", 0, 0, 1),
                                            ("fresh", 0, 0, 0)]

    store = Store(path)
    version, objects, lease = _schema(path)
    assert version == str(SCHEMA_VERSION)  # schema 10 adds workstreams.reviews
    assert {"aliases", "outbox_one_end", "lease"} <= objects
    assert lease == [(1, 0, "", 0.0)]  # nobody holds the delivery yet
    assert _states(path) == before
    if origin == "main":
        assert store.resolve("fixture-coordinator-compacted") == COORD
    assert [w.ref for w in store.for_coordinator(COORD)] == ["W2", "W1"]

    peer = Peer()
    rt = Runtime(home, settings=lambda k, d: {"batch_seconds": 0}.get(k, d), gateway=peer, start_thread=False)
    assert rt.deliver_due(now=10**12) == 2
    assert [(sid, sub) for sid, sub, _ in peer.sent if sub == "fixture-delivery"] == [(COORD, "fixture-delivery")]
    assert ("fixture payload" in {text for _, _, text in peer.sent}) and len(peer.sent) == 2
    assert [row[1:4] for row in _states(path)] == [("delivered", 1, 0), ("dropped", 0, 1), ("pinned", 1, 0),
                                                   ("fresh", 1, 0)]

    Store(path)  # opening it again changes nothing
    assert _schema(path)[0] == str(SCHEMA_VERSION) and [row[1:4] for row in _states(path)][2] == ("pinned", 1, 0)
