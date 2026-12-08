"""Write a schema 7 registry as a given plugin version wrote it, as SQL: the registries schema 8 opens.

Run it with the plugin folder of that version, e.g. a ``git worktree add <dir> <rev>``:

    python tests/fixtures/make_registry_7.py <dir>/workstreams > tests/fixtures/registry_7_<origin>.sql

The origins: ``main`` is 0.2.14, with the compaction aliases; ``trigger`` is an unreleased build that added the
outbox trigger. Neither commit is in this repository's public history. Both get the same rows through their own
``Store``: two workstreams, an update delivered, one dropped, one pinned to a delivery whose answer never came,
and a fresh one; where the version has them, a compaction alias too.
"""

import importlib.util
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

plugin = Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("hermes_workstreams", plugin / "__init__.py",
                                              submodule_search_locations=[str(plugin)])
assert spec and spec.loader
sys.modules[spec.name] = module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
from hermes_workstreams.store import Store  # noqa: E402

COORD = "fixture-coordinator"

with tempfile.TemporaryDirectory() as tmp:
    store = Store(Path(tmp) / "workstreams.db")
    first = store.create(coordinator_sid=COORD, title="First fixture", instructions="fixture", cwd="/fixture")
    store.update(first.ref, session_id="fixture-worker-1", status="idle")
    second = store.create(coordinator_sid=COORD, title="Second fixture", instructions="fixture", cwd="/fixture")
    store.update(second.ref, session_id="fixture-worker-2", status="waiting")

    delivered = store.enqueue(coordinator_sid=COORD, ref=first.ref, kind="done", note="delivered")
    store.mark_delivered([delivered])
    dropped = store.enqueue(coordinator_sid=COORD, ref=first.ref, kind="done", note="dropped")
    store.mark_failed([dropped], "fixture: refused", retry_in=0, max_attempts=1)
    pinned = store.enqueue(coordinator_sid=COORD, ref=first.ref, kind="done", note="pinned")
    assert store.pin_delivery(COORD, [pinned], "fixture-delivery", "fixture payload")
    store.mark_failed([pinned], "fixture: acknowledgement lost", retry_in=0, max_attempts=5)
    store.enqueue(coordinator_sid=COORD, ref=second.ref, kind="waiting", note="fresh")
    if hasattr(store, "add_alias"):
        store.add_alias("fixture-coordinator-compacted", COORD)

    with closing(sqlite3.connect(store.path)) as db:
        for line in db.iterdump():
            print(line)
