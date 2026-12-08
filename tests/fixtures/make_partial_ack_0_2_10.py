"""Write ``partial_ack_0_2_10.sql``: a registry where plugin 0.2.10 confirmed one row of a two-row batch.

Run it with the plugin folder of 0.2.10, a version older than this repository's public history:

    python tests/fixtures/make_partial_ack_0_2_10.py <dir>/workstreams > tests/fixtures/partial_ack_0_2_10.sql

Both rows are pinned to one delivery, a later pass sees only the
first, and its acknowledgement settles that row and empties the batch's text, leaving the second due with no text.
"""

import importlib.util
import sqlite3
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

plugin = Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("hermes_workstreams", plugin / "__init__.py",
                                              submodule_search_locations=[str(plugin)])
assert spec and spec.loader
sys.modules[spec.name] = module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
from hermes_workstreams.runtime import Runtime  # noqa: E402

COORD = "fixture-coordinator"


class Receiver:
    attempts: list[str] = []

    @contextmanager
    def connection(self):
        yield self

    def resume(self, _sid):
        return {"running": False}

    def submit(self, _sid, _text, submission_id, **_):
        self.attempts.append(submission_id)
        return {"status": "queued"}


with tempfile.TemporaryDirectory() as home:
    rt = Runtime(Path(home), settings={"batch_seconds": 0}.get, gateway=Receiver(), start_thread=False)
    ids = []
    for n in range(2):
        ws = rt.store.create(coordinator_sid=COORD, title=f"fixture-{n}", instructions="fixture", cwd="/fixture")
        rt.store.update(ws.ref, session_id=f"fixture-child-{n}")
        ids.append(rt.store.enqueue(coordinator_sid=COORD, ref=ws.ref, kind="waiting", note=f"notice {n}"))
    assert rt.store.pin_delivery(COORD, ids, "fixture-batch", "fixture payload")
    rt.store.postpone([ids[0]], 0)
    assert rt.deliver_due(1) == 1 and len(Receiver.attempts) == 1
    assert [(i.id, i.delivery_text) for i in rt.store.due(10**12)] == [(ids[1], "")]
    with closing(sqlite3.connect(rt.store.path)) as db:
        sys.stdout.write("\n".join(db.iterdump()) + "\n")
