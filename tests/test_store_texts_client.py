from __future__ import annotations

import json
import sqlite3
import time

import pytest

from hermes_workstreams import texts
from hermes_workstreams.gateway_client import Connection, GatewayError
from hermes_workstreams.store import Store


def test_refs_and_lookup(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    a = s.create(coordinator_sid="c1", title="A", instructions="i", cwd="/x")
    b = s.create(coordinator_sid="c1", title="B", instructions="i", cwd="/x")
    assert (a.ref, b.ref) == ("W1", "W2")
    s.update("W1", session_id="local-1")
    assert s.by_session("local-1").ref == "W1"
    assert s.get("w2").title == "B"  # refs are case-insensitive
    assert s.is_coordinator("c1") and not s.is_coordinator("local-1")
    with pytest.raises(ValueError):
        s.update("W1", title="nope")


def test_outbox_retry_and_drop(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    i = s.enqueue(coordinator_sid="c1", ref="W1", kind="turn")
    assert [x.id for x in s.due()] == [i]
    fence = s.take_lease("test", 600)
    s.mark_failed([i], "boom", retry_in=100, max_attempts=2, fence=fence)
    assert s.due() == [] and s.next_due_at() > time.time()
    s.mark_failed([i], "boom", retry_in=0, max_attempts=2, fence=fence)
    assert s.due(now=time.time() + 1000) == []  # dropped after 2 attempts


def _table_counts(s: Store) -> dict[str, int]:
    with sqlite3.connect(s.path) as db:
        return {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("workstreams", "activity", "launch", "trust", "outbox", "seen")}


def _used(s: Store, coord: str, sid: str, title: str) -> str:
    """A workstream with a row in every table, as a live run leaves it."""
    ws = s.create(coordinator_sid=coord, title=title, instructions="i", cwd="/x")
    s.update(ws.ref, session_id=sid)
    s.note_turn_start(sid)
    s.note_tool(sid, "terminal")
    s.enqueue(coordinator_sid=coord, ref=ws.ref, kind="turn")
    s.set_digest(coord, f"{ws.ref}:idle")
    s.set_trust(ws.ref, f"/x/.worktrees/{ws.ref.lower()}", "owned")
    return ws.ref


def test_purge_removes_one_workstream_from_every_table_and_nothing_else(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    nothing = {"workstreams": 0, "activity": 0, "launch": 0, "trust": 0, "outbox": 0, "seen": 0}
    assert _used(s, "real-coord", "local-real", "Real work") == "W1"
    assert _used(s, "test-coord", "local-test", "live check") == "W2"
    before = _table_counts(s)
    for ref, coord in (("W1", "test-coord"), ("W2", "real-coord"), ("W9", "test-coord"), ("W2", ""), ("", "x")):
        assert s.purge(ref, coordinator_sid=coord) == nothing  # not its owner, or no such row
    assert _table_counts(s) == before
    one_each = {"workstreams": 1, "activity": 1, "launch": 1, "trust": 1, "outbox": 1, "seen": 1}
    assert s.purge("w2", coordinator_sid="test-coord") == one_each
    assert _table_counts(s) == one_each
    real = s.get("W1")
    assert real.title == "Real work" and real.tool_calls == 1 and real.in_turn
    assert s.last_digest("real-coord") == "W1:idle" and [i.ref for i in s.due(now=10**12)] == ["W1"]
    assert s.get("W2") is None and s.by_session("local-test") is None and not s.is_coordinator("test-coord")
    assert s.purge("W2", coordinator_sid="test-coord") == nothing
    # Its number is not handed out again: a ref never names two workstreams.
    assert s.create(coordinator_sid="real-coord", title="Next", instructions="i", cwd="/x").ref == "W3"


def test_purge_keeps_the_digest_row_while_its_coordinator_has_other_work(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    _used(s, "c1", "local-a", "A")
    _used(s, "c1", "local-b", "B")
    one = {"workstreams": 1, "activity": 1, "launch": 1, "trust": 1, "outbox": 1}
    assert s.purge("W1", coordinator_sid="c1") == {**one, "seen": 0}
    assert s.last_digest("c1") == "W2:idle" and [i.ref for i in s.due(now=10**12)] == ["W2"]
    assert s.purge("W2", coordinator_sid="c1") == {**one, "seen": 1}
    assert set(_table_counts(s).values()) == {0}


def test_parse_status():
    assert texts.parse_status("did it\nSTATUS: done") == "done"
    assert texts.parse_status("STATUS: needs input\n") == "needs-input"
    assert texts.parse_status("status: Blocked by CI") == "blocked"
    assert texts.parse_status("no status here") == ""


def test_brief_mentions_siblings_and_worktree(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    a = s.create(coordinator_sid="c1", title="A", instructions="Do A", cwd="/repo", git_root="/repo")
    b = s.create(coordinator_sid="c1", title="B", instructions="Do B", cwd="/repo", git_root="/repo",
                 worktree="/repo/.worktrees/w2-b", branch="ws/w2-b")
    text = texts.brief(b, others_in_repo=[a, b])
    assert "W1 'A'" in text and "W2 'B'" not in text.split("Other workstreams")[1]
    assert "ws/w2-b" in text and "Do B" in text and "STATUS: done" in text


def test_excerpt_keeps_head_and_tail():
    long = "HEAD" + "x" * 5000 + "TAIL"
    out = texts.excerpt(long, 300)
    assert out.startswith("HEAD") and out.endswith("TAIL") and len(out) < 400


class FakeWS:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []

    def send(self, data):
        self.sent.append(json.loads(data))

    def recv(self, timeout=None):
        return json.dumps(self.frames.pop(0))


def test_connection_matches_ids_and_answers_server_requests():
    ws = FakeWS([
        {"jsonrpc": "2.0", "method": "event", "params": {"type": "sessions.changed"}},
        {"jsonrpc": "2.0", "id": "srq-1", "method": "approval", "params": {}},
        {"jsonrpc": "2.0", "id": "ws1", "result": {"pong": True}},
    ])
    conn = Connection(ws)
    assert conn.call("ping", {}) == {"pong": True}
    assert ws.sent[1]["id"] == "srq-1" and ws.sent[1]["error"]["code"] == -32601
    assert conn.events and conn.events[0]["params"]["type"] == "sessions.changed"


def test_connection_raises_gateway_error():
    ws = FakeWS([{"jsonrpc": "2.0", "id": "ws1", "error": {"code": 4001, "message": "invalid_params"}}])
    with pytest.raises(GatewayError) as err:
        Connection(ws).call("prompt.submit", {})
    assert err.value.code == 4001


def test_submit_shape():
    ws = FakeWS([{"jsonrpc": "2.0", "id": "ws1", "result": {"status": "queued"}}])
    Connection(ws).submit("local-1", "hi", "sub-1", queued=True, hidden=True)
    params = ws.sent[0]["params"]
    assert params == {"session_id": "local-1", "text": "hi", "submission_id": "sub-1", "queued": True,
                      "display_kind": "hidden"}


def test_create_shape():
    ws = FakeWS([{"jsonrpc": "2.0", "id": "ws1", "result": {"session_id": "local-1"}}])
    Connection(ws).create_session(cwd="/x", title="W1 · t", version="0.1.0")
    params = ws.sent[0]["params"]
    assert params["source"] == "gui" and params["cwd_explicit"] is True
    assert params["client"] == {"name": "hermes-workstreams", "version": "0.1.0"} and "model" not in params
