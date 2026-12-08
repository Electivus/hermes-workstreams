"""Progress from the hooks (turn time, tool calls, last tool), where it shows, the brief's rules, and the
registry's schema upgrade."""

from __future__ import annotations

import json
import sqlite3
import time

from hermes_workstreams import texts
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.store import Store
from hermes_workstreams.tools import Tools


def _ws(rt, coord="local-coord", sid="local-a", title="Fix the loop"):
    ws = rt.store.create(coordinator_sid=coord, title=title, instructions="i", cwd="/repo")
    return rt.store.update(ws.ref, session_id=sid, status="running")


def test_hooks_record_turn_and_tool_calls(rt):
    hooks = Hooks(lambda: rt)
    _ws(rt)
    assert hooks.pre_llm_call(session_id="local-a") is None  # a workstream: no digest
    for tool in ("read_file", "terminal", "terminal"):
        hooks.post_tool_call(session_id="local-a", tool_name=tool, args={}, result="{}")
    hooks.post_tool_call(session_id="local-coord", tool_name="work_list")  # not a workstream: ignored
    ws = rt.store.get("W1")
    assert ws.in_turn and ws.tool_calls == 3 and ws.last_tool == "terminal" and ws.turn_started_at
    with sqlite3.connect(rt.store.path) as db:
        assert db.execute("SELECT COUNT(*) FROM activity").fetchone()[0] == 1
    hooks.on_session_end(session_id="local-a", completed=True, failed=False, interrupted=False)
    ws = rt.store.get("W1")
    assert not ws.in_turn and ws.turn_ended_at >= ws.turn_started_at and ws.tool_calls == 3
    hooks.pre_llm_call(session_id="local-a")  # the next turn starts over
    ws = rt.store.get("W1")
    assert ws.in_turn and ws.tool_calls == 0 and ws.last_tool == ""


def test_tool_calls_after_the_turn_ended_stay_out_of_its_count(rt):
    """Hermes runs the memory and skill review on the same session id once a turn is over, and its tool
    calls reach post_tool_call too: counted, they would raise the number after the update reported it."""
    _ws(rt)
    rt.store.note_turn_start("local-a", now=1000.0)
    for i, tool in enumerate(("read_file", "terminal")):
        rt.store.note_tool("local-a", tool, now=1100.0 + i)
    rt.store.note_turn_end("W1", now=2200.0)
    for i, tool in enumerate(("skill_view", "skill_manage")):  # the review, 75 s later
        assert rt.store.note_tool("local-a", tool, now=2275.0 + i)
    ws = rt.store.get("W1")
    assert ws.turn_over and not ws.in_turn
    assert ws.tool_calls == 2 and ws.last_tool == "terminal" and ws.turn_ended_at == 2200.0
    assert ws.last_activity_at == 2276.0  # kept apart: only when it was last seen acting
    assert texts.progress(ws, now=2500.0) == "last turn 20 min, 2 tool calls, ended 5 min ago"

    rt.store.note_turn_start("local-a", now=3000.0)  # the next turn counts again, from zero
    rt.store.note_tool("local-a", "patch", now=3001.0)
    ws = rt.store.get("W1")
    assert not ws.turn_over and ws.tool_calls == 1 and ws.last_tool == "patch"


def test_tool_calls_count_before_any_turn_boundary_was_seen(rt):
    _ws(rt)
    rt.store.note_tool("local-a", "terminal", now=10.0)  # the plugin loaded mid-turn
    rt.store.note_tool("local-a", "patch", now=11.0)
    ws = rt.store.get("W1")
    assert ws.tool_calls == 2 and ws.last_tool == "patch" and not ws.turn_over
    rt.store.note_turn_end("W1", now=20.0)  # its end is the first boundary the hooks see
    rt.store.note_tool("local-a", "skill_manage", now=30.0)
    ws = rt.store.get("W1")
    assert ws.turn_over and ws.tool_calls == 2 and ws.last_tool == "patch" and ws.last_activity_at == 30.0


def test_running_line_shows_time_tool_calls_and_last_tool(rt):
    _ws(rt)
    now = 1_000_000.0
    rt.store.note_turn_start("local-a", now=now - 10 * 60)
    for i in range(20):
        rt.store.note_tool("local-a", "terminal", now=now - 120 - (19 - i))
    line = texts.line(rt.store.get("W1"), now)
    assert "W1 'Fix the loop': running 10 min, 20 tool calls, last: terminal 2 min ago, 0 turn(s) done" in line
    assert "updated" not in line


def test_idle_line_shows_last_turn(rt):
    _ws(rt)
    now = 1_000_000.0
    rt.store.note_turn_start("local-a", now=now - 3 * 3600)
    rt.store.note_tool("local-a", "patch", now=now - 2 * 3600)
    rt.store.note_turn_end("W1", now=now - 3600)
    rt.store.update("W1", status="idle", reported_status="done", turns=1)
    line = texts.line(rt.store.get("W1"), now)
    assert "idle, reported done, last turn 2 h, 1 tool call, ended 1 h ago, 1 turn(s) done" in line


def test_line_before_any_hook_says_registry_update(rt):
    _ws(rt)
    assert "running, updated" in texts.line(rt.store.get("W1"))


def test_line_says_when_the_caller_found_the_worktree_gone(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    ws = s.create(coordinator_sid="c1", title="A", instructions="i", cwd="/repo", git_root="/repo",
                  worktree="/repo/.worktrees/w1-a", branch="ws/w1-a")
    assert texts.line(ws).endswith("in /repo/.worktrees/w1-a")  # the digest: a hook never looks at the disk
    assert texts.line(ws, worktree_gone=True).endswith("in /repo/.worktrees/w1-a (worktree gone)")


def test_workstreams_command_marks_a_missing_worktree(rt, tmp_path, monkeypatch):
    import hermes_workstreams

    class Ctx:
        def register_tool(self, **_):
            pass

        def register_hook(self, *_, **__):
            pass

        def register_command(self, name, handler, **_):
            self.command = handler

        def on_unload(self, callback):
            pass

    there, gone = tmp_path / "there", tmp_path / "gone"
    there.mkdir()
    for title, path in (("Here", there), ("Removed", gone)):
        ws = rt.store.create(coordinator_sid="local-coord", title=title, instructions="i", cwd=str(tmp_path),
                             worktree=str(path), branch="ws/x")
        rt.store.update(ws.ref, session_id=f"local-{ws.ref}")
    monkeypatch.setattr(hermes_workstreams, "current_home", lambda: tmp_path)
    monkeypatch.setattr(hermes_workstreams, "runtime_for", lambda home, settings: rt)
    ctx = Ctx()
    hermes_workstreams.register(ctx)
    removed, here = ctx.command(session_id="local-coord").splitlines()
    assert f"in {gone} (worktree gone)  →  @session:local-W2" in removed
    assert f"in {there}  →  @session:local-W1" in here


def test_waiting_line_keeps_label_and_turn_time(rt):
    _ws(rt)
    now = 1_000_000.0
    rt.store.note_turn_start("local-a", now=now - 600)
    rt.store.update("W1", status="waiting", waiting_on="approval")
    assert "waiting for the user (approval), turn running 10 min" in texts.line(rt.store.get("W1"), now)


def test_digest_resends_as_a_long_turn_grows_not_on_every_tool_call(rt, monkeypatch):
    hooks = Hooks(lambda: rt)
    _ws(rt)
    clock = [1_000_000.0]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    rt.store.note_turn_start("local-a", now=clock[0])
    first = hooks.pre_llm_call(session_id="local-coord")
    assert first and "running 0 s" in first["context"]
    rt.store.note_tool("local-a", "terminal", now=clock[0] + 60)
    clock[0] += 120
    assert hooks.pre_llm_call(session_id="local-coord") is None  # a tool call alone doesn't resend
    clock[0] += texts.DIGEST_STEP_S
    again = hooks.pre_llm_call(session_id="local-coord")
    assert again and "running 17 min, 1 tool call" in again["context"]


def test_update_says_how_to_merge_when_a_worktree_workstream_reports_done(tmp_path):
    """A PR merged with ``gh pr merge --squash --delete-branch`` takes the worktree and the local branch at the
    merge, ahead of work_cleanup's wait: the update of a worktree workstream that reports done says how to merge."""
    s = Store(tmp_path / "db.sqlite")
    for title in ("A", "B", "C"):
        ws = s.create(coordinator_sid="c1", title=title, instructions="i", cwd="/repo", git_root="/repo",
                      worktree=f"/repo/.worktrees/{title}", branch=f"ws/{title}")
        s.update(ws.ref, reported_status="done", status="idle")
    s.update("W2", reported_status="needs-input")
    plain = s.create(coordinator_sid="c1", title="D", instructions="i", cwd="/repo")
    s.update(plain.ref, reported_status="done", status="idle")
    rows = {ref: s.get(ref) for ref in ("W1", "W2", "W3", "W4")}
    from hermes_workstreams.store import OutboxItem, TurnReport

    items = [OutboxItem(i, "c1", ref, "turn", "", 1, 1, 0, TurnReport("", ws.reported_status, None, 0))
             for i, (ref, ws) in enumerate(rows.items(), 1)]
    waiting = OutboxItem(5, "c1", "W3", "waiting", "It asks for approval", 1, 1, 0)
    items.append(waiting)
    text = texts.update(items, rows)
    hint = ("If the user has you merge the branch of W1, W3, merge without --delete-branch and leave the worktree"
            " and the local branch in place: work_cleanup removes them later")
    assert text.count("--delete-branch") == 1 and hint in text.split("What to do now:")[1]
    assert "cleanup_after_hours" in text
    assert "W3" not in texts.update(items, rows, worktree_gone={"W3"}).split("If the user has you merge")[1]
    for quiet in (items[1], items[3], waiting,
                  OutboxItem(6, "c1", "W1", "failed", "Exit reason: x", 1, 1, 0),
                  OutboxItem(7, "c1", "W1", "interrupted", "", 1, 1, 0)):
        assert "--delete-branch" not in texts.update([quiet], rows)
    assert "--delete-branch" not in texts.update(items[:1], rows, worktree_gone={"W1"})


def test_list_and_read_carry_progress(rt):
    _ws(rt)
    rt.store.note_turn_start("local-a")
    rt.store.note_tool("local-a", "terminal")
    tools = Tools(lambda: rt, lambda: "")
    listed = json.loads(tools.work_list({}, session_id="local-coord"))["workstreams"][0]
    assert listed["progress"].startswith("turn running") and "1 tool call, last: terminal" in listed["progress"]
    assert listed["last_activity"] and listed["registry_updated"] and "updated" not in listed
    read = json.loads(tools.work_read({"ref": "W1"}, session_id="local-coord"))["workstream"]
    assert read["progress"] == listed["progress"]


def test_brief_has_loop_rule_and_coordinator_line(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    ws = s.create(coordinator_sid="c1", title="A", instructions="Do A", cwd="/repo")
    text = texts.brief(ws)
    assert "After 3 rounds fixing the same kind of review finding or test failure" in text
    assert "`STATUS: needs-input` with the design question" in text
    assert "may steer you mid-turn" in text and "`[from the coordinator chat]`" in text
    assert "then `STATUS: in-progress`" in text and texts.parse_status("STATUS: in-progress") == texts.PAUSED


def test_schema_1_registry_upgrades_in_place(tmp_path):
    path = tmp_path / "db.sqlite"
    with sqlite3.connect(path) as db:  # what 0.1.0 created
        db.executescript("""
            CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
            INSERT INTO meta VALUES ('schema_version', '1');
            CREATE TABLE workstreams (id INTEGER PRIMARY KEY AUTOINCREMENT, ref TEXT UNIQUE,
              coordinator_sid TEXT NOT NULL, session_id TEXT, title TEXT NOT NULL,
              instructions TEXT NOT NULL DEFAULT '', cwd TEXT NOT NULL, git_root TEXT NOT NULL DEFAULT '',
              worktree TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '', model TEXT NOT NULL DEFAULT '',
              notify TEXT NOT NULL DEFAULT 'wake', status TEXT NOT NULL DEFAULT 'starting',
              waiting_on TEXT NOT NULL DEFAULT '', reported_status TEXT NOT NULL DEFAULT '',
              last_report TEXT NOT NULL DEFAULT '', turns INTEGER NOT NULL DEFAULT 0,
              expect_turn INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL,
              updated_at REAL NOT NULL, closed_at REAL);
            INSERT INTO workstreams(ref, coordinator_sid, session_id, title, cwd, status, created_at, updated_at)
              VALUES ('W1', 'c1', 'local-a', 'Old', '/x', 'running', 1, 2);
        """)
    s = Store(path)
    ws = s.get("W1")
    assert ws.title == "Old" and ws.tool_calls == 0 and ws.last_tool == "" and not ws.in_turn
    assert texts.progress(ws) == ""
    assert s.note_tool("local-a", "terminal") and s.get("W1").tool_calls == 1
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0] == "10"
        db.execute("ALTER TABLE workstreams ADD COLUMN from_a_newer_version TEXT")  # a later column
    assert Store(path).get("W1").title == "Old"
