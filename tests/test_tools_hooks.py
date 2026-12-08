from __future__ import annotations

import json
from pathlib import Path

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.tools import Tools


def _tools(rt, cwd: str = "") -> Tools:
    return Tools(lambda: rt, lambda: cwd)


def _start(tools: Tools, tmp_path: Path, coord: str = "local-coord", **extra) -> dict:
    args = {"title": "Fix login bug", "instructions": "Find and fix it.", "cwd": str(tmp_path), **extra}
    return json.loads(tools.work_start(args, session_id=coord))


def test_start_creates_visible_session_and_submits_brief(rt, fake_gateway, tmp_path):
    out = _start(_tools(rt), tmp_path)
    assert out["ok"], out
    started = out["started"]
    assert started["ref"] == "W1" and started["status"] == "running"
    create = next(kw for name, kw in fake_gateway.calls if name == "create_session")
    assert create["title"] == "W1 · Fix login bug" and create["cwd"] == str(tmp_path.resolve())
    submit = next(kw for name, kw in fake_gateway.calls if name == "submit")
    assert submit["session_id"] == "local-fake1" and "Find and fix it." in submit["text"]
    assert submit["submission_id"].startswith("W1-brief-") and not submit["hidden"]
    ws = rt.store.get("W1")
    assert ws.session_id == "local-fake1" and ws.expect_turn == 1


def test_duplicate_title_refused_unless_new(rt, tmp_path):
    tools = _tools(rt)
    assert _start(tools, tmp_path)["ok"]
    again = _start(tools, tmp_path)
    assert not again["ok"] and "already has this title" in again["error"] and again["similar"]
    assert _start(tools, tmp_path, new=True)["ok"]


def test_running_limit(rt, tmp_path):
    rt.test_settings["max_running"] = 1
    tools = _tools(rt)
    assert _start(tools, tmp_path)["ok"]
    out = _start(tools, tmp_path, title="Other")
    assert not out["ok"] and "limit 1" in out["error"]


def test_workstream_cannot_start_or_steer(rt, tmp_path):
    tools = _tools(rt)
    _start(tools, tmp_path)
    child = "local-fake1"
    out = json.loads(tools.work_start({"title": "x", "instructions": "y", "cwd": str(tmp_path)}, session_id=child))
    assert not out["ok"] and "can't start" in out["error"]
    out = json.loads(tools.work_send({"ref": "W1", "text": "hi"}, session_id=child))
    assert not out["ok"]
    # but it may read its siblings
    out = json.loads(tools.work_list({}, session_id=child))
    assert out["ok"] and out["workstreams"][0]["ref"] == "W1"


def test_other_chat_cannot_touch(rt, tmp_path):
    tools = _tools(rt)
    _start(tools, tmp_path)
    out = json.loads(tools.work_send({"ref": "W1", "text": "hi"}, session_id="local-other"))
    assert not out["ok"] and "another chat" in out["error"]
    out = json.loads(tools.work_read({"ref": "W1"}, session_id="local-other"))
    assert not out["ok"]


def test_subagent_refused(rt, tmp_path):
    class Agent:
        _delegate_depth = 1

    out = json.loads(_tools(rt).work_start({"title": "x", "instructions": "y", "cwd": str(tmp_path)},
                                           session_id="local-coord", parent_agent=Agent()))
    assert not out["ok"] and "subagent" in out["error"]


def test_send_auto_starts_idle_and_steers_running(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    _start(tools, tmp_path)
    rt.store.update("W1", status="idle", expect_turn=0)
    out = json.loads(tools.work_send({"ref": "W1", "text": "also add a test"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "started" and "new turn" in out["meaning"]
    assert rt.store.get("W1").expect_turn == 1
    fake_gateway.sessions["local-fake1"]["running"] = True
    out = json.loads(tools.work_send({"ref": "W1", "text": "use pytest"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "steered" and "tool batch" in out["meaning"]
    correct = next(kw for name, kw in fake_gateway.calls if name == "correct")
    assert correct["how"] == "steer" and correct["generation"] == 1
    assert correct["text"].startswith("[from the coordinator chat]")
    assert fake_gateway.names().count("submit") == 2  # the brief and the first send; the steer is no submit


def test_stop_and_close(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    _start(tools, tmp_path)
    fake_gateway.sessions["local-fake1"]["running"] = True
    out = json.loads(tools.work_stop({"ref": "W1"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "stopped"
    assert ("interrupt", {"session_id": "local-fake1", "generation": 1}) in fake_gateway.calls
    fake_gateway.sessions["local-fake1"]["running"] = False
    out = json.loads(tools.work_close({"ref": "W1", "archive": True}, session_id="local-coord"))
    assert out["ok"] and "chat archived" in out["notes"]
    assert rt.store.get("W1").closed_at is not None
    assert json.loads(tools.work_list({}, session_id="local-coord"))["workstreams"] == []


def test_failed_start_discards_session(rt, fake_gateway, tmp_path):
    fake_gateway.fail_on.add("submit")
    out = _start(_tools(rt), tmp_path)
    assert not out["ok"]
    assert ("mutate", {"session_id": "local-fake1", "operation": "delete", "payload": None}) in fake_gateway.calls
    ws = rt.store.get("W1")
    assert ws.status == "failed" and ws.closed_at is not None


def test_end_to_end_update_flow(rt, fake_gateway, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    rt.test_settings["batch_seconds"] = 0
    _start(tools, tmp_path)
    hooks.post_llm_call(session_id="local-fake1", assistant_response="Fixed it in auth.py.\nSTATUS: done")
    hooks.on_session_end(session_id="local-fake1", completed=True, failed=False, interrupted=False)
    ws = rt.store.get("W1")
    assert ws.status == "idle" and ws.reported_status == "done" and ws.turns == 1 and ws.expect_turn == 0
    assert rt.deliver_due() == 1
    submit = [kw for name, kw in fake_gateway.calls if name == "submit"][-1]
    assert submit["session_id"] == "local-coord" and submit["hidden"] and submit["queued"]
    assert "Fixed it in auth.py." in submit["text"] and "@session:local-fake1" in submit["text"]
    assert rt.deliver_due() == 0  # delivered once


def test_user_turn_in_workstream_does_not_wake(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    rt.store.update("W1", expect_turn=0)
    hooks.on_session_end(session_id="local-fake1", completed=True, failed=False, interrupted=False)
    assert rt.store.due(now=10**12) == []


def test_failure_and_waiting_always_wake(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    rt.store.update("W1", expect_turn=0)
    hooks.on_human_input_request(session_id="local-fake1", kind="approval", prompt="rm -rf build")
    assert rt.store.get("W1").status == "waiting"
    hooks.on_human_input_resolved(session_id="local-fake1")
    assert rt.store.get("W1").status == "running"
    hooks.on_session_end(session_id="local-fake1", completed=False, failed=True, interrupted=False,
                         turn_exit_reason="provider_error")
    kinds = [i.kind for i in rt.store.due(now=10**12)]
    assert kinds == ["waiting", "failed"]


def test_digest_mode_never_wakes(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path, notify="digest")
    hooks.on_session_end(session_id="local-fake1", completed=True, failed=False, interrupted=False)
    assert rt.store.due(now=10**12) == []


def test_review_activity_after_the_turn_is_not_the_workstream_working(rt, fake_gateway, tmp_path):
    """Hermes's memory and skill review runs under the workstream's session id once its turn is over."""
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    hooks.post_tool_call(session_id="local-fake1", tool_name="terminal")
    hooks.on_session_end(session_id="local-fake1", completed=True, failed=False, interrupted=False)
    hooks.post_tool_call(session_id="local-fake1", tool_name="skill_manage")
    hooks.on_human_input_request(session_id="local-fake1", kind="approval", prompt="rm -rf build")
    hooks.on_human_input_resolved(session_id="local-fake1")
    ws = rt.store.get("W1")
    assert ws.status == "idle" and ws.waiting_on == "" and not ws.is_active and ws.turn_over
    assert ws.tool_calls == 1 and ws.last_tool == "terminal"
    assert [i.kind for i in rt.store.due(now=10**12)] == ["turn"]  # one update, no "is waiting"
    # A turn the coordinator starts is expected before its pre_llm_call fires: its prompts count again.
    assert json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))["ok"]
    hooks.on_human_input_request(session_id="local-fake1", kind="approval", prompt="rm -rf build")
    assert rt.store.get("W1").status == "waiting"
    assert [i.kind for i in rt.store.due(now=10**12)] == ["turn", "waiting"]


def test_exit_shape_ignored(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.on_session_end(session_id="local-fake1", reason="exit")
    assert rt.store.get("W1").status == "running"


def test_compaction_follows_both_sides(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.post_compaction(session_id="local-fake1b", old_session_id="local-fake1")
    hooks.post_compaction(session_id="local-coord2", old_session_id="local-coord")
    ws = rt.store.get("W1")
    assert ws.session_id == "local-fake1" and ws.coordinator_sid == "local-coord"  # the ids the gateway keeps
    assert rt.store.by_session("local-fake1b").ref == "W1"
    listed = json.loads(tools.work_list({}, session_id="local-coord2"))
    assert [w["ref"] for w in listed["workstreams"]] == ["W1"]


def test_pre_llm_call_digest_only_when_changed(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    assert hooks.pre_llm_call(session_id="local-coord") is None
    _start(tools, tmp_path)
    first = hooks.pre_llm_call(session_id="local-coord")
    assert first and "W1 'Fix login bug'" in first["context"]
    assert hooks.pre_llm_call(session_id="local-coord") is None
    rt.store.update("W1", status="idle")
    assert hooks.pre_llm_call(session_id="local-coord") is not None
    assert hooks.pre_llm_call(session_id="local-fake1") is None  # a workstream gets no digest


def test_worktree(rt, fake_gateway, tmp_path):
    import subprocess

    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    subprocess.run(["git", "-C", str(repo), "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q",
                    "--allow-empty", "-m", "init"], check=True)
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    fake_gateway.projects[str(repo.resolve())] = {"id": "p1", "slug": "repo", "name": "repo"}  # no Project note
    plain = json.loads(tools.work_start({"title": "No worktree", "instructions": "do it", "cwd": str(repo)},
                                        session_id="local-coord"))
    assert plain["ok"] and not any("--delete-branch" in n for n in plain["notes"])
    out = json.loads(tools.work_start({"title": "Add feature X", "instructions": "do it", "cwd": str(repo),
                                       "worktree": True}, session_id="local-coord"))
    assert out["ok"], out
    started = out["started"]
    assert started["branch"] == "ws/w2-add-feature-x"
    assert Path(started["cwd"]).is_dir() and started["cwd"].endswith(".worktrees/w2-add-feature-x")
    create = [kw for name, kw in fake_gateway.calls if name == "create_session"][-1]
    assert create["cwd"] == started["cwd"]
    exclude = (repo / ".git" / "info" / "exclude").read_text()
    assert ".worktrees/" in exclude
    # How to merge it, said once here and again when it reports done (while its worktree is on disk).
    [note] = out["notes"]
    assert "when W2's branch is to be merged, merge without --delete-branch and leave the worktree" in note
    assert "work_cleanup removes them later (cleanup_after_hours" in note
    rt.test_settings["batch_seconds"] = 0
    for report in ("Opened the PR.\nSTATUS: done", "Rebased.\nSTATUS: done"):
        rt.store.update("W2", expect_turn=1)
        hooks.post_llm_call(session_id="local-fake2", assistant_response=report)
        hooks.on_session_end(session_id="local-fake2", completed=True, failed=False, interrupted=False)
        if report.startswith("Rebased"):
            subprocess.run(["git", "-C", str(repo), "worktree", "remove", started["cwd"]], check=True)
        assert rt.deliver_due(now=10**12) == 1
    first, second = [kw["text"] for name, kw in fake_gateway.calls if name == "submit" and kw["hidden"]]
    assert "If the user has you merge the branch of W2, merge without --delete-branch" in first
    assert "--delete-branch" not in second  # its worktree is already gone: nothing left to protect


def test_tool_search_wrapper_is_unwrapped(rt, tmp_path):
    tools = _tools(rt)
    wrapped = {"name": "work_start", "arguments": json.dumps({"title": "T", "instructions": "I", "cwd": str(tmp_path)})}
    out = json.loads(tools.work_start(wrapped, session_id="local-coord"))
    assert out["ok"] and out["started"]["title"] == "T"


def _redirected(rt, fake_gateway, tmp_path) -> Hooks:
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    fake_gateway.sessions["local-fake1"]["running"] = True
    out = json.loads(tools.work_send({"ref": "W1", "text": "start over", "how": "redirect"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "redirected"
    return hooks


def test_an_interruption_soon_after_a_redirected_turn_ends_reaches_the_coordinator(rt, fake_gateway, tmp_path):
    """An accepted redirect goes on in the same turn, which ends once. A later turn stopped within
    seconds is a real interruption: the registry and the coordinator both hear it."""
    hooks = _redirected(rt, fake_gateway, tmp_path)
    hooks.post_llm_call(session_id="local-fake1", assistant_response="Started over.\nSTATUS: done")
    hooks.on_session_end(session_id="local-fake1", completed=True, failed=False, interrupted=False)
    assert rt.store.get("W1").status == "idle"
    hooks.pre_llm_call(session_id="local-fake1")  # the user types in the workstream's chat
    hooks.on_session_end(session_id="local-fake1", completed=False, failed=False, interrupted=True)
    assert rt.store.get("W1").status == "interrupted"
    assert [i.kind for i in rt.store.due(now=10**12)] == ["turn", "interrupted"]


def test_a_redirected_turn_stopped_by_the_user_is_an_interruption(rt, fake_gateway, tmp_path):
    hooks = _redirected(rt, fake_gateway, tmp_path)
    hooks.on_session_end(session_id="local-fake1", completed=False, failed=False, interrupted=True)
    ws = rt.store.get("W1")
    assert ws.status == "interrupted" and ws.expect_turn  # the report it owes is carried
    assert [i.kind for i in rt.store.due(now=10**12)] == ["interrupted"]


def test_steer_unsupported_falls_back_to_queue(rt, fake_gateway, tmp_path, monkeypatch):
    from hermes_workstreams.gateway_client import GatewayError

    tools = _tools(rt)
    _start(tools, tmp_path)
    fake_gateway.sessions["local-fake1"]["running"] = True
    conn_cls = type(fake_gateway.connection().__enter__())

    def refuse(self, *a, **k):
        raise GatewayError("session.steer: unsupported", code=4010)

    monkeypatch.setattr(conn_cls, "correct", refuse)
    out = json.loads(tools.work_send({"ref": "W1", "text": "x", "how": "steer"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "queued"
    assert any("refused the steer" in n and "queued instead" in n for n in out["notes"])


def _end(hooks, sid="local-fake1", **how):
    hooks.on_session_end(session_id=sid, **{"completed": False, "failed": False, "interrupted": False, **how})


def _kinds(rt) -> list[str]:
    return [i.kind for i in rt.store.due(now=10**12)]


def test_a_turn_the_user_resumes_after_an_interruption_still_reports_to_the_coordinator(rt, tmp_path):
    """The user stops a turn the coordinator asked for, in the workstream's chat, then has it go on there: the
    turn that finishes with STATUS: done still wakes the coordinator."""
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    rt.test_settings["batch_seconds"] = 0
    _start(tools, tmp_path)  # the coordinator asked for a turn
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, interrupted=True)  # the user stopped it in its chat
    ws = rt.store.get("W1")
    assert ws.status == "interrupted" and ws.expect_turn and _kinds(rt) == ["interrupted"]
    hooks.pre_llm_call(session_id="local-fake1")  # the user has it go on, in the workstream's own chat
    ws = rt.store.get("W1")
    assert ws.status == "running" and ws.in_turn  # not "interrupted" with a turn running
    assert json.loads(tools.work_list({}, session_id="local-coord"))["workstreams"][0]["status"] == "running"
    hooks.post_llm_call(session_id="local-fake1", assistant_response="All four done.\nSTATUS: done")
    _end(hooks, completed=True)
    ws = rt.store.get("W1")
    assert ws.status == "idle" and ws.reported_status == "done" and not ws.expect_turn
    assert _kinds(rt) == ["interrupted", "turn"]
    assert rt.deliver_due(now=10**12) == 1
    text = [kw["text"] for name, kw in rt.gateway.calls if name == "submit" and kw["hidden"]][-1]
    assert "## W1 'Fix login bug' finished a turn (STATUS: done)" in text
    assert "The user continued it in its own chat" in text and "All four done." in text
    # The report is paid: the user's next turn there is theirs again.
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, completed=True)
    assert rt.store.due(now=10**12) == []


def test_a_turn_of_the_users_own_wakes_nobody_when_no_report_is_owed(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, completed=True)  # the coordinator's turn, reported
    assert _kinds(rt) == ["turn"] and not rt.store.get("W1").expect_turn
    hooks.pre_llm_call(session_id="local-fake1")  # the user chats with it
    assert rt.store.get("W1").status == "running"
    _end(hooks, completed=True)
    assert _kinds(rt) == ["turn"] and rt.store.get("W1").status == "idle"
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, interrupted=True)  # the user stops their own turn: said, but no report becomes owed
    assert _kinds(rt) == ["turn", "interrupted"] and not rt.store.get("W1").expect_turn
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, completed=True)
    assert _kinds(rt) == ["turn", "interrupted"]


def test_a_failed_turn_and_a_wait_leave_the_report_owed(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    hooks.on_human_input_request(session_id="local-fake1", kind="approval", prompt="rm -rf build")
    hooks.on_human_input_resolved(session_id="local-fake1")
    _end(hooks, failed=True, turn_exit_reason="provider_error")
    assert rt.store.get("W1").expect_turn and _kinds(rt) == ["waiting", "failed"]
    hooks.pre_llm_call(session_id="local-fake1")  # the user retries in its chat
    assert rt.store.get("W1").status == "running" and rt.store.get("W1").error == ""
    _end(hooks, completed=True)
    [waiting, failed, turn] = rt.store.due(now=10**12)
    assert turn.kind == "turn" and "continued it in its own chat" in turn.note


def _pause(hooks, waits_on="Waiting on the Comment Sicko delegate."):
    hooks.pre_llm_call(session_id="local-fake1")
    hooks.post_llm_call(session_id="local-fake1",
                        assistant_response=f"Pushed the branch.\n{waits_on}\nSTATUS: in-progress")
    _end(hooks, completed=True)


def test_a_pause_to_wait_on_its_own_subagent_is_not_the_report(rt, tmp_path):
    """A workstream that ended a turn to wait on its own delegate handed the coordinator that pause as
    its report, and the turn that finished the work afterwards woke nobody."""
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    rt.test_settings["batch_seconds"] = 0
    _start(tools, tmp_path)
    _pause(hooks)
    assert rt.store.get("W1").expect_turn and _kinds(rt) == []
    assert rt.deliver_due(now=10**12) == 0
    hooks.pre_llm_call(session_id="local-fake1")  # the delegate's result starts its next turn
    hooks.post_llm_call(session_id="local-fake1", assistant_response="Opened the PR.\nSTATUS: done")
    _end(hooks, completed=True)
    assert not rt.store.get("W1").expect_turn and _kinds(rt) == ["turn"]
    assert rt.deliver_due(now=10**12) == 1
    [text] = [kw["text"] for name, kw in rt.gateway.calls if name == "submit" and kw["hidden"]]
    assert "finished a turn (STATUS: done)" in text and "Opened the PR." in text
    assert "Comment Sicko" not in text


def test_a_paused_workstream_tells_its_coordinator_what_it_waits_on(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    _pause(hooks)
    [listed] = json.loads(tools.work_list({}, session_id="local-coord"))["workstreams"]
    assert "paused" in listed["status"] and "Waiting on the Comment Sicko delegate." in listed["status"]
    digest = hooks.pre_llm_call(session_id="local-coord")["context"]
    assert "paused" in digest and "Waiting on the Comment Sicko delegate." in digest


def test_a_paused_workstream_resumes_and_reports_with_the_running_limit_full(rt, tmp_path):
    """Its own subagent's result starts the paused workstream's next turn: Hermes starts it, not work_send, and
    only work_start and work_send check max_running."""
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    rt.test_settings["batch_seconds"] = 0
    _start(tools, tmp_path)
    _pause(hooks)
    assert all(_start(tools, tmp_path, title=t)["ok"] for t in ("A", "B", "C"))
    assert "limit 3" in _start(tools, tmp_path, title="D")["error"]
    hooks.pre_llm_call(session_id="local-fake1")
    assert rt.store.get("W1").status == "running"
    hooks.post_llm_call(session_id="local-fake1", assistant_response="Opened the PR.\nSTATUS: done")
    _end(hooks, completed=True)
    assert _kinds(rt) == ["turn"] and rt.deliver_due(now=10**12) == 1


def test_a_turn_the_coordinator_restarts_after_an_interruption_is_its_own(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, interrupted=True)
    assert json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))["ok"]
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, completed=True)
    turn = rt.store.due(now=10**12)[-1]
    assert turn.kind == "turn" and turn.note == ""


def test_work_stop_keeps_the_report_owed(rt, fake_gateway, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    fake_gateway.sessions["local-fake1"]["running"] = True
    assert json.loads(tools.work_stop({"ref": "W1"}, session_id="local-coord"))["outcome"] == "stopped"
    _end(hooks, interrupted=True)
    fake_gateway.sessions["local-fake1"]["running"] = False
    assert rt.store.get("W1").expect_turn and _kinds(rt) == ["interrupted"]
    hooks.pre_llm_call(session_id="local-fake1")  # the user picks it up in its chat
    _end(hooks, completed=True)
    assert _kinds(rt) == ["interrupted", "turn"] and "continued it" in rt.store.due(now=10**12)[-1].note


def test_a_closed_workstream_the_user_resumes_stays_closed_and_silent(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, interrupted=True)
    before = _kinds(rt)
    assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    hooks.pre_llm_call(session_id="local-fake1")
    ws = rt.store.get("W1")
    assert ws.status == "interrupted" and ws.closed_at is not None and ws.in_turn
    _end(hooks, completed=True)
    assert _kinds(rt) == before and rt.store.get("W1").closed_at is not None


def _teardown(hooks, sid="local-fake1"):
    """What Hermes sends when it tears a session down (tui_gateway/session_lifecycle.py): with or without a
    turn running, and without the canonical turn fields."""
    hooks.on_session_end(completed=False, interrupted=True, session_id=sid, model="some-model", platform="tui")


def _row(rt, ref="W1"):
    ws = rt.store.get(ref)
    return (ws.status, ws.reported_status, ws.expect_turn, ws.turns, ws.closed_at, ws.turn_started_at,
            ws.turn_ended_at, ws.last_activity_at, ws.tool_calls, ws.updated_at)


def test_a_session_torn_down_with_no_turn_running_is_not_an_interruption(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    hooks.post_llm_call(session_id="local-fake1", assistant_response="Done.\nSTATUS: done")
    _end(hooks, completed=True)
    before, notices = _row(rt), _kinds(rt)
    assert before[:2] == ("idle", "done") and notices == ["turn"]
    _teardown(hooks)  # idle, reported done: Hermes ends its session
    assert _row(rt) == before and _kinds(rt) == notices  # no state, clock or notice changed
    assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    before = _row(rt)
    _teardown(hooks)  # and once more, closed
    assert _row(rt) == before and _kinds(rt) == notices


def test_a_teardown_leaves_an_owed_report_owed(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    _end(hooks, interrupted=True)  # a real interruption: said, and the report stays owed
    before, notices = _row(rt), _kinds(rt)
    assert before[0] == "interrupted" and before[2] and notices == ["interrupted"]
    _teardown(hooks)
    assert _row(rt) == before and _kinds(rt) == notices  # not a second "was interrupted"


def test_a_session_torn_down_mid_turn_is_still_an_interruption(rt, tmp_path):
    tools, hooks = _tools(rt), Hooks(lambda: rt)
    _start(tools, tmp_path)
    hooks.pre_llm_call(session_id="local-fake1")
    hooks.post_tool_call(session_id="local-fake1", tool_name="terminal")
    _teardown(hooks)  # same call, with a turn running
    ws = rt.store.get("W1")
    assert ws.status == "interrupted" and ws.turn_over and _kinds(rt) == ["interrupted"]
    # A turn the coordinator asked for but whose start no hook saw yet is expected: its end counts too.
    assert json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))["ok"]
    _teardown(hooks)
    assert rt.store.get("W1").status == "interrupted" and _kinds(rt) == ["interrupted", "interrupted"]
