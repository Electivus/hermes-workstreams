"""A review that names its author: it starts once the author is idle, and the author takes no new work from
work_send while the review runs."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_workstreams.hooks import Hooks
from hermes_workstreams.tools import Tools

COORD = "local-coord"


def _tools(rt) -> Tools:
    return Tools(lambda: rt, lambda: "")


def _start(tools: Tools, title: str, tmp_path: Path, **extra) -> dict:
    return json.loads(tools.work_start({"title": title, "instructions": "Do it.", "cwd": str(tmp_path), **extra},
                                       session_id=COORD))


def _send(tools: Tools, ref: str, text: str = "consent: go ahead", **extra) -> dict:
    return json.loads(tools.work_send({"ref": ref, "text": text, **extra}, session_id=COORD))


def _author_and_review(rt, tmp_path: Path, *, author_status: str = "idle") -> Tools:
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]
    rt.store.update("W1", status=author_status, reported_status="done")
    out = _start(tools, "Review", tmp_path, reviews="W1")
    assert out["ok"], out
    return tools


def _submits(fake_gateway) -> list[dict]:
    return [kw for name, kw in fake_gateway.calls if name == "submit"]


def test_a_review_is_refused_while_its_author_is_in_a_turn(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]  # W1 is running its first turn
    created = fake_gateway.names().count("create_session")
    out = _start(tools, "Review", tmp_path, reviews="W1")
    assert not out["ok"] and "W1 is still working" in out["error"] and "finished everything" in out["error"]
    assert [w.ref for w in rt.store.for_coordinator(COORD)] == ["W1"]  # nothing was written
    assert fake_gateway.names().count("create_session") == created


def test_a_review_is_refused_while_its_author_waits_for_the_user(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]
    rt.store.update("W1", status="waiting", waiting_on="approval")
    out = _start(tools, "Review", tmp_path, reviews="W1")
    assert not out["ok"] and "W1 is still working" in out["error"]


def test_a_review_starts_when_its_author_is_idle_and_records_whom_it_reviews(rt, fake_gateway, tmp_path):
    tools = _author_and_review(rt, tmp_path)
    assert rt.store.get("W2").reviews == "W1"
    listed = json.loads(tools.work_list({}, session_id=COORD))["workstreams"]
    assert {w["ref"]: w.get("reviews") for w in listed} == {"W2": "W1", "W1": None}


def test_a_review_that_names_no_workstream_of_this_chat_is_refused(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]
    rt.store.update("W1", status="idle", reported_status="done")
    for asked in ("W99", 7):
        out = _start(tools, "Review", tmp_path, reviews=asked)
        assert not out["ok"] and out["error"].startswith(("no workstream", "reviews must be")), out
        assert "W2" not in {w.ref for w in rt.store.for_coordinator(COORD)}
    out = _start(tools, "Review", tmp_path, reviews=" w1 ")  # the ref is read as work_send reads it
    assert out["ok"] and rt.store.get("W2").reviews == "W1"
    other = _tools(rt)
    mine = json.loads(other.work_start({"title": "Else", "instructions": "x", "cwd": str(tmp_path)},
                                       session_id="local-other"))
    assert mine["ok"]
    out = _start(tools, "Review again", tmp_path, reviews=mine["started"]["ref"])
    assert not out["ok"] and "belongs to another chat" in out["error"]


def test_work_send_refuses_the_author_while_its_review_runs(rt, fake_gateway, tmp_path):
    tools = _author_and_review(rt, tmp_path)
    sent = len(_submits(fake_gateway))
    out = _send(tools, "W1")
    assert not out["ok"] and out["held_by"] == ["W2"]
    assert "W2 reviews its PR" in out["error"] and "new workstream" in out["error"] and "verdict" in out["error"]
    assert len(_submits(fake_gateway)) == sent and "correct" not in fake_gateway.names()
    assert rt.store.get("W1").status == "idle"
    listed = {w["ref"]: w for w in json.loads(tools.work_list({}, session_id=COORD))["workstreams"]}
    assert listed["W1"]["parked_by_review"] == ["W2"] and "parked_by_review" not in listed["W2"]


def test_work_send_reaches_the_author_again_once_the_review_ends_its_turn(rt, fake_gateway, tmp_path):
    tools = _author_and_review(rt, tmp_path)
    assert not _send(tools, "W1")["ok"]
    rt.store.update("W2", status="idle", reported_status="done")
    out = _send(tools, "W1")
    assert out["ok"] and out["outcome"] == "started"


def test_work_send_reaches_the_author_again_once_the_review_is_closed(rt, fake_gateway, tmp_path):
    tools = _author_and_review(rt, tmp_path)
    assert not _send(tools, "W1")["ok"]
    assert json.loads(tools.work_close({"ref": "W2"}, session_id=COORD))["ok"]
    assert _send(tools, "W1")["ok"]


def test_the_review_takes_work_and_a_waiting_author_still_hears_the_answer(rt, fake_gateway, tmp_path):
    tools = _author_and_review(rt, tmp_path)
    assert _send(tools, "W2")["ok"]
    rt.store.update("W1", status="waiting", waiting_on="approval")
    assert _send(tools, "W1", "yes, approved")["ok"]


def test_without_reviews_nothing_changes(rt, fake_gateway, tmp_path):
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]
    out = _start(tools, "Second", tmp_path)  # the author is still in its turn, and that is fine without the option
    assert out["ok"] and rt.store.get("W2").reviews == ""
    assert _send(tools, "W1")["ok"] and _send(tools, "W2")["ok"]
    listed = json.loads(tools.work_list({}, session_id=COORD))["workstreams"]
    assert all("reviews" not in w and "parked_by_review" not in w for w in listed)
    assert _start(tools, "Third", tmp_path, reviews="")["ok"] and rt.store.get("W3").reviews == ""


def _end_turn(rt, ref: str, report: str, *, user_message: str = "go") -> None:
    """A turn of ``ref`` ends through the real hooks, as Hermes runs them."""
    hooks, sid = Hooks(lambda: rt), rt.store.get(ref).session_id
    hooks.pre_llm_call(session_id=sid, user_message=user_message)
    hooks.post_llm_call(session_id=sid, user_message=user_message, assistant_response=report)
    hooks.on_session_end(session_id=sid, completed=True, failed=False, interrupted=False)


def _begin_turn(rt, ref: str) -> None:
    Hooks(lambda: rt).pre_llm_call(session_id=rt.store.get(ref).session_id, user_message="go")


def _author(rt, tmp_path: Path, report: str) -> Tools:
    tools = _tools(rt)
    assert _start(tools, "Author", tmp_path)["ok"]
    _end_turn(rt, "W1", report)
    return tools


def test_a_review_waits_for_an_author_that_asked_a_question(rt, fake_gateway, tmp_path):
    tools = _author(rt, tmp_path, "Which one?\nSTATUS: needs-input")
    assert rt.store.get("W1").status == "idle"
    out = _start(tools, "Review", tmp_path, reviews="W1")
    assert not out["ok"] and "needs-input" in out["error"] and "work_send" in out["error"], out
    assert [w.ref for w in rt.store.for_coordinator(COORD)] == ["W1"]


def test_a_review_waits_for_an_author_paused_on_its_own_work(rt, fake_gateway, tmp_path):
    tools = _author(rt, tmp_path, "Waiting on the subagent.\nSTATUS: in-progress")
    out = _start(tools, "Review", tmp_path, reviews="W1")
    assert not out["ok"] and "in-progress" in out["error"] and "own work" in out["error"], out
    assert [w.ref for w in rt.store.for_coordinator(COORD)] == ["W1"]


def test_a_review_starts_once_the_author_reports_done_and_the_answer_reached_it(rt, fake_gateway, tmp_path):
    tools = _author(rt, tmp_path, "Which one?\nSTATUS: needs-input")
    assert not _start(tools, "Review", tmp_path, reviews="W1")["ok"]
    assert _send(tools, "W1", "the second one")["ok"]
    assert not _start(tools, "Review", tmp_path, reviews="W1")["ok"]  # its answer's turn is running
    _end_turn(rt, "W1", "Done.\nSTATUS: done")
    assert _start(tools, "Review", tmp_path, reviews="W1")["ok"]


def test_a_review_starts_after_an_author_whose_turn_failed(rt, fake_gateway, tmp_path):
    tools = _author(rt, tmp_path, "Done.\nSTATUS: done")
    Hooks(lambda: rt).pre_llm_call(session_id=rt.store.get("W1").session_id, user_message="again")
    Hooks(lambda: rt).on_session_end(session_id=rt.store.get("W1").session_id, completed=False, failed=True,
                                     interrupted=False)
    assert rt.store.get("W1").status == "failed"
    assert _start(tools, "Review", tmp_path, reviews="W1")["ok"]


def _held(rt, tools) -> bool:
    return not _send(tools, "W1")["ok"]


def _review_after_done_author(rt, tmp_path: Path) -> Tools:
    tools = _author(rt, tmp_path, "Done.\nSTATUS: done")
    assert _start(tools, "Review", tmp_path, reviews="W1")["ok"]
    return tools


def test_a_review_that_ends_a_turn_asking_or_pausing_keeps_holding_its_author(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    for report in ("Which PR?\nSTATUS: needs-input", "Waiting.\nSTATUS: in-progress", "No status line."):
        _end_turn(rt, "W2", report)
        assert rt.store.get("W2").status == "idle"
        assert _held(rt, tools), report
        listed = {w["ref"]: w for w in json.loads(tools.work_list({}, session_id=COORD))["workstreams"]}
        assert listed["W1"]["parked_by_review"] == ["W2"]


def test_a_review_that_delivers_its_verdict_lets_the_author_go(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    _end_turn(rt, "W2", "Which PR?\nSTATUS: needs-input")
    assert _held(rt, tools)
    assert _send(tools, "W2", "the first one")["ok"]
    assert _held(rt, tools)
    _end_turn(rt, "W2", "FAIL: one finding.\nSTATUS: done")
    listed = {w["ref"]: w for w in json.loads(tools.work_list({}, session_id=COORD))["workstreams"]}
    assert "parked_by_review" not in listed["W1"]
    assert _send(tools, "W1")["ok"]


def test_a_review_whose_turn_failed_lets_the_author_go(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    sid = rt.store.get("W2").session_id
    Hooks(lambda: rt).on_session_end(session_id=sid, completed=False, failed=True, interrupted=False)
    assert rt.store.get("W2").status == "failed"
    assert _send(tools, "W1")["ok"]


def test_work_send_does_not_reopen_a_review_while_its_author_works_again(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    _end_turn(rt, "W2", "FAIL.\nSTATUS: done")
    assert _send(tools, "W1", "fix it")["ok"]
    sent = len(_submits(fake_gateway))
    out = _send(tools, "W2", "look again")
    assert not out["ok"] and out["author"] == "W1" and "can't start a turn" in out["error"], out
    assert len(_submits(fake_gateway)) == sent
    _end_turn(rt, "W1", "Fixed.\nSTATUS: done")
    assert _send(tools, "W2", "look again")["ok"]


def test_work_send_does_not_reopen_a_closed_review_while_its_author_works_again(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    _end_turn(rt, "W2", "FAIL.\nSTATUS: done")
    assert json.loads(tools.work_close({"ref": "W2"}, session_id=COORD))["ok"]
    assert _send(tools, "W1", "fix it")["ok"]
    assert not _send(tools, "W2", "look again")["ok"]
    assert rt.store.get("W2").closed_at is not None


def test_work_send_steers_a_running_review_and_answers_a_waiting_one(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    assert _send(tools, "W2", "also check the docs")["ok"]  # running: steered, whatever the author does
    rt.store.update("W2", status="waiting", waiting_on="approval")
    rt.store.update("W1", status="running")
    assert _send(tools, "W2", "yes, approved")["ok"]


@pytest.mark.parametrize("state", ["waiting", "running", "needs-input"])
def test_work_stop_lets_go_of_a_review_that_waits_or_is_lost(rt, fake_gateway, tmp_path, state):
    tools = _review_after_done_author(rt, tmp_path)
    if state == "needs-input":
        _end_turn(rt, "W2", "Which PR?\nSTATUS: needs-input")
    elif state == "waiting":
        rt.store.update("W2", status="waiting", waiting_on="approval")
    fake_gateway.sessions[rt.store.get("W2").session_id] = {"running": False}  # a lost turn: nothing runs
    out = _send(tools, "W1")
    assert not out["ok"] and "work_stop W2" in out["error"] and "work_close W2" in out["error"], out
    stopped = json.loads(tools.work_stop({"ref": "W2"}, session_id=COORD))
    assert stopped["ok"] and stopped["released"] == "W1", stopped
    assert rt.store.get("W2").status == "interrupted"
    assert _send(tools, "W1")["ok"]


def test_work_close_lets_go_of_a_review_that_waits(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    rt.store.update("W2", status="waiting", waiting_on="approval")
    assert _held(rt, tools)
    assert json.loads(tools.work_close({"ref": "W2"}, session_id=COORD))["ok"]
    assert _send(tools, "W1")["ok"]


def _interrupt_turn(rt, ref: str) -> None:
    """What the hook records when the user interrupts a turn in the workstream's own chat."""
    hooks = Hooks(lambda: rt)
    sid = rt.store.get(ref).session_id
    hooks.pre_llm_call(session_id=sid, user_message="review request")
    hooks.on_session_end(session_id=sid, completed=False, failed=False, interrupted=True)


def test_a_review_interrupted_in_its_own_chat_keeps_holding_its_author(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    _interrupt_turn(rt, "W2")
    assert rt.store.get("W2").status == "interrupted"
    before = len(fake_gateway.calls)
    out = _send(tools, "W1")
    assert not out["ok"] and out["held_by"] == ["W2"], out
    assert "work_stop W2" in out["error"] and "work_close W2" in out["error"], out
    assert not any(name == "submit" for name, _ in fake_gateway.calls[before:])
    listed = {w["ref"]: w for w in json.loads(tools.work_list({}, session_id=COORD))["workstreams"]}
    assert listed["W1"]["parked_by_review"] == ["W2"], listed


def test_work_stop_after_an_interruption_lets_go_of_the_author(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    _interrupt_turn(rt, "W2")
    fake_gateway.sessions[rt.store.get("W2").session_id] = {"running": False}
    stopped = json.loads(tools.work_stop({"ref": "W2"}, session_id=COORD))
    assert stopped["ok"] and stopped["released"] == "W1", stopped
    assert _send(tools, "W1")["ok"]


def test_a_review_that_takes_a_new_turn_after_work_stop_holds_again(rt, fake_gateway, tmp_path):
    tools = _review_after_done_author(rt, tmp_path)
    fake_gateway.sessions[rt.store.get("W2").session_id] = {"running": False}
    assert json.loads(tools.work_stop({"ref": "W2"}, session_id=COORD))["released"] == "W1"
    rt.store.update("W1", status="idle")
    _begin_turn(rt, "W2")
    assert _held(rt, tools)
    _interrupt_turn(rt, "W2")
    assert _held(rt, tools)
