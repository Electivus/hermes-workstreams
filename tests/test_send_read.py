"""work_send's delivery modes and outcomes, and work_read's transcript."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.tools import OUTCOMES, Tools


def _tools(rt) -> Tools:
    return Tools(lambda: rt, lambda: "")


def _running_w1(rt, fake_gateway, tmp_path: Path) -> Tools:
    tools = _tools(rt)
    out = json.loads(tools.work_start({"title": "Fix", "instructions": "Fix it.", "cwd": str(tmp_path)},
                                      session_id="local-coord"))
    assert out["ok"], out
    fake_gateway.sessions["local-fake1"]["running"] = True
    return tools


def _send(tools: Tools, **args) -> dict:
    return json.loads(tools.work_send({"ref": "W1", "text": "consent: go ahead", **args}, session_id="local-coord"))


def _submits(fake_gateway) -> list[dict]:
    return [kw for name, kw in fake_gateway.calls if name == "submit"]


def test_queue_is_explicit_and_says_it_waits_for_a_long_turn(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    rt.store.note_turn_start("local-fake1", now=time.time() - 65 * 60)
    for _ in range(3):
        rt.store.note_tool("local-fake1", "terminal")
    out = _send(tools, how="queue")
    assert out["ok"] and out["outcome"] == "queued" and "when its current turn ends" in out["meaning"]
    assert any("has run for 1 h 5 min, 3 tool calls" in n and "how='steer'" in n for n in out["notes"])
    assert "correct" not in fake_gateway.names() and _submits(fake_gateway)[-1]["queued"] is True


def test_queue_short_turn_has_no_long_note(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    rt.store.note_turn_start("local-fake1")
    out = _send(tools, how="queue")
    assert out["outcome"] == "queued" and out["notes"] == []


def test_redirect_outcome(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    out = _send(tools, how="redirect")
    assert out["outcome"] == "redirected" and out["meaning"] == OUTCOMES["redirected"]


def test_steer_into_a_turn_waiting_for_approval_says_when_it_lands(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    rt.store.update("W1", status="waiting", waiting_on="approval")
    out = _send(tools)
    assert out["outcome"] == "steered" and any("waiting for the user's approval" in n for n in out["notes"])


def test_steer_or_redirect_on_idle_starts_a_turn_and_says_so(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.sessions["local-fake1"]["running"] = False
    out = _send(tools, how="redirect")
    assert out["outcome"] == "started" and any("no turn to redirect" in n for n in out["notes"])
    assert "correct" not in fake_gateway.names()


def test_rejected_without_delivery_falls_back_to_queue(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.correct_ack = {"status": "rejected", "text": "x", "execution_generation": 1,
                                "authority_epoch": 1, "delivered": False}
    out = _send(tools)
    assert out["outcome"] == "queued"
    assert any("no live agent took the steer" in n and "queued instead" in n for n in out["notes"])
    assert _submits(fake_gateway)[-1]["text"].endswith("consent: go ahead")


def test_rejected_that_may_have_been_delivered_is_not_resent(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.correct_ack = {"status": "rejected", "text": "x", "execution_generation": 1, "authority_epoch": 1}
    before = len(_submits(fake_gateway))
    out = _send(tools)
    assert out["outcome"] == "rejected" and any("not sent again" in n for n in out["notes"])
    assert len(_submits(fake_gateway)) == before


def test_redirect_rejected_without_delivery_falls_back_to_queue(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.correct_ack = {"status": "rejected", "text": "x", "execution_generation": 1,
                                "authority_epoch": 1, "delivered": False}
    out = _send(tools, how="redirect")
    assert out["outcome"] == "queued" and _submits(fake_gateway)[-1]["queued"] is True


@pytest.mark.parametrize("reason", ["stale_generation", "unsupported_control", "execution_not_ready"])
def test_canonical_refusals_fall_back_to_queue(rt, fake_gateway, tmp_path, reason):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.errors["correct"] = GatewayError(f"session.steer: {reason}", code=4001, data={"reason": reason})
    out = _send(tools)
    assert out["outcome"] == "queued" and any(f"({reason})" in n for n in out["notes"])


def test_other_refusals_are_errors(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.errors["correct"] = GatewayError("session.steer: permission_denied", code=4001,
                                                  data={"reason": "permission_denied"})
    before = len(_submits(fake_gateway))
    out = _send(tools, how="redirect")
    assert not out["ok"] and "permission_denied" in out["error"]
    assert len(_submits(fake_gateway)) == before


def test_bad_how_refused(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    out = _send(tools, how="later")
    assert not out["ok"] and "auto, steer, queue or redirect" in out["error"]


# Rows as gateway/session_stored_reads.py projects them (tui_gateway/session_history._history_to_messages):
# tool rows carry name/context/args (content only for edit tools), never text.
ROWS = [
    {"row_kind": "message", "role": "user", "text": "[from the coordinator chat]\ngo", "row_id": 1},
    {"row_kind": "message", "role": "assistant", "text": "", "reasoning": "Run the tests first.", "row_id": 2},
    {"row_kind": "message", "role": "tool", "name": "terminal", "context": "pytest -q tests/test_x.py",
     "args": {"command": "pytest -q tests/test_x.py"}, "tool_call_id": "c1"},
    {"row_kind": "message", "role": "tool", "name": "patch", "context": "workstreams/tools.py",
     "args": {"path": "workstreams/tools.py"}, "content": "{\"success\": true, \"diff\": \"-a\\n+b\"}",
     "tool_call_id": "c2"},
    {"row_kind": "message", "role": "tool", "name": "tool_call", "args": {"name": "x"},
     "labels": [{"kind": "connector", "app": "GitHub", "action": "comment", "emoji": "", "text": "GitHub: comment",
                 "name": "github__comment"}], "tool_call_id": "c3"},
    {"row_kind": "message", "role": "tool", "name": "read_file", "args": {"path": "a.py", "offset": 1},
     "tool_call_id": "c4"},
    {"row_kind": "message", "role": "assistant", "text": "", "row_id": 3},
    {"row_kind": "message", "role": "assistant", "text": "   ", "tool_calls": [
        {"id": "c5", "function": {"name": "search_files", "arguments": "{\"pattern\": \"TODO\"}"}}]},
    {"row_kind": "compaction", "role": "system", "text": "summary", "compacted_messages": 40},
    {"row_kind": "message", "role": "assistant", "text": "Patched it.\nSTATUS: done", "row_id": 4},
]


def test_transcript_shows_tool_calls_and_skips_empty_rows(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.transcript_rows = ROWS
    out = json.loads(tools.work_read({"ref": "W1", "transcript": True}, session_id="local-coord"))["workstream"]
    assert out["running"] is True  # from session.resume; session.transcript has no `running` here
    rows = out["last_messages"]
    assert rows[0] == {"role": "user", "text": "[from the coordinator chat]\ngo"}
    assert rows[1] == {"role": "assistant", "reasoning": "Run the tests first."}
    assert rows[2] == {"role": "tool", "tool": "terminal", "call": "pytest -q tests/test_x.py"}
    assert rows[3]["tool"] == "patch" and "diff" in rows[3]["result"]
    assert rows[4] == {"role": "tool", "tool": "tool_call", "call": "GitHub: comment"}
    assert rows[5] == {"role": "tool", "tool": "read_file", "call": "path=a.py, offset=1"}
    assert rows[6] == {"role": "assistant", "tool_calls": [{"tool": "search_files", "call": "pattern=TODO"}]}
    assert rows[7] == {"role": "system", "text": "(context compacted: 40 messages summarized)"}
    assert rows[8]["text"].startswith("Patched it.")
    assert len(rows) == 9  # the empty assistant row is gone
    assert all(r.get("text") or r.get("tool") or r.get("reasoning") or r.get("tool_calls") for r in rows)
    transcript = next(kw for name, kw in fake_gateway.calls if name == "transcript")
    assert transcript["order"] == "latest"


def test_transcript_running_unknown_when_resume_fails(rt, fake_gateway, tmp_path):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    fake_gateway.errors["resume"] = GatewayError("session.resume: not_found", code=4001)
    out = json.loads(tools.work_read({"ref": "W1", "transcript": True}, session_id="local-coord"))["workstream"]
    assert out["running"] is None and "not_found" in out["running_error"] and out["last_messages"]


@pytest.mark.parametrize("tool", ["work_read", "work_stop", "work_send"])
def test_an_idle_gateway_settles_a_turn_no_hook_saw_end(rt, fake_gateway, tmp_path, tool):
    tools = _running_w1(rt, fake_gateway, tmp_path)
    rt.store.note_turn_start("local-fake1", now=time.time() - 3 * 3600)
    fake_gateway.sessions["local-fake1"]["running"] = False  # it ended while no hook was listening
    args = {"ref": "W1", "transcript": True, "text": "next"}
    json.loads(getattr(tools, tool)(args, session_id="local-coord"))
    ws = rt.store.get("W1")
    assert ws.turn_ended_at and (not ws.in_turn or tool == "work_send")
    if tool == "work_read":
        out = json.loads(tools.work_read({"ref": "W1"}, session_id="local-coord"))["workstream"]
        assert out["progress"].startswith("last turn 3 h")


def test_settling_never_ends_a_turn_that_started_after_the_question(rt, fake_gateway, tmp_path):
    from hermes_workstreams.tools import _settle_idle

    _running_w1(rt, fake_gateway, tmp_path)
    asked = time.time() - 5
    rt.store.note_turn_start("local-fake1", now=asked + 1)  # a new turn began right after resume answered
    ws = _settle_idle(rt, rt.store.get("W1"), asked)
    assert ws.in_turn
