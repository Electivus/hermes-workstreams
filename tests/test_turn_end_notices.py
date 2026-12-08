"""What the coordinator hears today when a workstream's turn ends, after a send of the plugin: the notices queued
for it, the report still owed (`expect_turn`) and the registry's state, for every turn end the hooks treat on their
own. They pin the current behaviour for whoever ties a notice to the send that owes it; the cases (a), (b) and (c),
where it is wrong today, are strict xfails."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from conftest import FakeConn

from hermes_workstreams import texts
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.store import REPORT_CARRIED, REPORT_OWED
from hermes_workstreams.tools import Tools

SID = "local-fake1"
NOW = 10**12


@pytest.fixture()
def ws(rt, fake_gateway, tmp_path: Path):
    """W1 started; its brief is queued in the gateway."""
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = Tools(lambda: rt, lambda: ""), Hooks(lambda: rt)
    out = json.loads(tools.work_start({"title": "Fix", "instructions": "Fix it.", "cwd": str(tmp_path)},
                                      session_id="local-coord"))
    assert out["ok"], out
    return _W(rt, fake_gateway, tools, hooks)


class _W:
    def __init__(self, rt, gw, tools, hooks) -> None:
        self.rt, self.gw, self.tools, self.hooks = rt, gw, tools, hooks

    def start(self) -> None:
        self.gw.sessions[SID]["running"] = True
        self.hooks.pre_llm_call(session_id=SID)

    def end(self, report: str = "", *, stopped: bool = False) -> None:
        if report:
            self.hooks.post_llm_call(session_id=SID, assistant_response=report)
        self.hooks.on_session_end(session_id=SID, completed=not stopped, failed=False, interrupted=stopped)
        self.gw.sessions[SID]["running"] = False

    def send(self, how: str = "auto", text: str = "go on") -> dict:
        out = json.loads(self.tools.work_send({"ref": "W1", "text": text, "how": how}, session_id="local-coord"))
        assert out["ok"], out
        return out

    def notices(self) -> list[tuple[str, str]]:
        return [(i.kind, i.report.text if i.report else i.note) for i in self.rt.store.due(now=NOW)]

    def state(self) -> tuple[str, int]:
        w = self.rt.store.get("W1")
        return w.status, w.expect_turn

    def brief_done(self) -> None:
        """The brief's turn ran: its report is out and delivered, nothing is owed."""
        self.start()
        self.end("Brief done.\nSTATUS: done")
        assert self.notices() == [("turn", "Brief done.\nSTATUS: done")]
        self.rt.store.mark_delivered([i.id for i in self.rt.store.due(now=NOW)])


def _before_ack(monkeypatch, method: str, act) -> None:
    """Run ``act`` after the gateway handled ``method`` and before work_send reads its answer."""
    original = getattr(FakeConn, method)

    def wrapped(self, *a, **k):
        ack = original(self, *a, **k)
        act()
        return ack

    monkeypatch.setattr(FakeConn, method, wrapped)


# -- each turn end with its own treatment in the hooks -------------------------------------------------------------


def test_a_pause_and_the_turn_its_returned_work_opens(ws):
    ws.start()
    ws.end("Waiting on my subagent.\nSTATUS: in-progress")
    assert ws.notices() == [] and ws.state() == ("idle", REPORT_OWED)  # a pause wakes nobody and keeps the report owed
    ws.start()  # Hermes opens the turn when the subagent's result comes back
    ws.end("Subagent done; fixed.\nSTATUS: done")
    assert ws.notices() == [("turn", "Subagent done; fixed.\nSTATUS: done")]
    assert ws.state() == ("idle", 0)


@pytest.mark.parametrize("report", ["Need the API key.\nSTATUS: needs-input", "Can't reach it.\nSTATUS: blocked",
                                    "Did it."])
def test_a_reported_status_or_none(ws, report):
    ws.start()
    ws.end(report)
    assert ws.notices() == [("turn", report)]
    assert ws.state() == ("idle", 0)


def test_a_wait_for_approval_then_the_end(ws):
    ws.start()
    ws.hooks.on_human_input_request(session_id=SID, kind="approval", prompt="rm -rf build")
    assert ws.state() == ("waiting", REPORT_OWED)
    ws.hooks.on_human_input_resolved(session_id=SID)
    ws.end("Built.\nSTATUS: done")
    assert [k for k, _ in ws.notices()] == ["waiting", "turn"]
    assert ws.state() == ("idle", 0)


def test_an_update_a_compaction_swallowed_is_sent_again(ws):
    ws.start()
    ws.end("Fixed.\nSTATUS: done")
    assert ws.rt.deliver_due(now=NOW) == 1
    update = [kw for name, kw in ws.gw.calls if name == "submit" and kw["session_id"] == "local-coord"][-1]["text"]
    ws.hooks.post_llm_call(session_id="local-coord", user_message=update,
                           assistant_response=texts.COMPACTION_SKIP + " ...")
    assert ws.notices() == [("turn", "Fixed.\nSTATUS: done")]  # queued again
    assert ws.state() == ("idle", 0)


def test_work_stop_with_the_brief_running(ws):
    ws.start()
    assert json.loads(ws.tools.work_stop({"ref": "W1"}, session_id="local-coord"))["outcome"] == "stopped"
    ws.end(stopped=True)
    assert [k for k, _ in ws.notices()] == ["interrupted"]
    assert ws.state() == ("interrupted", REPORT_CARRIED)  # the next normal end owes the report


def test_work_close_and_a_turn_the_user_runs_after(ws):
    ws.start()
    ws.end("Fixed.\nSTATUS: done")
    assert json.loads(ws.tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    ws.start()  # a turn the user runs in the closed workstream's chat
    ws.end("More.\nSTATUS: done")
    assert ws.notices() == [("turn", "Fixed.\nSTATUS: done")]
    assert ws.state() == ("idle", 0) and ws.rt.store.get("W1").closed_at


def test_a_turn_hermes_opens_pays_the_report_a_queued_send_owes(ws):
    """A background process's exit opens a turn (no send of the plugin) and the coordinator queues a text behind
    it. This test records current behavior, not desired behavior: the unrelated turn clears the queued send's
    report debt, and the queued send's own turn produces no notice."""
    ws.brief_done()
    ws.start()  # Hermes's turn for the process exit
    assert ws.send("queue", "next step")["outcome"] == "queued"
    ws.end("Process done.\nSTATUS: done")
    ws.start()
    ws.end("Next step done.\nSTATUS: done")
    assert ws.notices() == [("turn", "Process done.\nSTATUS: done")]
    assert ws.state() == ("idle", 0)


# -- the write after the ack and a turn end that crosses it --------------------------------------------------------


@pytest.mark.xfail(strict=True, reason="(a): the write after the ack puts the stopped workstream back to running")
def test_a_stop_before_work_send_reads_the_steer_ack_stays_interrupted(ws, monkeypatch):
    ws.brief_done()
    ws.start()
    _before_ack(monkeypatch, "correct", lambda: ws.end(stopped=True))
    assert ws.send("steer")["outcome"] == "steered"
    assert [k for k, _ in ws.notices()] == ["interrupted"]
    assert ws.state()[0] == "interrupted"


@pytest.mark.xfail(strict=True, reason="(b): the write after the ack puts the stopped workstream back to running")
def test_a_stop_between_the_snapshot_and_the_steer_stays_interrupted(ws, monkeypatch):
    """No agent takes the steer any more, so it goes out queued and runs as its own turn."""
    ws.brief_done()
    ws.start()
    ws.gw.correct_ack = {"status": "rejected", "delivered": False}
    resume = FakeConn.resume

    def stop_after_snapshot(self, *a, **k):
        snap = resume(self, *a, **k)
        ws.end(stopped=True)
        return snap

    monkeypatch.setattr(FakeConn, "resume", stop_after_snapshot)
    assert ws.send("steer")["outcome"] == "queued"
    assert ws.state()[0] == "interrupted"


@pytest.mark.xfail(strict=True, reason="(c): a started turn that ends before the write is taken for the user's,"
                                       " so nobody hears of it, and the write leaves the workstream running")
def test_a_started_turn_that_ends_before_the_write_reports(ws, monkeypatch):
    ws.brief_done()

    def the_turn_runs():
        ws.start()
        ws.end("Went on.\nSTATUS: done")

    _before_ack(monkeypatch, "submit", the_turn_runs)
    assert ws.send()["outcome"] == "started"
    assert ws.notices() == [("turn", "Went on.\nSTATUS: done")]
    assert ws.state() == ("idle", 0)


def test_a_queued_send_whose_turn_ahead_ends_before_the_write_still_reports(ws, monkeypatch):
    """(d): the turn ahead (the brief) ends between the ack and the write; both reports reach the coordinator."""
    ws.start()
    _before_ack(monkeypatch, "submit", lambda: ws.end("Brief done.\nSTATUS: done"))
    assert ws.send("queue")["outcome"] == "queued"
    ws.start()
    ws.end("Queued done.\nSTATUS: done")
    assert ws.notices() == [("turn", "Brief done.\nSTATUS: done"), ("turn", "Queued done.\nSTATUS: done")]
    assert ws.state() == ("idle", 0)
