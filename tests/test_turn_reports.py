from __future__ import annotations

import json
import sqlite3
import time

import pytest

from hermes_workstreams import texts
from hermes_workstreams.gateway_client import Attach, Gateway, GatewayError
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime
from hermes_workstreams.store import PurgeDeferred
from hermes_workstreams.tools import Tools

COORD = "local-synthetic-coord"
WORKER = "local-fake1"
REPORT = "Report: validated the fixture.\nSTATUS: blocked"
LATER_REPLY = "The process returned.\nSTATUS: done"
PAUSE = "Waiting for a fixture result.\nSTATUS: in-progress"


def _start(rt, tmp_path, *, notify="wake"):
    tools = Tools(lambda: rt, lambda: str(tmp_path))
    started = json.loads(tools.work_start({"cwd": str(tmp_path), "title": "Fixture", "instructions": "Begin",
                                          "notify": notify}, session_id=COORD))
    assert started["ok"], started
    return tools, Hooks(lambda: rt)


def _finish(hooks, clock, report, *, worker=WORKER, user_message="", seconds=2, tool_calls=0):
    hooks.pre_llm_call(session_id=worker, user_message=user_message)
    for _ in range(tool_calls):
        hooks.post_tool_call(session_id=worker, tool_name="terminal")
    clock[0] += seconds
    hooks.post_llm_call(session_id=worker, user_message=user_message, assistant_response=report)
    hooks.on_session_end(session_id=worker, completed=True, failed=False, interrupted=False)


def _notices(fake_gateway):
    return [params for method, params in fake_gateway.calls if method == "submit" and params["session_id"] == COORD]


@pytest.fixture()
def clock(monkeypatch):
    now = [1_800_000_000.0]
    monkeypatch.setattr(time, "time", lambda: now[0])
    return now


@pytest.mark.parametrize("later_turn", ["automatic", "pause"])
def test_busy_coordinator_gets_the_report_that_queued_the_notice(rt, fake_gateway, tmp_path, clock, later_turn):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    fake_gateway.sessions[COORD] = {"running": True}
    _finish(hooks, clock, REPORT, seconds=42, tool_calls=2)
    assert rt.deliver_due() == 0
    if later_turn == "pause":
        sent = json.loads(tools.work_send({"ref": "W1", "text": "wait for work"}, session_id=COORD))
        assert sent["outcome"] == "started"
        _finish(hooks, clock, PAUSE)
    else:
        _finish(hooks, clock, LATER_REPLY, user_message="[IMPORTANT: a background process completed.]")
    assert _notices(fake_gateway) == []
    fake_gateway.sessions[COORD]["running"] = False
    clock[0] += 10
    restarted = Runtime(rt.home, settings=rt.setting, gateway=fake_gateway, start_thread=False)
    assert restarted.deliver_due() == 1
    notice, = _notices(fake_gateway)
    assert "finished a turn (STATUS: blocked) after 42 s, 2 tool calls" in notice["text"]
    assert REPORT in notice["text"] and LATER_REPLY not in notice["text"] and PAUSE not in notice["text"]
    assert notice["queued"] and notice["hidden"]
    assert "--delete-branch" not in notice["text"]


@pytest.mark.parametrize("notify", ["wake", "digest"])
def test_work_read_keeps_the_settled_report_without_assuming_origin(rt, fake_gateway, tmp_path, clock, notify):
    tools, hooks = _start(rt, tmp_path, notify=notify)
    _finish(hooks, clock, REPORT, seconds=42, tool_calls=2)
    _finish(hooks, clock, LATER_REPLY)
    read = json.loads(tools.work_read({"ref": "W1"}, session_id=COORD))["workstream"]
    assert read.get("report") == REPORT
    assert read.get("latest_reply") == LATER_REPLY
    assert "last turn 2 s" in read["progress"]
    assert "transcript" not in fake_gateway.names()


def test_work_read_pages_through_a_report_longer_than_its_largest_excerpt(rt, fake_gateway, tmp_path, clock):
    tools, hooks = _start(rt, tmp_path)
    marker = "FINDING-IN-THE-MIDDLE"
    half = "".join(f"line {i:05d} of the long synthetic report\n" for i in range(370))
    long_report = f"{half}{marker}\n{half}STATUS: done"
    assert 29_000 < len(long_report) < 31_000
    _finish(hooks, clock, long_report)

    def read(**args):
        return json.loads(tools.work_read({"ref": "W1", **args}, session_id=COORD))["workstream"]

    default = read()
    assert default["report"] == texts.excerpt(long_report, 4000)
    assert default["report_chars"] == len(long_report)
    assert marker not in read(chars=20000)["report"]

    pages, offset = [], 0
    while offset is not None:
        page = read(offset=offset, chars=20000)
        assert page["report_chars"] == len(long_report)
        pages.append(page["report"])
        offset = page.get("report_next_offset")
    assert len(pages) == 2
    assert "".join(pages) == long_report
    assert marker in "".join(pages)

    short = read(offset=0)
    assert short["report"] == long_report[:4000] and short["report_next_offset"] == 4000


def test_work_read_pages_return_the_stored_text_unstripped(rt, fake_gateway, tmp_path, clock):
    tools, hooks = _start(rt, tmp_path)
    grapheme = "\U0001F469\u200D\U0001F4BB"
    report = " \n\t" + "r" * 195 + grapheme + "\nSTATUS: done \n\n"
    later = "\n  The process returned.\nSTATUS: done\t \n"
    _finish(hooks, clock, report)
    _finish(hooks, clock, later)

    def read(**args):
        return json.loads(tools.work_read({"ref": "W1", **args}, session_id=COORD))["workstream"]

    whole = read(offset=0)
    assert (whole["report"], whole["report_chars"]) == (report, len(report))
    assert (whole["latest_reply"], whole["latest_reply_chars"]) == (later, len(later))
    assert "report_next_offset" not in whole and "latest_reply_next_offset" not in whole

    first, second = read(offset=0, chars=200), read(offset=200, chars=200)
    assert first["report"].endswith("\u200D") and first["report_next_offset"] == 200
    assert first["report"] + second["report"] == report

    default = read()
    assert (default["report"], default["latest_reply"]) == (report.strip(), later.strip())
    assert "report_chars" not in default and "latest_reply_chars" not in default


@pytest.mark.parametrize("args", [{"offset": "abc"}, {"offset": [1]}, {"offset": {"at": 1}}, {"offset": -1},
                                  {"offset": True}, {"offset": 1.5}, {"offset": "9" * 4500},
                                  {"chars": "abc"}, {"chars": [1]}, {"chars": "9" * 4500}, {"chars": False},
                                  {"chars": ""}, {"chars": []}, {"chars": {}}])
def test_work_read_refuses_a_page_argument_that_is_not_a_whole_number(rt, fake_gateway, tmp_path, clock, args):
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    out = json.loads(tools.work_read({"ref": "W1", **args}, session_id=COORD))
    assert out["ok"] is False
    assert next(iter(args)) in out["error"]


@pytest.mark.parametrize("args", [{}, {"chars": None}, {"chars": 0}, {"chars": "0"}])
def test_work_read_reads_4000_characters_when_chars_is_absent_null_or_zero(rt, fake_gateway, tmp_path, clock, args):
    tools, hooks = _start(rt, tmp_path)
    report = "x" * 5000
    _finish(hooks, clock, report)
    out = json.loads(tools.work_read({"ref": "W1", "offset": 0, **args}, session_id=COORD))["workstream"]
    assert out["report"] == report[:4000] and out["report_next_offset"] == 4000


def test_work_read_accepts_whole_numbers_written_as_text(rt, fake_gateway, tmp_path, clock):
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    out = json.loads(tools.work_read({"ref": "W1", "offset": "7", "chars": "200"}, session_id=COORD))
    assert out["workstream"]["report"] == REPORT[7:]


def test_unconfirmed_correction_does_not_make_an_unrequested_turn_owe_a_report(rt, fake_gateway, tmp_path, clock):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    assert rt.deliver_due() == 1
    fake_gateway.sessions[WORKER]["running"] = True
    fake_gateway.correct_ack = {"status": "rejected", "execution_generation": 1, "authority_epoch": 1}
    sent = json.loads(tools.work_send({"ref": "W1", "text": "correction", "how": "steer"}, session_id=COORD))
    assert sent["outcome"] == "rejected"

    _finish(hooks, clock, LATER_REPLY)
    assert rt.deliver_due() == 0
    notice, = _notices(fake_gateway)
    assert REPORT in notice["text"] and LATER_REPLY not in notice["text"]
    read = json.loads(tools.work_read({"ref": "W1"}, session_id=COORD))["workstream"]
    assert read["report"] == REPORT
    assert read["latest_reply"] == LATER_REPLY


def test_compaction_resends_original_report_once(rt, fake_gateway, tmp_path, clock):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    assert rt.deliver_due() == 1
    original, = _notices(fake_gateway)
    hooks.post_llm_call(session_id="local-unrelated", user_message=original["text"],
                        assistant_response=texts.COMPACTION_SKIP)
    assert rt.deliver_due() == 0
    sent = json.loads(tools.work_send({"ref": "W1", "text": "new work"}, session_id=COORD))
    assert sent["outcome"] == "started"
    _finish(hooks, clock, LATER_REPLY)
    for _ in range(2):
        hooks.post_llm_call(session_id=COORD, user_message=original["text"], assistant_response=texts.COMPACTION_SKIP)
    assert rt.deliver_due() == 1
    resent = _notices(fake_gateway)[-1]
    assert REPORT in resent["text"] and LATER_REPLY in resent["text"]
    assert resent["text"].count(REPORT) == 1
    assert resent["text"].count(texts.RESENT_NOTE) == 1
    assert resent["text"].index(REPORT) < resent["text"].index(LATER_REPLY)
    assert resent["submission_id"] != original["submission_id"]
    hooks.post_llm_call(session_id=COORD, user_message=resent["text"], assistant_response=texts.COMPACTION_SKIP)
    assert rt.deliver_due() == 1
    latest = _notices(fake_gateway)[-1]["text"]
    assert LATER_REPLY in latest and REPORT not in latest and texts.RESENT_NOTE in latest
    hooks.post_llm_call(session_id=COORD, user_message=latest, assistant_response=texts.COMPACTION_SKIP)
    assert rt.deliver_due() == 0


def test_retry_keeps_its_payload_and_id_when_another_report_is_due(rt, fake_gateway, tmp_path, clock):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    fake_gateway.errors["submit"] = GatewayError("synthetic lost acknowledgement", code="timeout")
    assert rt.deliver_due() == 0
    attempt, = _notices(fake_gateway)
    fake_gateway.errors.clear()
    sent = json.loads(tools.work_send({"ref": "W1", "text": "new work"}, session_id=COORD))
    assert sent["outcome"] == "started"
    _finish(hooks, clock, LATER_REPLY)
    clock[0] += 31
    restarted = Runtime(rt.home, settings=rt.setting, gateway=fake_gateway, start_thread=False)
    assert restarted.deliver_due() == 2
    _, retry, new = _notices(fake_gateway)
    assert retry == attempt
    assert REPORT in retry["text"] and LATER_REPLY not in retry["text"]
    assert LATER_REPLY in new["text"] and REPORT not in new["text"]
    assert new["submission_id"] != retry["submission_id"]
    assert restarted.deliver_due() == 0


def test_legacy_pending_notice_does_not_claim_the_current_reply(rt, fake_gateway, tmp_path, clock):
    rt.test_settings["batch_seconds"] = 0
    _tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    assert rt.deliver_due() == 1
    rt.store.enqueue(coordinator_sid=COORD, ref="W1", kind="turn")
    _finish(hooks, clock, LATER_REPLY)
    assert rt.deliver_due() == 1
    notice = _notices(fake_gateway)[-1]["text"]
    assert REPORT not in notice and LATER_REPLY not in notice
    assert "has no saved report" in notice


def test_stale_delivery_scan_does_not_reassign_a_report(rt, fake_gateway, tmp_path, clock, monkeypatch):
    rt.test_settings["batch_seconds"] = 0
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    other = Runtime(rt.home, settings=rt.setting, gateway=fake_gateway, start_thread=False)
    due = rt.store.due

    def read_then_interleave(now):
        snapshot = due(now)
        sent = json.loads(tools.work_send({"ref": "W1", "text": "new work"}, session_id=COORD))
        assert sent["outcome"] == "started"
        _finish(hooks, clock, LATER_REPLY)
        assert other.deliver_due() == 0  # one deliverer per registry
        return snapshot

    with monkeypatch.context() as patch:
        patch.setattr(rt.store, "due", read_then_interleave)
        assert rt.deliver_due() == 1
    first, = _notices(fake_gateway)
    assert REPORT in first["text"] and LATER_REPLY not in first["text"]
    assert rt.deliver_due() == 1
    second = _notices(fake_gateway)[-1]["text"]
    assert LATER_REPLY in second and REPORT not in second


@pytest.mark.parametrize("fault", ["before_acceptance", "after_acceptance"])
def test_purge_waits_for_an_unconfirmed_batch_without_touching_its_other_member(rt, tmp_path, clock, fault):
    rt.test_settings["batch_seconds"] = 0
    _tools, hooks = _start(rt, tmp_path)
    other = rt.store.create(coordinator_sid=COORD, title="Keep fixture", instructions="second", cwd=str(tmp_path))
    rt.store.update(other.ref, session_id="local-second")
    _finish(hooks, clock, REPORT)
    _finish(hooks, clock, LATER_REPLY, worker="local-second")
    attempts, accepted = [], {}

    class Wire:
        def send(self, raw):
            call = json.loads(raw)
            self.lose_ack = False
            if call["method"] == "session.resume":
                result = {"running": False}
            else:
                assert call["method"] == "prompt.submit"
                params = call["params"]
                attempts.append(params)
                first = len(attempts) == 1
                if first and fault == "before_acceptance":
                    raise BrokenPipeError("synthetic write did not reach receiver")
                key = params["session_id"], params["submission_id"]
                assert accepted.setdefault(key, params) == params
                self.lose_ack = first and fault == "after_acceptance"
                result = {"status": "queued"}
            self.response = json.dumps({"jsonrpc": "2.0", "id": call["id"], "result": result})

        def recv(self, timeout):
            if self.lose_ack:
                raise TimeoutError("synthetic acknowledgement lost")
            return self.response

        def close(self):
            pass

    gateway = Gateway(rt.home, attach_fn=lambda home, timeout: Attach("ws://fixture.invalid", []),
                      connect_fn=lambda target, timeout: Wire())
    sending = Runtime(rt.home, settings=rt.setting, gateway=gateway, start_thread=False)
    assert sending.deliver_due() == 0
    initial, = attempts
    assert REPORT in initial["text"] and LATER_REPLY in initial["text"]
    assert len(accepted) == int(fault == "after_acceptance")

    def dump():
        with sqlite3.connect(rt.store.path) as db:
            return "\n".join(db.iterdump())

    before = dump()
    assert not rt.store.purge("W1", coordinator_sid="local-unrelated")["workstreams"]
    with pytest.raises(PurgeDeferred, match="W1.*unconfirmed delivery"):
        rt.store.purge("W1", coordinator_sid=COORD)
    assert dump() == before
    clock[0] += 31
    restarted = Runtime(rt.home, settings=rt.setting, gateway=gateway, start_thread=False)
    assert restarted.deliver_due() == 1
    assert attempts == [initial, initial] and list(accepted.values()) == [initial]

    kept = rt.store.get(other.ref)
    assert rt.store.purge("W1", coordinator_sid=COORD)["workstreams"] == 1
    assert rt.store.get("W1") is None
    assert REPORT.splitlines()[0] not in dump()
    assert rt.store.get(other.ref) == kept
    assert rt.store.get_with_report(other.ref)[1] == LATER_REPLY
    assert restarted.deliver_due() == 0

    hooks.post_llm_call(session_id=COORD, user_message=initial["text"], assistant_response=texts.COMPACTION_SKIP)
    assert restarted.deliver_due() == 1
    resent = attempts[-1]
    assert REPORT not in resent["text"] and LATER_REPLY in resent["text"]
    assert resent["submission_id"] != initial["submission_id"]


def test_exhausting_delivery_attempts_does_not_confirm_a_batch(rt, fake_gateway, tmp_path, clock):
    rt.test_settings.update(batch_seconds=0, max_attempts=1)
    _tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, REPORT)
    fake_gateway.errors["submit"] = TimeoutError("synthetic acknowledgement lost")
    assert rt.deliver_due() == 0
    assert rt.store.oldest_pending_at(COORD) is None
    with pytest.raises(PurgeDeferred, match="W1.*unconfirmed delivery"):
        rt.store.purge("W1", coordinator_sid=COORD)
    assert rt.store.get("W1") is not None


OLD_LONG = "A" * 390 + "\nSTATUS: done"
NEW_LONG = "B" * 390 + "\nSTATUS: done"


def _read(tools, **args):
    return json.loads(tools.work_read({"ref": "W1", **args}, session_id=COORD))


def _paged(tools, version):
    """The texts read in pages of 200 from offset 0, each page checked against ``version``."""
    texts_read, offset = {"report": "", "latest_reply": ""}, 0
    while offset is not None:
        page = _read(tools, offset=offset, chars=200, text_version=version)["workstream"]
        assert page["text_version"] == version
        for key in texts_read:
            texts_read[key] += page.get(key, "")
        offset = page.get("report_next_offset", page.get("latest_reply_next_offset"))
    return texts_read


def _refused(out):
    assert out["ok"] is False and out["text_changed"] is True, out
    assert "offset 0" in out["error"]


def test_a_turn_ending_inside_work_read_does_not_mix_its_text_with_the_state_before(rt, fake_gateway, tmp_path,
                                                                                    clock, monkeypatch):
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, OLD_LONG)
    sent = json.loads(tools.work_send({"ref": "W1", "text": "more"}, session_id=COORD))
    assert sent["outcome"] == "started"
    hooks.pre_llm_call(session_id=WORKER)
    hooks.post_llm_call(session_id=WORKER, assistant_response=NEW_LONG)
    read_registry = rt.store.get

    def turn_ends_right_after(ref):
        row = read_registry(ref)
        monkeypatch.setattr(rt.store, "get", read_registry)
        hooks.on_session_end(session_id=WORKER, completed=True, failed=False, interrupted=False)
        return row

    monkeypatch.setattr(rt.store, "get", turn_ends_right_after)
    page = _read(tools, offset=0, chars=200)["workstream"]
    after = _read(tools, offset=0, chars=200)["workstream"]
    keys = ("status", "turns", "report", "report_chars", "latest_reply")
    assert {k: page.get(k) for k in keys} == {k: after.get(k) for k in keys}
    assert page["report"] == NEW_LONG[:200] and page["text_version"] == after["text_version"]


@pytest.mark.parametrize("notify", ["wake", "digest"])
@pytest.mark.parametrize("owed", [True, False])
def test_a_page_after_a_whole_turn_between_pages_is_refused(rt, fake_gateway, tmp_path, clock, notify, owed):
    tools, hooks = _start(rt, tmp_path, notify=notify)
    _finish(hooks, clock, OLD_LONG)
    first = _read(tools, offset=0, chars=200)["workstream"]
    if owed:
        assert json.loads(tools.work_send({"ref": "W1", "text": "more"}, session_id=COORD))["outcome"] == "started"
    _finish(hooks, clock, NEW_LONG)
    _refused(_read(tools, offset=first["report_next_offset"], chars=200, text_version=first["text_version"]))
    restart = _read(tools, offset=0, chars=200)["workstream"]
    assert restart["text_version"] != first["text_version"]
    expected = {"report": NEW_LONG, "latest_reply": ""} if owed else {"report": OLD_LONG, "latest_reply": NEW_LONG}
    assert _paged(tools, restart["text_version"]) == expected


def test_page_zero_is_refused_after_a_turn_since_the_excerpt(rt, fake_gateway, tmp_path, clock):
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, OLD_LONG)
    excerpt = _read(tools, chars=200)["workstream"]
    assert excerpt["report_chars"] == len(OLD_LONG)
    assert _paged(tools, excerpt["text_version"]) == {"report": OLD_LONG, "latest_reply": ""}
    _finish(hooks, clock, PAUSE)
    _refused(_read(tools, offset=0, chars=200, text_version=excerpt["text_version"]))


def test_the_version_tells_texts_apart_when_status_and_turns_do_not(rt, fake_gateway, tmp_path, clock, monkeypatch):
    """work_stop finds no turn, but one starts while it asks: the turn runs under the old status, and
    its end replaces the report without changing status or turns."""
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, OLD_LONG)
    assert json.loads(tools.work_send({"ref": "W1", "text": "wait"}, session_id=COORD))["outcome"] == "started"
    _finish(hooks, clock, PAUSE)
    with fake_gateway.connection() as conn:
        conn_class = type(conn)
    resume = conn_class.resume

    def turn_starts_meanwhile(self, session_id):
        hooks.pre_llm_call(session_id=WORKER)
        return resume(self, session_id)

    monkeypatch.setattr(conn_class, "resume", turn_starts_meanwhile)
    assert json.loads(tools.work_stop({"ref": "W1"}, session_id=COORD))["outcome"] == "not running"
    monkeypatch.setattr(conn_class, "resume", resume)
    hooks.post_llm_call(session_id=WORKER, assistant_response=NEW_LONG)
    first = _read(tools, offset=0, chars=200)["workstream"]
    hooks.on_session_end(session_id=WORKER, completed=True, failed=False, interrupted=False)
    second = _read(tools, offset=200, chars=200)
    assert (second["workstream"]["status"], second["workstream"]["turns"]) == (first["status"], first["turns"])
    assert second["workstream"]["text_version"] != first["text_version"]
    _refused(_read(tools, offset=200, chars=200, text_version=first["text_version"]))


def test_work_read_without_text_version_still_pages_and_refuses_a_version_that_is_not_text(rt, fake_gateway,
                                                                                          tmp_path, clock):
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, OLD_LONG)
    first = _read(tools, offset=0, chars=200)["workstream"]
    _finish(hooks, clock, NEW_LONG)
    assert _read(tools, offset=200, chars=200)["ok"] is True
    for bad in (1, ["v"], {"v": 1}, True):
        out = _read(tools, offset=0, text_version=bad)
        assert out["ok"] is False and "text_version" in out["error"]
    assert _read(tools, text_version=first["text_version"])["text_changed"] is True


def test_a_null_text_version_checks_nothing_and_pages_the_current_text(rt, fake_gateway, tmp_path, clock):
    """Tool clients send null for an optional field, so null reads like an omitted text_version."""
    tools, hooks = _start(rt, tmp_path)
    _finish(hooks, clock, OLD_LONG)
    first = _read(tools, offset=0, chars=200)["workstream"]
    _finish(hooks, clock, NEW_LONG)
    out = _read(tools, offset=0, chars=200, text_version=None)
    assert out["ok"] is True and "text_changed" not in out, out
    page = out["workstream"]
    assert page["latest_reply"] == NEW_LONG[:200]
    assert page["text_version"] != first["text_version"]
