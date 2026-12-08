"""A chat the gateway holds paused on a turn a restart lost: work_send, work_list and work_read say so.

After a gateway restart mid-turn, Hermes fences the lost turn's admission ``unknown`` and pauses the session's queue
until a person discards it (``gateway/session_unattended_unknown.py``). ``session.resume`` then answers
``running: false`` and lists the lost admission in ``pending`` with ``status: "unknown"``
(``tui_gateway/contracts/canonical_sessions.py``: ``CanonicalSnapshot.pending``, ``CanonicalPendingAdmission``).
The rows below have that contract's fields; ``test_rows_match_the_gateway_contract`` validates them against
Hermes's own models when ``HERMES_AGENT_SRC`` names a Hermes checkout.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
from contextlib import contextmanager, suppress
from pathlib import Path

import pytest

from hermes_workstreams.gateway_client import Attach, Gateway, GatewayError
from hermes_workstreams.tools import LIST_CHECK_S, OUTCOMES, PAUSED_STATUS, Tools

PROTOCOL = "hermes-gateway-v1"


def _admission(session_id: str, status: str, sequence: int, admission_id: str) -> dict:
    """One ``CanonicalPendingAdmission`` as ``session.resume`` lists it."""
    return {"admission_id": admission_id, "ref": {"profile_id": "default", "session_id": session_id},
            "sequence": sequence, "status": status, "outcome": None, "authority_epoch": 2,
            "execution_generation": 4, "input_id": f"input-{sequence}", "text": "the brief"}


def _start(rt, fake_gateway, tmp_path: Path) -> Tools:
    tools = Tools(lambda: rt, lambda: "")
    out = json.loads(tools.work_start({"title": "Fix", "instructions": "Fix it.", "cwd": str(tmp_path)},
                                      session_id="local-coord"))
    assert out["ok"], out
    rt.store.note_turn_start("local-fake1")
    return tools


def _lose_the_turn(fake_gateway, *, queued_behind: bool = False) -> None:
    """The gateway came back from a restart that cut W1's turn short."""
    pending = [_admission("local-fake1", "unknown", 1, "adm-lost")]
    if queued_behind:
        pending.append(_admission("local-fake1", "queued", 2, "adm-next"))
    fake_gateway.sessions["local-fake1"].update(running=False, pending=pending)


def _list(tools: Tools) -> dict:
    out = json.loads(tools.work_list({}, session_id="local-coord"))
    assert out["ok"], out
    return out


def test_send_to_a_paused_chat_says_paused_and_queues_the_text(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    _lose_the_turn(fake_gateway)
    out = json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "paused", out
    assert out["meaning"] == OUTCOMES["paused"] and "discards that turn" in out["meaning"]
    ws = out["workstream"]
    assert ws["status"] == PAUSED_STATUS
    assert ws["paused"]["lost_turns"] == ["adm-lost"]
    assert ws["paused"]["discard"] == "hermes -p default sessions discard local-fake1"
    submits = [kw for name, kw in fake_gateway.calls if name == "submit" and "go on" in kw["text"]]
    assert len(submits) == 1 and submits[0]["queued"] is True


def test_steer_to_a_paused_chat_is_queued_and_says_why(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    _lose_the_turn(fake_gateway, queued_behind=True)
    out = json.loads(tools.work_send({"ref": "W1", "text": "go on", "how": "steer"}, session_id="local-coord"))
    assert out["outcome"] == "paused" and "correct" not in fake_gateway.names()
    assert any("no turn to steer" in note for note in out["notes"])


def test_list_shows_the_pause_the_registry_reads_as_running(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    assert _list(tools)["workstreams"][0]["status"] == "running"
    _lose_the_turn(fake_gateway)
    listed = _list(tools)
    ws = listed["workstreams"][0]
    assert ws["status"] == PAUSED_STATUS and ws["paused"]["lost_turns"] == ["adm-lost"]
    assert "gateway_note" not in listed
    assert rt.store.get("W1").status == "running"  # the listing only reads: no registry change


def test_a_queued_admission_alone_is_no_pause(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    fake_gateway.sessions["local-fake1"].update(running=False,
                                                pending=[_admission("local-fake1", "queued", 1, "adm-q")])
    assert "paused" not in _list(tools)["workstreams"][0]
    out = json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))
    assert out["outcome"] == "started" and "paused" not in out["workstream"]


def test_list_without_the_gateway_keeps_the_registry_status_and_says_so(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    _lose_the_turn(fake_gateway)
    fake_gateway.errors["resume"] = GatewayError("gateway attach failed: TimeoutExpired")
    listed = _list(tools)
    assert listed["workstreams"][0]["status"] == "running"
    assert "W1" in listed["gateway_note"]


@contextmanager
def _silent_gateway(kind: str):
    """A local gateway that never answers: ``"rpc"`` completes the WebSocket handshake and reads every call without a
    reply, ``"handshake"`` takes the TCP connection and never answers the upgrade."""
    if kind == "handshake":
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            yield Attach(f"ws://127.0.0.1:{listener.getsockname()[1]}/api/ws", [PROTOCOL])
        return
    from websockets.exceptions import ConnectionClosed
    from websockets.sync.server import serve

    def ignore(ws):
        with suppress(ConnectionClosed):
            for _ in ws:
                pass

    with serve(ignore, "127.0.0.1", 0, subprotocols=[PROTOCOL]) as server:
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        try:
            yield Attach(f"ws://127.0.0.1:{server.socket.getsockname()[1]}/api/ws", [PROTOCOL])
        finally:
            server.shutdown()
            serving.join(timeout=5)


@pytest.mark.parametrize("kind", ["rpc", "handshake"])
def test_list_with_a_gateway_that_never_answers_returns_within_its_budget(rt, fake_gateway, tmp_path, kind):
    """work_list runs in the coordinator's turn: a gateway that takes the connection and never answers costs the
    listing at most LIST_CHECK_S, and the listing keeps the registry's status and says what wasn't checked."""
    tools = _start(rt, fake_gateway, tmp_path)
    with _silent_gateway(kind) as target:
        rt.gateway = Gateway(rt.home, attach_fn=lambda home, timeout=None: target)
        before = set(threading.enumerate())
        began = time.monotonic()
        listed = _list(tools)
        took = time.monotonic() - began
        time.sleep(0.2)  # websockets' keepalive thread ends right after its reader, which close() joined
        left_behind = [t for t in set(threading.enumerate()) - before if t.is_alive()]
    assert took < LIST_CHECK_S + 0.5, f"work_list took {took:.1f}s"
    assert listed["workstreams"][0]["status"] == "running"
    assert "W1" in listed["gateway_note"] and f"{LIST_CHECK_S:g}s" in listed["gateway_note"]
    assert not [t for t in left_behind if "sock_handler" not in t.name], "a client thread outlived work_list"


def test_list_gives_every_profile_one_deadline(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    fake_gateway.deadlines.clear()
    began = time.monotonic()
    _list(tools)
    assert len(fake_gateway.deadlines) == 1
    assert began + LIST_CHECK_S <= fake_gateway.deadlines[0] <= time.monotonic() + LIST_CHECK_S


def test_list_asks_the_gateway_only_about_open_work_in_a_turn(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    rt.store.note_turn_end("W1")
    rt.store.update("W1", status="idle")
    fake_gateway.calls.clear()
    _list(tools)
    assert "resume" not in fake_gateway.names()


def test_read_with_transcript_shows_the_pause(rt, fake_gateway, tmp_path):
    tools = _start(rt, fake_gateway, tmp_path)
    _lose_the_turn(fake_gateway)
    out = json.loads(tools.work_read({"ref": "W1", "transcript": True}, session_id="local-coord"))
    ws = out["workstream"]
    assert ws["running"] is False and ws["status"] == PAUSED_STATUS and ws["paused"]["lost_turns"] == ["adm-lost"]


def test_rows_match_the_gateway_contract(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    src = os.environ.get("HERMES_AGENT_SRC", "")
    if not src:
        pytest.skip("HERMES_AGENT_SRC names no Hermes checkout")
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes-home"))
    for name in [n for n in sys.modules if n == "hermes_cli" or n.startswith("hermes_cli.")]:
        monkeypatch.delitem(sys.modules, name)  # the suite's stand-in for hermes_cli.config
    monkeypatch.syspath_prepend(src)
    before = set(sys.modules)
    try:
        from tui_gateway.contracts.canonical_sessions import CanonicalPendingAdmission, CanonicalSnapshot
    except ImportError as exc:
        pytest.skip(f"Hermes at {src} can't be imported here: {exc}")
    try:
        assert CanonicalSnapshot.model_fields["pending"].annotation == list[CanonicalPendingAdmission]
        for status in ("unknown", "queued"):
            row = _admission("local-fake1", status, 1, "adm")
            assert CanonicalPendingAdmission.model_validate(row).model_dump(exclude_none=True) == {
                k: v for k, v in row.items() if v is not None}
    finally:
        root = str(Path(src).resolve())
        for name in set(sys.modules) - before:
            if str(getattr(sys.modules[name], "__file__", "") or "").startswith(root):
                del sys.modules[name]
