"""Lifecycle hooks: follow each workstream's turns and tell its coordinator.

- ``post_llm_call``: a workstream's turn produced its final answer; keep it as the report.
- ``on_session_end`` (canonical shape: once per turn, with ``completed``/``failed``/``interrupted``):
  the turn is over; record how it ended and queue an update for the coordinator, unless the turn ended
  with ``STATUS: in-progress`` to wait on its own subagent or process. Hermes also sends it
  with ``interrupted`` when it tears a session down; with no turn running that is ignored.
- ``on_human_input_request`` / ``on_human_input_resolved``: a workstream is waiting on the user
  (approval, clarify, sudo); the coordinator hears it, since nobody is watching that chat.
- ``post_compaction``: a compaction gave a session a new id; the registry records it as an alias of the old one,
  and every lookup follows the aliases back to the id the session started with (``Store.resolve``).
- ``pre_llm_call``: a workstream's turn started (its progress clock starts over, an open one is running
  again); a coordinator's turn
  gets a short digest of its open work when it changed.
- ``post_tool_call``: a workstream finished a tool call; count it and keep its name (progress).

Hermes runs its memory and skill review on a session after the turn, as a fork with the same session
id. Of these hooks only ``post_tool_call`` (and a prompt the fork trips) fires for it, so a tool call
or prompt seen once the turn is over is not the workstream working: the count stays the turn's, the
state stays as the turn left it and the coordinator hears nothing. The time is still kept, because
work_cleanup waits from the later of the turn's end and that activity.

Hooks never block on the network or on Hermes's config: they write the registry and wake the delivery thread,
and read their settings from ``Runtime.hook_setting``. A hook that can't tell which session it fires for (the
registry can't be read: ``Undecided``) logs it and changes nothing; it never treats the session as another one.

A workstream that runs in another profile than its coordinator fires these hooks in that profile's copy of the
plugin. ``Runtime.locate`` follows the session's link there to the coordinator's registry, and the hooks write that
registry and wake a delivery thread for it, as they would in the coordinator's own profile.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

from . import texts
from .runtime import Runtime
from .store import ACTIVE_STATUSES, REPORT_CARRIED

logger = logging.getLogger("hermes.plugins.workstreams")

RuntimeFn = Callable[[], Runtime]


def _no_turn(ws: Any) -> bool:
    """The hooks saw its last turn end, none start since, and none is on its way: a closed workstream, or
    one whose state no work_send or turn start has set active again."""
    return ws.turn_over and (ws.closed_at is not None or ws.status not in ACTIVE_STATUSES)


class Hooks:
    def __init__(self, runtime: RuntimeFn) -> None:
        self._runtime = runtime

    def _queue(self, rt: Runtime, ws: Any, kind: str, note: str = "") -> None:
        if ws.notify != "wake" or ws.closed_at is not None:
            return
        rt.store.enqueue(coordinator_sid=ws.coordinator_sid, ref=ws.ref, kind=kind, note=note,
                         delay=float(rt.hook_setting("batch_seconds")))
        rt.kick()

    def post_llm_call(self, session_id: str = "", assistant_response: str = "", user_message: Any = "",
                      **_: Any) -> None:
        try:
            rt, sid, ws = self._runtime().locate(session_id)
            if ws is None:
                self._resend_if_swallowed(rt, sid, assistant_response, user_message)
                return
            rt.store.bump_turn(ws.ref, report=assistant_response or "",
                               reported_status=texts.parse_status(assistant_response or ""))
        except Exception:  # an observer must never break the turn
            logger.warning("workstreams: post_llm_call failed", exc_info=True)

    def _resend_if_swallowed(self, rt: Runtime, coordinator_sid: str, response: str, user_message: Any) -> None:
        """A compaction at the start of a coordinator's update turn can end it without a model call
        ("Context was compacted. The previous response is complete ..."). Send that update once more."""
        text = user_message if isinstance(user_message, str) else ""
        if not (text.startswith(texts.UPDATE_HEAD) and (response or "").startswith(texts.COMPACTION_SKIP)):
            return
        delivery_id = texts.update_id(text)
        if delivery_id and rt.store.resend(coordinator_sid, delivery_id, texts.RESENT_NOTE,
                                           float(rt.hook_setting("batch_seconds"))):
            rt.kick()

    def on_session_end(self, session_id: str = "", **payload: Any) -> None:
        if not any(k in payload for k in ("completed", "failed", "interrupted")):
            return  # an exit-path shape (CLI/TUI teardown), not a turn
        try:
            rt, _, ws = self._runtime().locate(session_id)
            if ws is None:
                return
            if payload.get("interrupted") and _no_turn(ws):
                # Not a turn cut short: its last turn already ended and none is expected. Hermes sends this
                # same call when it tears a session down, whether or not a turn was running. Nothing
                # changes: not the state, the cleanup clock, the report it owes, nor what the coordinator hears.
                return
            if payload.get("interrupted"):
                # An accepted redirect normally goes on in the same turn, which ends once with its real outcome.
                # In a rare case (the redirect lands as a provider error is recovered by a fallback switch) Hermes
                # ends that turn interrupted: the turn did stop, so the coordinator hears an interruption.
                status, kind, note = "interrupted", "interrupted", ""
            elif payload.get("failed"):
                reason = str(payload.get("turn_exit_reason") or "unknown")
                status, kind, note = "failed", "failed", f"Exit reason: {reason}"
            else:
                status, kind, note = "idle", "turn", ""
            # The coordinator asked for a turn (work_start, work_send) and is owed the report of a finished
            # one. A turn cut short or failed doesn't pay that: the debt is carried, and whoever finishes
            # the work next (the user, typing in the workstream's chat) still wakes the coordinator.
            owed = int(ws.expect_turn or 0)
            error = note if status == "failed" else ""
            # A turn that ends with STATUS: in-progress paused to wait on the workstream's own subagent or
            # process, whose result starts its next turn. It pays nothing and wakes nobody: the digest shows it.
            paused = kind == "turn" and ws.reported_status == texts.PAUSED
            if paused:
                left = owed
            elif kind == "turn":
                left = 0
                if owed == REPORT_CARRIED:
                    note = texts.CONTINUED_NOTE
            else:
                left = REPORT_CARRIED if owed else 0

            # With nothing owed, a turn the user ran in the workstream's own chat is theirs: it shows in
            # the digest, it doesn't wake the coordinator. Failures and interruptions always do.
            notify = not paused and (bool(owed) or kind != "turn")
            if rt.store.finish_turn(ws, status=status, left=left, error=error, kind=kind, note=note,
                                    notify=notify, delay=float(rt.hook_setting("batch_seconds")) if notify else 0,
                                    report_excerpt=texts.excerpt(ws.last_report) if kind == "turn" and notify else ""):
                rt.kick()
        except Exception:  # a hook never raises into Hermes
            logger.warning("workstreams: on_session_end failed", exc_info=True)

    def on_human_input_request(self, session_id: str = "", kind: str = "", prompt: str = "", **_: Any) -> None:
        try:
            rt, _, ws = self._runtime().locate(session_id)
            if ws is None:
                return
            if _no_turn(ws):
                # Its turn is over and nobody started another: the prompt comes from what Hermes runs on
                # the session afterwards (the memory and skill review answers its own prompts), so the
                # workstream isn't waiting and its coordinator hears nothing.
                return
            rt.store.update(ws.ref, status="waiting", waiting_on=kind or "input")
            asked = texts.excerpt(str(prompt or ""), 400)
            self._queue(rt, ws, "waiting", f"It asks for {kind or 'input'} in its own chat"
                                           + (f": {asked}" if asked else "") + ". Only the user can answer there.")
        except Exception:  # a hook never raises into Hermes
            logger.warning("workstreams: on_human_input_request failed", exc_info=True)

    def on_human_input_resolved(self, session_id: str = "", **_: Any) -> None:
        try:
            rt, _, ws = self._runtime().locate(session_id)
            if ws is not None and ws.status == "waiting":
                rt.store.update(ws.ref, status="running", waiting_on="")
        except Exception:  # a hook never raises into Hermes
            logger.warning("workstreams: on_human_input_resolved failed", exc_info=True)

    def post_compaction(self, session_id: str = "", old_session_id: str = "", **_: Any) -> None:
        """Only this hook says that ``old_session_id`` became ``session_id``, and Hermes does not send it again: the
        alias is the one thing it writes. It is kept in this process before anything touches the registry (building
        the runtime doesn't), so a registry that is locked or can't open yet loses it only to a restart before a
        later write lands (``Runtime.add_alias``). No row is renamed: rows keep the session's first id, which the
        gateway also keeps for the chat. The alias goes in the registry of the profile the hook fires in, which is
        the one ``Runtime.locate`` resolves the session's ids in, also for a session linked to another profile."""
        try:
            if old_session_id and session_id and old_session_id != session_id:
                self._runtime().add_alias(session_id, old_session_id)
        except Exception:  # a hook never raises into Hermes
            logger.warning("workstreams: post_compaction failed", exc_info=True)

    def pre_llm_call(self, session_id: str = "", **_: Any) -> Any:
        try:
            rt, session_id, ws = self._runtime().locate(session_id)
            if ws is not None:  # a workstream: its turn clock starts; it gets no digest
                rt.store.note_turn_start(session_id)
                if ws.closed_at is None and ws.status in ("idle", "interrupted", "failed"):
                    # Someone started it again, from the coordinator or in its own chat: it is running,
                    # whatever its last turn's end left in the row.
                    rt.store.update(ws.ref, status="running", error="")
                return None
            if not rt.store.is_coordinator(session_id):
                return None
            open_ws = rt.store.for_coordinator(session_id)
            pending_since = rt.store.oldest_pending_at(session_id)
            now = time.time()
            key = "|".join(texts.digest_key(w, now) for w in open_ws)
            if pending_since is not None:
                key += f"|outbox:{pending_since}"
            if key == rt.store.last_digest(session_id):
                return None
            rt.store.set_digest(session_id, key)
            text = texts.digest(open_ws, now, pending_since=pending_since)
            return {"context": text} if text else None
        except Exception:  # a hook never raises into Hermes
            logger.warning("workstreams: pre_llm_call failed", exc_info=True)
            return None

    def post_tool_call(self, session_id: str = "", tool_name: str = "", **_: Any) -> None:
        try:
            rt, sid, ws = self._runtime().locate(session_id)
            if ws is not None:
                rt.store.note_tool(sid, str(tool_name or ""))
        except Exception:  # an observer must never break the tool loop
            logger.warning("workstreams: post_tool_call failed", exc_info=True)


HOOK_NAMES = ("post_llm_call", "on_session_end", "on_human_input_request", "on_human_input_resolved",
              "post_compaction", "pre_llm_call", "post_tool_call")


def register(ctx: Any, hooks: Hooks) -> None:
    for name in HOOK_NAMES:
        ctx.register_hook(name, getattr(hooks, name))
