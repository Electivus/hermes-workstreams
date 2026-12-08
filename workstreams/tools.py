"""The coordinator's tools: ``work_start``, ``work_send``, ``work_read``, ``work_list``, ``work_stop``,
``work_close``, ``work_cleanup``.

A tool names work by its ref (W1, W2, ...) from the registry, never by session id, and only reaches
work its own chat started, so one chat can't steer another chat's sessions. A workstream may read its
siblings (``work_list``, ``work_read``) but can't start, steer, stop, close or clean up work: depth stays one.
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
import os
import sqlite3
import subprocess
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from . import gitops, profiles, texts, trust
from .gateway_client import Gateway, GatewayError, execution_generation, lost_turns, refusal_reason
from .runtime import Runtime
from .store import ACTIVE_STATUSES, REPORT_CARRIED, REPORT_OWED, Undecided, Workstream

logger = logging.getLogger("hermes.plugins.workstreams")

TOOLSET = "workstreams"
VERSION = "0.2.30"

RuntimeFn = Callable[[], Runtime]
CwdFn = Callable[[], str]

HOW = ("auto", "steer", "queue", "redirect")
# The reasoning efforts session.create reads (Hermes's ``parse_reasoning_effort``), weakest first; "none"
# turns reasoning off. The gateway is the judge: this list only lets work_start refuse before it creates
# anything.
REASONING = ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")
# What each work_send outcome means, returned with it so nobody reads the gateway's ack words.
OUTCOMES = {
    "steered": "delivered into its running turn after its current tool batch (as its next turn if the turn"
               " ends first)",
    "redirected": "its running turn was cut short and goes on from this text",
    "queued": "waits in its queue and arrives when its current turn ends",
    "started": "it wasn't running; this text started a new turn",
    "paused": ("its chat is paused on a turn a gateway restart lost; this text waits in its queue and runs only after"
               " a person discards that turn (see workstream.paused)"),
    "rejected": "the gateway refused it after it may have reached the agent; it was not sent again",
}
# Refusals of session.steer / session.redirect that guarantee the text reached no agent, so it is safe
# to send it again as a queued prompt: the turn ended or changed (stale_generation), it has no agent
# that takes corrections (unsupported_control, execution_not_ready), or the method is missing (stdio
# 4010, JSON-RPC -32601).
CORRECTION_FALLBACK = frozenset({"stale_generation", "unsupported_control", "execution_not_ready"})
CORRECTION_FALLBACK_CODES = frozenset({4010, -32601})
# The status work_send, work_list and work_read show, instead of the registry's, for a chat the gateway holds paused.
PAUSED_STATUS = "paused: a turn the gateway lost (a restart, or a failed settlement) must be discarded"
# work_list's whole check for paused chats, every profile's attach and every session.resume, ends within this: past
# it the listing keeps the registry's status and says which workstreams weren't checked.
LIST_CHECK_S = 2.0
TRANSCRIPT_ROWS = 12  # rows asked of session.transcript (a page adds the tool results of its edge call)
TRANSCRIPT_MAX = 24   # display rows returned at most


def _ok(**data: Any) -> str:
    return json.dumps({"ok": True, **data}, ensure_ascii=False)


def _err(message: str, **data: Any) -> str:
    return json.dumps({"ok": False, "error": message, **data}, ensure_ascii=False)


def _refusing(tool: Callable[..., str]) -> Callable[..., str]:
    """A tool whose decision rests on a read that failed (who is calling, a setting it decides with) refuses with why:
    it acts on no default. Every such read comes before the tool changes anything."""

    @functools.wraps(tool)
    def run(*args: Any, **kwargs: Any) -> str:
        try:
            return tool(*args, **kwargs)
        except Undecided as exc:
            return _err(str(exc))

    return run


def _unwrap(args: Any, name: str) -> dict:
    """Models sometimes pass a Tool Search wrapper (``{"name": ..., "arguments": {...}}``) as the args."""
    if isinstance(args, str):
        try:
            args = json.loads(args)
        except json.JSONDecodeError:
            return {}
    if not isinstance(args, dict):
        return {}
    inner = args.get("arguments")
    if set(args) <= {"name", "arguments"} and args.get("name") in (name, None) and inner is not None:
        if isinstance(inner, str):
            try:
                inner = json.loads(inner)
            except json.JSONDecodeError:
                return {}
        if isinstance(inner, dict):
            return inner
    return args


def _norm(title: str) -> str:
    return " ".join((title or "").lower().split())


def _when(ts: float | None) -> str | None:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)) if ts else None


Listings = dict[str, dict[str, str] | None]  # repository -> its `git worktree list`, asked once per tool call


def _worktree_state(ws: Workstream, listings: Listings | None = None) -> str:
    """What became of ``ws``'s own worktree: ``""`` while it is there (or it never had one), ``"gone"``
    when its folder is no longer on disk, ``"unlisted"`` when the folder is there but git doesn't list it
    as a worktree of its repository.

    These are the two facts work_cleanup requires, so no text says a worktree stays that work_cleanup
    would not find. A folder git couldn't be asked about counts as there."""
    if not ws.worktree:
        return ""
    if not os.path.isdir(ws.worktree):
        return "gone"
    listings = {} if listings is None else listings
    if ws.git_root not in listings:
        listings[ws.git_root] = gitops.listed_worktrees(ws.git_root) if ws.git_root else None
    listed = listings[ws.git_root]
    return "" if listed is None or str(Path(ws.worktree).resolve()) in listed else "unlisted"


def _pause(rt: Runtime, ws: Workstream, snapshot: dict | None) -> dict | None:
    """What a coordinator needs when ``ws``'s chat is paused on a turn a gateway restart lost (``snapshot`` from
    ``session.resume``); ``None`` when it isn't. Only a person may discard that turn: the plugin never does."""
    lost = lost_turns(snapshot)
    if not lost:
        return None
    return {"lost_turns": lost,
            "discard": f"hermes -p {profiles.name_of(ws.home or rt.home)} sessions discard {ws.session_id}",
            "note": ("the gateway lost a turn of its chat (most often in a restart), and nothing in its queue runs"
                     " until a person discards that turn: /discard in its chat, or the discard command. The lost text"
                     " is not run again; what was sent after it runs then. Ask the user: the plugin discards nothing.")}


def _summary(ws: Workstream, *, now: float | None = None,
             listings: Listings | None = None, pause: dict | None = None) -> dict:
    now = time.time() if now is None else now
    out = {"ref": ws.ref, "title": ws.title, "status": texts.status_label(ws), "turns": ws.turns,
           "reported_status": ws.reported_status or None, "cwd": ws.worktree or ws.cwd,
           "open": f"@session:{ws.session_id}" if ws.session_id else None}
    if pause:
        out.update(status=PAUSED_STATUS, paused=pause)
    progress = texts.progress(ws, now)
    if progress:
        out["progress"] = progress
    if ws.last_activity_at:
        out["last_activity"] = _when(ws.last_activity_at)
    # The registry row's own time: a state change the plugin wrote, not something the workstream did.
    out["registry_updated"] = _when(ws.updated_at)
    if ws.branch:
        out["branch"] = ws.branch
    # What its session was created with, when work_start set it (unset: the profile's own).
    out.update({k: v for k, v in (("model", ws.model), ("provider", ws.provider), ("reasoning", ws.reasoning),
                                  ("skills", list(ws.skills))) if v})
    if ws.home:  # it runs in another profile than this chat's
        out["profile"] = profiles.name_of(ws.home)
    if ws.reviews:
        out["reviews"] = ws.reviews
    state = _worktree_state(ws, listings)  # `cwd` and `branch` are the registry's; this is the disk's word
    if state == "gone":
        if ws.cleaned_at:
            out["worktree_removed"] = _when(ws.cleaned_at)
        out["worktree_note"] = ("its worktree folder is gone" + (" (work_cleanup removed it)" if ws.cleaned_at else "")
                                + "; work_send recreates it on a fresh branch")
    elif state == "unlisted":
        out["worktree_note"] = ("its folder is on disk, but git no longer lists it as a worktree, so work_cleanup"
                                " leaves it alone")
    if ws.error:
        out["error"] = ws.error
    return out


def _integer(value: Any) -> int | None:
    """``value`` as a whole number (an int, an integral float or its decimal text); ``None`` when it isn't one."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        text = value.strip()
        digits = text[1:] if text[:1] in ("+", "-") else text
        if not (digits.isascii() and digits.isdecimal()):
            return None
        try:
            return int(text)
        except ValueError:  # more digits than Python's int conversion limit
            return None
    return None


def _page(key: str, text: str, chars: int, offset: int | None) -> dict:
    """``text`` under ``key``: without ``offset`` the head-and-tail excerpt of the stripped text, with its total
    length when the excerpt cut it; with ``offset`` the stored text's slice from there, unstripped, its total
    and where the next page starts."""
    if offset is None:
        text = text.strip()
        out: dict = {key: texts.excerpt(text, chars)}
        if len(text) > chars:
            out[f"{key}_chars"] = len(text)
        return out
    out = {key: text[offset:offset + chars], f"{key}_chars": len(text)}
    if offset + chars < len(text):
        out[f"{key}_next_offset"] = offset + chars
    return out


def _text_version(report: str, latest_reply: str) -> str:
    """A 64-bit digest of the stored (``report``, ``latest_reply``) pair a work_read pages through: barring an
    unlikely collision, it changes when the pair does, and pages that carry the same one are slices of the same two
    texts. Every call hashes both texts in full."""
    return hashlib.sha256(json.dumps([report, latest_reply]).encode()).hexdigest()[:16]


def _flag(value: Any) -> bool:
    return value is True or (isinstance(value, str) and value.strip().lower() in ("true", "yes", "1"))


def _reasoning(arg: Any, setting: Any) -> tuple[str, str | None]:
    """(effort, refusal): the reasoning effort for a new session, from work_start's argument, else from the
    plugin's ``reasoning`` setting. ``""`` leaves it to the profile."""
    for value, name in ((arg, "reasoning"), (setting, "the plugin's reasoning setting")):
        if value is None or value == "":
            continue
        effort = value.strip().lower() if isinstance(value, str) else ""
        if effort not in REASONING:
            return "", f"{name} must be one of {', '.join(REASONING)}; got {value!r}"
        return effort, None
    return "", None


def _skills(value: Any) -> tuple[tuple[str, ...], str | None]:
    """(names, refusal): the skills to preload in a new session, each once, in the order given."""
    if value is None:
        return (), None
    if not isinstance(value, list) or any(not isinstance(name, str) or not name.strip() for name in value):
        return (), 'skills must be a list of skill names, e.g. ["pstack:poteto-agent"]'
    return tuple(dict.fromkeys(name.strip() for name in value)), None


def _notice(raw: str) -> dict:
    """A stored pending notice (``{"head": ..., "recreated": {...}}``); ``{}`` when there is none."""
    try:
        value = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) and isinstance(value.get("head"), str) else {}


def _project_confirmed(created: Any) -> bool:
    """Whether a ``session.create`` reply names a Desktop Project for the new chat's folder: ``info.project``
    (``CanonicalSnapshotInfo``), which Hermes looks up from the session's cwd alone, in the profile the connection
    serves. A null or missing field confirms nothing, and denies nothing either."""
    info = created.get("info") if isinstance(created, dict) else None
    project = info.get("project") if isinstance(info, dict) else None
    return isinstance(project, dict) and bool(project.get("id"))


def _home(ws: Workstream) -> Path | None:
    """The home of the profile ``ws``'s session runs in, when it isn't the coordinator's (its config holds the trust
    entry of ``ws``'s worktree)."""
    return Path(ws.home) if ws.home else None


def _cleanup_hours(rt: Runtime) -> float:
    try:
        return max(0.0, float(rt.setting("cleanup_after_hours", strict=True)))
    except (TypeError, ValueError):
        return 24.0


def _settle_idle(rt: Runtime, ws: Workstream, asked: float) -> Workstream:
    """The gateway (asked at ``asked``) says the chat isn't running: a turn the hooks saw start but never
    end (gateway crash, plugin disabled meanwhile) is over. Ending it at ``asked`` keeps any turn that
    started since, whose ``pre_llm_call`` time is later."""
    if ws.in_turn:
        rt.store.note_turn_end(ws.ref, now=asked)
        return rt.store.get(ws.ref) or ws
    return ws


SCHEMAS: dict[str, dict] = {
    "work_start": {
        "name": "work_start",
        "description": (
            "Start a workstream: a new, persistent Hermes chat (visible in the Desktop sidebar under its folder) that"
            " works on one task on its own while this chat stays free. Use it for work that takes many steps or a long"
            " time (implementing, investigating, refactoring, research with many sources); answer quick things"
            " yourself. Its report comes back to this chat as an update when its turn ends. Give complete"
            " instructions: the workstream did not see this conversation."),
        "parameters": {
            "type": "object",
            "properties": {
                "title": {"type": "string", "description": "Short name for the work (a few words)."},
                "instructions": {"type": "string", "description": "Everything the workstream needs: goal, context,"
                                 " constraints, what done looks like. It sees only this."},
                "cwd": {"type": "string", "description": "Folder to work in (a repo or project folder). Default: this"
                        " chat's folder."},
                "worktree": {"type": "boolean", "description": "Work in a git worktree of its own on a new branch"
                             " (for code changes in a repo other work also touches). Default false."},
                "model": {"type": "string", "description": "Model for the workstream. Default: the model of"
                          " the profile it runs in."},
                "provider": {"type": "string", "description": "Provider for that model, when it isn't the profile's."},
                "reasoning": {"type": "string", "enum": list(REASONING), "description": "Reasoning effort for"
                              " every turn of the workstream. Default: the plugin's reasoning setting, else the"
                              " profile's."},
                "skills": {"type": "array", "items": {"type": "string"}, "description": "Skills to preload in"
                           " its session, by name (e.g. pstack:poteto-agent)."},
                "profile": {"type": "string", "description": "Hermes profile its session runs in (its SOUL, memory"
                            " and config), e.g. worker. Default: the plugin's profile setting, else this chat's"
                            " profile; \"\" for this chat's profile whatever the setting says."},
                "reviews": {"type": "string", "description": "For a review of a PR: the ref of this chat's workstream"
                            " that wrote it, e.g. W3. The review is refused until that workstream has finished"
                            " everything (its last turn ended STATUS: done, or failed), and work_send refuses it new"
                            " work from then until the review delivers its verdict (a turn that ends STATUS: done),"
                            " is stopped or is closed; the next round goes to a new workstream. Leave it out when no"
                            " workstream of this chat wrote the PR."},
                "notify": {"type": "string", "enum": ["wake", "digest"], "description": "wake (default): its updates"
                           " start a turn here. digest: they only show in this chat's next turn."},
                "new": {"type": "boolean", "description": "Start even when an open workstream has the same title."},
            },
            "required": ["title", "instructions"],
        },
    },
    "work_send": {
        "name": "work_send",
        "description": ("Send words to one of this chat's workstreams: more instructions, an answer to its question,"
                        " or a correction. Default 'auto': if it is running, the text reaches its current turn"
                        " after the tool batch in progress (steer); if not, it starts a new turn. 'queue' delivers"
                        " only after the current turn ends, which can take an hour; 'steer' forces the mid-turn"
                        " path; 'redirect' stops the turn's current step and goes on from the text. The result's"
                        " outcome says what happened: steered, redirected, queued, started, paused or rejected. Sending"
                        " to a closed workstream reopens it. A workstream whose PR a review (work_start with"
                        " reviews) is checking is refused until that review delivers its verdict (STATUS: done),"
                        " is stopped or is closed."),
        "parameters": {
            "type": "object",
            "properties": {
                "ref": {"type": "string", "description": "The workstream, e.g. W3."},
                "text": {"type": "string"},
                "how": {"type": "string", "enum": list(HOW), "description": "auto (default), steer, queue"
                        " (deliver only after the current turn ends) or redirect."},
            },
            "required": ["ref", "text"],
        },
    },
    "work_read": {
        "name": "work_read",
        "description": ("Read a workstream's state, progress, last owed report and any newer reply;"
                        " with transcript=true also whether it is running and its last messages and tool calls."),
        "parameters": {
            "type": "object",
            "properties": {
                "ref": {"type": "string"},
                "transcript": {"type": "boolean", "description": "Also return its last messages and tool calls."},
                "chars": {"type": "integer", "description": "Max report characters (default 4000, also for 0;"
                          " from 200 to 20000). A longer report keeps its start and end around [...] and gives its"
                          " length in report_chars (latest_reply_chars); read the rest with offset."},
                "offset": {"type": "integer", "description": "Read the report (and latest_reply) as stored,"
                           " unstripped, from this character on, chars at a time, instead of the excerpt. The"
                           " result gives the length in report_chars (latest_reply_chars) and the next page's"
                           " offset in report_next_offset (latest_reply_next_offset), absent on the last page."},
                "text_version": {"type": "string", "description": "The text_version of the read that gave the"
                                 " offset (workstream.text_version, only in ok replies). The read compares it with"
                                 " this workstream's current text_version; if they differ, it fails with"
                                 " text_changed and no page or new text_version: restart at offset 0 without it."
                                 " Omitted, null or empty, nothing is checked; any other non-string is an error."},
            },
            "required": ["ref"],
        },
    },
    "work_list": {
        "name": "work_list",
        "description": "List this chat's workstreams with their state and progress (turn time, tool calls).",
        "parameters": {"type": "object", "properties": {
            "include_closed": {"type": "boolean", "description": "Also closed ones (default false)."}}},
    },
    "work_stop": {
        "name": "work_stop",
        "description": "Stop the turn a workstream is running. The chat stays; work_send continues it later.",
        "parameters": {"type": "object", "properties": {"ref": {"type": "string"}}, "required": ["ref"]},
    },
    "work_close": {
        "name": "work_close",
        "description": ("Close a finished workstream: it leaves the open list and stops sending updates. Nothing is"
                        " deleted: its chat, files, worktree and branch stay (work_cleanup removes a merged"
                        " worktree later); work_send reopens it."),
        "parameters": {"type": "object", "properties": {
            "ref": {"type": "string"},
            "archive": {"type": "boolean", "description": "Also archive its chat in the sidebar (default false)."}},
            "required": ["ref"]},
    },
    "work_cleanup": {
        "name": "work_cleanup",
        "description": ("Clean up the git worktrees and local branches of this chat's closed workstreams once their"
                        " work is merged. Dry run by default: lists what it would remove and why it keeps the rest;"
                        " confirm=true removes. It removes a workstream's own worktree and branch only when the"
                        " workstream is closed and idle, the worktree is clean, the branch is merged (pull request"
                        " or default branch) and its last turn ended more than cleanup_after_hours ago (24 by"
                        " default). Nothing else is ever removed."),
        "parameters": {"type": "object", "properties": {
            "ref": {"type": "string", "description": "One workstream, e.g. W3. Default: every closed one with a"
                    " worktree."},
            "confirm": {"type": "boolean", "description": "Remove what passes every check (default false: only"
                        " list)."}}},
    },
}



_FINISH_AUTHOR = ("wait for its report (answer it with work_send if it asked, or wait for its own work to come"
                  " back), or stop it with work_stop, and start the review once it reports done.")


def _unfinished(author: Workstream) -> str:
    """Why ``author`` has not finished its PR's work, or ``""`` when it has: it reported ``STATUS: done`` or its
    turn failed (nobody changes the PR then). A turn that ended ``needs-input`` or ``in-progress`` is idle in the
    registry but owes the rest of its work: an answer, or the return of its subagent or process."""
    if author.status in ACTIVE_STATUSES or author.in_turn:
        return f"{author.ref} is still working ({texts.status_label(author)})"
    if author.status == "failed" or (author.status == "idle" and author.reported_status == "done"):
        return ""
    if author.status == "idle" and author.reported_status == texts.NEEDS_INPUT:
        return f"{author.ref} ended its turn asking for an answer (needs-input)"
    if author.status == "idle" and author.reported_status == texts.PAUSED:
        return f"{author.ref} paused to wait on its own work, which comes back as a turn of its own (in-progress)"
    return f"{author.ref} has not reported done ({texts.status_label(author)})"


class Tools:
    def __init__(self, runtime: RuntimeFn, session_cwd: CwdFn) -> None:
        self._runtime = runtime
        self._session_cwd = session_cwd

    # -- who is calling ------------------------------------------------------------------------------------

    def _caller(self, session_id: str | None, parent_agent: Any) -> tuple[Runtime, str, Workstream | None] | str:
        """(runtime, the calling chat's registry id, its workstream or None for a chat that isn't one), or the refusal.
        A refusal is decided before the runtime is asked for: it needs no registry. The id is the one the chat had
        before any compaction (``Store.resolve``): its rows name it, and a workstream is known as one under any later
        id. A registry that can't be read tells neither, and raises ``Undecided`` (``_refusing``): no tool takes a
        chat it can't place for a coordinator, nor a workstream for an unknown chat."""
        sid = (session_id or "").strip()
        if not sid:
            return "this tool needs a chat session to coordinate from"
        if int(getattr(parent_agent, "_delegate_depth", 0) or 0) > 0:
            return "a delegated subagent can't coordinate workstreams; its parent chat can"
        rt = self._runtime()
        try:
            # A workstream of this profile whose coordinator is in another one is found in that one's registry.
            return rt.locate(sid)
        except sqlite3.Error as exc:
            raise Undecided(f"the workstreams registry couldn't be opened ({type(exc).__name__}: {exc}); nothing was"
                            " done, try again") from exc

    def _own(self, rt: Runtime, sid: str, me: Workstream | None, ref: str, *,
             write: bool) -> tuple[Workstream | None, str | None]:
        ws = rt.store.get(ref)
        if ws is None:
            return None, f"no workstream {ref!r}"
        if write:
            if me is not None:
                return None, ("a workstream can't steer, stop, close or clean up work; say what you need in your"
                              " report")
            if ws.coordinator_sid != sid:
                return None, f"{ws.ref} belongs to another chat"
        else:
            coord = me.coordinator_sid if me is not None else sid
            if ws.coordinator_sid != coord:
                return None, f"{ws.ref} belongs to another chat"
        return ws, None

    # -- tools ---------------------------------------------------------------------------------------------

    @_refusing
    def work_start(self, args: dict, session_id: str | None = None, parent_agent: Any = None,
                   **_: Any) -> str:
        args = _unwrap(args, "work_start")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        if me is not None:
            return _err("a workstream can't start workstreams; say in your report what else is needed")
        title = " ".join(str(args.get("title") or "").split())[:120]
        instructions = str(args.get("instructions") or "").strip()
        if not title or not instructions:
            return _err("title and instructions are required")
        cwd = os.path.expanduser(str(args.get("cwd") or "").strip()) or self._session_cwd() or str(Path.home())
        if not os.path.isdir(cwd):
            return _err(f"folder not found: {cwd}")
        cwd = str(Path(cwd).resolve())
        notify = str(args.get("notify") or "wake")
        if notify not in ("wake", "digest"):
            return _err("notify must be 'wake' or 'digest'")
        # What the session runs on decides no identity or permission: a setting it can't read is the profile's.
        reasoning, refusal = _reasoning(args.get("reasoning"), rt.setting("reasoning"))
        if refusal:
            return _err(refusal, accepted=list(REASONING))
        skills, refusal = _skills(args.get("skills"))
        if refusal:
            return _err(refusal)
        # The profile its session runs in decides whose SOUL, memory and config it gets: a setting that can't be read
        # refuses (strict), so the start never falls back to this chat's profile.
        reviews, refusal = self._author_idle(rt, sid, me, args.get("reviews"))
        if refusal:
            return _err(refusal)
        asked = args.get("profile")
        home, refusal = profiles.target(rt.setting("profile", strict=True) if asked is None else asked, rt.home)
        if refusal:
            return _err(refusal)
        where = f" in profile {profiles.name_of(home)!r}" if home else ""

        open_ws = rt.store.for_coordinator(sid)
        if not args.get("new"):
            same = [w for w in open_ws if _norm(w.title) == _norm(title)]
            if same:
                return _err("an open workstream already has this title; send it the work with work_send, or pass"
                            " new=true", similar=[_summary(w) for w in same])
        active = [w for w in open_ws if w.is_active]
        limit = int(rt.setting("max_running", strict=True))
        if len(active) >= limit:
            return _err(f"this chat already has {len(active)} running workstreams (limit {limit}); wait for one,"
                        " stop one, or send the work to one with work_send", running=[_summary(w) for w in active])

        git_root = gitops.repo_root(cwd)
        own_worktree = bool(args.get("worktree"))
        if own_worktree and not git_root:
            return _err(f"worktree needs a git repository; {cwd} isn't in one")
        others = [w for w in rt.store.all_open() if w.is_active and git_root and w.git_root == git_root]
        launch = {"model": str(args.get("model") or ""), "provider": str(args.get("provider") or ""),
                  "reasoning": reasoning, "skills": skills}
        warned: list[str] = []
        gateway = rt.gateway_for(str(home or ""))
        if own_worktree or len(skills) > 1 or home:
            # The gateway can accept a mixed list and silently skip names. With one name per check,
            # its unknown_skill refusal identifies the unresolved request, including plugin skills. In another
            # profile the check also proves the gateway serves it, and judges the options with that profile's config.
            checks = [(skill,) for skill in skills] or [()]
            missing_skills: list[str] = []
            skill_refusal: GatewayError | None = None
            no_workstream = "no worktree, branch or registry row was created"
            try:
                for names in checks:
                    try:
                        warned.extend(self._check_launch(gateway, cwd, {**launch, "skills": names}))
                    except GatewayError as exc:
                        if len(skills) < 2 or refusal_reason(exc) != "unknown_skill":
                            raise
                        missing_skills.extend(names)
                        skill_refusal = exc
            except GatewayError as exc:
                return _err(f"couldn't start the workstream{where}: {exc}", code=exc.code,
                            notes=[*warned, no_workstream])
            except Exception as exc:  # report, never raise into the agent loop
                logger.warning("workstreams: work_start failed", exc_info=True)
                return _err(f"couldn't start the workstream{where}: {type(exc).__name__}: {exc}",
                            notes=[*warned, no_workstream])
            if skill_refusal is not None:
                names_text = ", ".join(repr(name) for name in missing_skills)
                return _err(f"couldn't start the workstream{where}: unknown_skill: {names_text}",
                            code=skill_refusal.code, missing_skills=missing_skills, notes=[*warned, no_workstream])
        ws = rt.store.create(coordinator_sid=sid, title=title, instructions=instructions, cwd=cwd,
                             git_root=git_root, notify=notify, home=str(home or ""), reviews=reviews,
                             **launch)
        notes = list(warned)
        work_dir = cwd
        if own_worktree:
            try:
                path, branch = gitops.add_worktree(git_root, ws.ref, title)
            except (gitops.WorktreeError, OSError) as exc:
                rt.store.update(ws.ref, status="failed", error=str(exc), closed_at=time.time())
                return _err(f"couldn't create the worktree: {exc}", ref=ws.ref, notes=warned)
            ws = rt.store.update(ws.ref, worktree=path, branch=branch) or ws
            work_dir = path
            notes.append(f"when {ws.ref}'s branch is to be merged, {texts.MERGE_CARE}")
            # Before session.create, which reads the list. Trust comes from the primary checkout, never from the
            # worktree a start may run in.
            if note := trust.trust_worktree(rt.home, rt.store, ws.ref, gitops.main_checkout(git_root), path,
                                            profile_home=home):
                notes.append(note)
        elif others:
            notes.append("other running workstreams use this repository: " + ", ".join(o.ref for o in others)
                         + " (their brief and this one say to leave each other's changes alone; worktree=true"
                           " isolates them)")

        brief_text = texts.brief(ws, others_in_repo=others)
        session_ref = ""
        try:
            with rt.gateway_for(ws.home).connection() as conn:
                # The workstream's session.create. What the session runs with comes from the registry row.
                # Titled creates can return an existing chat. Each coordinator registry has its own W1.
                label = f"{ws.ref} · {title}"
                naming = {"request_id": uuid.uuid4().hex} if ws.home else {"title": texts.chat_title(label)}
                created = conn.create_session(cwd=work_dir, **naming, model=ws.model,
                                              provider=ws.provider, reasoning=ws.reasoning, skills=ws.skills,
                                              version=VERSION)
                session_ref = str(created.get("stored_session_id") or created.get("session_id") or "")
                rt.store.update(ws.ref, session_id=session_ref)
                if ws.home:  # before the session hears anything: that profile's hooks find the row through it
                    rt.link(ws.home, session_ref)
                    try:
                        conn.mutate(session_ref, "rename", created,
                                    {"title": texts.chat_title(f"[{profiles.name_of(rt.home)}] {label}")})
                    except GatewayError as exc:
                        notes.append(f"its chat is untitled ({exc}); open it with @session:{session_ref}")
                conn.submit(session_ref, brief_text, f"{ws.ref}-brief-{ws.id}", queued=True)
        except GatewayError as exc:
            left = self._start_failed(rt, ws, session_ref, str(exc)[:500])
            return _err(f"couldn't start the workstream{where}: {exc}", code=exc.code, ref=ws.ref,
                        notes=[*warned, *left])
        except Exception as exc:  # report, never raise into the agent loop
            logger.warning("workstreams: work_start failed", exc_info=True)
            left = self._start_failed(rt, ws, session_ref, type(exc).__name__)
            return _err(f"couldn't start the workstream{where}: {type(exc).__name__}: {exc}", ref=ws.ref,
                        notes=[*warned, *left])
        if not _project_confirmed(created):
            notes.append(f"Hermes did not confirm a Desktop Project for {ws.ref}'s folder {work_dir} in the profile it"
                         f" opened in ({profiles.name_of(ws.home or rt.home)}); that is not a sign that none exists,"
                         " and the workstream started as usual")
        ws = rt.store.update(ws.ref, status="running") or ws
        return _ok(started=_summary(ws), notes=notes,
                   next=("It reports back here when its turn ends. Tell the user it started and that they can open"
                         " it from the sidebar or the link."))

    def _author_idle(self, rt: Runtime, sid: str, me: Workstream | None, asked: Any) -> tuple[str, str | None]:
        """(the author's ref, None) for a review that names its author with ``reviews``; ("", None) when it names none.
        A review starts only once the author is idle: an author in a turn or waiting for the user still changes the
        PR. A ref that is not a workstream of this chat is refused, and omitting ``reviews`` is the way out when
        the PR has no author here: nothing is blocked then."""
        if asked is None or (isinstance(asked, str) and not asked.strip()):
            return "", None
        if not isinstance(asked, str):
            return "", "reviews must be the ref of the workstream that wrote the PR, e.g. W3"
        author, refusal = self._own(rt, sid, me, asked, write=True)
        if refusal or author is None:
            return "", (f"{refusal or 'not found'}: reviews names the workstream of this chat that wrote the PR;"
                        " leave it out when no workstream of this chat did, and nothing is held")
        if unfinished := _unfinished(author):
            return "", (f"{unfinished}, and a review starts when its author has finished everything: {_FINISH_AUTHOR}"
                        " Or leave reviews out when nothing of this chat's should be held")
        return author.ref, None

    @staticmethod
    def _check_launch(gateway: Gateway, cwd: str, launch: dict[str, Any]) -> list[str]:
        """Have the gateway judge a launch check before the workstream is created, in the profile the workstream
        will run in (``gateway``).

        session.create has no dry run, so this creates a hidden chat with the same options and deletes it
        at once. It raises what the gateway raised when it refuses the options or can't be reached. When
        the delete fails, the options still passed: the start goes on, and the returned note names the chat."""
        with gateway.connection() as conn:
            probe = conn.create_session(cwd=cwd, hidden=True, version=VERSION, **launch)
            probe_id = str(probe.get("stored_session_id") or probe.get("session_id") or "")
            try:
                conn.mutate(probe_id, "delete", probe)
                return []
            except Exception as exc:  # the options passed; a leftover chat is only said
                logger.info("workstreams: couldn't delete the launch check chat %s", probe_id, exc_info=True)
                failed = f"{type(exc).__name__}: {exc}"
        if Tools._gone(gateway, probe_id):
            return []
        return [f"the delete of the hidden chat that checked the launch options failed ({failed}), so it may still"
                f" be there: @session:{probe_id}"]

    @staticmethod
    def _start_failed(rt: Runtime, ws: Workstream, session_id: str, error: str) -> list[str]:
        """Record a start that failed after its row was written; returns what it left, as notes.

        The row stays as the record of the attempt, failed and closed. A chat that was created is deleted
        and, once the gateway confirms it, taken off the row. A worktree stays, and the row keeps pointing at it."""
        ws = rt.store.update(ws.ref, status="failed", error=error, closed_at=time.time()) or ws
        notes: list[str] = []
        if session_id:
            if Tools._discard(rt.gateway_for(ws.home), session_id):
                rt.store.update(ws.ref, session_id="")
            else:
                notes.append(f"the delete of its half-started chat failed, so it may still be there:"
                             f" @session:{session_id}")
        if ws.worktree and not _worktree_state(ws):
            notes.append(f"its worktree {ws.worktree} (branch {ws.branch}) stays: the start failed after it was"
                         " created, and work_start removes nothing")
        undo = trust.untrust_worktree(rt.home, rt.store, ws.ref, confirm=True, profile_home=_home(ws))
        if undo.get("trust") == "untrusted":
            notes.append(f"its worktree was taken off {trust.KEY} again, since the start failed")
        for key in ("trust_note", "trust_error"):
            if undo.get(key):
                notes.append(undo[key])
        return notes

    @staticmethod
    def _discard(gateway: Gateway, session_id: str) -> bool:
        """Delete a half-started chat. True: the gateway no longer has it. False: it may still be there."""
        try:
            with gateway.connection() as conn:
                snap = conn.resume(session_id)
                conn.mutate(session_id, "delete", snap)
            return True
        except GatewayError as exc:
            if refusal_reason(exc) == "not_found":
                return True
            logger.info("workstreams: couldn't delete half-started session %s", session_id, exc_info=True)
        except Exception:  # best effort; the failed row says what happened
            logger.info("workstreams: couldn't delete half-started session %s", session_id, exc_info=True)
        return Tools._gone(gateway, session_id)

    @staticmethod
    def _gone(gateway: Gateway, session_id: str) -> bool:
        """True when the gateway says it has no such chat. Asked after a delete that answered with an error,
        because a delete can go through and still fail afterwards. Any other answer, or none, is False."""
        try:
            with gateway.connection() as conn:
                conn.resume(session_id)
        except GatewayError as exc:
            return refusal_reason(exc) == "not_found"
        except Exception:  # noqa: BLE001 - unknown, so not gone
            return False
        return False

    @_refusing
    def work_send(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_send")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        ws, refusal = self._own(rt, sid, me, str(args.get("ref") or ""), write=True)
        if refusal or ws is None:
            return _err(refusal or "not found")
        text = str(args.get("text") or "").strip()
        if not text:
            return _err("text is required")
        how = str(args.get("how") or "auto").strip().lower()
        if how not in HOW:
            return _err("how must be auto, steer, queue or redirect")
        if not ws.session_id:
            return _err(f"{ws.ref} never got a chat (it failed to start: {ws.error or 'unknown'})")
        # Its own turn waiting for the user's answer is not new work: that answer still gets through.
        if ws.status != "waiting" and (holders := rt.store.reviewing(ws.ref)):
            names = ", ".join(w.ref for w in holders)
            return _err(f"{ws.ref} is parked: {names} reviews its PR. Guidance for {ws.ref} waits for the verdict"
                        f" and goes into a new round, in a new workstream (work_start). {ws.ref} takes work again"
                        f" when {names} delivers its verdict (a turn that ends STATUS: done, or a turn that fails),"
                        f" is stopped with"
                        f" work_stop or is closed. A turn that ends needs-input or in-progress is no verdict,"
                        f" nor is an interruption in its chat a stop. If {names} is lost (paused, or waiting and never"
                        f" coming back), work_stop {names} or"
                        f" work_close {names} lets go", held_by=[w.ref for w in holders])
        if ws.reviews and not ws.is_active and (author := rt.store.get(ws.reviews)) is not None \
                and (unfinished := _unfinished(author)):
            return _err(f"{ws.ref} reviews {author.ref}'s PR and can't start a turn: {unfinished}. A review runs"
                        f" only once its author has finished everything: {_FINISH_AUTHOR} A new review of"
                        f" the next round is a new work_start", author=author.ref)
        if ws.closed_at is None and ws.is_active:
            limit_ok = True
        else:
            active = [w for w in rt.store.for_coordinator(sid) if w.is_active]
            limit_ok = len(active) < int(rt.setting("max_running", strict=True))
        if not limit_ok:
            return _err("too many running workstreams to wake this one; wait for one or stop one")
        notes: list[str] = []
        pending = _notice(ws.pending_notice)  # a recreation an earlier send couldn't deliver
        if pending:
            notes.append("it still has to hear that its worktree was recreated (an earlier send didn't reach it);"
                         " this text carries that notice")
        if ws.worktree and not os.path.isdir(ws.worktree):
            # work_cleanup (or a person) removed its worktree, and its session still runs there: put it back
            # at the same path, on a fresh branch from the up-to-date default branch, before it hears anything.
            old = ws.branch
            try:
                branch, base = gitops.recreate_worktree(ws.git_root, ws.worktree, ws.branch)
            except (gitops.WorktreeError, OSError, subprocess.SubprocessError) as exc:
                return _err(f"{ws.ref}'s worktree {ws.worktree} is gone and couldn't be recreated: {exc}")
            gone = "was merged and removed by work_cleanup" if ws.cleaned_at else "is no longer checked out there"
            pending = {
                "head": (f"(The workstreams plugin recreated your worktree {ws.worktree} on a fresh branch"
                         f" {branch!r} from {base}; your earlier branch {old!r} {gone}. Commit on the new branch.)"),
                "recreated": {"path": ws.worktree, "branch": branch, "from": base, "previous_branch": old}}
            # Kept until a send is delivered, so a failed delivery doesn't lose it.
            rt.store.set_pending_notice(ws.ref, json.dumps(pending, ensure_ascii=False))
            ws = rt.store.update(ws.ref, branch=branch) or ws
            rt.store.set_cleaned(ws.ref, None)
            notes.append(f"its worktree was gone, so it was recreated at {ws.worktree} on a fresh branch {branch}"
                         f" from {base}")
            if note := trust.trust_worktree(rt.home, rt.store, ws.ref, gitops.main_checkout(ws.git_root),
                                            ws.worktree, profile_home=_home(ws)):
                notes.append(note)
        head = f"{pending['head']}\n" if pending.get("head") else ""
        message = f"{texts.COORDINATOR_TAG}\n{head}{text}"
        submission_id = f"{ws.ref}-send-{uuid.uuid4().hex[:12]}"
        try:
            with rt.gateway_for(ws.home).connection() as conn:
                asked = time.time()
                snap = conn.resume(ws.session_id)
                if not snap.get("running"):
                    ws = _settle_idle(rt, ws, asked)
                pause = _pause(rt, ws, snap)
                outcome = self._deliver(conn, ws, snap, message, how, submission_id, notes, paused=bool(pause))
        except GatewayError as exc:
            extra = {"worktree_recreated": pending["recreated"]} if pending.get("recreated") else {}
            return _err(f"couldn't reach {ws.ref}: {exc}", code=exc.code, notes=notes, **extra)
        if outcome in ("steered", "redirected", "queued", "started", "paused"):
            if pending:
                rt.store.set_pending_notice(ws.ref, "")
            ws = rt.store.update(ws.ref, status="running", expect_turn=REPORT_OWED, waiting_on="", closed_at=None,
                                 error="") or ws
        extra = {"worktree_recreated": pending["recreated"]} if pending.get("recreated") else {}
        return _ok(outcome=outcome, meaning=OUTCOMES.get(outcome, ""), notes=notes, **extra,
                   workstream=_summary(ws, pause=pause))

    @staticmethod
    def _deliver(conn: Any, ws: Workstream, snap: dict, message: str, how: str, submission_id: str,
                 notes: list[str], *, paused: bool = False) -> str:
        """Put ``message`` in front of the workstream the way ``how`` asks; returns the outcome."""
        sid = ws.session_id
        if paused:  # the gateway reports such a chat as not running, and its queue holds whatever it is sent
            conn.submit(sid, message, submission_id, queued=True)
            if how in ("steer", "redirect"):
                notes.append(f"its chat is paused, so there was no turn to {how}; the text was queued")
            return "paused"
        if not snap.get("running"):
            conn.submit(sid, message, submission_id, queued=True)
            if how in ("steer", "redirect"):
                notes.append(f"it wasn't running, so there was no turn to {how}; this started a new one")
            return "started"
        if ws.status == "waiting":
            notes.append(f"its turn is waiting for the user's {ws.waiting_on or 'input'} in its own chat; the text"
                         " reaches it only after that is answered")
        if how == "queue":
            conn.submit(sid, message, submission_id, queued=True)
            if long := texts.long_turn_note(ws):
                notes.append(long)
            return "queued"
        verb = "redirect" if how == "redirect" else "steer"
        try:
            ack = conn.correct(sid, message, execution_generation(snap), how=verb) or {}
        except GatewayError as exc:
            reason = refusal_reason(exc)
            if exc.code not in CORRECTION_FALLBACK_CODES and reason not in CORRECTION_FALLBACK:
                raise
            return Tools._fall_back(conn, ws, message, submission_id, notes,
                                    f"the gateway refused the {verb} ({reason})")
        status = str(ack.get("status") or "")
        if status == "redirected":
            return "redirected"
        if status == "queued":  # session.steer's ack: the running turn's agent holds it for its next step
            if verb == "redirect":
                notes.append("the turn had no step to cut short yet, so the text was handed to it as a steer")
            return "steered"
        if status == "rejected" and ack.get("delivered") is False:
            return Tools._fall_back(conn, ws, message, submission_id, notes, f"no live agent took the {verb}")
        if status == "rejected":
            notes.append("the gateway answered 'rejected' after the text may have reached the agent, so it was not"
                         " sent again (a second copy could run twice); check with work_read before resending")
            return "rejected"
        notes.append(texts.clip(f"unexpected answer from the gateway: {ack!r}", 300))
        return status or "unknown"

    @staticmethod
    def _fall_back(conn: Any, ws: Workstream, message: str, submission_id: str, notes: list[str], why: str) -> str:
        """A correction no agent saw goes out as a queued prompt, and the outcome says so."""
        conn.submit(ws.session_id, message, submission_id, queued=True)
        notes.append(f"{why}, so it was queued instead: it runs when the current turn ends (at once if that turn"
                     " has just ended)")
        if long := texts.long_turn_note(ws):
            notes.append(long)
        return "queued"

    @_refusing
    def work_read(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_read")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        ws, refusal = self._own(rt, sid, me, str(args.get("ref") or ""), write=False)
        if refusal or ws is None:
            return _err(refusal or "not found")
        chars = 4000 if (raw_chars := args.get("chars")) is None else _integer(raw_chars)
        if chars is None:
            return _err(f"chars must be a whole number; got {texts.clip(repr(raw_chars), 80)}")
        chars = max(200, min(20000, chars or 4000))
        offset = None if (raw := args.get("offset")) is None else _integer(raw)
        if raw is not None and (offset is None or offset < 0):
            return _err(f"offset must be a whole number of 0 or more; got {texts.clip(repr(raw), 80)}")
        expected = args.get("text_version")
        if expected is not None and not isinstance(expected, str):
            return _err(f"text_version must be a string or null; got"
                        f" {texts.clip(repr(expected), 80)}")
        ws, settled = rt.store.get_with_report(ws.ref)
        if ws is None:
            return _err("not found")
        report = settled or ws.last_report
        latest = ws.last_report if settled and ws.last_report != settled else ""
        version = _text_version(report, latest)
        if expected and expected != version:
            return _err(f"text_version {expected} does not match {ws.ref}'s current text_version; restart at"
                        " offset 0 without text_version",
                        text_changed=True)
        out = _summary(ws)
        if report:
            out.update(_page("report", report, chars, offset))
        if latest:
            out.update(_page("latest_reply", latest, chars, offset))
        out["text_version"] = version
        out["instructions"] = texts.excerpt(ws.instructions, 1500)
        if args.get("transcript") and ws.session_id:
            try:
                with rt.gateway_for(ws.home).connection() as conn:
                    page = conn.transcript(ws.session_id, limit=TRANSCRIPT_ROWS, order="latest") or {}
                    # session.transcript carries `running` only for a delegated child's read; the session's
                    # own is the `running` of its session.resume snapshot.
                    try:
                        asked = time.time()
                        snapshot = conn.resume(ws.session_id)
                        out["running"] = bool(snapshot.get("running"))
                        if pause := _pause(rt, ws, snapshot):
                            out.update(status=PAUSED_STATUS, paused=pause)
                        if not out["running"] and ws.in_turn:
                            ws = _settle_idle(rt, ws, asked)
                            out["progress"] = texts.progress(ws)
                    except GatewayError as exc:
                        out["running"], out["running_error"] = None, str(exc)
                rows = [r for r in map(texts.transcript_row, page.get("rows") or []) if r is not None]
                out["last_messages"] = rows[-TRANSCRIPT_MAX:]
            except GatewayError as exc:
                out["transcript_error"] = str(exc)
        return _ok(workstream=out)

    @_refusing
    def work_list(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_list")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        coord = me.coordinator_sid if me is not None else sid
        rows = rt.store.for_coordinator(coord, include_closed=bool(args.get("include_closed")))
        pauses, unchecked = self._pauses(rt, rows)
        listings: Listings = {}
        shown = [_summary(w, listings=listings, pause=pauses.get(w.ref)) for w in rows]
        holders: dict[str, list[str]] = {}
        for w in rows:
            if w.holds_review:
                holders.setdefault(w.reviews, []).append(w.ref)
        for w, entry in zip(rows, shown, strict=True):
            if w.ref in holders and w.status != "waiting":
                entry["parked_by_review"] = holders[w.ref]
        out: dict[str, Any] = {"workstreams": shown, "limit_running": int(rt.setting("max_running"))}
        if unchecked:
            out["gateway_note"] = (f"couldn't check {', '.join(unchecked)} with the gateway (the listing gives it"
                                   f" {LIST_CHECK_S:g}s in all): a pause on a turn a gateway restart lost would not"
                                   " show, so the status there is the registry's")
        return _ok(**out)

    @staticmethod
    def _pauses(rt: Runtime, rows: list[Workstream]) -> tuple[dict[str, dict], list[str]]:
        """({ref: pause}, refs the gateway couldn't be asked about) for the open workstreams the registry has in a turn:
        a chat paused on a turn a gateway restart lost reads as running there, since its turn never ended. All of it
        ends by one deadline, ``LIST_CHECK_S`` from now: the listing runs in the coordinator's turn."""
        deadline = time.monotonic() + LIST_CHECK_S
        pauses: dict[str, dict] = {}
        unchecked: list[str] = []
        by_home: dict[str, list[Workstream]] = {}
        for ws in rows:
            if ws.session_id and ws.closed_at is None and (ws.status in ACTIVE_STATUSES or ws.in_turn):
                by_home.setdefault(ws.home, []).append(ws)
        for home, group in by_home.items():
            answered: set[str] = set()
            try:
                with rt.gateway_for(home).connection(deadline) as conn:
                    for ws in group:
                        try:
                            snapshot = conn.resume(ws.session_id)
                        except GatewayError:
                            continue
                        answered.add(ws.ref)
                        if pause := _pause(rt, ws, snapshot):
                            pauses[ws.ref] = pause
            except Exception:  # the listing stands without the check; the note says so
                logger.info("workstreams: couldn't check for paused chats", exc_info=True)
            unchecked.extend(ws.ref for ws in group if ws.ref not in answered)
        return pauses, unchecked

    @_refusing
    def work_stop(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_stop")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        ws, refusal = self._own(rt, sid, me, str(args.get("ref") or ""), write=True)
        if refusal or ws is None:
            return _err(refusal or "not found")
        if not ws.session_id:
            return _err(f"{ws.ref} has no chat")
        try:
            with rt.gateway_for(ws.home).connection() as conn:
                asked = time.time()
                snap = conn.resume(ws.session_id)
                if not snap.get("running"):
                    _settle_idle(rt, ws, asked)
                    # A review that is not running holds its author until it is stopped: stopping it is how a lost
                    # one (waiting, or paused on a lost turn) lets go.
                    released = ws.holds_review
                    rt.store.update(ws.ref, status="interrupted" if released
                                    else "idle" if ws.status in ("running", "starting") else ws.status,
                                    expect_turn=REPORT_CARRIED if ws.expect_turn else 0, stopped_at=time.time())
                    extra = {"released": ws.reviews} if released else {}
                    return _ok(outcome="not running", workstream=_summary(rt.store.get(ws.ref) or ws), **extra)
                conn.interrupt(ws.session_id, execution_generation(snap))
        except GatewayError as exc:
            return _err(f"couldn't stop {ws.ref}: {exc}", code=exc.code)
        # Stopping it doesn't pay the report it owes: a turn that finishes later still reaches this chat.
        ws = rt.store.update(ws.ref, status="interrupted", expect_turn=REPORT_CARRIED if ws.expect_turn else 0,
                             stopped_at=time.time()) or ws
        return _ok(outcome="stopped", workstream=_summary(ws))

    @_refusing
    def work_close(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_close")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        ws, refusal = self._own(rt, sid, me, str(args.get("ref") or ""), write=True)
        if refusal or ws is None:
            return _err(refusal or "not found")
        notes = []
        if args.get("archive") and ws.session_id:
            try:
                with rt.gateway_for(ws.home).connection() as conn:
                    asked = time.time()
                    snap = conn.resume(ws.session_id)
                    if snap.get("running"):
                        return _err(f"{ws.ref} is still running; stop it first")
                    ws = _settle_idle(rt, ws, asked)
                    conn.mutate(ws.session_id, "archive", snap, {"archived": True})
                notes.append("chat archived")
            except GatewayError as exc:
                notes.append(f"couldn't archive the chat: {exc}")
        listings: Listings = {}
        if ws.worktree:
            notes.append(self._close_note(rt, ws, listings))
        ws = rt.store.update(ws.ref, closed_at=time.time(), expect_turn=0) or ws
        return _ok(closed=_summary(ws, listings=listings), notes=notes)

    @staticmethod
    def _close_note(rt: Runtime, ws: Workstream, listings: Listings) -> str:
        """What closing left of ``ws``'s worktree, from the disk and git, not from the registry."""
        state = _worktree_state(ws, listings)
        if state == "gone":
            by = " (work_cleanup removed it)" if ws.cleaned_at else ""
            has_branch = gitops.has_branch(ws.git_root, ws.branch) if ws.git_root and ws.branch else None
            branch = ""  # git couldn't say
            if has_branch is True:
                branch = f"; its local branch {ws.branch} is still there"
            elif has_branch is False:
                branch = f", and so was its local branch {ws.branch}"
            return (f"nothing was deleted by this close: its worktree {ws.worktree} was already gone{by}{branch}."
                    " work_send recreates the worktree on a fresh branch.")
        if state == "unlisted":
            return (f"nothing was deleted: the folder {ws.worktree} is still on disk, but git no longer lists it"
                    f" as a worktree of {ws.git_root}, so work_cleanup will leave it alone.")
        # The wait only words the note, and the close may already have archived the chat: a failed read
        # leaves the number out instead of refusing after the fact.
        try:
            wait = f"{_cleanup_hours(rt):g} h after the last turn (cleanup_after_hours)"
        except Undecided:
            wait = "cleanup_after_hours after the last turn"
        return (f"nothing was deleted: its worktree {ws.worktree} (branch {ws.branch}) stays. Once the"
                f" branch is merged, work_cleanup can remove both later (a dry run first); it waits {wait}, so"
                " the memory and skill review can still read the repo. work_send recreates a removed worktree.")

    # -- cleanup -----------------------------------------------------------------------------------------

    @_refusing
    def work_cleanup(self, args: dict, session_id: str | None = None, parent_agent: Any = None, **_: Any) -> str:
        args = _unwrap(args, "work_cleanup")
        caller = self._caller(session_id, parent_agent)
        if isinstance(caller, str):
            return _err(caller)
        rt, sid, me = caller
        if me is not None:
            return _err("a workstream can't clean up work; say in your report what should go")
        ref = str(args.get("ref") or "").strip()
        if ref:
            ws, refusal = self._own(rt, sid, me, ref, write=True)
            if refusal or ws is None:
                return _err(refusal or "not found")
            targets = [ws]
        else:
            targets = [w for w in rt.store.for_coordinator(sid, include_closed=True, limit=500)
                       if w.closed_at is not None and w.worktree]
        confirm = _flag(args.get("confirm"))
        hours = _cleanup_hours(rt)
        bases: dict[str, str] = {}  # one fetch of the default branch per repository per call
        results = [self._cleanup_one(rt, ws, hours=hours, confirm=confirm, bases=bases) for ws in targets]
        if not confirm:
            todo = [what for what, marked in (
                ("remove the ones marked 'would remove'", any(r["action"] == "would remove" for r in results)),
                (f"take the ones marked 'would untrust' off {trust.KEY}",
                 any(r.get("trust") == "would untrust" for r in results))) if marked]
            nxt = (f"Nothing was removed. Call work_cleanup again with confirm=true to {' and '.join(todo)}."
                   if todo else "Nothing to remove.")
        else:
            nxt = "Removed what passed every check; the rest stays, with the reason."
        if any(r.get("trust_note") for r in results):
            nxt += f" Entries in {trust.KEY} that stay for the user are named in each item's trust_note."
        return _ok(dry_run=not confirm, cleanup_after_hours=hours, workstreams=results, next=nxt)

    @staticmethod
    def _cleanup_one(rt: Runtime, ws: Workstream, *, hours: float, confirm: bool, bases: dict[str, str]) -> dict:
        """Decide (and with ``confirm`` do) the removal of one workstream's worktree and branch.

        One check, ``_blockers``, runs twice: before the slow merge checks (fetch, gh) and again right
        before the removal, against what the first pass saw. Any difference keeps the worktree."""
        item: dict[str, Any] = {"ref": ws.ref, "title": ws.title, "worktree": ws.worktree, "branch": ws.branch}
        if not ws.worktree:
            return {**item, "action": "keep", "reasons": ["it has no worktree of its own"]}
        if not os.path.isdir(ws.worktree):
            done = " (work_cleanup removed it)" if ws.cleaned_at else ""
            reasons = [f"its worktree is already gone{done}"]
            if ws.closed_at is None:
                record = rt.store.trust_record(ws.ref)
                if record and record[1] in (trust.OWNED, trust.PENDING):
                    reasons.append(f"it is still open, so its entry {record[0]} in {trust.KEY} stays; close it with"
                                   " work_close first")
                return {**item, "action": "none", "reasons": reasons}
            return {**item, "action": "none", "reasons": reasons,
                    **trust.untrust_worktree(rt.home, rt.store, ws.ref, confirm=confirm, profile_home=_home(ws))}
        keep, seen, tip = Tools._blockers(rt, ws, hours)
        if keep:
            return {**item, "action": "keep", "reasons": keep}
        root = seen.git_root
        if root not in bases:
            bases[root] = gitops.refresh_default(root)
        is_merged, how = gitops.merged(root, seen.branch, tip, bases[root])
        if not is_merged:
            return {**item, "action": "keep", "reasons": [how]}
        item["merged"] = how
        # Merged is a fact about this commit: the second pass keeps it true by requiring the same commit.
        keep, _, _ = Tools._blockers(rt, seen, hours, seen_tip=tip)
        if keep:
            return {**item, "action": "keep", "reasons": keep}
        if not confirm:
            return {**item, "action": "would remove",
                    **trust.untrust_worktree(rt.home, rt.store, ws.ref, confirm=False, profile_home=_home(ws))}
        result = gitops.remove(root, str(Path(seen.worktree).resolve()), seen.branch, tip)
        if result.removed_worktree:
            rt.store.set_cleaned(ws.ref, time.time())
            item.update(trust.untrust_worktree(rt.home, rt.store, ws.ref, confirm=True, profile_home=_home(ws)))
        if result.removed_worktree and result.removed_branch:
            return {**item, "action": "removed"}
        if result.removed_worktree:
            return {**item, "action": "removed worktree", "reasons": [f"its branch stays: {result.error}"]}
        return {**item, "action": "keep", "reasons": [f"git refused: {result.error}"]}

    _SEEN_FIELDS = ("session_id", "status", "closed_at", "worktree", "branch", "git_root", "turn_started_at",
                    "turn_ended_at", "last_activity_at", "tool_calls")

    @staticmethod
    def _blockers(rt: Runtime, ws: Workstream, hours: float, *,
                  seen_tip: str | None = None) -> tuple[list[str], Workstream, str]:
        """Every reason not to remove ``ws``'s worktree and branch right now; empty when it may go.

        Returns (reasons, the registry row it judged, the branch's commit). It covers: closed; the
        worktree is the plugin's own (``<repo>/.worktrees/``, a ``ws/...`` branch), still on that branch
        and clean; the branch's commit; the chat idle (gateway) with no answer pending; and the wait after
        the last turn. With ``seen_tip`` it is the second pass: ``ws`` is the row the first pass returned,
        and any change since then (a turn, a tool call, another commit or branch) is a reason too."""
        row = rt.store.get(ws.ref) or ws
        reasons: list[str] = []
        if seen_tip is not None and any(getattr(row, f) != getattr(ws, f) for f in Tools._SEEN_FIELDS):
            reasons.append("it was active during the checks; try again later")
        if row.closed_at is None:
            reasons.append("it is still open; close it with work_close first")
        # The registry's word on "running" is a hint: a turn whose end no hook saw (a gateway crash, the
        # plugin disabled meanwhile) would read as running forever. The gateway decides below.
        maybe_running = row.status in ACTIVE_STATUSES or row.in_turn
        if not maybe_running and (why := Tools._too_recent(row, hours, time.time())):
            reasons.append(why)
        root, tip = row.git_root, ""
        path = Path(row.worktree).resolve()
        if not root or path.parent != (Path(root).resolve() / gitops.WORKTREES_DIR) \
                or not row.branch.startswith(gitops.BRANCH_PREFIX):
            reasons.append("its worktree or branch isn't one the plugin created, so it is left alone")
        else:
            checked_out = gitops.worktrees(root).get(str(path))
            if checked_out is None:
                reasons.append(f"git doesn't list {path} as a worktree of {root}")
            elif checked_out != f"refs/heads/{row.branch}":
                reasons.append(f"it has {checked_out or 'a detached HEAD'} checked out, not {row.branch}")
            elif problem := gitops.dirty(str(path)):
                reasons.append(f"its worktree has {problem}")
            tip = gitops.branch_tip(root, row.branch)
            if not tip:
                reasons.append(f"its branch {row.branch} is missing")
            elif seen_tip is not None and tip != seen_tip:
                reasons.append(f"its branch {row.branch} moved during the checks")
        if reasons:
            return reasons, row, tip
        if row.session_id:
            asked = time.time()
            snap: dict = {}
            try:
                with rt.gateway_for(row.home).connection() as conn:
                    snap = conn.resume(row.session_id)
            except GatewayError as exc:
                if refusal_reason(exc) != "not_found":  # a deleted chat can't run
                    return [f"couldn't confirm its chat is idle: {exc}"], row, tip
            if snap.get("running"):
                return ["its chat is running a turn"], row, tip
            if snap.get("prompts"):
                return ["its chat is waiting for an answer"], row, tip
            if maybe_running:  # the gateway says idle: settle the stale state; the wait starts now
                row = _settle_idle(rt, row, asked)
                if row.status in ACTIVE_STATUSES:
                    row = rt.store.update(row.ref, status="idle", waiting_on="", expect_turn=0) or row
        if why := Tools._too_recent(row, hours, time.time()):
            return [why], row, tip
        return [], row, tip

    @staticmethod
    def _too_recent(ws: Workstream, hours: float, now: float) -> str:
        """Why the grace period isn't over yet; ``""`` once it is.

        The wait counts from the later of the turn's end and the last activity seen on the session,
        because Hermes's memory and skill review runs after the turn and may still read the repo. It
        never starts before the turn's end."""
        if ws.in_turn:
            return "it is running"
        ended = ws.turn_ended_at or ws.updated_at  # rows from before 0.2.0 have no turn end: the later time
        last = max(ended, ws.last_activity_at or 0.0)
        if now - last < hours * 3600:
            since = f"its last turn ended {texts.duration(now - ended)} ago"
            if last > ended:
                since += f" and it was last active {texts.duration(now - last)} ago"
            return (f"{since}, and cleanup waits {hours:g} h (cleanup_after_hours) so the memory and skill"
                    " review can still read the repo")
        return ""


def register(ctx: Any, tools: Tools) -> None:
    for name, schema in SCHEMAS.items():
        ctx.register_tool(name=name, toolset=TOOLSET, schema=schema, handler=getattr(tools, name),
                          emoji="🧵")
