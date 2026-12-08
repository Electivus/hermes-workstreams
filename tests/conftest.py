"""Load ``workstreams/`` as the package ``hermes_workstreams`` (Hermes loads a plugin as a package named by its folder),
and provide fakes for the gateway socket."""

from __future__ import annotations

import copy
import importlib.util
import re
import sys
import threading
import time
import types
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1] / "workstreams"
PKG = "hermes_workstreams"


def _load_package() -> Any:
    if PKG in sys.modules:
        return sys.modules[PKG]
    spec = importlib.util.spec_from_file_location(PKG, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[PKG] = module
    spec.loader.exec_module(module)
    return module


_load_package()

# Hermes's MAX_TITLE_LENGTH (persistence/sqlite/conversation/_store/titles.py). Past it, as a scratch gateway answered:
# session.create refuses invalid_params, and session.mutate rename crashes into the dispatcher's -32603 internal error.
HERMES_TITLE_MAX = 100


class FakeConn:
    def __init__(self, gw: FakeGateway) -> None:
        self.gw = gw

    def _rec(self, name: str, **kw: Any) -> None:
        self.gw.calls.append((name, kw))
        if name in self.gw.errors:
            raise self.gw.errors[name]
        if name in self.gw.fail_on:
            from hermes_workstreams.gateway_client import GatewayError

            raise GatewayError(f"{name}: refused", code=4001)

    def create_session(self, **kw: Any) -> dict:
        self._rec("create_session", **kw)
        if len(kw.get("title") or "") > HERMES_TITLE_MAX:
            from hermes_workstreams.gateway_client import GatewayError

            raise GatewayError("session.create: invalid_params", code=4001, data={"reason": "invalid_params"})
        with self.gw.lock:
            if kw.get("title") and (held := self.gw.titled(kw["title"])):
                return {"session_id": held, "stored_session_id": held}
            if kw.get("hidden"):  # work_start's launch check: numbered apart, so the chats tests name keep their ids
                self.gw.checks += 1
                sid = f"local-check{self.gw.checks}"
            else:
                self.gw.counter += 1
                sid = f"local-fake{self.gw.counter}"
            if kw.get("title"):
                self.gw.titles[sid] = kw["title"]
        # CanonicalSnapshotInfo: the effort the session runs at and the create request its policy froze.
        asked = {k: list(v) if k == "skills" else v for k, v in kw.items()
                 if k in ("model", "provider", "reasoning", "skills") and v}
        self.gw.sessions[sid] = {"running": False, "execution_generation": 1, "revision": 1,
                                 "info": {"reasoning_effort": asked.get("reasoning", self.gw.profile_effort),
                                          "launch_request": asked}}
        reply = {"session_id": sid, "stored_session_id": sid,
                 "info": {**self.gw.sessions[sid]["info"], "project": self.gw.project_for(kw.get("cwd") or "")}}
        return self.gw.create_reply(kw, reply) if self.gw.create_reply else reply

    def resume(self, session_id: str) -> dict:
        self._rec("resume", session_id=session_id)
        if session_id in self.gw.deleted:
            from hermes_workstreams.gateway_client import GatewayError

            raise GatewayError("session.resume: not_found", code=4001, data={"reason": "not_found"})
        return dict(self.gw.sessions.get(session_id, {"running": False, "execution_generation": 0, "revision": 0}))

    def submit(self, session_id: str, text: str, submission_id: str, *, queued: bool = True,
               hidden: bool = False) -> dict:
        self._rec("submit", session_id=session_id, text=text, submission_id=submission_id, queued=queued,
                  hidden=hidden)
        return {"status": "queued"}

    def correct(self, session_id: str, text: str, generation: int, *, how: str) -> dict:
        self._rec("correct", session_id=session_id, text=text, generation=generation, how=how)
        if self.gw.correct_ack is not None:
            return dict(self.gw.correct_ack)
        # CanonicalCorrectionAck: session.steer answers 'queued' when the running turn took the text.
        return {"status": "queued" if how == "steer" else "redirected", "text": text,
                "execution_generation": generation, "authority_epoch": 1}

    def interrupt(self, session_id: str, generation: int) -> dict:
        self._rec("interrupt", session_id=session_id, generation=generation)
        return {}

    def mutate(self, session_id: str, operation: str, snapshot: dict, payload: Any = None,
               request_id: str = "") -> dict:
        self._rec("mutate", session_id=session_id, operation=operation, payload=payload)
        from hermes_workstreams.gateway_client import GatewayError

        if session_id not in self.gw.sessions:  # SessionAuthority.authorize: a chat it can't find is not_found
            raise GatewayError("session.mutate: not_found", code=4001, data={"reason": "not_found"})
        if operation == "rename":
            title = (payload or {}).get("title") or ""
            if len(title) > HERMES_TITLE_MAX:
                raise GatewayError("session.mutate: internal error", code=-32603)
            with self.gw.lock:
                self.gw.titles[session_id] = title
        if operation == "delete":
            self.gw.sessions.pop(session_id, None)
            self.gw.deleted.add(session_id)
            if self.gw.delete_answers_error:
                raise GatewayError("session.mutate: storage_unavailable", code=5001,
                                   data={"reason": "storage_unavailable"})
        return {"session_id": session_id, "operation": operation}

    def call(self, method: str, params: dict) -> dict:
        """A method the plugin has no verb for. Only ``session.list`` is served: every chat here is open, and
        the gateway lists an open chat in its live feed, not in the stored one."""
        self._rec(method, **params)
        if method != "session.list":
            from hermes_workstreams.gateway_client import GatewayError

            raise GatewayError(f"{method}: unknown_method", code=-32601, data={"reason": "unknown_method"})
        if method in self.gw.fail_after and self.gw.names().count(method) > self.gw.fail_after[method]:
            from hermes_workstreams.gateway_client import GatewayError

            raise GatewayError(f"{method}: refused", code=4001)
        live = [{"session_id": sid, "id": sid} for sid in self.gw.sessions] if params.get("scope") == "live" else []
        return {"scope": params.get("scope"), "sessions": live}

    def transcript(self, session_id: str, *, limit: int = 20, order: str = "latest") -> dict:
        self._rec("transcript", session_id=session_id, limit=limit, order=order)
        rows = self.gw.transcript_rows
        if rows is None:
            rows = [{"role": "assistant", "text": "hello", "row_kind": "message"}]
        # StoredTranscriptResult: no `running` unless a delegated child was read.
        return {"session_id": session_id, "rows": rows, "next_cursor": None, "reset": True}


class FakeGateway:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.sessions: dict[str, dict] = {}
        self.counter = 0
        self.checks = 0
        self.fail_on: set[str] = set()
        self.fail_after: dict[str, int] = {}  # method -> how many calls of it succeed before it is refused
        self.deleted: set[str] = set()  # chats a delete removed: session.resume answers not_found for them
        self.delete_answers_error = False  # the delete goes through, then the gateway answers with an error
        self.errors: dict[str, Exception] = {}
        self.correct_ack: dict | None = None
        self.transcript_rows: list[dict] | None = None
        self.profile_effort = "medium"  # what a session created without ``reasoning`` runs at
        self.deadlines: list[float | None] = []  # what each connection() was given
        self.lock = threading.Lock()
        self.titles: dict[str, str] = {}  # chat -> its title, from session.create or a rename
        self.projects: dict[str, dict] = {}  # folder -> the ProjectRef of the profile's active Project that has it
        self.create_reply: Callable[[dict, dict], dict] | None = None  # (create's arguments, reply) -> what it answers

    def project_for(self, cwd: str) -> dict | None:
        """``info.project`` of a ``session.create`` reply, as ``hermes_cli/projects_db.py:project_for_path`` finds it
        for the session's cwd: the Project with the longest folder that is the cwd or above it, else None."""
        owners = [f for f in self.projects if cwd == f or cwd.startswith(f.rstrip("/") + "/")]
        return dict(self.projects[max(owners, key=len)]) if owners else None

    def titled(self, title: str) -> str | None:
        """The chat a titled ``session.create`` hands back instead of a new one, as Hermes resolves it
        (``gateway/session_local_title.py:resolve_titled_session``): a chat whose id is the title, else the newest
        ``"<title> #N"``, else the one with that exact title. A deleted chat no longer holds its title."""
        if title in self.sessions:
            return title
        alive = [sid for sid in self.titles if sid in self.sessions]
        numbered = [sid for sid in alive if self.titles[sid].startswith(f"{title} #")]
        exact = [sid for sid in alive if self.titles[sid] == title]
        return (numbered or exact or [None])[-1]

    @contextmanager
    def connection(self, deadline: float | None = None):
        self.deadlines.append(deadline)
        yield FakeConn(self)

    def names(self) -> list[str]:
        return [c[0] for c in self.calls]


@pytest.fixture(autouse=True)
def no_gh(monkeypatch: pytest.MonkeyPatch) -> list:
    """Tests never call the real ``gh`` (network, the developer's login). Calls are recorded; a test that
    wants an answer sets ``gitops._gh`` itself."""
    from hermes_workstreams import gitops

    seen: list = []
    monkeypatch.setattr(gitops, "_gh", lambda root, *args, **kw: seen.append(args))
    return seen


class FakeHermesConfig:
    """``hermes_cli.config`` as the plugin uses it, with ``config.yaml`` as the dict ``raw``.

    ``on_call(name)`` runs at the start of every call, for tests that act between the plugin's steps.
    ``save_fault`` makes the next save fail as Hermes's can: ``"raise"`` before the replace (a read-only file),
    ``"raise-after"`` after it (``_secure_file``), ``"noop"`` (a managed install). ``read_fault`` makes the next
    ``read_user_config_raw`` raise. ``save_gate``, when set,
    holds every save until it is set, like a held ``_CONFIG_LOCK``."""

    def __init__(self) -> None:
        self.raw: dict[str, Any] = {}
        self.log: list | None = None
        self.slow_read_s = 0.0
        self.managed = False
        self.on_call: Any = None
        self.save_fault = ""
        self.read_fault = False
        self.save_gate: threading.Event | None = None

    def _call(self, name: str) -> None:
        if self.on_call is not None:
            self.on_call(name)

    def load_config(self) -> dict[str, Any]:
        self._call("load_config")
        merged = copy.deepcopy(self.raw)
        merged.setdefault("skills", {}).setdefault("trusted_project_dirs", [])
        return merged

    def read_user_config_raw(self) -> dict[str, Any]:
        self._call("read_user_config_raw")
        if self.read_fault:
            self.read_fault = False
            raise OSError(5, "Input/output error", "config.yaml")
        data = copy.deepcopy(self.raw)
        time.sleep(self.slow_read_s)
        return data

    def save_config(self, config: dict, *, strip_defaults: bool = True, preserve_keys: Any = None,
                    merge_existing: bool = False) -> None:
        self._call("save_config")
        if self.save_gate is not None:
            self.save_gate.wait()
        if self.log is not None:
            self.log.append(("save_config", copy.deepcopy(config)))
        fault, self.save_fault = self.save_fault, ""
        if self.managed or fault == "noop":
            return
        if fault == "raise":
            raise PermissionError(1, "Operation not permitted", "config.yaml")
        if merge_existing:
            merged = copy.deepcopy(self.raw)
            for key, value in config.items():
                if isinstance(value, dict) and isinstance(merged.get(key), dict):
                    merged[key] = {**merged[key], **copy.deepcopy(value)}
                else:
                    merged[key] = copy.deepcopy(value)
            config = merged
        self.raw = copy.deepcopy(config)
        if fault == "raise-after":
            raise PermissionError(1, "Operation not permitted", "chmod config.yaml")

    def trusted(self) -> list[str]:
        return list((self.raw.get("skills") or {}).get("trusted_project_dirs") or [])


@pytest.fixture(autouse=True)
def hermes_config(monkeypatch: pytest.MonkeyPatch) -> FakeHermesConfig:
    """Tests never read or write a real ``config.yaml``, even when run by the Python that runs Hermes."""
    fake = FakeHermesConfig()
    package = types.ModuleType("hermes_cli")
    module = types.ModuleType("hermes_cli.config")
    for name in ("load_config", "read_user_config_raw", "save_config"):
        setattr(module, name, getattr(fake, name))
    package.config = module  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "hermes_cli", package)
    monkeypatch.setitem(sys.modules, "hermes_cli.config", module)
    return fake


@pytest.fixture()
def fake_gateway() -> FakeGateway:
    return FakeGateway()


class _Settings(dict):
    """The profile's settings in a test: a hook sees a change at once, as if the delivery thread had re-read them."""

    def __init__(self) -> None:
        super().__init__()
        self.changed: Callable[[], None] = lambda: None

    def __setitem__(self, key: str, value: Any) -> None:
        super().__setitem__(key, value)
        self.changed()

    def update(self, *args: Any, **kwargs: Any) -> None:
        super().update(*args, **kwargs)
        self.changed()


# What ``ctx.get_config`` refuses before it reads anything (Hermes 081854ff, hermes_cli/plugins_state.py:16-39):
# a key whose first segment is a core root, or one that isn't dot-separated plain segments. The real call raises
# ValueError for these on every call, so a test that reads one must see the same.
HOST_RESERVED_ROOTS = frozenset({"model", "plugins", "security", "settings"})
_HOST_SEGMENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


def host_get_config(settings: dict) -> Callable[[str, Any], Any]:
    """``ctx.get_config`` over ``settings``, refusing the keys Hermes refuses."""

    def get_config(key: str, default: Any = None) -> Any:
        segments = key.split(".") if isinstance(key, str) else []
        if (not segments or "/" in key or "\\" in key or segments[0].lower() in HOST_RESERVED_ROOTS
                or not all(_HOST_SEGMENT.fullmatch(s) for s in segments)):
            raise ValueError("Expected a plugin-relative config key such as 'endpoint' or 'retry.policy'; global,"
                             " cross-plugin, and traversal paths are forbidden")
        return settings.get(key, default)

    return get_config


@pytest.fixture()
def rt(tmp_path: Path, fake_gateway: FakeGateway):
    from hermes_workstreams.runtime import Runtime

    settings = _Settings()
    runtime = Runtime(tmp_path / "home", settings=host_get_config(settings), gateway=fake_gateway,
                      start_thread=False)
    settings.changed = runtime.refresh_hook_settings
    runtime.test_settings = settings  # type: ignore[attr-defined]
    return runtime
