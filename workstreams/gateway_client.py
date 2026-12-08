"""A small client for the profile gateway's documented ``hermes-gateway-v1`` socket.

Hermes documents this wire for local clients (developer-guide/programmatic-integration.md): run
``hermes gateway attach --json`` for the socket URL and a single-use ticket, dial ``/api/ws`` with
the returned subprotocols, then send JSON-RPC frames. The plugin uses it instead of reaching into
``tui_gateway.server`` internals, so it depends only on the published wire contract
(``tui_gateway/contracts/canonical_sessions.py``).

Rules that come from the contract:

- ``prompt.submit`` needs a ``submission_id``; the gateway admits a repeated id once, so a retried
  delivery never runs twice.
- A connection may only submit to, steer or stop a session it is subscribed to: ``session.create``
  subscribes it, and so does ``session.resume`` for an existing one.
- Closing the socket detaches the client; the session keeps running. Questions a turn asks while
  no client is attached (approvals, clarify) wait until someone opens the chat.
- ``session.create`` freezes ``reasoning`` and ``skills`` in the session's policy: the effort holds for
  every later turn, and the skills are rendered into its prompt once, at creation. It refuses an effort
  it can't read and a ``skills`` list that is empty or resolves to no skill.

Every call here blocks, so callers run it off the gateway's event loop (tool handlers and the
delivery thread do).
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("hermes.plugins.workstreams")

ATTACH_TIMEOUT_S = 30.0
OPEN_TIMEOUT_S = 10.0
CALL_TIMEOUT_S = 60.0
CLOSE_TIMEOUT_S = 10.0
CLIENT_NAME = "hermes-workstreams"


class GatewayError(Exception):
    """A refused or failed gateway call. ``code`` is the JSON-RPC error code when there was one."""

    def __init__(self, message: str, code: Any = None, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.data = data


@dataclass(frozen=True)
class Attach:
    url: str
    protocols: list[str]


def _hermes_command() -> list[str]:
    found = shutil.which("hermes")
    if found:
        return [found]
    return [sys.executable, "-m", "hermes_cli.main"]


def attach(home: Path, timeout: float = ATTACH_TIMEOUT_S) -> Attach:
    """The socket URL and ticket of the gateway serving ``home`` (``hermes gateway attach --json``).

    A home whose parent folder is not named ``profiles`` gets ``-p default``: without a flag, Hermes follows the
    root's sticky ``active_profile`` and would attach to that profile instead. A ``profiles/<name>`` home is used as
    given, the same test Hermes applies to a ``HERMES_HOME`` it takes without a flag."""
    env = dict(os.environ)
    env["HERMES_HOME"] = str(home)
    pin = [] if Path(home).parent.name == "profiles" else ["-p", "default"]
    try:
        done = subprocess.run([*_hermes_command(), *pin, "gateway", "attach", "--json"], capture_output=True,
                              text=True, timeout=timeout, env=env, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise GatewayError(f"gateway attach failed: {type(exc).__name__}") from exc
    try:
        data = json.loads(done.stdout or "{}")
    except json.JSONDecodeError as exc:
        raise GatewayError("gateway attach printed no JSON") from exc
    url, protocols = data.get("url"), data.get("protocols")
    if done.returncode != 0 or not url or not protocols:
        raise GatewayError(f"no gateway to attach to (state={data.get('state')!r}, reason={data.get('reason_code')!r})")
    return Attach(url=url, protocols=protocols if isinstance(protocols, list) else [protocols])


def ready(home: Path, timeout: float = 5.0) -> bool:
    """``home``'s gateway is attachable, per the control socket's public ``resolve-profile`` verb (gateway-internals):
    no ticket, WebSocket or counted client. Only a hint; delivery's ``attach`` makes the rendezvous checks."""
    home = Path(home).resolve()
    request = {"protocol": 1, "id": 1, "verb": "resolve-profile", "params": {"home": str(home)}}
    for candidate in (home, home.parent.parent) if home.parent.name == "profiles" else (home,):
        path = candidate / "gateway.sock"
        try:
            if not path.exists():
                path = Path((candidate / "gateway.sock.path").read_text(encoding="utf-8").strip())
            with socket.socket(socket.AF_UNIX) as sock:
                sock.settimeout(timeout)
                sock.connect(str(path))
                sock.sendall(json.dumps(request).encode() + b"\n")
                result = (json.loads(sock.makefile("rb").readline()) or {}).get("result")
        except (OSError, ValueError, AttributeError):
            continue
        if isinstance(result, dict) and result.get("reason_code") != "profile_mismatch":
            return result.get("attachable") is True
    return False


@contextmanager
def _shut_down_at(ws: Any, after: float) -> Iterator[threading.Event]:
    """Shut ``ws``'s socket down ``after`` seconds from now unless the block has ended; yields whether it was. A
    blocked write on that socket then fails, in this thread or in websockets' reader."""
    expired = threading.Event()

    def expire() -> None:
        expired.set()
        sock = getattr(ws, "socket", None)  # websockets' sync connection keeps its socket there
        if sock is not None:
            with suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)

    timer = threading.Timer(after, expire)
    timer.daemon = True
    timer.start()
    try:
        yield expired
    finally:
        timer.cancel()


class Connection:
    """One attached socket. Server events are kept (bounded) but never needed for a call."""

    def __init__(self, ws: Any, deadline: float | None = None) -> None:
        self._ws = ws
        self._deadline = deadline
        self._serial = 0
        self.events: list[dict] = []

    def call(self, method: str, params: dict, timeout: float | None = None) -> Any:
        """One call, over within ``timeout`` (``CALL_TIMEOUT_S``) and by the connection's deadline: its sends as well as
        the wait for the answer."""
        timeout = _left(self._deadline, method, CALL_TIMEOUT_S if timeout is None else timeout)
        deadline = time.monotonic() + timeout
        self._serial += 1
        rid = f"ws{self._serial}"
        self._send(method, {"jsonrpc": "2.0", "id": rid, "method": method, "params": params}, deadline, timeout)
        while True:
            left = deadline - time.monotonic()
            try:
                if left <= 0:
                    raise TimeoutError
                frame = json.loads(self._ws.recv(timeout=left))
            except TimeoutError as exc:  # websockets' recv raises it when no frame comes in time
                raise GatewayError(f"{method}: no answer in {timeout:.3g}s", code="timeout") from exc
            if frame.get("id") is not None and str(frame.get("id")) == rid:
                if "error" in frame:
                    err = frame["error"] or {}
                    raise GatewayError(f"{method}: {err.get('message')}", code=err.get("code"), data=err.get("data"))
                return frame.get("result")
            if frame.get("method") and frame.get("id") is not None:
                # A server->client request (approval, clarify, ...). This client never advertised
                # server_requests, so the gateway does not wait on it; answer "not implemented" anyway.
                reply = {"jsonrpc": "2.0", "id": frame["id"],
                         "error": {"code": -32601, "message": "not handled by workstreams"}}
                self._send(method, reply, deadline, timeout)
                continue
            if len(self.events) < 200:
                self.events.append(frame)

    def _send(self, method: str, frame: dict, deadline: float, timeout: float) -> None:
        """Send ``frame`` by ``deadline``. Only a receive takes a timeout: a peer that stops reading would hold a send
        for good, so at the deadline the socket is shut down, which ends the send with an error."""
        with _shut_down_at(self._ws, max(0.0, deadline - time.monotonic())) as expired:
            try:
                self._ws.send(json.dumps(frame))
            except Exception as exc:
                if expired.is_set():
                    raise GatewayError(f"{method}: could not send in {timeout:.3g}s", code="timeout") from exc
                raise

    # -- the session verbs the plugin uses (canonical hermes-gateway-v1 methods) --------------------

    def create_session(self, *, cwd: str, title: str = "", model: str = "", provider: str = "", reasoning: str = "",
                       skills: Sequence[str] = (), hidden: bool = False, version: str = "",
                       request_id: str = "") -> dict:
        params: dict[str, Any] = {"source": "gui", "cwd": cwd, "cwd_explicit": True,
                                  "client": {"name": CLIENT_NAME, **({"version": version} if version else {})}}
        if request_id:
            params["request_id"] = request_id
        if title:
            params["title"] = title
        if model:
            params["model"] = model
        if provider:
            params["provider"] = provider
        if reasoning:
            params["reasoning"] = reasoning
        if skills:
            params["skills"] = list(skills)
        if hidden:  # kept out of the sidebar
            params["hidden"] = True
        return self.call("session.create", params)

    def resume(self, session_id: str) -> dict:
        return self.call("session.resume", {"session_id": session_id, "omit_messages": True})

    def submit(self, session_id: str, text: str, submission_id: str, *, queued: bool = True,
               hidden: bool = False) -> dict:
        params: dict[str, Any] = {"session_id": session_id, "text": text, "submission_id": submission_id,
                                  "queued": queued}
        if hidden:
            params["display_kind"] = "hidden"
        return self.call("prompt.submit", params)

    def correct(self, session_id: str, text: str, generation: int, *, how: str) -> dict:
        method = "session.redirect" if how == "redirect" else "session.steer"
        return self.call(method, {"session_id": session_id, "text": text, "execution_generation": generation})

    def interrupt(self, session_id: str, generation: int) -> dict:
        return self.call("session.interrupt", {"session_id": session_id, "execution_generation": generation})

    def mutate(self, session_id: str, operation: str, snapshot: dict, payload: dict | None = None,
               request_id: str = "") -> dict:
        """``session.mutate`` (delete, archive, rename, ...), fenced on the snapshot a resume returned."""
        import uuid

        params: dict[str, Any] = {"session_id": session_id, "request_id": request_id or uuid.uuid4().hex,
                                  "expected_revision": int(snapshot.get("revision") or 0), "operation": operation,
                                  "payload": payload or {},
                                  "expected_generation": execution_generation(snapshot)}
        return self.call("session.mutate", params)

    def transcript(self, session_id: str, *, limit: int = 20, order: str = "latest") -> dict:
        return self.call("session.transcript", {"session_id": session_id, "limit": limit, "order": order})


ConnectFn = Callable[[Attach, float], Any]


def _default_connect(target: Attach, timeout: float = OPEN_TIMEOUT_S) -> Any:
    from websockets.sync.client import connect
    from websockets.typing import Subprotocol

    return connect(target.url, subprotocols=[Subprotocol(p) for p in target.protocols], open_timeout=timeout,
                   max_size=None)


def _left(deadline: float | None, step: str, cap: float) -> float:
    """``cap``, or less when ``deadline`` (``time.monotonic()``) comes sooner; past it, ``step`` fails at once."""
    if deadline is None:
        return cap
    left = deadline - time.monotonic()
    if left <= 0:
        raise GatewayError(f"{step}: no time left", code="timeout")
    return min(cap, left)


class Gateway:
    """Opens a fresh short-lived connection per operation (tickets are single-use)."""

    def __init__(self, home: Path, *, attach_fn: Callable[[Path, float], Attach] = attach,
                 connect_fn: ConnectFn = _default_connect) -> None:
        self.home = Path(home)
        self._attach = attach_fn
        self._connect = connect_fn
        self._lock = threading.Lock()

    @contextmanager
    def connection(self, deadline: float | None = None) -> Iterator[Connection]:
        """A connection whose attach, opening, calls and close all end by ``deadline`` (``time.monotonic()``) when one
        is given, each still within its own timeout."""
        target = self._attach(self.home, _left(deadline, "gateway attach", ATTACH_TIMEOUT_S))
        ws = self._connect(target, _left(deadline, "gateway connect", OPEN_TIMEOUT_S))
        try:
            yield Connection(ws, deadline)
        finally:
            # websockets' own close timeout starts only once close() holds the connection's lock, and its reader keeps
            # that lock while it writes (a pong into a full buffer): at CLOSE_TIMEOUT_S, or the deadline, the socket is
            # shut down, which ends that write, and close() returns.
            close_by = CLOSE_TIMEOUT_S if deadline is None else min(CLOSE_TIMEOUT_S,
                                                                    max(0.0, deadline - time.monotonic()))
            with _shut_down_at(ws, close_by):
                try:
                    ws.close()
                except Exception:  # closing a dead socket is not an error worth raising
                    logger.debug("workstreams: socket close failed", exc_info=True)


def execution_generation(snapshot: dict | None) -> int:
    value = (snapshot or {}).get("execution_generation")
    return int(value) if isinstance(value, int) else 0


def lost_turns(snapshot: dict | None) -> list[str]:
    """The admission ids of the turns the gateway lost, from ``session.resume``'s ``pending``
    (``CanonicalPendingAdmission`` rows with ``status: "unknown"``): a restart mid-turn, or a settlement it couldn't
    record. While one is there the session's queue is paused: ``running`` is false, and nothing sent to it runs until
    a person discards that turn."""
    rows = (snapshot or {}).get("pending")
    return [str(row.get("admission_id") or "?") for row in rows if isinstance(row, dict)
            and row.get("status") == "unknown"] if isinstance(rows, list) else []


def refusal_reason(exc: GatewayError) -> str:
    """The gateway's refusal code (``stale_generation``, ``unsupported_control``, ...). A canonical refusal
    is JSON-RPC ``4001`` with the reason as its message and in ``data.reason``."""
    data = exc.data if isinstance(exc.data, dict) else {}
    reason = data.get("reason")
    if isinstance(reason, str) and reason:
        return reason
    return str(exc).rsplit(": ", 1)[-1]
