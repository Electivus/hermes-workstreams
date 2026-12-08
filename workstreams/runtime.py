"""Per-profile runtime: the registry, the gateway client and the delivery thread for one Hermes home.

One gateway process can serve several profiles, and ``get_hermes_home()`` follows the profile of the
session being served, so everything here is keyed by home and resolved on each call.
"""

from __future__ import annotations

import hashlib
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any

from . import profiles, texts, threads
from .gateway_client import Gateway, ready
from .store import LeaseLost, OutboxItem, Store, Undecided, Workstream, claims, remember_alias

logger = logging.getLogger("hermes.plugins.workstreams")

PLUGIN_NAME = "workstreams"
DEFAULTS: dict[str, Any] = {
    "max_running": 3,          # active workstreams per coordinator chat
    "wakes_per_hour": 20,      # hidden update turns per coordinator per hour
    "batch_seconds": 3.0,      # events closer than this go out as one update
    "max_attempts": 5,         # delivery attempts before an update is dropped (it stays in the digest)
    "reasoning": "",           # default reasoning effort for new workstreams ("" = the profile's)
    "busy_hold_seconds": 600,  # wait this long for a busy coordinator before queueing anyway
    "cleanup_after_hours": 24,  # work_cleanup waits this long after a workstream's last turn
    "profile": "",             # the Hermes profile new workstreams run in ("" = the coordinator's own)
}

# A prompt queued at a session that is mid-turn can be heard twice (merged into the running turn and
# run again as its own turn), so an update waits for the coordinator to go idle, then goes out.
BUSY_RETRY_S = 5.0
# The settings a hook reads. A hook must not wait on Hermes's config lock (a config save holds it), so it reads them
# from a copy that the delivery thread reads again on each pass.
HOOK_SETTINGS = ("batch_seconds",)
# How long a process that loaded the plugin with updates pending waits to own the gateway runtime lock.
BOOT_WAIT_S = 120.0
BOOT_POLL_S = 0.5
# How often a delivery thread that doesn't hold the registry's delivery tries to take it, and how often the one that
# holds it looks for rows another process wrote (``PRAGMA data_version``): a hook there cannot wake this thread.
OWNER_POLL_S = 1.0
# The registry's delivery is a lease (``Store.take_lease``). Its holder renews it before each step it may block on, for
# as long as that step may last: between passes for IDLE_LEASE_S (renewed every OWNER_POLL_S once half of it is gone),
# and in a pass for STEP_LEASE_S, which covers a gateway call (gateway_client.CALL_TIMEOUT_S), the registry writes after
# it and closing the socket (CLOSE_TIMEOUT_S). A holder stuck past that, or dead, has lost the delivery: the next
# deliverer takes it, and the old holder's writes for it land nowhere.
IDLE_LEASE_S = 5.0
STEP_LEASE_S = 90.0
# A batch the registry couldn't pin, gate or postpone waits this long, with no attempt spent.
REGISTRY_RETRY_S = 30.0


def current_home() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home())


def data_dir(home: Path) -> Path:
    return Path(home) / "plugin-data" / PLUGIN_NAME


class _Lease:
    """A runtime's holding of the registry's delivery: the fence ``Store.take_lease`` gave it, while it lasts."""

    def __init__(self, store: Callable[[], Store]) -> None:
        self._store = store
        self.holder = f"pid {os.getpid()} {uuid.uuid4().hex[:8]}"
        self.fence: int | None = None
        self.until = 0.0  # wall clock, as the registry has it

    @property
    def held(self) -> bool:
        return self.fence is not None

    def keep(self, seconds: float) -> bool:
        """Hold the delivery for at least half of ``seconds`` more: keep this holding (renewed once half of it is
        gone), or take a new one if nobody holds it."""
        if self.fence is not None and self.until - time.time() > seconds / 2:
            return True
        return self.renew(seconds) or self._take(seconds)

    def _take(self, seconds: float) -> bool:
        self.fence = self._store().take_lease(self.holder, seconds)
        self.until = time.time() + seconds
        return self.fence is not None

    def renew(self, seconds: float) -> bool:
        """Extend this holding to ``seconds`` from now; False, and forgotten, once it no longer lasts."""
        if self.fence is not None and self._store().renew_lease(self.fence, seconds):
            self.until = time.time() + seconds
            return True
        self.fence = None
        return False

    def require(self, seconds: float) -> int:
        """``renew``, or raise ``LeaseLost``: a pass never goes on under a holding taken after it began."""
        if not self.renew(seconds):
            raise LeaseLost("this runtime no longer holds the registry's delivery")
        assert self.fence is not None
        return self.fence

    def release(self) -> None:
        fence, self.fence = self.fence, None
        if fence is not None:
            self._store().release_lease(fence)


class Runtime:
    def __init__(self, home: Path, *, settings: Callable[[str, Any], Any],
                 gateway: Gateway | None = None, start_thread: bool = True,
                 gateway_at: Callable[[Path], Gateway] | None = None) -> None:
        self.home = Path(home)
        self.registry = data_dir(self.home) / "workstreams.db"
        self._store: Store | None = None
        self._store_lock = threading.Lock()
        self._gateway_at = gateway_at or Gateway  # the module's Gateway as it is now (a test may replace it)
        self.gateway = gateway or self._gateway_at(self.home)
        self._gateways: dict[str, Gateway] = {}
        self._settings = settings
        self._pid = os.getpid()  # the child of a fork that runs no other program inherits this runtime: no delivery
        self._lease = _Lease(lambda: self.store)  # the delivery thread's holding
        self._admitted: dict[str, list[int]] = {}  # admitted by the gateway, not yet recorded: submission id -> rows
        self._pass = threading.Lock()  # one pass at a time, and every use of the thread's holding
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threads.Running | None = None
        self._hook_settings = {key: DEFAULTS[key] for key in HOOK_SETTINGS}
        if start_thread:
            self.start()  # its first pass reads the hook settings: until then a hook sees the defaults
        else:
            self.refresh_hook_settings()  # no thread will read them; a runtime without one is never a hook's

    @property
    def store(self) -> Store:
        """The registry, opened on first use and kept once it opened. Building a runtime never touches it, so a
        locked registry can't keep a hook from what needs no registry (``add_alias``); a failed open raises here
        and the next use tries again."""
        if self._store is None:
            with self._store_lock:
                if self._store is None:
                    self._store = Store(self.registry)
        return self._store

    def add_alias(self, session_id: str, previous: str) -> None:
        """A compaction gave ``previous`` the id ``session_id``: keep the link in this process before anything can
        fail on the registry, then write it (``Store.add_alias``)."""
        if remember_alias(self.registry, session_id, previous):
            self.store.save_aliases()

    # -- where a workstream's session runs: this registry's profile, or another one (``Workstream.home``) ----------

    def gateway_for(self, home: str) -> Gateway:
        """The gateway client for a session of the profile at ``home`` (a workstream's ``home``): its tickets are for
        that profile, so every call reaches the session there. ``""`` is this registry's profile."""
        if not home or profiles.same(home, self.home):
            return self.gateway
        with self._store_lock:
            gw = self._gateways.get(home)
            if gw is None:
                gw = self._gateways[home] = self._gateway_at(Path(home))
        return gw

    def link(self, home: str, session_id: str) -> None:
        """Link ``session_id``, a session of the profile at ``home``, to this registry, in that profile's registry: its
        copy of the plugin finds the row here by it (``locate``)."""
        if not profiles.of_root(home, self.home):
            raise Undecided("profile path changed before the session could be linked")
        Store(data_dir(Path(home)) / "workstreams.db").link(session_id, str(self.home.resolve()))

    def locate(self, session_id: str) -> tuple[Runtime, str, Workstream | None]:
        """(the runtime whose registry holds ``session_id``'s workstream row, the session's first id, that row). A
        session work_start opened in this profile for a coordinator in another one is linked here to that
        coordinator's home (``Store.link``), whose registry alone has the row. ``(self, id, None)``: no workstream.

        The link is followed only to a profile of this Hermes root whose registry, opened read-only first, has a row
        on this session that runs in this profile (``store.claims``): nothing is created or written before that. A read
        that fails raises ``Undecided``, as for a session of this registry."""
        sid = self.store.resolve(session_id)
        ws = self.store.by_session(sid)
        if ws is not None or not sid:
            return self, sid, ws
        home = self.store.link_of(sid)
        if not home or profiles.same(home, self.home):
            return self, sid, None
        if not profiles.of_root(home, self.home) or not claims(data_dir(Path(home)) / "workstreams.db", sid, self.home):
            raise Undecided("the coordinator could not confirm this session's workstream link; nothing was done")
        peer = runtime_for(Path(home), self._settings)
        try:
            row = peer.store.by_session(sid)
            if row is None or not row.home or not profiles.same(row.home, self.home):
                raise Undecided("the coordinator no longer confirms this session's workstream link; nothing was done")
            return peer, sid, row
        except sqlite3.Error as exc:
            raise Undecided(f"the workstreams registry of {home} couldn't be opened ({type(exc).__name__}: {exc}), so"
                            " it can't tell which session this is; nothing was done, try again") from exc

    def setting(self, key: str, *, strict: bool = False) -> Any:
        """A plugin setting. A read that fails gives the default, except with ``strict``, which a tool's decision of
        permission uses (``max_running``, ``cleanup_after_hours``): then it raises ``Undecided`` and the tool refuses
        (a thread can't refuse; it reads again next pass)."""
        try:
            value = self._settings(key, DEFAULTS.get(key))
        except Exception as exc:  # a broken config read: the default, or a refusal
            if strict:
                raise Undecided(f"the setting {key} couldn't be read ({type(exc).__name__}: {exc}); nothing was done,"
                                " try again") from exc
            value = DEFAULTS.get(key)
        return DEFAULTS.get(key) if value is None else value

    def refresh_hook_settings(self) -> None:
        self._hook_settings = {key: self.setting(key) for key in HOOK_SETTINGS}

    def hook_setting(self, key: str) -> Any:
        """A setting as the delivery thread last read it: a hook reads this, never the config."""
        return self._hook_settings[key]

    # -- delivery thread ---------------------------------------------------------------------------------

    def start(self) -> None:
        if os.getpid() != self._pid:
            return
        if not (self._thread and self._thread.is_alive()):
            self._thread = threads.start(f"workstreams-delivery:{self.home.name}", self._loop, profile=self.home)

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def kick(self) -> None:
        self._wake.set()

    def _loop(self) -> None:
        """Deliver while this thread holds the registry's delivery, from its first pass until the runtime stops or
        the holding runs out. A thread that doesn't hold it delivers nothing and tries to take it every
        ``OWNER_POLL_S``: its hooks only write the outbox, and the holder sees those rows within ``OWNER_POLL_S``."""
        watch = None
        try:
            while not self._stop.is_set():
                owner = False
                try:
                    self.refresh_hook_settings()
                    with self._pass:
                        self._record_admitted()
                        owner = self._lease.keep(IDLE_LEASE_S)
                    if owner:
                        self.deliver_due()
                except Exception:  # the loop must survive any single failure
                    logger.warning("workstreams: delivery pass failed", exc_info=True)
                try:
                    if owner and watch is None:
                        watch = sqlite3.connect(self.registry, timeout=10)
                    self._idle(watch if owner else None)
                except Exception:  # the loop must survive any single failure
                    logger.warning("workstreams: delivery wait failed", exc_info=True)
                    self._wake.wait(OWNER_POLL_S)
                self._wake.clear()
        finally:
            if watch is not None:
                watch.close()
            with self._pass:  # a pass another thread runs on this runtime keeps the holding until it ends
                try:
                    self._lease.release()
                except Exception:  # unreleased, the holding runs out by itself
                    logger.warning("workstreams: could not release the delivery", exc_info=True)

    def _idle(self, watch: sqlite3.Connection | None) -> None:
        """Wait for a kick, the next due row, or (``watch``: this thread holds the delivery) a write by another
        connection to the registry, renewing the holding meanwhile; return at once when it no longer lasts."""
        if watch is None:
            self._wake.wait(OWNER_POLL_S)
            return
        deadline = time.monotonic() + 30.0
        while not self._stop.is_set():
            # The version first: a write before it shows in the next due time, a write after it changes the version.
            version = watch.execute("PRAGMA data_version").fetchone()[0]
            nxt = self.store.next_due_at()
            if nxt is not None:
                deadline = min(deadline, time.monotonic() + max(0.2, nxt - time.time()))
            while True:
                left = deadline - time.monotonic()
                if self._stop.is_set() or left <= 0 or self._wake.wait(min(OWNER_POLL_S, left)):
                    return
                kept = self._keep_idle()
                if kept == "lost":
                    return
                if kept == "renewed":
                    break  # that write moved the version too: read both again
                if watch.execute("PRAGMA data_version").fetchone()[0] != version:
                    return

    def _keep_idle(self) -> str:
        """Between passes: renew the thread's holding once half of it is gone ("held", "renewed" or "lost"). A pass
        under way on another thread renews it itself; a pass stuck past its step leaves it to run out."""
        if not self._pass.acquire(blocking=False):
            return "held"
        try:
            if self._lease.held and self._lease.until - time.time() > IDLE_LEASE_S / 2:
                return "held"
            return "renewed" if self._lease.renew(IDLE_LEASE_S) else "lost"
        finally:
            self._pass.release()

    def deliver_due(self, now: float | None = None) -> int:
        """Send fresh items together per coordinator. Retry previously submitted batches unchanged. Only while this
        runtime holds the registry's delivery: its thread's holding, or one taken for this call. Without it, nothing
        is sent, and the answer is 0; so too in the child of a fork, which inherits the runtime and its holding."""
        if os.getpid() != self._pid:
            return 0
        with self._pass:
            self._record_admitted()
            lease = self._lease if self._lease.held else _Lease(lambda: self.store)
            if not lease.held and not lease.keep(STEP_LEASE_S):
                return 0
            try:
                return self._deliver_due(lease, now)
            finally:
                if lease is not self._lease:
                    try:
                        lease.release()
                    except Exception:  # unreleased, the holding runs out by itself
                        logger.warning("workstreams: could not release the delivery", exc_info=True)

    def _deliver_due(self, lease: _Lease, now: float | None) -> int:
        sent = 0
        items = self.store.due(now)
        if not items:
            return 0
        try:
            lease.require(STEP_LEASE_S)
            # An update that a workstream waits for the user goes in a batch of its own, which a busy coordinator
            # doesn't hold and which goes first: the user's answer has a deadline (approvals.timeout).
            batches: dict[tuple[str, str | None, bool], list[OutboxItem]] = {}
            for item in items:
                batches.setdefault((item.coordinator_sid, item.delivery_id,
                                    item.delivery_id is None and _for_the_user(item)), []).append(item)
            for (coord, pinned_id, _), batch in sorted(batches.items(),
                                                       key=lambda kv: not all(map(_for_the_user, kv[1]))):
                if pinned_id is not None and pinned_id in self._admitted:
                    continue  # admitted already: only the record of it is owed (``_record_admitted``)
                sent += self._deliver_batch(lease, coord, pinned_id, batch)
            try:
                lease.renew(IDLE_LEASE_S)  # the pass is over: the holding goes back to its idle length
            except sqlite3.Error:  # it keeps its step length and runs out that much later
                logger.debug("workstreams: could not shorten the delivery's holding", exc_info=True)
        except LeaseLost:
            lease.fence = None
            logger.info("workstreams: the delivery was taken over or ran out during a pass; it stops here")
        return sent

    def _deliver_batch(self, lease: _Lease, coord: str, pinned_id: str | None, batch: list[OutboxItem]) -> int:
        """1 when the gateway admitted the batch. What raises before the send, in the registry or its send gate,
        defers the batch with no attempt spent; what raises in the gateway counts an attempt (``_count_failure``);
        an admission the registry couldn't record is kept until it can (``_admit``). ``LeaseLost`` ends the pass."""
        ids = [i.id for i in batch]
        try:
            fence = lease.require(STEP_LEASE_S)
            hour_ago = time.time() - 3600
            if self.store.delivered_since(coord, hour_ago) >= int(self.setting("wakes_per_hour")):
                # Over the cap: hold the batch (no attempt spent); the digest still shows the state.
                self.store.postpone(ids, time.time() + 600, "held: wakes_per_hour cap", fence=fence)
                return 0
            oldest = min(i.created_at for i in batch)
            with self.gateway.connection() as conn:
                fence = lease.require(STEP_LEASE_S)
                snap = conn.resume(coord)
                hold = not all(map(_for_the_user, batch))
                if snap.get("running") and hold and time.time() - oldest < float(self.setting("busy_hold_seconds")):
                    self.store.postpone(ids, time.time() + BUSY_RETRY_S, "held: coordinator busy", fence=fence)
                    return 0
                if pinned_id is None:
                    submission_id = "wsu-" + hashlib.sha1(",".join(map(str, sorted(ids))).encode()).hexdigest()[:20]
                    workstreams = {i.ref: ws for i in batch if (ws := self.store.get(i.ref)) is not None}
                    gone = [ws.ref for ws in workstreams.values() if ws.worktree and not os.path.isdir(ws.worktree)]
                    text = texts.update(batch, workstreams, delivery_id=submission_id, worktree_gone=gone)
                    if not self.store.pin_delivery(coord, ids, submission_id, text, fence=fence):
                        return 0
                else:
                    submission_id, text = pinned_id, batch[0].delivery_text
                    assert text is not None
                lease.require(STEP_LEASE_S)
                with self.store.sending(coord, submission_id) as owed:
                    if not owed:
                        return 0
                    conn.submit(coord, text, submission_id, queued=True, hidden=True)
                    self._admit(submission_id, ids)  # recorded before the socket closes
            return 1
        except LeaseLost:
            raise
        except sqlite3.Error as exc:  # the registry or its send gate, before anything was sent: no attempt
            self._defer(lease, coord, ids, exc)
        except Exception as exc:  # noqa: BLE001 - whatever ended the attempt (a closed socket, a bad frame, a
            # timeout) counts it, and the next batch still goes: no batch holds up the others
            self._count_failure(lease, coord, batch, exc)
        return 0

    def _admit(self, submission_id: str, ids: list[int]) -> None:
        """The gateway admitted ``submission_id``. A record that fails is no failed attempt: it is kept and written
        again by the next pass in this process (``_record_admitted``), which sends that batch no more."""
        try:
            self.store.mark_delivered(ids)
        except sqlite3.Error:
            logger.warning("workstreams: delivery %s was admitted, but the registry couldn't record it yet",
                           submission_id, exc_info=True)
            self._admitted[submission_id] = ids

    def _record_admitted(self) -> None:
        for submission_id, ids in list(self._admitted.items()):
            try:
                self.store.mark_delivered(ids)
            except sqlite3.Error:
                logger.warning("workstreams: delivery %s still can't be recorded", submission_id, exc_info=True)
                return
            del self._admitted[submission_id]

    def _defer(self, lease: _Lease, coord: str, ids: list[int], exc: Exception) -> None:
        error = f"{type(exc).__name__}: {exc}"
        logger.warning("workstreams: update to %s deferred, the registry couldn't take it: %s", coord, error)
        fence = lease.fence
        if fence is None:
            raise LeaseLost("this runtime no longer holds the registry's delivery") from exc
        try:
            self.store.postpone(ids, time.time() + REGISTRY_RETRY_S, error, fence=fence)
        except LeaseLost:
            raise
        except Exception:  # still due: the next pass tries again
            logger.warning("workstreams: could not defer the update to %s", coord, exc_info=True)

    def _count_failure(self, lease: _Lease, coord: str, batch: list[OutboxItem], exc: Exception) -> None:
        attempts = max(i.attempts for i in batch) + 1
        error = f"{type(exc).__name__}: {exc}"
        logger.info("workstreams: update to %s failed (attempt %d): %s", coord, attempts, error)
        fence = lease.fence
        if fence is None:
            raise LeaseLost("this runtime no longer holds the registry's delivery") from exc
        try:
            self.store.mark_failed([i.id for i in batch], error, retry_in=min(600, 15 * 2 ** attempts),
                                   max_attempts=int(self.setting("max_attempts")), fence=fence)
        except LeaseLost:
            raise
        except Exception:  # uncounted, the batch is due again in the next pass
            logger.warning("workstreams: could not count the failed update to %s", coord, exc_info=True)


_runtimes: dict[str, Runtime] = {}
_lock = threading.Lock()
_boot_stops: set[threading.Event] = set()


def _for_the_user(item: OutboxItem) -> bool:
    """The update says a workstream waits for the user: a request in its chat, or a turn that ended needs-input."""
    return item.kind == "waiting" or (item.kind == "turn" and item.report is not None
                                      and item.report.status == texts.NEEDS_INPUT)


def has_pending(home: Path) -> bool | None:
    """Whether the home's registry holds an update not yet delivered; ``None`` when the read failed (a busy
    registry). Read-only: a home without a registry stays without."""
    path = data_dir(home) / "workstreams.db"
    try:
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True, timeout=5)) as db:
            return db.execute("SELECT 1 FROM outbox WHERE delivered_at IS NULL AND dropped_at IS NULL LIMIT 1"
                              ).fetchone() is not None
    except sqlite3.Error:
        return None


def _is_gateway() -> bool:
    """This process holds the gateway runtime lock and is the pid the gateway's runtime status names: a child forked
    from the gateway inherits the lock's handles, not its pid."""
    try:
        from gateway.status import owns_gateway_runtime_lock, read_runtime_status

        return bool(owns_gateway_runtime_lock()) and (read_runtime_status() or {}).get("pid") == os.getpid()
    except Exception:  # noqa: BLE001 - no gateway module, or a failed probe: not the gateway
        return False


def deliver_after_boot(home: Path, settings: Callable[[str, Any], Any]) -> None:
    """Start the home's delivery, if its registry has updates pending, once this process is the gateway and that
    gateway is ready for the home. ``register`` only stats the registry file; a short thread reads it (again
    after a failed read) and checks, starting no new check after ``BOOT_WAIT_S`` (one under way may end later). A
    failed check costs no delivery attempt; after ``shutdown_all`` it starts nothing. Elsewhere, hooks start it."""
    if not (data_dir(home) / "workstreams.db").is_file():
        return
    stop = threading.Event()
    key = str(Path(home).resolve())

    def wait() -> None:
        try:
            deadline = time.monotonic() + BOOT_WAIT_S
            pending = None
            while not stop.is_set() and time.monotonic() < deadline:
                if pending is None:
                    pending = has_pending(home)
                    if pending is False:
                        return
                elif _is_gateway() and ready(home):
                    with _lock:  # shutdown_all sets ``stop`` under it, so after an unload nothing starts
                        if not stop.is_set() and key not in _runtimes:
                            _runtimes[key] = Runtime(Path(home), settings=settings)
                    return
                stop.wait(BOOT_POLL_S)
        except Exception:  # delivery then starts with the first hook, as before
            logger.warning("workstreams: boot delivery for %s failed", home, exc_info=True)
        finally:
            with _lock:
                _boot_stops.discard(stop)

    with _lock:
        _boot_stops.add(stop)
    # The launcher's context, as before: the gateway's runtime lock and status _is_gateway checks belong to the
    # launching home, and everything else here takes ``home`` as an argument.
    threads.start(f"workstreams-boot:{Path(home).name}", wait, profile=threads.LAUNCHER)


def runtime_for(home: Path, settings: Callable[[str, Any], Any]) -> Runtime:
    key = str(Path(home).resolve())
    with _lock:
        rt = _runtimes.get(key)
        if rt is None:
            rt = _runtimes[key] = Runtime(Path(home), settings=settings)
        return rt


def shutdown_all() -> None:
    with _lock:
        for stop in _boot_stops:
            stop.set()
        _boot_stops.clear()
        for rt in _runtimes.values():
            rt.stop()
        _runtimes.clear()
