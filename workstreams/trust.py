"""Hermes loads a repository's project skills (``.agents/skills``, ``.hermes/skills``) only when the session's
project root, the nearest folder holding ``.git``, is listed in ``skills.trusted_project_dirs``, compared as
resolved paths, and it reads that list when a session starts. A worktree's ``.git`` file makes the worktree a
root of its own, so a workstream in a worktree of a trusted checkout would load none of them. Drop this module
once a Hermes release trusts the worktrees of a trusted checkout (NousResearch/hermes-agent#99566).

The protocol, against a user who edits the list without the plugin's lock and paths that can change:

1. The decision (the primary checkout listed, the worktree resolved to ``<primary>/.worktrees/<name>``, no
   entry naming it yet) is made from the read the write is built on, after every wait the plugin controls, and
   made again after the write; when that second look fails, the plugin takes its entry off before it returns.
   It checks that path, not which repository the folder at it belongs to: a folder swapped in there needs
   write access inside the trusted primary checkout, which can already put skills in its ``.hermes/skills``.
2. The plugin writes its entry as ``<worktree>/.``: Hermes resolves it to the worktree, but neither Hermes nor
   ``hermes skills trust`` writes that spelling, so the string in the list is the proof that the plugin's
   write put it there, whatever Hermes's save returned. The registry records the string before the save
   (``PENDING``), and its state after (``OWNED``, ``LEFT``, ``GONE``) only for reports. Cleanup removes every
   exact copy of that string for a workstream whose record names it; an entry in any other spelling stays and
   is reported. The record alone proves nothing: it only says which string to look for.
3. The whole step runs in a worker thread, in a copy of the caller's context (where Hermes keeps the served
   profile's home), that the tool waits on for at most ``TIMEOUT_S``, Hermes's own config lock included. A save
   already under way when the wait ends may land later: the worker, which keeps the plugin's lock until it is
   done, records its outcome by rule 2. A workstream whose session runs in another profile than its coordinator's
   loads that profile's list: for it the worker sets that profile's home in its copy of the context
   (``profile_home``) and holds that profile's trust lock, and the record stays in the coordinator's registry.
4. A cleanup of a workstream with a record says which entries naming the worktree it leaves, and why. Without
   one (the plugin never got as far as deciding), it has nothing of its own there and says nothing.
"""

from __future__ import annotations

import importlib
import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import threads
from .gitops import WORKTREES_DIR
from .runtime import data_dir
from .store import Store

try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]

KEY = "skills.trusted_project_dirs"
MARK = os.sep + "."
SKILL_DIRS = (Path(".agents") / "skills", Path(".hermes") / "skills")
TIMEOUT_S = 3.0
PENDING, OWNED, LEFT, GONE = "pending", "owned", "left", "gone"
_THREADS = threading.Lock()


class TrustError(Exception):
    pass


def _config() -> Any:
    return importlib.import_module("hermes_cli.config")


def _items(cfg: Any) -> list:
    """The list as written, other entries untouched; a single string counts as a list of one."""
    skills = cfg.get("skills") if isinstance(cfg, dict) else None
    raw = skills.get("trusted_project_dirs") if isinstance(skills, dict) else None
    return [raw] if isinstance(raw, str) else list(raw) if isinstance(raw, list) else []


def _same(entry: str, target: Path) -> bool:
    """``entry`` names ``target`` the way Hermes reads an entry: stripped, ``~`` and ``${VAR}`` expanded, then
    resolved."""
    try:
        return Path(os.path.expanduser(os.path.expandvars(entry.strip()))).resolve() == target
    except (OSError, RuntimeError):
        return False


def _lists(items: list, target: Path) -> bool:
    return any(_same(str(x), target) for x in items if str(x).strip())


def listed(path: str) -> bool:
    return _lists(_items(_config().load_config()), Path(path).resolve())


def _place(main: str, path: str) -> Path:
    """Where the worktree ``path`` belongs: ``<resolved main>/.worktrees/<its name>``."""
    return Path(main).resolve() / WORKTREES_DIR / Path(path).name


def own_entry(main: str, path: str) -> str:
    """The string the plugin writes for ``path``: its place and ``MARK``. It never depends on where ``path``
    happens to point, so a link there while the plugin waits can't put another folder on the list."""
    return str(_place(main, path)) + MARK


def _names(item: Any, entry: str) -> bool:
    """``item`` is another spelling of the folder ``entry`` named when the plugin wrote it: ``~``, a trailing
    slash, padding, or a link that resolves to it. ``entry`` itself is not resolved again."""
    if not isinstance(item, str) or item == entry or not item.strip():
        return False
    text = os.path.expanduser(os.path.expandvars(item.strip()))
    if os.path.normpath(text) == os.path.normpath(entry):
        return True
    try:
        return Path(text).resolve() == Path(entry)
    except (OSError, RuntimeError):
        return False


# -- waiting, bounded -----------------------------------------------------------------------------------------

class _Ticket:
    """Settles who wins at the deadline: the tool giving up, or the worker starting its save."""

    def __init__(self) -> None:
        self._gate = threading.Lock()
        self.cancelled = False
        self.committed = False

    def commit(self) -> bool:
        with self._gate:
            if not self.cancelled:
                self.committed = True
            return self.committed

    def cancel(self) -> bool:
        with self._gate:
            self.cancelled = True
            return self.committed


def _bounded(work: Callable[[_Ticket, float], Any], profile_home: Path | None = None) -> tuple[bool, Any]:
    """``(True, result)`` when ``work`` finished within ``TIMEOUT_S``, else ``(False, committed)``: whether it
    had started a save, which then goes on and settles in the worker. The worker runs in a copy of the
    caller's context, where Hermes keeps the home of the profile being served; with ``profile_home``, the copy
    has that profile's home set instead, so Hermes's config calls read and save that profile's config."""
    ticket, box = _Ticket(), {}
    deadline = time.monotonic() + TIMEOUT_S

    def run() -> None:
        try:
            if profile_home is not None:
                importlib.import_module("hermes_constants").set_hermes_home_override(profile_home)
            box["value"] = work(ticket, deadline)
        except BaseException as exc:  # noqa: BLE001 - handed to the caller below
            box["error"] = exc

    worker = threads.start("workstreams-trust", run, profile=threads.CALLER)
    worker.join(TIMEOUT_S)
    if worker.is_alive():
        committed = ticket.cancel()
        if worker.is_alive():
            return False, committed
    if "error" in box:
        raise box["error"]
    return True, box["value"]


def _busy() -> TrustError:
    return TrustError(f"another writer held the trust lock for {TIMEOUT_S:g} s")


@contextmanager
def _locked(home: Path, deadline: float) -> Iterator[None]:
    if not _THREADS.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise _busy()
    try:
        if fcntl is None:
            yield
            return
        lock = data_dir(home) / "trust.lock"
        lock.parent.mkdir(parents=True, exist_ok=True)
        with open(lock, "a") as handle:
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise _busy() from None
                    time.sleep(0.05)
            yield
    finally:
        _THREADS.release()


def _save(config: Any, items: list) -> None:
    config.save_config({"skills": {"trusted_project_dirs": items}},
                       preserve_keys={("skills", "trusted_project_dirs")}, merge_existing=True)


def _remove(config: Any, entry: str) -> list:
    """Takes every exact copy of ``entry`` off; returns the list after, or raises when one is still there."""
    items = _items(config.read_user_config_raw())
    if entry not in items:
        return items
    try:
        _save(config, [x for x in items if x != entry])
    finally:
        after = _items(config.read_user_config_raw())
    if entry in after:
        raise TrustError("config.yaml doesn't show the change (a managed install, or another writer)")
    return after


# -- trusting a worktree --------------------------------------------------------------------------------------

def _not_listed(main: str) -> str:
    return (f"{main} is not in {KEY}, so its worktree isn't either and its session won't load the repository's"
            f" project skills; the user can trust the checkout for later starts with `hermes skills trust {main}`")


def _refusal(main: str, path: str, entry: str, items: list) -> str:
    """Why ``entry`` mustn't be listed now, given the list ``items`` and the paths as they are (``""``: it may).
    Both ``path`` and the written ``entry`` must resolve to the worktree's place."""
    if not _lists(items, Path(main).resolve()):
        return _not_listed(main)
    place = _place(main, path)
    for named in (path, entry):
        if (target := Path(named).resolve()) != place:
            return f"its worktree {path} resolves to {target}, outside {place.parent}, so it isn't trusted"
    return ""


def _failed(path: str, exc: BaseException) -> str:
    return (f"couldn't add its worktree {path} to {KEY} ({type(exc).__name__}: {exc}), so its session won't load"
            " the repository's project skills")


def _unknown(path: str, why: str) -> str:
    return (f"{path} may be in {KEY}: {why}. If it is, work_cleanup takes it off with the worktree")


def trust_worktree(home: Path, store: Store, ref: str, main: str, path: str, *,
                   profile_home: Path | None = None) -> str:
    """Lists ``ref``'s worktree ``path`` when the repository's primary checkout ``main`` is listed and ``path``
    resolves to ``<main>/.worktrees/<its name>``; returns the note for the coordinator (``""``: nothing to say).
    ``home`` is the served profile's; ``profile_home``, the other profile ``ref``'s session runs in, if it does."""
    lock_home = home if profile_home is None else profile_home
    done, value = _bounded(lambda ticket, deadline: _add(lock_home, store, ref, main, path, ticket, deadline),
                           profile_home)
    if done:
        return value
    if value:
        return (f"{path} may be in {KEY}: Hermes's save hadn't finished within {TIMEOUT_S:g} s (its config lock or"
                " the disk was busy) and may still land, so whether its session loads the repository's project"
                " skills depends on whether it lands before the session starts. If it lands, the plugin records it"
                " and work_cleanup takes it off with the worktree")
    return (f"couldn't add its worktree {path} to {KEY} within {TIMEOUT_S:g} s (another writer held the trust lock,"
            " or Hermes's config was busy); nothing was written, so its session won't load the repository's"
            " project skills")


def _add(home: Path, store: Store, ref: str, main: str, path: str, ticket: _Ticket, deadline: float) -> str:
    try:
        if not main or not listed(main):  # a first look; the decision is made again under the lock
            record = store.trust_record(ref)
            if not main or not (record and record[1] in (OWNED, PENDING)):  # nothing of its own to take back
                if not main or not any((Path(path) / d).is_dir() for d in SKILL_DIRS):
                    return ""
                return _not_listed(main)
        entry = own_entry(main, path)
        with _locked(home, deadline):
            if ticket.cancelled:
                return ""
            store.set_trust(ref, entry, PENDING)
            return _add_locked(store, ref, main, path, entry, ticket)
    except Exception as exc:  # noqa: BLE001 - the start goes on; the note says what's missing
        return _failed(path, exc)


def _add_locked(store: Store, ref: str, main: str, path: str, entry: str, ticket: _Ticket) -> str:
    config = _config()
    try:
        items = _items(config.read_user_config_raw())
        why = _refusal(main, path, entry, items)
        if not why and entry in items:  # its own entry, still listed from before (a worktree recreated here)
            store.set_trust(ref, entry, OWNED)
            return _trusted(main, path)
        if not why and _lists(items, _place(main, path)):
            why = (f"its worktree {path} is already in {KEY}, in an entry the plugin didn't write and won't"
                   " remove")
    except Exception as exc:  # noqa: BLE001 - its earlier entry may be listed; the record keeps the string
        return _unknown(path, f"the list can't be read ({type(exc).__name__}: {exc})")
    if why and entry in items:  # its own earlier entry, which this decision no longer allows
        return _withdraw(config, store, ref, entry, path, f"its earlier entry {entry} was taken off {KEY}, since {why}")
    if why or not ticket.commit():
        store.set_trust(ref, entry, OWNED if entry in items else GONE)
        return why
    failure: Exception | None = None
    try:
        _save(config, [*items, entry])
    except Exception as exc:  # noqa: BLE001 - the list says whether it landed anyway
        failure = exc
    try:
        after = _items(config.read_user_config_raw())
    except Exception as exc:  # noqa: BLE001 - the list may hold the entry: unknown, not failed
        return _unknown(path, f"the list can't be read after the save ({type(exc).__name__}: {exc})")
    if entry not in after:
        store.set_trust(ref, entry, GONE)
        return _failed(path, failure or TrustError("config.yaml doesn't show the change (a managed install, or"
                                                   " another writer)"))
    store.set_trust(ref, entry, OWNED)
    why = _refusal(main, path, entry, after)
    if why:
        return _withdraw(config, store, ref, entry, path,
                         f"its worktree {path} was added to {KEY} and taken off again, since meanwhile {why}")
    return _trusted(main, path)


def _withdraw(config: Any, store: Store, ref: str, entry: str, path: str, done: str) -> str:
    """Takes the plugin's own ``entry`` off when the decision no longer allows it; it stays the plugin's when
    that fails, so work_cleanup takes it off."""
    store.set_trust(ref, entry, OWNED)
    try:
        _remove(config, entry)
    except Exception as exc:  # noqa: BLE001 - the note says it stayed; work_cleanup takes it off
        return (f"its worktree {path} is still in {KEY}, though it shouldn't be: taking it off failed"
                f" ({type(exc).__name__}: {exc}), and work_cleanup takes it off")
    store.set_trust(ref, entry, GONE)
    return done


def _trusted(main: str, path: str) -> str:
    return (f"its worktree {path} is in {KEY}, as {main} is, so Hermes loads the repository's project skills"
            " for a session started there; work_cleanup takes it off the list with the worktree")


# -- taking it off --------------------------------------------------------------------------------------------

def untrust_worktree(home: Path, store: Store, ref: str, *, confirm: bool,
                     profile_home: Path | None = None) -> dict[str, str]:
    """The ``trust`` fields of ``ref``'s work_cleanup item. With ``confirm`` it takes the plugin's own string
    for ``ref``'s worktree off the list, every exact copy; every other entry naming the worktree stays, and the
    item says which and why. ``profile_home`` as for ``trust_worktree``."""
    lock_home = home if profile_home is None else profile_home
    done, value = _bounded(lambda ticket, deadline: _clean(lock_home, store, ref, confirm, ticket, deadline),
                           profile_home)
    if done:
        return value
    later = "; the removal may still land, and the next work_cleanup says" if value else "; nothing changed"
    return {"trust": "error", "trust_error": f"couldn't finish with {KEY} within {TIMEOUT_S:g} s (the trust lock"
                                             f" or Hermes's config was busy){later}"}


def _clean(home: Path, store: Store, ref: str, confirm: bool, ticket: _Ticket, deadline: float) -> dict[str, str]:
    record = store.trust_record(ref)
    if record is None:
        return {}
    entry, state = record
    try:
        with _locked(home, deadline):
            config = _config()
            items = _items(config.read_user_config_raw())
            if entry in items:
                if not confirm:
                    return {"trust": "would untrust", **_left(entry, items)}
                if not ticket.commit():
                    return {"trust": "error", "trust_error": "the cleanup gave up before writing; nothing changed"}
                after = _remove(config, entry)
                left = _left(entry, after)
                store.set_trust(ref, entry, LEFT if left else GONE)
                return {"trust": "untrusted", **left}
            left = _left(entry, items)
            if confirm and state != (LEFT if left else GONE):
                store.set_trust(ref, entry, LEFT if left else GONE)
            return {"trust": "left", **left} if left else {}
    except Exception as exc:  # noqa: BLE001 - said in the item; the next cleanup tries again
        return {"trust": "error", "trust_error": f"couldn't take {entry} off {KEY}: {type(exc).__name__}: {exc}"}


def _left(entry: str, items: list) -> dict[str, str]:
    """The ``trust_note`` naming each entry, other than the plugin's own string, that names the worktree and
    stays, with the reason."""
    others = [x for x in items if _names(x, entry)]
    if not others:
        return {}
    spelled = ", ".join(f"`{x}`" for x in others)
    return {"trust_note": f"{spelled} name{'s' if len(others) == 1 else ''} the same folder in another spelling"
                          " (the user's, or the plugin's entry rewritten), and the plugin removes only the exact"
                          f" string it writes, {entry}. Take any of them off {KEY} in config.yaml, or with"
                          " `hermes skills untrust <path>` while the folder exists"}
