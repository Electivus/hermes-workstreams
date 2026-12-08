"""Every interleaving, within stated bounds, of a start's trust step, a cleanup's, a user's ``trust`` and
``untrust``, a failed or lost save, and a crash at each step, checked against the trust protocol's invariants.

The real ``trust.trust_worktree`` and ``trust.untrust_worktree`` run against a model of ``hermes_cli.config``
whose list remembers who put each entry there, and a real ``Store`` behind a proxy. A step is any call the
protocol makes into that shared state; the other actors act just before one of them, or between operations.

Bounds: each user action happens at most once in a schedule; one start (after an earlier one of the same ref
in family E), then one cleanup with ``confirm`` once
the worktree is gone, then a recovery cleanup with no faults; a crash is an exception that is not an
``Exception``, raised before a step, leaving the registry and the list as they are. A user action placed just
before a save lands just after it: a user write between Hermes's read and its replace inside ``save_config``
is the lost update between two processes that no lock of the plugin's can prevent (a documented limit), so the
model keeps the two writes in order. Not modelled: a save that hangs (the threaded tests in ``test_trust.py``).
The registry is the real ``Store`` on one in-memory SQLite connection, since a file commit per step would make
the run minutes long.
"""

from __future__ import annotations

import itertools
import os
import sqlite3
import sys
import types
from pathlib import Path

import pytest

from hermes_workstreams import trust
from hermes_workstreams.store import Store

KEY = "trusted_project_dirs"
START_STEPS, CLEANUP_STEPS = 10, 6  # more than either operation makes; a later position means "after it"
START_FAULTS = ("ok", "raise", "raise-after", "noop")
CLEANUP_FAULTS = ("ok", "raise")


class Crash(BaseException):
    pass


def _resolve(entry: str) -> Path:
    return Path(os.path.expanduser(os.path.expandvars(entry.strip()))).resolve()


class Model:
    """``hermes_cli.config``: ``items`` is the list in config.yaml, ``origin`` who wrote each item."""

    def __init__(self, main: Path, schedule: Schedule) -> None:
        self.items: list[str] = [str(main)]
        self.origin: list[str] = ["user"]
        self.schedule = schedule
        self.removed_user: list[str] = []
        self.save_fault = "ok"
        self.read_fault = False

    def _cfg(self) -> dict:
        return {"skills": {KEY: list(self.items)}}

    def load_config(self) -> dict:
        self.schedule.step("load_config")
        return self._cfg()

    def read_user_config_raw(self) -> dict:
        self.schedule.step("read_user_config_raw")
        if self.read_fault:
            self.read_fault = False
            raise OSError(5, "Input/output error", "config.yaml")
        return self._cfg()

    def save_config(self, config: dict, **_: object) -> None:
        self.schedule.step("save_config")
        try:
            self._save(config)
        finally:
            self.schedule.after_save()

    def _save(self, config: dict) -> None:
        fault, self.save_fault = self.save_fault, "ok"
        if fault == "noop":
            return
        if fault == "raise":
            raise PermissionError(1, "Operation not permitted", "config.yaml")
        new = [str(x) for x in config["skills"][KEY]]
        self.schedule.check_add(self.items, new)
        pool = list(zip(self.items, self.origin, strict=True))
        origin = []
        for item in new:
            hit = next((i for i, (x, _) in enumerate(pool) if x == item), None)
            origin.append(pool.pop(hit)[1] if hit is not None else "plugin")
        # Of two equal strings, the plugin's goes first: Hermes reads them as one entry.
        self.removed_user += [x for x, who in pool if who == "user"
                              and not any(y == x and w == "plugin" for y, w in pool)]
        self.items, self.origin = new, origin
        self.schedule.wrote = True
        if fault == "raise-after":
            raise PermissionError(1, "Operation not permitted", "chmod config.yaml")

    # -- the other actors -----------------------------------------------------------------------------------

    def user_trust(self, path: Path) -> None:
        """``hermes skills trust <path>`` (or the same line added by hand)."""
        if not any(_resolve(x) == path.resolve() for x in self.items):
            self.items.append(str(path.resolve()))
            self.origin.append("user")

    def user_untrust(self, path: Path) -> None:
        keep = [(x, w) for x, w in zip(self.items, self.origin, strict=True) if _resolve(x) != path.resolve()]
        self.items, self.origin = [x for x, _ in keep], [w for _, w in keep]


class _Kept:
    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db

    def __enter__(self) -> sqlite3.Connection:
        return self.db

    def __exit__(self, *exc: object) -> None:
        pass


class MemStore(Store):
    """The real Store, on one in-memory connection."""

    def __init__(self, path: Path) -> None:
        self._mem = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        self._mem.row_factory = sqlite3.Row
        super().__init__(path)

    def _db(self) -> _Kept:  # type: ignore[override]
        return _Kept(self._mem)


class StoreProxy:
    """The real Store, with a step before every call the trust module makes."""

    def __init__(self, store: Store, schedule: Schedule) -> None:
        self._store, self._schedule = store, schedule

    def __getattr__(self, name: str):
        target = getattr(self._store, name)

        def call(*args, **kwargs):
            self._schedule.step(f"store.{name}")
            return target(*args, **kwargs)
        return call


class Schedule:
    def __init__(self, events: dict[str, tuple[str, int] | None], crash: tuple[str, int] | None) -> None:
        self.events, self.crash = events, crash
        self.op, self.n = "", 0
        self.trace: list[str] = []
        self.actions: dict[str, object] = {}
        self.wrote = False
        self.facts_reads: list[tuple[bool, bool, bool]] = []  # (after a write, main listed, inside)
        self.raw_reads: list[tuple[bool, bool]] = []  # (main listed, inside) at each read of the raw list
        self.facts: object = None
        self.read_items: object = None
        self.adds: object = None
        self.at_place: object = None
        self.fired_here: list[str] = []
        self.stale_adds: list[str] = []
        self.last_read: list[str] = []

    def begin(self, op: str) -> None:
        self.op, self.n, self.wrote = op, 0, False
        self.facts_reads, self.last_read, self.raw_reads = [], [], []

    def end(self) -> None:
        self.fire((self.op, 10**6))

    def fire(self, at: tuple[str, int], *, users: bool = True, label: str = "") -> None:
        for name, pos in self.events.items():
            if name.startswith("user") and not users:
                continue
            if pos is not None and (pos == at or (at[1] == 10**6 and pos[0] == at[0] and pos[1] >= self.n)):
                self.trace.append(f"{name}@{self.op}{self.n}{label}")
                self.actions[name]()
                self.events = {**self.events, name: None}

    def check_add(self, before: list[str], after: list[str]) -> None:
        """A save that adds the worktree is made against the state of that moment: main listed, the path
        inside. Only a change at this very step, the inside of Hermes's save, is the post-check's to catch."""
        added = self.adds(before, after) if self.adds is not None else []
        if added and not self.fired_here:
            listed, inside = self.facts()
            if not (listed and inside):
                self.stale_adds.append(f"main listed={listed}, inside={inside}")
        for item in added:
            if not self.at_place(item):
                self.stale_adds.append(f"wrote {item!r}, which isn't the worktree's place")

    def after_save(self) -> None:
        if self.op:
            self.fire((self.op, self.n - 1), label="-after-save")

    def step(self, name: str) -> None:
        if self.op:
            before = len(self.trace)
            self.fire((self.op, self.n), users=name != "save_config")
            self.fired_here = self.trace[before:]
            if self.crash == (self.op, self.n):
                self.trace.append(f"crash@{self.op}{self.n}")
                self.crash = None
                raise Crash
            self.trace.append(f"{self.op}{self.n}:{name}")
            self.n += 1
            if name in ("load_config", "read_user_config_raw") and self.facts is not None:
                self.facts_reads.append((self.wrote, *self.facts()))
                self.last_read = list(self.read_items())
                if name == "read_user_config_raw":
                    self.raw_reads.append(self.facts())


@pytest.fixture()
def world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    main = (tmp_path / "main").resolve()
    (main / ".worktrees").mkdir(parents=True)
    outside = tmp_path / "outside"
    (outside / ".git").mkdir(parents=True)
    store = MemStore(tmp_path / "registry.db")
    holder: dict = {}
    package = types.ModuleType("hermes_cli")
    module = types.ModuleType("hermes_cli.config")
    for name in ("load_config", "read_user_config_raw", "save_config"):
        setattr(module, name, lambda *a, _n=name, **k: getattr(holder["model"], _n)(*a, **k))
    package.config = module  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "hermes_cli", package)
    monkeypatch.setitem(sys.modules, "hermes_cli.config", module)
    return types.SimpleNamespace(home=tmp_path / "home", main=main, outside=outside, store=store, holder=holder)


def _names_worktree(item: str, wt: Path, entry: str) -> bool:
    try:
        return item == entry or _resolve(item) == wt or os.path.normpath(item.strip()) == os.path.normpath(entry)
    except (OSError, RuntimeError):
        return False


def _run(world, n: int, *, ut, uu, swap, start_fault: str, cleanup_fault: str, crash, restore=None,
         prior: bool = False) -> tuple[list[str], tuple]:
    """One schedule; returns the invariant violations and its trace."""
    wt = world.main / ".worktrees" / f"w{n}"
    wt.mkdir()
    (wt / ".git").write_text("gitdir: elsewhere\n")
    entry, ref = str(wt), f"W{n}"
    schedule = Schedule({"user-trust": ut, "user-untrust-main": uu, "swap": swap, "restore": restore}, crash)
    model = Model(world.main, schedule)
    world.holder["model"] = model
    store = StoreProxy(world.store, schedule)
    schedule.facts = lambda: (any(_resolve(x) == world.main for x in model.items),
                              wt.resolve() == world.main / ".worktrees" / wt.name)
    schedule.read_items = lambda: model.items
    schedule.adds = lambda before, after: [x for x in set(after) if after.count(x) > before.count(x)]
    schedule.at_place = lambda item: os.path.normpath(item.strip()) == entry

    def do_swap() -> None:
        if wt.is_dir() and not wt.is_symlink():
            (wt / ".git").unlink()
            wt.rmdir()
            wt.symlink_to(world.outside, target_is_directory=True)

    def do_restore() -> None:
        if wt.is_symlink():
            wt.unlink()
            wt.mkdir()
            (wt / ".git").write_text("gitdir: elsewhere\n")

    schedule.actions = {"user-trust": lambda: model.user_trust(wt), "user-untrust-main":
                        lambda: model.user_untrust(world.main), "swap": do_swap, "restore": do_restore}
    bad: list[str] = []
    plugin_item = lambda: any(w == "plugin" and _names_worktree(x, wt, entry)  # noqa: E731
                              for x, w in zip(model.items, model.origin, strict=True))

    if prior:  # an earlier start of this ref listed the worktree; it was removed by hand and is being recreated
        trust.trust_worktree(world.home, world.store, ref, str(world.main), entry)
    if restore is not None:  # the path points outside when the start begins
        do_swap()

    # -- the start --------------------------------------------------------------------------------------------
    model.save_fault = "ok" if start_fault == "read-raise" else start_fault
    model.read_fault = start_fault == "read-raise"
    schedule.begin("s")
    try:
        note = trust.trust_worktree(world.home, store, ref, str(world.main), entry)
        crashed = False
    except Crash:
        note, crashed = "", True
    touched = any(t.endswith("store.set_trust") for t in schedule.trace)
    # A take-back that Hermes's save refused, or a list the start couldn't read, leaves the entry; the note says
    # so, and cleanup still removes it.
    stuck = (start_fault not in ("ok", "read-raise") and f"{entry} is still in skills.trusted_project_dirs" in note
             or start_fault == "read-raise" and f"{entry} may be in skills.trusted_project_dirs" in note)
    if not crashed and plugin_item() and not stuck:
        after = [f for f in schedule.facts_reads if f[0] or not schedule.wrote]
        if not after:
            bad.append("the plugin's entry stayed with no read after its write")
        elif not (after[-1][1] and after[-1][2]):
            bad.append(f"the plugin's entry stayed though its last read saw main listed={after[-1][1]},"
                       f" inside={after[-1][2]}")
    # And when nothing gets in the way, the start does trust the worktree: the save works, nothing crashes, the
    # user doesn't list the worktree, and main is listed with the path inside at every read of the list.
    model.read_fault = False
    clear = (start_fault == "ok" and not crashed and not any(t.startswith("user-trust@s") for t in schedule.trace)
             and schedule.raw_reads and all(listed and inside for listed, inside in schedule.raw_reads))
    if clear and not (plugin_item() and " is in skills.trusted_project_dirs, as " in note):
        bad.append(f"nothing stopped the start, yet it didn't trust the worktree: {note!r}")
    if " is in skills.trusted_project_dirs, as " in note and not plugin_item():
        bad.append(f"the note claims trust that isn't there: {note}")
    if not crashed and plugin_item() and " is in skills.trusted_project_dirs, as " not in note \
            and f"{entry} may be in" not in note and not stuck:
        bad.append(f"the entry is there but the note doesn't say so: {note!r}")
    schedule.end()

    # -- the worktree goes, then a cleanup, then a recovery cleanup -------------------------------------------
    if wt.is_symlink():
        wt.unlink()
    else:
        (wt / ".git").unlink()
        wt.rmdir()
    items = []
    for op, fault in (("c", cleanup_fault), ("r", "ok")):
        model.save_fault = fault
        schedule.begin(op)
        try:
            item = trust.untrust_worktree(world.home, store, ref, confirm=True)
        except Crash:
            continue
        finally:
            schedule.op = ""
        items.append((op, fault, item, schedule.last_read))
    if schedule.stale_adds:
        bad.append(f"the plugin added its entry against a stale decision: {schedule.stale_adds}")
    if model.removed_user:
        bad.append(f"the plugin removed the user's entries {model.removed_user}")
    for op, fault, item, seen in items:  # what a cleanup leaves is what it saw at its last read
        if fault != "ok" or not touched:
            continue
        said = f"{item.get('trust_note', '')} {item.get('trust_error', '')}"
        for x in seen:
            if _names_worktree(x, wt, entry) and x not in said:
                bad.append(f"cleanup {op} left {x!r} without saying so: {item}")
    if plugin_item():
        bad.append("the plugin's proven entry outlived the recovery cleanup")
    return bad, tuple(schedule.trace)


def _positions(steps: int, op: str) -> list[tuple[str, int]]:
    return [(op, k) for k in range(steps)]


ALL = [None, *_positions(START_STEPS, "s"), *_positions(CLEANUP_STEPS, "c")]
CRASHES = [None, *_positions(START_STEPS - 1, "s"), *_positions(CLEANUP_STEPS - 1, "c")]


def _families():
    # A: the two user actions anywhere, every save outcome, no crash.
    for ut, uu, sf, cf in itertools.product(ALL, ALL, START_FAULTS, CLEANUP_FAULTS):
        yield {"ut": ut, "uu": uu, "swap": None, "start_fault": sf, "cleanup_fault": cf, "crash": None}
    # B: at most one user action, a crash before any step, every start save outcome.
    singles = [(None, None)] + [(p, None) for p in ALL[1:]] + [(None, p) for p in ALL[1:]]
    for (ut, uu), crash, sf in itertools.product(singles, CRASHES[1:], START_FAULTS):
        yield {"ut": ut, "uu": uu, "swap": None, "start_fault": sf, "cleanup_fault": "ok", "crash": crash}
    # C: the worktree swapped for a link to a repository outside, with main untrusted anywhere.
    for swap, uu, sf in itertools.product(_positions(START_STEPS, "s"), ALL, ("ok", "raise-after")):
        yield {"ut": None, "uu": uu, "swap": swap, "start_fault": sf, "cleanup_fault": "ok", "crash": None}
    # D: the path points outside when the start begins and is put back at any step, main untrusted anywhere.
    for restore, uu, sf in itertools.product(_positions(START_STEPS, "s"), ALL, START_FAULTS):
        yield {"ut": None, "uu": uu, "swap": None, "start_fault": sf, "cleanup_fault": "ok", "crash": None,
               "restore": restore}
    # E: the same ref starts again with its earlier entry still listed (work_send recreating the worktree), and
    # its read of the list may fail too.
    for (ut, uu), sf in itertools.product(singles, (*START_FAULTS, "read-raise")):
        yield {"ut": ut, "uu": uu, "swap": None, "start_fault": sf, "cleanup_fault": "ok", "crash": None,
               "prior": True}


def test_every_schedule_keeps_the_trust_invariants(world, capsys):
    violations: dict[str, tuple] = {}
    traces: set[tuple] = set()
    count = 0
    for n, schedule in enumerate(_families(), 1):
        bad, trace = _run(world, n, **schedule)
        count += 1
        traces.add(trace)
        for b in bad:
            violations.setdefault(b.split(":")[0][:90], (schedule, trace, b))
    with capsys.disabled():
        print(f"\ntrust schedules: {count} enumerated, {len(traces)} distinct traces,"
              f" {len(violations)} kinds of violation")
    assert not violations, "\n".join(f"{b}\n  {s}\n  {t}" for s, t, b in list(violations.values())[:8])
