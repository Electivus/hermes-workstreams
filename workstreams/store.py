"""The registry: which sessions are workstreams, whose they are, and what each last reported.

One SQLite file per profile at ``<hermes home>/plugin-data/workstreams/workstreams.db`` (the
sanctioned plugin data root, which follows the active profile). Every write is a short
transaction, so the tool thread, the hooks and the delivery thread can share it.
"""

from __future__ import annotations

import dataclasses
import json
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 10

OPEN_STATUSES = ("starting", "running", "idle", "waiting", "failed", "interrupted")
ACTIVE_STATUSES = ("starting", "running", "waiting")
# ``expect_turn``: whether the workstream owes its coordinator the report of a finished turn. work_start and
# work_send set REPORT_OWED; only a turn that finishes normally clears it. A turn that is interrupted or fails
# leaves REPORT_CARRIED: still owed, and the turn that pays it was not started by the coordinator.
REPORT_OWED, REPORT_CARRIED = 1, 2

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS workstreams (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ref TEXT UNIQUE,
    coordinator_sid TEXT NOT NULL,
    session_id TEXT,
    title TEXT NOT NULL,
    instructions TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL,
    git_root TEXT NOT NULL DEFAULT '',
    worktree TEXT NOT NULL DEFAULT '',
    branch TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    notify TEXT NOT NULL DEFAULT 'wake',
    status TEXT NOT NULL DEFAULT 'starting',
    waiting_on TEXT NOT NULL DEFAULT '',
    reported_status TEXT NOT NULL DEFAULT '',
    last_report TEXT NOT NULL DEFAULT '',
    turns INTEGER NOT NULL DEFAULT 0,
    expect_turn INTEGER NOT NULL DEFAULT 0,
    error TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    closed_at REAL,
    reviews TEXT NOT NULL DEFAULT '',
    stopped_at REAL
);
CREATE INDEX IF NOT EXISTS ws_coordinator ON workstreams(coordinator_sid);
CREATE INDEX IF NOT EXISTS ws_session ON workstreams(session_id);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    coordinator_sid TEXT NOT NULL,
    ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    due_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    delivered_at REAL,
    dropped_at REAL,
    last_error TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(delivered_at, dropped_at, due_at);
CREATE TABLE IF NOT EXISTS seen (
    coordinator_sid TEXT PRIMARY KEY,
    digest TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS activity (
    ref TEXT PRIMARY KEY,
    turn_started_at REAL,
    turn_ended_at REAL,
    last_activity_at REAL,
    last_tool TEXT NOT NULL DEFAULT '',
    tool_calls INTEGER NOT NULL DEFAULT 0,
    cleaned_at REAL,
    pending_notice TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS launch (
    ref TEXT PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT '',
    reasoning TEXT NOT NULL DEFAULT '',
    skills TEXT NOT NULL DEFAULT '[]'
);
CREATE TABLE IF NOT EXISTS links (
    session_id TEXT PRIMARY KEY,
    home TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS trust (
    ref TEXT PRIMARY KEY,
    entry TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS reports (
    ref TEXT PRIMARY KEY,
    settled TEXT,
    reply_pending INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS deliveries (
    id TEXT PRIMARY KEY,
    text TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_cleanup (
    coordinator_sid TEXT PRIMARY KEY NOT NULL
);
CREATE TABLE IF NOT EXISTS aliases (
    session_id TEXT PRIMARY KEY,
    previous TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS lease (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    fence INTEGER NOT NULL DEFAULT 0,
    holder TEXT NOT NULL DEFAULT '',
    expires_at REAL NOT NULL DEFAULT 0
);
"""

_NOT_CLEANING = "outbox.coordinator_sid NOT IN (SELECT coordinator_sid FROM test_cleanup)"

# Progress (schema 2) and what a session was created with besides its model (schema 3) live in tables of
# their own, so a registry written by this version still reads in an older one: ``workstreams`` keeps its
# columns, and every read joins the other rows in.
_SELECT = ("SELECT w.*, a.turn_started_at, a.turn_ended_at, a.last_activity_at,"
           " COALESCE(a.last_tool, '') AS last_tool, COALESCE(a.tool_calls, 0) AS tool_calls, a.cleaned_at,"
           " COALESCE(a.pending_notice, '') AS pending_notice, COALESCE(l.provider, '') AS provider,"
           " COALESCE(l.reasoning, '') AS reasoning, COALESCE(l.skills, '[]') AS skills, COALESCE(l.home, '') AS home"
           " FROM workstreams w LEFT JOIN activity a ON a.ref = w.ref LEFT JOIN launch l ON l.ref = w.ref")


@dataclass
class Workstream:
    id: int
    ref: str
    coordinator_sid: str
    session_id: str
    title: str
    instructions: str
    cwd: str
    git_root: str
    worktree: str
    branch: str
    model: str
    notify: str
    status: str
    waiting_on: str
    reported_status: str
    last_report: str
    turns: int
    expect_turn: int
    error: str
    created_at: float
    updated_at: float
    closed_at: float | None
    # From the hooks (``activity`` table): when its current or last turn started and ended, its tool
    # calls in that turn and the last of them, and when the plugin last saw the session act (a tool call
    # after the turn's end moves only this one). None/0 until a hook fires.
    turn_started_at: float | None = None
    turn_ended_at: float | None = None
    last_activity_at: float | None = None
    last_tool: str = ""
    tool_calls: int = 0
    # When work_cleanup removed its worktree and branch (None: never, or recreated since).
    cleaned_at: float | None = None
    # What the workstream must hear with the next text that reaches it (JSON; "" when nothing): set when
    # work_send recreates its worktree, cleared only once a send is delivered.
    pending_notice: str = ""
    # What its session was created with besides ``model`` (``launch`` table): the provider, the reasoning
    # effort and the skills preloaded into it. Empty means the profile's own; rows from before 0.2.2 are empty.
    provider: str = ""
    reasoning: str = ""
    skills: tuple[str, ...] = ()
    # The home of the Hermes profile its session runs in, when work_start opened it in another profile than the
    # coordinator's (``launch`` table, schema 9); empty: this registry's own profile, as in earlier schemas.
    home: str = ""
    # The ref of the workstream whose PR this one reviews (schema 10), set by work_start; empty: it reviews nothing.
    reviews: str = ""
    # When ``work_stop`` last stopped it (schema 10): only that, never a turn the hooks saw end interrupted.
    stopped_at: float | None = None

    @property
    def is_open(self) -> bool:
        return self.closed_at is None

    @property
    def is_active(self) -> bool:
        return self.closed_at is None and self.status in ACTIVE_STATUSES

    @property
    def holds_review(self) -> bool:
        """A review (``reviews`` set) holds its author's PR still from its start until it delivers a verdict (a turn
        that ends ``STATUS: done``, or fails), is stopped by ``work_stop`` or is closed. A turn that ends
        ``needs-input`` or ``in-progress`` is no verdict, a turn the user interrupts in the review's chat is no
        stop, and a review waiting for the user or lost in a paused chat holds until one of those."""
        if not self.reviews or self.closed_at is not None or self.status == "failed":
            return False
        if self.status == "interrupted" and self.stopped_at is not None \
                and (self.turn_started_at is None or self.stopped_at >= self.turn_started_at):
            return False  # work_stop released it (an interruption the hooks saw is no release, and a turn since is)
        return not (self.status == "idle" and self.reported_status == "done")

    @property
    def in_turn(self) -> bool:
        """A turn started (seen by ``pre_llm_call``) and hasn't ended (``on_session_end``) since."""
        return self.turn_started_at is not None and (self.turn_ended_at is None
                                                     or self.turn_started_at > self.turn_ended_at)

    @property
    def turn_over(self) -> bool:
        """The hooks saw its last turn end and no turn start since. What the session does from then on is
        not a turn: Hermes runs the memory and skill review on the same session id, and that review's
        tool calls reach the hooks too."""
        return self.turn_ended_at is not None and not self.in_turn


@dataclass(frozen=True)
class TurnReport:
    text: str
    status: str
    elapsed: float | None
    tool_calls: int


@dataclass
class OutboxItem:
    id: int
    coordinator_sid: str
    ref: str
    kind: str
    note: str
    created_at: float
    due_at: float
    attempts: int
    report: TurnReport | None = None
    delivery_id: str | None = None
    delivery_text: str | None = None


class PurgeDeferred(RuntimeError):
    """A test row still belongs to a delivery without an acknowledgement, a send is in flight, or the send gate is
    in a journal mode that cannot hold cleanup off a send."""


class _GateRefused(sqlite3.OperationalError):
    """The send gate file is in a journal mode where its locks do not keep cleanup and a send apart."""


class LeaseLost(RuntimeError):
    """A write for the registry's delivery names a lease that no longer holds it: it ran out, or another deliverer
    took the delivery since. Nothing was written."""


class Undecided(RuntimeError):
    """A decision of identity or permission rests on a read that failed, or on data that names no single answer. Nobody
    acts on a default instead: a tool refuses and says why, a hook logs it and changes nothing."""


@contextmanager
def _identity_read() -> Iterator[None]:
    """A registry read that tells which session an id is: one that fails is never "no alias", "no workstream" or
    "no coordinator"."""
    try:
        yield
    except sqlite3.Error as exc:
        raise Undecided(f"the workstreams registry couldn't be read ({type(exc).__name__}: {exc}), so it can't tell"
                        " which session this is; nothing was done, try again") from exc


# Aliases a compaction gave that no registry write has landed yet, per registry file (its real path): new id ->
# previous id. They live here, in the process and outside any Store, so that a hook keeps one before the registry
# opens (``remember_alias``) and every Store of that file in this process answers with it.
_unsaved: dict[str, dict[str, str]] = {}
_unsaved_lock = threading.Lock()


def _unsaved_key(path: Path | str) -> str:
    return os.path.realpath(path)


def remember_alias(path: Path | str, session_id: str, previous: str) -> bool:
    """Keep in memory that a compaction gave the session ``previous`` the id ``session_id``, for the registry at
    ``path``. No I/O, so it cannot fail on the registry: ``post_compaction`` calls it before anything opens the
    registry. The first link kept for an id stays, as in the registry (insert only). False: nothing to keep."""
    if not session_id or not previous or session_id == previous:
        return False
    with _unsaved_lock:
        _unsaved.setdefault(_unsaved_key(path), {}).setdefault(session_id, previous)
    return True


def _root(session_id: str, previous_of: Callable[[str], str | None], named: Callable[[list[str]], set[str]]) -> str:
    """Follow ``previous_of`` from ``session_id`` to the id with no previous: the session's first id. A loop has no
    such id: it stands for the one id of it that a registry row names (``named``), the same from wherever the walk
    enters it. With none or several, nothing tells which id was first, and it raises ``Undecided``."""
    chain, at = [session_id], {session_id: 0}
    while (previous := previous_of(chain[-1])) is not None:
        if previous in at:
            loop = chain[at[previous]:]
            first = named(loop)
            if len(first) != 1:
                raise Undecided(f"the compaction links of session {session_id} loop through {len(loop)} ids and"
                                f" {'none' if not first else 'more than one'} of them is a workstream's or a"
                                " coordinator's, so which session this is can't be told")
            return first.pop()
        at[previous] = len(chain)
        chain.append(previous)
    return chain[-1]


class Store:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._gate = self.path.with_name("send-gate.db")
        with self._db() as db:
            db.executescript(_SCHEMA)
            db.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in db.execute("PRAGMA table_info(outbox)")}
            for name, sqltype in (("report", "TEXT"), ("resend_of", "INTEGER"), ("delivery_id", "TEXT")):
                if name not in columns:
                    db.execute(f"ALTER TABLE outbox ADD COLUMN {name} {sqltype}")
            if "reviews" not in {row["name"] for row in db.execute("PRAGMA table_info(workstreams)")}:
                db.execute("ALTER TABLE workstreams ADD COLUMN reviews TEXT NOT NULL DEFAULT ''")
            if "stopped_at" not in {row["name"] for row in db.execute("PRAGMA table_info(workstreams)")}:
                db.execute("ALTER TABLE workstreams ADD COLUMN stopped_at REAL")
            if "home" not in {row["name"] for row in db.execute("PRAGMA table_info(launch)")}:
                db.execute("ALTER TABLE launch ADD COLUMN home TEXT NOT NULL DEFAULT ''")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS outbox_resend ON outbox(resend_of)"
                       " WHERE resend_of IS NOT NULL")
            db.execute("CREATE INDEX IF NOT EXISTS outbox_delivery ON outbox(delivery_id)")
            db.execute("INSERT OR IGNORE INTO lease(id) VALUES (1)")
            # An update is pending, delivered or dropped: never delivered and dropped. This version's writes
            # keep that by themselves; the trigger holds it against a writer that does not (an older version, a
            # gateway not yet reloaded), and the gateway's confirmation wins, as in ``mark_delivered``. It repairs
            # the row rather than refusing the write, so an older writer's statement still succeeds.
            db.execute("CREATE TRIGGER IF NOT EXISTS outbox_one_end AFTER UPDATE OF delivered_at, dropped_at ON outbox"
                       " WHEN NEW.delivered_at IS NOT NULL AND NEW.dropped_at IS NOT NULL"
                       " BEGIN UPDATE outbox SET dropped_at = NULL WHERE id = NEW.id; END")
            db.execute("UPDATE outbox SET dropped_at = NULL WHERE delivered_at IS NOT NULL AND dropped_at IS NOT NULL")
            # Up to 0.2.10 an acknowledgement settled only the rows of the pass that sent it and emptied the
            # batch's text, so a row a stale pass left out stayed due with nothing to send, for good.
            db.execute("UPDATE outbox SET delivered_at = (SELECT MAX(o.delivered_at) FROM outbox o"
                       " WHERE o.delivery_id = outbox.delivery_id)"
                       " WHERE delivered_at IS NULL AND dropped_at IS NULL"
                       " AND EXISTS (SELECT 1 FROM deliveries d WHERE d.id = outbox.delivery_id AND d.text = '')"
                       " AND EXISTS (SELECT 1 FROM outbox o WHERE o.delivery_id = outbox.delivery_id"
                       " AND o.delivered_at IS NOT NULL)")
            db.execute("INSERT INTO meta(key, value) VALUES ('schema_version', ?) ON CONFLICT(key)"
                       " DO UPDATE SET value = MAX(CAST(value AS INTEGER), CAST(excluded.value AS INTEGER))",
                       (str(SCHEMA_VERSION),))
            db.execute("COMMIT")

    def _db(self, *, wait_s: float = 10) -> _Closing:
        db = sqlite3.connect(self.path, timeout=wait_s, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute(f"PRAGMA busy_timeout={int(wait_s * 1000)}")
        return _Closing(db)

    # -- identity: a compaction gives a session a new id; the registry keeps its first ----------------------

    def add_alias(self, session_id: str, previous: str) -> None:
        """A compaction gave the session ``previous`` the id ``session_id``. The link is kept in memory first
        (``remember_alias``) and then written, insert only; a write that fails (the registry stays locked) raises, and
        the link is written again with the next ``resolve``. Until then this process resolves it from memory; a
        restart before that loses it. ``post_compaction`` keeps it in the registry of the profile it fires in."""
        if remember_alias(self.path, session_id, previous):
            self.save_aliases()

    def save_aliases(self, *, wait_s: float = 10) -> None:
        """Write the links this process keeps in memory for this registry, insert only, and forget the ones written.
        A link the registry already has for that id stays: the first one kept wins, in memory as in the registry."""
        key = _unsaved_key(self.path)
        with _unsaved_lock:
            unsaved = dict(_unsaved.get(key, {}))
        if not unsaved:
            return
        with self._db(wait_s=wait_s) as db:
            db.execute("BEGIN IMMEDIATE")
            db.executemany("INSERT OR IGNORE INTO aliases(session_id, previous, created_at) VALUES (?,?,?)",
                           [(new, old, time.time()) for new, old in unsaved.items()])
            db.execute("COMMIT")
        with _unsaved_lock:
            pending = _unsaved.get(key, {})
            for new, old in unsaved.items():
                if pending.get(new) == old:
                    del pending[new]
            if not pending:
                _unsaved.pop(key, None)

    def resolve(self, session_id: str) -> str:
        """The id the registry knows ``session_id``'s session by: the one it had before any compaction (or the one
        an older version renamed its rows to), found by following the aliases back. Rows keep that id, and so does
        the gateway, which addresses a compacted chat by it (``prompt.submit`` on a later segment's id is refused).
        Every lookup by an id Hermes hands the plugin goes through here.

        At each step the registry's link wins over one kept in memory, as the write of that memory link would leave
        it: memory and registry give the same answer. A registry that can't be read raises ``Undecided``: memory alone
        doesn't know the links already written, so it never answers for the registry. Links that loop (Hermes never
        sends them) end at the one id of the loop a row names, and with none or several raise ``Undecided`` too.

        It first tries to write the links kept in memory, without waiting on a locked registry: a link a compaction
        hook couldn't write is tried again by the next ``resolve`` in this process, and by the next compaction hook,
        which waits on the lock (``Runtime.add_alias``)."""
        if not session_id:
            return session_id
        key = _unsaved_key(self.path)
        if _unsaved.get(key):
            try:
                self.save_aliases(wait_s=0)
            except sqlite3.Error:
                pass  # a write that waits for later: memory keeps the link, and the read below answers with it
        with _unsaved_lock:
            unsaved = dict(_unsaved.get(key, {}))
        with _identity_read(), self._db() as db:
            def step(sid: str) -> str | None:
                row = db.execute("SELECT previous FROM aliases WHERE session_id = ?", (sid,)).fetchone()
                return row["previous"] if row else unsaved.get(sid)

            def named(ids: list[str]) -> set[str]:
                marks = ",".join("?" * len(ids))
                return {r[0] for r in db.execute(f"SELECT session_id FROM workstreams WHERE session_id IN ({marks})"
                                                 " UNION SELECT coordinator_sid FROM workstreams"
                                                 f" WHERE coordinator_sid IN ({marks})", (*ids, *ids))}

            return _root(session_id, step, named)

    # -- links: a session of this profile whose workstream row is in another profile's registry ----------------

    def link(self, session_id: str, home: str) -> None:
        """Record that ``session_id`` (its first id) is a workstream whose row is in the registry of the profile at
        ``home``. work_start writes it here, in the registry of the profile the session runs in, before the session
        hears anything, so this profile's hooks find the row (``Runtime.locate``)."""
        with self._lock, self._db() as db:
            db.execute("INSERT INTO links(session_id, home, created_at) VALUES (?,?,?) ON CONFLICT(session_id)"
                       " DO UPDATE SET home = excluded.home", (session_id, home, time.time()))

    def link_of(self, session_id: str) -> str:
        """The home ``session_id`` (a first id) is linked to, or empty. A failed read raises ``Undecided``."""
        if not session_id:
            return ""
        with _identity_read(), self._db() as db:
            row = db.execute("SELECT home FROM links WHERE session_id = ?", (session_id,)).fetchone()
        return row["home"] if row else ""

    # -- workstreams ---------------------------------------------------------------------------------

    def create(self, *, coordinator_sid: str, title: str, instructions: str, cwd: str, git_root: str = "",
               worktree: str = "", branch: str = "", model: str = "", provider: str = "", reasoning: str = "",
               skills: Sequence[str] = (), notify: str = "wake", home: str = "",
               reviews: str = "") -> Workstream:
        now = time.time()
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            cur = db.execute(
                "INSERT INTO workstreams(coordinator_sid, title, instructions, cwd, git_root, worktree, branch, model,"
                " notify, status, expect_turn, created_at, updated_at, reviews)"
                " VALUES (?,?,?,?,?,?,?,?,?, 'starting', 1, ?, ?, ?)",
                (coordinator_sid, title, instructions, cwd, git_root, worktree, branch, model, notify, now, now,
                 reviews))
            row_id = int(cur.lastrowid or 0)
            db.execute("UPDATE workstreams SET ref = ? WHERE id = ?", (f"W{row_id}", row_id))
            db.execute("INSERT INTO launch(ref, provider, reasoning, skills, home) VALUES (?,?,?,?,?)",
                       (f"W{row_id}", provider, reasoning, json.dumps(list(skills)), home))
            db.execute("COMMIT")
        found = self.get_by_id(row_id)
        assert found is not None
        return found

    def get_by_id(self, row_id: int) -> Workstream | None:
        with self._db() as db:
            row = db.execute(_SELECT + " WHERE w.id = ?", (row_id,)).fetchone()
        return _ws(row)

    def get(self, ref: str) -> Workstream | None:
        ref = (ref or "").strip().upper()
        with self._db() as db:
            row = db.execute(_SELECT + " WHERE w.ref = ?", (ref,)).fetchone()
        return _ws(row)

    def by_session(self, session_id: str) -> Workstream | None:
        """The workstream whose session ``session_id`` is, under any id a compaction gave it. None only when the
        registry says so: a read that fails raises ``Undecided``."""
        if not session_id:
            return None
        session_id = self.resolve(session_id)
        with _identity_read(), self._db() as db:
            row = db.execute(_SELECT + " WHERE w.session_id = ? ORDER BY w.id DESC LIMIT 1",
                             (session_id,)).fetchone()
        return _ws(row)

    def for_coordinator(self, coordinator_sid: str, *, include_closed: bool = False,
                        limit: int = 50) -> list[Workstream]:
        sql = _SELECT + " WHERE w.coordinator_sid = ?"
        if not include_closed:
            sql += " AND w.closed_at IS NULL"
        sql += " ORDER BY w.id DESC LIMIT ?"
        with self._db() as db:
            rows = db.execute(sql, (coordinator_sid, limit)).fetchall()
        return [w for w in map(_ws, rows) if w is not None]

    def reviewing(self, ref: str) -> list[Workstream]:
        """The open workstreams that review the PR of ``ref`` and still hold it (``Workstream.holds_review``)."""
        with self._db() as db:
            rows = db.execute(_SELECT + " WHERE w.reviews = ? AND w.closed_at IS NULL ORDER BY w.id",
                              (ref,)).fetchall()
        return [w for w in map(_ws, rows) if w is not None and w.holds_review]

    def all_open(self) -> list[Workstream]:
        with self._db() as db:
            rows = db.execute(_SELECT + " WHERE w.closed_at IS NULL ORDER BY w.id").fetchall()
        return [w for w in map(_ws, rows) if w is not None]

    def is_coordinator(self, session_id: str) -> bool:
        if not session_id:
            return False
        session_id = self.resolve(session_id)
        with _identity_read(), self._db() as db:
            row = db.execute("SELECT 1 FROM workstreams WHERE coordinator_sid = ? LIMIT 1", (session_id,)).fetchone()
        return row is not None

    def update(self, ref: str, **fields: Any) -> Workstream | None:
        if not fields:
            return self.get(ref)
        allowed = {"session_id", "status", "waiting_on", "reported_status", "last_report", "turns", "expect_turn",
                   "error", "closed_at", "worktree", "branch", "cwd", "notify", "stopped_at"}
        bad = set(fields) - allowed
        if bad:
            raise ValueError(f"unknown workstream fields: {sorted(bad)}")
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._lock, self._db() as db:
            db.execute(f"UPDATE workstreams SET {cols} WHERE ref = ?", (*fields.values(), ref))
        return self.get(ref)

    def bump_turn(self, ref: str, *, report: str | None, reported_status: str) -> Workstream | None:
        now = time.time()
        with self._lock, self._db() as db:
            if report is None:
                db.execute("UPDATE workstreams SET turns = turns + 1, updated_at = ? WHERE ref = ?", (now, ref))
            else:
                db.execute("BEGIN IMMEDIATE")
                db.execute("UPDATE workstreams SET turns = turns + 1, last_report = ?, reported_status = ?,"
                           " updated_at = ? WHERE ref = ?", (report, reported_status, now, ref))
                db.execute("INSERT INTO reports(ref, reply_pending) VALUES (?,1)"
                           " ON CONFLICT(ref) DO UPDATE SET reply_pending = 1", (ref,))
                db.execute("COMMIT")
        return self.get(ref)

    def get_with_report(self, ref: str) -> tuple[Workstream | None, str | None]:
        """The row and its settled report from one statement, so both describe the same instant."""
        with self._db() as db:
            row = db.execute("SELECT x.*, r.settled FROM (" + _SELECT + " WHERE w.ref = ?) x"
                             " LEFT JOIN reports r ON r.ref = x.ref", (ref,)).fetchone()
        return _ws(row), row["settled"] if row else None

    @staticmethod
    def _require_confirmed_deliveries(db: sqlite3.Connection, coordinator_sid: str, ref: str | None = None) -> None:
        blocked = db.execute(
            "SELECT o.ref FROM outbox o JOIN deliveries d ON d.id = o.delivery_id"
            " JOIN workstreams w ON w.ref = o.ref AND w.coordinator_sid = o.coordinator_sid"
            " WHERE o.coordinator_sid = ? AND (? IS NULL OR o.ref = ?) AND d.text <> '' LIMIT 1",
            (coordinator_sid, ref, ref),
        ).fetchone()
        if blocked:
            raise PurgeDeferred(f"{blocked['ref']}: unconfirmed delivery; retry cleanup after acknowledgement")

    def _open_gate(self, *, timeout: float, begin: str) -> sqlite3.Connection:
        """The send gate: every deliverer holds a shared lock on this file from the last check of a batch until
        its send returns, and test cleanup needs the exclusive lock. SQLite's file locks span processes and end
        with the process that holds them. Only the delivery thread and test cleanup open it, never a hook.

        A new file is created in SQLite's default rollback-journal mode. A file someone put in WAL mode is refused,
        never converted: there a reader and an exclusive writer overlap, which would let cleanup pass a send. The
        mode is read once the lock is held, since changing it takes the exclusive lock."""
        gate = sqlite3.connect(self._gate, timeout=timeout, isolation_level=None)
        try:
            gate.execute("CREATE TABLE IF NOT EXISTS gate (x)")
            gate.execute(begin)
            gate.execute("SELECT COUNT(*) FROM gate").fetchone()  # takes the shared lock until the close
            mode = gate.execute("PRAGMA journal_mode").fetchone()[0]
            if mode != "delete":
                raise _GateRefused(f"send gate {self._gate.name} is in {mode} mode; only rollback-journal mode"
                                   " holds cleanup off a send, so nothing is sent or cleaned up until it is")
        except BaseException:
            gate.close()
            raise
        return gate

    @contextmanager
    def _no_send_in_flight(self) -> Iterator[None]:
        try:
            gate = self._open_gate(timeout=0, begin="BEGIN EXCLUSIVE")
        except _GateRefused as exc:
            raise PurgeDeferred(str(exc)) from exc
        except sqlite3.OperationalError as exc:
            raise PurgeDeferred(f"a delivery attempt is in flight; retry cleanup after it ends ({exc})") from exc
        with _Closing(gate):
            yield

    def begin_test_cleanup(self, coordinator_sid: str) -> None:
        """Retire this test coordinator from delivery before deleting any of its chats.

        The marker survives a restart or incomplete deletion: a missing acknowledgement from a
        chat delete is not proof that the chat is still there.
        """
        with self._lock, self._no_send_in_flight(), self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._require_confirmed_deliveries(db, coordinator_sid)
            db.execute("INSERT OR IGNORE INTO test_cleanup(coordinator_sid) VALUES (?)", (coordinator_sid,))
            db.execute("COMMIT")

    def purge(self, ref: str, *, coordinator_sid: str) -> dict[str, int]:
        """Delete one workstream from every table; returns the rows deleted per table.

        Not for the plugin's own work: no tool, hook or command calls it. It exists for the rows a live
        test run created under its own coordinator chat (``scripts/live_*.py``). It deletes only the
        workstream ``ref`` that belongs to ``coordinator_sid`` (nothing at all when they don't match),
        its activity, launch, trust, report and outbox rows, and that coordinator's digest row once no
        workstream of it is left. A ``forwards`` table that an older version created is not touched. Raises
        ``PurgeDeferred`` before deleting anything if the workstream belongs to an unconfirmed delivery. The number
        is not handed out again (ids are AUTOINCREMENT), so a ref never names two workstreams."""
        ref = (ref or "").strip().upper()
        gone = {"workstreams": 0, "activity": 0, "launch": 0, "trust": 0, "outbox": 0, "seen": 0}
        if not ref or not coordinator_sid:
            return gone
        own = (ref, coordinator_sid)
        # Once begin_test_cleanup has retired the coordinator (for good), no send to it can start, and one
        # already under way held cleanup off; a send to another chat then has nothing to do with these rows.
        with self._db() as db:
            retired = db.execute("SELECT 1 FROM test_cleanup WHERE coordinator_sid = ?", (coordinator_sid,)).fetchone()
        with self._lock, nullcontext() if retired else self._no_send_in_flight(), self._db() as db:
            db.execute("BEGIN IMMEDIATE")  # every table or none: closing without COMMIT rolls back
            self._require_confirmed_deliveries(db, coordinator_sid, ref)
            gone["workstreams"] = db.execute("DELETE FROM workstreams WHERE ref = ? AND coordinator_sid = ?",
                                             own).rowcount
            if gone["workstreams"]:
                db.execute("DELETE FROM reports WHERE ref = ?", (ref,))
                gone["activity"] = db.execute("DELETE FROM activity WHERE ref = ?", (ref,)).rowcount
                gone["launch"] = db.execute("DELETE FROM launch WHERE ref = ?", (ref,)).rowcount
                gone["trust"] = db.execute("DELETE FROM trust WHERE ref = ?", (ref,)).rowcount
                gone["outbox"] = db.execute("DELETE FROM outbox WHERE ref = ? AND coordinator_sid = ?", own).rowcount
                db.execute("DELETE FROM deliveries WHERE NOT EXISTS"
                           " (SELECT 1 FROM outbox WHERE delivery_id = deliveries.id)")
                gone["seen"] = db.execute(
                    "DELETE FROM seen WHERE coordinator_sid = ? AND NOT EXISTS"
                    " (SELECT 1 FROM workstreams WHERE coordinator_sid = ?)", (coordinator_sid,) * 2).rowcount
            db.execute("COMMIT")
        return gone

    # -- activity: what a workstream is doing, from the hooks --------------------------------------------

    # The hooks fire for every session's turns and tool calls. A session that isn't a workstream costs one
    # indexed read and takes no write lock; a workstream's row is written with a single upsert.
    def _ref_of(self, session_id: str) -> str:
        if not session_id:
            return ""
        session_id = self.resolve(session_id)
        with _identity_read(), self._db() as db:
            row = db.execute("SELECT ref FROM workstreams WHERE session_id = ? ORDER BY id DESC LIMIT 1",
                             (session_id,)).fetchone()
        return row["ref"] if row else ""

    def note_turn_start(self, session_id: str, now: float | None = None) -> bool:
        """A workstream's turn started: its clock and tool count start over. False: not a workstream."""
        ref = self._ref_of(session_id)
        if not ref:
            return False
        now = time.time() if now is None else now
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO activity(ref, turn_started_at, last_activity_at, last_tool, tool_calls)"
                       " VALUES (?,?,?,'',0) ON CONFLICT(ref) DO UPDATE SET"
                       " turn_started_at = excluded.turn_started_at, last_activity_at = excluded.last_activity_at,"
                       " last_tool = '', tool_calls = 0", (ref, now, now))
            db.execute("UPDATE reports SET reply_pending = 0 WHERE ref = ? AND reply_pending = 1", (ref,))
            db.execute("COMMIT")
        return True

    def note_tool(self, session_id: str, tool: str, now: float | None = None) -> bool:
        """A workstream finished a tool call. False: not a workstream.

        The call counts for its turn until the hooks see that turn end. After the end (``turn_over``)
        the session still runs tools, because Hermes's memory and skill review works on the same session
        id: those calls leave the turn's count and last tool as they were and only move
        ``last_activity_at``, which work_cleanup's wait and its "active during the checks" test read."""
        ref = self._ref_of(session_id)
        if not ref:
            return False
        now = time.time() if now is None else now
        # Open: no end seen yet (also before any boundary was seen: the plugin loaded mid-turn), or a
        # start after the last end. A NULL start with an end set compares as not open.
        in_turn = "(activity.turn_ended_at IS NULL OR activity.turn_started_at > activity.turn_ended_at)"
        with self._lock, self._db() as db:
            db.execute("INSERT INTO activity(ref, last_activity_at, last_tool, tool_calls) VALUES (?,?,?,1)"
                       " ON CONFLICT(ref) DO UPDATE SET"
                       f" tool_calls = activity.tool_calls + (CASE WHEN {in_turn} THEN 1 ELSE 0 END),"
                       f" last_tool = CASE WHEN {in_turn} THEN excluded.last_tool ELSE activity.last_tool END,"
                       " last_activity_at = excluded.last_activity_at",
                       (ref, now, (tool or "tool")[:80]))
        return True

    def note_turn_end(self, ref: str, now: float | None = None) -> None:
        now = time.time() if now is None else now
        with self._lock, self._db() as db:
            self._record_turn_end(db, ref, now)

    @staticmethod
    def _record_turn_end(db: sqlite3.Connection, ref: str, now: float) -> None:
        db.execute("INSERT INTO activity(ref, turn_ended_at, last_activity_at) VALUES (?,?,?)"
                   " ON CONFLICT(ref) DO UPDATE SET turn_ended_at = excluded.turn_ended_at,"
                   " last_activity_at = excluded.last_activity_at", (ref, now, now))

    def finish_turn(self, ws: Workstream, *, status: str, left: int, error: str, kind: str, note: str,
                    notify: bool, delay: float, report_excerpt: str) -> bool:
        now = time.time()
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._record_turn_end(db, ws.ref, now)
            db.execute("UPDATE workstreams SET status=?, expect_turn=?, waiting_on='', error=?, updated_at=?"
                       " WHERE ref=?", (status, left, error, now, ws.ref))
            pending = db.execute("UPDATE reports SET reply_pending=0 WHERE ref=? AND reply_pending=1",
                                 (ws.ref,)).rowcount
            report = None
            if kind == "turn" and notify:
                if pending and ws.last_report and ws.is_open:
                    db.execute("UPDATE reports SET settled=? WHERE ref=?", (ws.last_report, ws.ref))
                report = TurnReport(report_excerpt if pending else "", ws.reported_status if pending else "",
                                    now - ws.turn_started_at if ws.turn_started_at is not None else None,
                                    ws.tool_calls)
            queued = notify and ws.notify == "wake" and ws.is_open
            if queued:
                db.execute("INSERT INTO outbox(coordinator_sid, ref, kind, note, created_at, due_at, report)"
                           " VALUES (?,?,?,?,?,?,?)",
                           (ws.coordinator_sid, ws.ref, kind, note, now, now + delay,
                            json.dumps(dataclasses.asdict(report)) if report is not None else None))
            db.execute("COMMIT")
        return queued

    def set_cleaned(self, ref: str, when: float | None) -> None:
        with self._lock, self._db() as db:
            db.execute("INSERT INTO activity(ref, cleaned_at) VALUES (?,?)"
                       " ON CONFLICT(ref) DO UPDATE SET cleaned_at = excluded.cleaned_at", (ref, when))

    def set_pending_notice(self, ref: str, notice: str) -> None:
        with self._lock, self._db() as db:
            db.execute("INSERT INTO activity(ref, pending_notice) VALUES (?,?)"
                       " ON CONFLICT(ref) DO UPDATE SET pending_notice = excluded.pending_notice", (ref, notice))

    # -- trust: the skills.trusted_project_dirs entry the plugin wrote for a workstream's worktree --------

    def set_trust(self, ref: str, entry: str, state: str) -> None:
        """Record the trust-list string the plugin tried or wrote for ``ref`` and what it knows of it (the
        states are ``trust.PENDING`` and its siblings)."""
        with self._lock, self._db() as db:
            db.execute("INSERT INTO trust(ref, entry, state, updated_at) VALUES (?,?,?,?) ON CONFLICT(ref) DO UPDATE"
                       " SET entry = excluded.entry, state = excluded.state, updated_at = excluded.updated_at",
                       (ref, entry, state, time.time()))

    def trust_record(self, ref: str) -> tuple[str, str] | None:
        """``(entry, state)`` for ``ref``, or ``None`` when the plugin never tried to trust its worktree."""
        with self._db() as db:
            row = db.execute("SELECT entry, state FROM trust WHERE ref = ?", (ref,)).fetchone()
        return (row["entry"], row["state"]) if row else None

    # -- lease: who delivers the outbox ------------------------------------------------------------------

    # One deliverer at a time: the one whose lease (a row with a fence and an end) holds. Taking it bumps the fence, so
    # each holding has a fence of its own; every write that decides for the delivery (pin, postpone, count, drop)
    # names it, and lands only while that holding lasts (``_hold``). The gateway's confirmation names none: it is a
    # fact about a submission id, whoever heard it.

    def take_lease(self, holder: str, seconds: float) -> int | None:
        """Take the delivery for ``seconds`` if nobody holds it (it was released, or its lease ran out). The fence of
        the new holding, or None when another deliverer holds it."""
        now = time.time()
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            taken = db.execute("UPDATE lease SET fence = fence + 1, holder = ?, expires_at = ?"
                               " WHERE id = 1 AND expires_at <= ?", (holder, now + seconds, now)).rowcount
            fence = db.execute("SELECT fence FROM lease WHERE id = 1").fetchone()[0] if taken else None
            db.execute("COMMIT")
        return fence

    def renew_lease(self, fence: int, seconds: float) -> bool:
        """Hold the delivery ``seconds`` from now, as the holding ``fence``, if that holding still lasts."""
        now = time.time()
        with self._lock, self._db() as db:
            return db.execute("UPDATE lease SET expires_at = ? WHERE id = 1 AND fence = ? AND expires_at > ?",
                              (now + seconds, fence, now)).rowcount == 1

    def release_lease(self, fence: int) -> None:
        """End the holding ``fence`` now, if it still lasts: the next deliverer takes over at once."""
        with self._lock, self._db() as db:
            db.execute("UPDATE lease SET expires_at = 0 WHERE id = 1 AND fence = ?", (fence,))

    @staticmethod
    def _hold(db: sqlite3.Connection, fence: int) -> None:
        """Inside a write transaction: raise ``LeaseLost`` unless the holding ``fence`` lasts."""
        if db.execute("SELECT 1 FROM lease WHERE id = 1 AND fence = ? AND expires_at > ?",
                      (fence, time.time())).fetchone() is None:
            raise LeaseLost(f"the delivery is no longer held as fence {fence}")

    # -- outbox: updates owed to a coordinator chat ----------------------------------------------------

    def enqueue(self, *, coordinator_sid: str, ref: str, kind: str, note: str = "", delay: float = 0.0) -> int:
        now = time.time()
        with self._lock, self._db() as db:
            cur = db.execute("INSERT INTO outbox(coordinator_sid, ref, kind, note, created_at, due_at)"
                             " VALUES (?,?,?,?,?,?)", (coordinator_sid, ref, kind, note, now, now + delay))
        return int(cur.lastrowid or 0)

    def due(self, now: float | None = None) -> list[OutboxItem]:
        now = time.time() if now is None else now
        with self._db() as db:
            rows = db.execute("SELECT outbox.*, d.text AS delivery_text FROM outbox"
                              " LEFT JOIN deliveries d ON d.id = outbox.delivery_id"
                              " WHERE delivered_at IS NULL AND dropped_at IS NULL AND due_at <= ?"
                              f" AND {_NOT_CLEANING} ORDER BY COALESCE(resend_of, outbox.id), outbox.id",
                              (now,)).fetchall()
        return [OutboxItem(r["id"], r["coordinator_sid"], r["ref"], r["kind"], r["note"], r["created_at"],
                           r["due_at"], r["attempts"], TurnReport(**json.loads(r["report"])) if r["report"] else None,
                           r["delivery_id"], r["delivery_text"])
                for r in rows]

    def pin_delivery(self, coordinator_sid: str, ids: list[int], submission_id: str, text: str, *, fence: int) -> bool:
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._hold(db, fence)
            claimed = db.executemany("UPDATE outbox SET delivery_id=? WHERE id=? AND coordinator_sid=?"
                                     " AND delivery_id IS NULL AND delivered_at IS NULL AND dropped_at IS NULL"
                                     f" AND {_NOT_CLEANING}",
                                     ((submission_id, i, coordinator_sid) for i in ids)).rowcount
            if claimed != len(ids):
                db.execute("ROLLBACK")
                return False
            db.execute("INSERT INTO deliveries(id, text) VALUES (?,?)", (submission_id, text))
            db.execute("COMMIT")
        return True

    @contextmanager
    def sending(self, coordinator_sid: str, delivery_id: str) -> Iterator[bool]:
        """Hold off test cleanup while one send of a pinned batch is under way; yields whether it may go out.

        A deliverer may hold a stale copy of a batch that another deliverer has confirmed, or whose coordinator
        test cleanup has claimed: then it yields False. Cleanup
        cannot begin while the lock is held, and every send checks again under it, so no attempt starts once
        cleanup has begun."""
        with _Closing(self._open_gate(timeout=10, begin="BEGIN")):
            with self._db() as db:
                owed = db.execute("SELECT 1 FROM deliveries d WHERE d.id = ? AND d.text <> '' AND EXISTS"
                                  " (SELECT 1 FROM outbox WHERE delivery_id = d.id AND coordinator_sid = ?"
                                  f" AND delivered_at IS NULL AND dropped_at IS NULL AND {_NOT_CLEANING})",
                                  (delivery_id, coordinator_sid)).fetchone()
            yield owed is not None

    def resend(self, coordinator_sid: str, delivery_id: str, note: str, delay: float) -> bool:
        now = time.time()
        with self._lock, self._db() as db:
            cur = db.execute(
                "INSERT OR IGNORE INTO outbox(coordinator_sid, ref, kind, note, created_at, due_at, report, resend_of)"
                " SELECT o.coordinator_sid, o.ref, o.kind,"
                " CASE WHEN o.note = '' THEN ? ELSE o.note || char(10) || ? END, ?, ?, o.report, o.id"
                " FROM outbox o JOIN workstreams w ON w.ref = o.ref"
                " WHERE o.coordinator_sid = ? AND w.coordinator_sid = ? AND w.closed_at IS NULL"
                " AND o.dropped_at IS NULL AND o.resend_of IS NULL AND o.delivery_id = ? ORDER BY o.id",
                (note, note, now, now + delay, coordinator_sid, coordinator_sid, delivery_id),
            )
        return cur.rowcount > 0

    def next_due_at(self) -> float | None:
        with self._db() as db:
            row = db.execute("SELECT MIN(due_at) AS d FROM outbox WHERE delivered_at IS NULL AND dropped_at IS NULL"
                             f" AND {_NOT_CLEANING}").fetchone()
        return row["d"] if row and row["d"] is not None else None

    def oldest_pending_at(self, coordinator_sid: str) -> float | None:
        with self._db() as db:
            row = db.execute("SELECT MIN(created_at) FROM outbox WHERE coordinator_sid = ?"
                             " AND delivered_at IS NULL AND dropped_at IS NULL"
                             f" AND {_NOT_CLEANING}", (coordinator_sid,)).fetchone()
        return row[0]

    def mark_delivered(self, ids: Iterable[int]) -> None:
        """The gateway admitted the text these rows are pinned to. No fence: whoever heard the answer, it is so."""
        ids = list(ids)
        if not ids:
            return
        now = time.time()
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            # The acknowledged text holds every row pinned to it, also one a stale pass left out of this batch. The
            # confirmation wins over a drop: the gateway admitted the text.
            db.executemany("UPDATE outbox SET delivered_at = ?, dropped_at = NULL WHERE delivered_at IS NULL AND"
                           " (id = ? OR delivery_id = (SELECT delivery_id FROM outbox WHERE id = ?))",
                           [(now, i, i) for i in ids])
            db.executemany("UPDATE deliveries SET text = '' WHERE id = (SELECT delivery_id FROM outbox WHERE id = ?)",
                           [(i,) for i in ids])
            db.execute("COMMIT")

    def mark_failed(self, ids: Iterable[int], error: str, *, retry_in: float, max_attempts: int, fence: int) -> None:
        """Count a failed attempt on each row still pending, and drop the row at ``max_attempts``. A row already
        delivered or dropped stays as it is."""
        now = time.time()
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._hold(db, fence)
            db.executemany("UPDATE outbox SET attempts = attempts + 1, last_error = ?, due_at = ?,"
                           " dropped_at = CASE WHEN attempts + 1 >= ? THEN ? END"
                           " WHERE id = ? AND delivered_at IS NULL AND dropped_at IS NULL",
                           [(error[:500], now + retry_in, max_attempts, now, i) for i in ids])
            db.execute("COMMIT")

    def postpone(self, ids: Iterable[int], until: float, reason: str = "", *, fence: int) -> None:
        """Push due rows to ``until`` without counting an attempt (the coordinator was busy, the registry was)."""
        with self._lock, self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            self._hold(db, fence)
            db.executemany("UPDATE outbox SET due_at = ?, last_error = ? WHERE id = ?"
                           " AND delivered_at IS NULL AND dropped_at IS NULL", [(until, reason[:500], i) for i in ids])
            db.execute("COMMIT")

    def delivered_since(self, coordinator_sid: str, since: float) -> int:
        """The messages the gateway admitted for this coordinator since ``since``: one per ``submit``, however many
        updates it held. A row with no ``delivery_id`` (delivered by a version before 0.2.8) counts alone."""
        with self._db() as db:
            row = db.execute("SELECT COUNT(DISTINCT COALESCE(delivery_id, id)) AS n FROM outbox"
                             " WHERE coordinator_sid = ? AND delivered_at >= ?",
                             (coordinator_sid, since)).fetchone()
        return int(row["n"])

    # -- what a coordinator's digest last said ---------------------------------------------------------

    def last_digest(self, coordinator_sid: str) -> str:
        with self._db() as db:
            row = db.execute("SELECT digest FROM seen WHERE coordinator_sid = ?", (coordinator_sid,)).fetchone()
        return row["digest"] if row else ""

    def set_digest(self, coordinator_sid: str, digest: str) -> None:
        with self._lock, self._db() as db:
            db.execute("INSERT INTO seen(coordinator_sid, digest, updated_at) VALUES (?,?,?)"
                       " ON CONFLICT(coordinator_sid)"
                       " DO UPDATE SET digest = excluded.digest, updated_at = excluded.updated_at",
                       (coordinator_sid, digest, time.time()))


class _Closing:
    """``with store._db() as db`` closes the connection (sqlite3's own context manager only commits)."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self._db = db

    def __enter__(self) -> sqlite3.Connection:
        return self._db

    def __exit__(self, *exc: Any) -> None:
        self._db.close()


_FIELDS = frozenset(f.name for f in dataclasses.fields(Workstream))


def _ws(row: sqlite3.Row | None) -> Workstream | None:
    if row is None:
        return None
    # Only the fields this version knows: a column a newer version added doesn't break an older read.
    fields = {k: row[k] for k in row.keys() if k in _FIELDS}
    fields["skills"] = _names(fields["skills"])
    return Workstream(**fields)


def _names(raw: str) -> tuple[str, ...]:
    """The stored JSON list of skill names; empty when the cell holds anything else."""
    try:
        value = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return ()
    return tuple(v for v in value if isinstance(v, str)) if isinstance(value, list) else ()


def claims(path: Path, session_id: str, home: Path) -> bool:
    """Whether the registry at ``path`` has a workstream row on ``session_id`` whose session runs in the profile at
    ``home``. Opened read-only, so a registry that isn't there stays absent; a read that fails raises ``Undecided``."""
    if not session_id or not Path(path).is_file():
        return False
    with _identity_read(), _Closing(sqlite3.connect(f"{Path(path).resolve().as_uri()}?mode=ro", uri=True,
                                                    timeout=10)) as db:
        rows = db.execute("SELECT l.home FROM workstreams w JOIN launch l ON l.ref = w.ref WHERE w.session_id = ?",
                          (session_id,)).fetchall()
    target = Path(home).resolve()
    return any(value and Path(value).resolve() == target for (value,) in rows)
