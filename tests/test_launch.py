"""What a workstream's session is created with: model, provider, reasoning effort and preloaded skills.

work_start checks them before it creates anything, keeps them on the registry row, and sends them on the
workstream's ``session.create``. With ``worktree=true`` the gateway judges them first, so a start it refuses
leaves no worktree, branch or row. Real git in temp repos; the gateway is the fake."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from contextlib import contextmanager
from pathlib import Path

import pytest

from hermes_workstreams.gateway_client import Connection, GatewayError
from hermes_workstreams.store import Store
from hermes_workstreams.tools import REASONING, Tools

COORD = "local-coord"

# The registry as 0.2.1 wrote it (schema 2): no ``launch`` table.
REGISTRY_0_2_1 = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO meta VALUES ('schema_version', '2');
CREATE TABLE workstreams (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ref TEXT UNIQUE, coordinator_sid TEXT NOT NULL, session_id TEXT,
    title TEXT NOT NULL, instructions TEXT NOT NULL DEFAULT '', cwd TEXT NOT NULL,
    git_root TEXT NOT NULL DEFAULT '', worktree TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '', notify TEXT NOT NULL DEFAULT 'wake', status TEXT NOT NULL DEFAULT 'starting',
    waiting_on TEXT NOT NULL DEFAULT '', reported_status TEXT NOT NULL DEFAULT '',
    last_report TEXT NOT NULL DEFAULT '', turns INTEGER NOT NULL DEFAULT 0,
    expect_turn INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL,
    updated_at REAL NOT NULL, closed_at REAL);
CREATE INDEX ws_coordinator ON workstreams(coordinator_sid);
CREATE INDEX ws_session ON workstreams(session_id);
CREATE TABLE outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT, coordinator_sid TEXT NOT NULL, ref TEXT NOT NULL, kind TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '', created_at REAL NOT NULL, due_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0, delivered_at REAL, dropped_at REAL, last_error TEXT NOT NULL DEFAULT '');
CREATE INDEX outbox_pending ON outbox(delivered_at, dropped_at, due_at);
CREATE TABLE seen (coordinator_sid TEXT PRIMARY KEY, digest TEXT NOT NULL DEFAULT '', updated_at REAL NOT NULL);
CREATE TABLE activity (
    ref TEXT PRIMARY KEY, turn_started_at REAL, turn_ended_at REAL, last_activity_at REAL,
    last_tool TEXT NOT NULL DEFAULT '', tool_calls INTEGER NOT NULL DEFAULT 0, cleaned_at REAL,
    pending_notice TEXT NOT NULL DEFAULT '');
INSERT INTO workstreams(ref, coordinator_sid, session_id, title, cwd, model, status, turns, created_at, updated_at)
    VALUES ('W1', 'local-coord', 'local-old', 'Old work', '/x', 'claude-old', 'idle', 3, 1, 2);
INSERT INTO activity(ref, turn_started_at, turn_ended_at, last_activity_at, last_tool, tool_calls)
    VALUES ('W1', 10, 20, 20, 'terminal', 7);
"""


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                          capture_output=True, text=True, check=True)
    return done.stdout.strip()


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    git(tmp_path, "init", "-q", "-b", "main", str(repo))
    (repo / "a.txt").write_text("a\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "init")
    return repo


def _start(rt, cwd: Path, **extra) -> dict:
    args = {"title": "Fix login bug", "instructions": "Find and fix it.", "cwd": str(cwd), **extra}
    return json.loads(Tools(lambda: rt, lambda: "").work_start(args, session_id=COORD))


def _creates(fake_gateway, *, checks: bool = False) -> list[dict]:
    """The session.create calls for workstream chats, or with ``checks`` the hidden launch checks."""
    return [kw for name, kw in fake_gateway.calls if name == "create_session" and bool(kw.get("hidden")) == checks]


def _rows(rt) -> int:
    with sqlite3.connect(rt.store.path) as db:
        return db.execute("SELECT COUNT(*) FROM workstreams").fetchone()[0]


def _left_in(repo: Path) -> tuple[list[str], str]:
    """The worktree folders and ``ws/`` branches a start left in ``repo``."""
    folder = repo / ".worktrees"
    branches = git(repo, "for-each-ref", "--format=%(refname:short)", "refs/heads/ws/")
    return sorted(p.name for p in folder.iterdir()) if folder.is_dir() else [], branches


# -- the registry ------------------------------------------------------------------------------------------

def test_a_0_2_1_registry_opens_and_takes_new_workstreams(tmp_path):
    path = tmp_path / "db.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript(REGISTRY_0_2_1)
    s = Store(path)
    old = s.get("W1")
    assert (old.title, old.model, old.turns, old.tool_calls, old.last_tool) == ("Old work", "claude-old", 3, 7,
                                                                                 "terminal")
    assert (old.provider, old.reasoning, old.skills) == ("", "", ())
    new = s.create(coordinator_sid=COORD, title="New", instructions="i", cwd="/x", model="claude-opus-5-5",
                   provider="anthropic", reasoning="xhigh", skills=("pstack:poteto-agent", "github"))
    assert new.ref == "W2"
    assert (new.model, new.provider, new.reasoning, new.skills) == ("claude-opus-5-5", "anthropic", "xhigh",
                                                                    ("pstack:poteto-agent", "github"))
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()[0] == "10"
    again = Store(path)  # opening it a second time changes nothing
    assert again.get("W2") == new and again.get("W1") == old


def test_purge_takes_the_launch_row_too(tmp_path):
    s = Store(tmp_path / "db.sqlite")
    s.create(coordinator_sid="c1", title="A", instructions="i", cwd="/x", reasoning="low", skills=("github",))
    s.create(coordinator_sid="c2", title="B", instructions="i", cwd="/x", reasoning="high")
    assert s.purge("W1", coordinator_sid="c1")["launch"] == 1
    with sqlite3.connect(s.path) as db:
        assert db.execute("SELECT ref FROM launch").fetchall() == [("W2",)]
    assert s.get("W2").reasoning == "high"


# -- the wire ----------------------------------------------------------------------------------------------

class FakeWS:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))

    def recv(self, timeout: float | None = None) -> str:
        return json.dumps({"jsonrpc": "2.0", "id": self.sent[-1]["id"], "result": {"session_id": "local-1"}})


def test_session_create_carries_reasoning_and_skills_as_the_contract_names_them():
    ws = FakeWS()
    Connection(ws).create_session(cwd="/x", title="W1 · t", model="claude-opus-5-5", provider="anthropic",
                                  reasoning="high", skills=("pstack:poteto-agent",))
    params = ws.sent[0]["params"]
    assert ws.sent[0]["method"] == "session.create"
    assert (params["model"], params["provider"]) == ("claude-opus-5-5", "anthropic")
    assert params["reasoning"] == "high" and params["skills"] == ["pstack:poteto-agent"]


def test_session_create_leaves_unset_launch_fields_out():
    ws = FakeWS()
    Connection(ws).create_session(cwd="/x", title="W1 · t")
    # The gateway refuses an empty ``skills`` list and an empty ``reasoning``: unset means absent.
    assert not {"model", "provider", "reasoning", "skills"} & set(ws.sent[0]["params"])


# -- work_start --------------------------------------------------------------------------------------------

def test_start_sends_and_keeps_the_reasoning_effort_and_skills(rt, fake_gateway, tmp_path):
    out = _start(rt, tmp_path, model="claude-opus-5-5", provider="anthropic", reasoning="xhigh",
                 skills=["pstack:poteto-agent", "github"])
    assert out["ok"], out
    [create] = _creates(fake_gateway)
    assert (create["model"], create["provider"], create["reasoning"]) == ("claude-opus-5-5", "anthropic", "xhigh")
    assert list(create["skills"]) == ["pstack:poteto-agent", "github"]
    ws = rt.store.get("W1")
    assert (ws.model, ws.provider, ws.reasoning, ws.skills) == ("claude-opus-5-5", "anthropic", "xhigh",
                                                                ("pstack:poteto-agent", "github"))


def test_start_without_them_asks_the_gateway_for_the_profiles_own(rt, fake_gateway, tmp_path):
    assert _start(rt, tmp_path)["ok"]
    [create] = _creates(fake_gateway)
    assert not any(create.get(k) for k in ("model", "provider", "reasoning", "skills"))
    ws = rt.store.get("W1")
    assert (ws.provider, ws.reasoning, ws.skills) == ("", "", ())


def test_the_reasoning_setting_is_the_default_and_the_argument_wins(rt, fake_gateway, tmp_path):
    rt.test_settings["reasoning"] = "High"
    assert _start(rt, tmp_path)["ok"]
    assert _start(rt, tmp_path, title="Other", reasoning="minimal")["ok"]
    assert [c["reasoning"] for c in _creates(fake_gateway)] == ["high", "minimal"]
    assert (rt.store.get("W1").reasoning, rt.store.get("W2").reasoning) == ("high", "minimal")


def test_every_reasoning_level_of_hermes_is_accepted(rt, fake_gateway, tmp_path):
    assert REASONING == ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra")
    rt.test_settings["max_running"] = len(REASONING)
    for level in REASONING:
        assert _start(rt, tmp_path, title=f"At {level}", reasoning=level)["ok"], level
    assert [c["reasoning"] for c in _creates(fake_gateway)] == list(REASONING)


@pytest.mark.parametrize("bad", ["hgih", "false", "   ", 3, True, ["high"]])
def test_an_unknown_reasoning_effort_is_refused_before_anything_exists(rt, fake_gateway, repo, bad):
    out = _start(rt, repo, worktree=True, reasoning=bad)
    assert not out["ok"]
    assert all(level in out["error"] for level in REASONING) and out["accepted"] == list(REASONING)
    assert fake_gateway.calls == [] and _rows(rt) == 0 and _left_in(repo) == ([], "")


def test_an_unknown_reasoning_setting_is_refused_the_same_way(rt, fake_gateway, repo):
    rt.test_settings["reasoning"] = "turbo"
    out = _start(rt, repo, worktree=True)
    assert not out["ok"] and "setting" in out["error"] and "ultra" in out["error"]
    assert fake_gateway.calls == [] and _rows(rt) == 0 and _left_in(repo) == ([], "")
    assert _start(rt, repo, reasoning="low")["ok"]  # the argument is read first, so it still starts


@pytest.mark.parametrize("bad", ["pstack:poteto-agent", ["github", 3], ["github", " "], {"a": 1}, 7])
def test_skills_that_are_not_a_list_of_names_are_refused_before_anything_exists(rt, fake_gateway, repo, bad):
    out = _start(rt, repo, worktree=True, skills=bad)
    assert not out["ok"] and "skills must be a list of skill names" in out["error"]
    assert fake_gateway.calls == [] and _rows(rt) == 0 and _left_in(repo) == ([], "")


def test_skill_names_are_trimmed_and_sent_once(rt, fake_gateway, tmp_path):
    assert _start(rt, tmp_path, skills=[" github ", "pstack:tdd", "github"])["ok"]
    assert list(_creates(fake_gateway)[0]["skills"]) == ["github", "pstack:tdd"]
    assert _start(rt, tmp_path, title="None asked", skills=[])["ok"]
    assert not _creates(fake_gateway)[1].get("skills")


def test_read_and_list_show_what_the_session_was_created_with(rt, tmp_path):
    tools = Tools(lambda: rt, lambda: "")
    assert _start(rt, tmp_path, model="claude-opus-5-5", provider="anthropic", reasoning="high",
                  skills=["github"])["ok"]
    assert _start(rt, tmp_path, title="Plain")["ok"]
    read = json.loads(tools.work_read({"ref": "W1"}, session_id=COORD))["workstream"]
    assert (read["model"], read["provider"], read["reasoning"], read["skills"]) == ("claude-opus-5-5", "anthropic",
                                                                                   "high", ["github"])
    plain, full = json.loads(tools.work_list({}, session_id=COORD))["workstreams"]
    assert (full["model"], full["provider"], full["reasoning"], full["skills"]) == ("claude-opus-5-5", "anthropic",
                                                                                   "high", ["github"])
    assert not {"model", "provider", "reasoning", "skills"} & set(plain)


# -- the paths that could create a session -------------------------------------------------------------

def test_reopening_a_closed_workstream_resumes_its_session_and_creates_none(rt, fake_gateway, tmp_path):
    tools = Tools(lambda: rt, lambda: "")
    assert _start(rt, tmp_path, reasoning="xhigh", skills=["github"])["ok"]
    rt.store.update("W1", status="idle")
    assert json.loads(tools.work_close({"ref": "W1"}, session_id=COORD))["ok"]
    out = json.loads(tools.work_send({"ref": "W1", "text": "one more thing"}, session_id=COORD))
    assert out["ok"] and out["outcome"] == "started"
    assert fake_gateway.names().count("create_session") == 1  # the session its effort and skills are frozen in
    assert [(name, kw["session_id"]) for name, kw in fake_gateway.calls[-2:]] == [("resume", "local-fake1"),
                                                                                 ("submit", "local-fake1")]
    ws = rt.store.get("W1")
    assert ws.closed_at is None and (ws.session_id, ws.reasoning, ws.skills) == ("local-fake1", "xhigh", ("github",))
    assert out["workstream"]["reasoning"] == "xhigh"


def test_recreating_a_removed_worktree_keeps_the_session_and_creates_none(rt, fake_gateway, repo):
    tools = Tools(lambda: rt, lambda: "")
    assert _start(rt, repo, worktree=True, reasoning="max", skills=["github"])["ok"]
    worktree = rt.store.get("W1").worktree
    rt.store.update("W1", status="idle")
    git(repo, "worktree", "remove", worktree)
    before = fake_gateway.names().count("create_session")
    out = json.loads(tools.work_send({"ref": "W1", "text": "continue"}, session_id=COORD))
    assert out["ok"] and out["worktree_recreated"]["path"] == worktree and Path(worktree).is_dir()
    assert fake_gateway.names().count("create_session") == before
    ws = rt.store.get("W1")
    assert (ws.session_id, ws.reasoning, ws.skills) == ("local-fake1", "max", ("github",))


# -- worktree=true: the gateway judges the launch options before anything exists ----------------------------

LAUNCH = {"model": "claude-opus-5-5", "provider": "anthropic", "reasoning": "high", "skills": ["github"]}


def test_a_worktree_start_has_the_gateway_judge_the_launch_options_first(rt, fake_gateway, repo):
    fake_gateway.projects[str(repo.resolve())] = {"id": "p1", "slug": "repo", "name": "repo"}  # no Project note
    out = _start(rt, repo, worktree=True, **LAUNCH)
    assert out["ok"], out
    assert fake_gateway.names() == ["create_session", "mutate", "create_session", "submit"]
    [check], [chat] = _creates(fake_gateway, checks=True), _creates(fake_gateway)
    for kw in (check, chat):  # the same options, judged and then used
        assert {k: list(kw[k]) if k == "skills" else kw[k] for k in LAUNCH} == LAUNCH
    assert not check.get("title") and check["cwd"] == str(repo.resolve())
    assert chat["title"] == "W1 · Fix login bug" and chat["cwd"] == rt.store.get("W1").worktree
    assert ("mutate", {"session_id": "local-check1", "operation": "delete", "payload": None}) in fake_gateway.calls
    assert list(fake_gateway.sessions) == ["local-fake1"]  # the check left no chat behind
    assert len(out["notes"]) == 1 and "--delete-branch" in out["notes"][0]


def test_the_launch_check_is_a_hidden_untitled_chat_on_the_wire():
    ws = FakeWS()
    Connection(ws).create_session(cwd="/x", hidden=True, reasoning="high", skills=("github",))
    params = ws.sent[0]["params"]
    assert params["hidden"] is True and "title" not in params
    assert params["reasoning"] == "high" and params["skills"] == ["github"]


REFUSALS = {
    "the model": GatewayError("session.create: invalid_params", code=4001,
                              data={"reason": "invalid_params", "field": "model"}),
    "the effort": GatewayError("session.create: invalid_params", code=4001,
                               data={"reason": "invalid_params", "field": "reasoning"}),
    "a skill": GatewayError("session.create: unknown_skill", code=4001, data={"reason": "unknown_skill"}),
    # After these the gateway may have created the hidden chat; the worktree and the row still don't exist.
    "nothing, with no answer": GatewayError("session.create: no answer in 60s", code="timeout"),
    "nothing, with a storage failure": GatewayError("session.create: storage_unavailable", code=5001,
                                                    data={"reason": "storage_unavailable"}),
}


def _nothing_created(rt, repo: Path, out: dict) -> None:
    assert not out["ok"] and "ref" not in out
    assert out["notes"] == ["no worktree, branch or registry row was created"]
    assert not (repo / ".worktrees").exists() and _left_in(repo) == ([], "") and _rows(rt) == 0


@pytest.fixture
def gateway_with_skills(fake_gateway, monkeypatch):
    available = {"github", "helper", "pstack:poteto-agent"}
    conn_cls = type(fake_gateway.connection().__enter__())
    create = conn_cls.create_session

    def preload(self, **kw):
        requested = kw.get("skills", ())
        if requested and available.isdisjoint(requested):
            raise REFUSALS["a skill"]
        return create(self, **kw)

    monkeypatch.setattr(conn_cls, "create_session", preload)
    return fake_gateway


@pytest.mark.parametrize("worktree", [False, True])
@pytest.mark.parametrize("skills", [["github", "helper"], ["pstack:poteto-agent", "github"]])
def test_all_resolvable_skills_start_in_the_requested_order(rt, gateway_with_skills, repo, skills, worktree):
    out = _start(rt, repo, skills=skills, worktree=worktree)
    assert out["ok"], out
    assert out["started"]["skills"] == skills
    [chat] = _creates(gateway_with_skills)
    assert list(chat["skills"]) == skills
    assert list(gateway_with_skills.sessions) == ["local-fake1"]


@pytest.mark.parametrize("worktree", [False, True])
def test_a_partly_resolvable_list_is_refused_without_starting(rt, gateway_with_skills, repo, worktree):
    out = _start(rt, repo, worktree=worktree, skills=["github", "missing", "pstack:poteto-agent", "pstack:missing"])
    _nothing_created(rt, repo, out)
    assert out["code"] == 4001
    assert out["missing_skills"] == ["missing", "pstack:missing"]
    assert not _creates(gateway_with_skills) and not gateway_with_skills.sessions
    assert "submit" not in gateway_with_skills.names()


def test_a_rejected_list_still_reports_a_leftover_check_chat(rt, gateway_with_skills, repo):
    gateway_with_skills.fail_on.add("mutate")
    out = _start(rt, repo, skills=["github", "missing"])
    assert not out["ok"] and out["missing_skills"] == ["missing"]
    assert _names_the_check_chat(out) and "ref" not in out and _rows(rt) == 0
    assert list(gateway_with_skills.sessions) == ["local-check1"]


def test_a_failed_skill_check_does_not_call_the_skill_missing(rt, fake_gateway, repo):
    fake_gateway.errors["create_session"] = REFUSALS["nothing, with a storage failure"]
    out = _start(rt, repo, skills=["github", "helper"])
    _nothing_created(rt, repo, out)
    assert out["code"] == 5001 and "missing_skills" not in out


@pytest.mark.parametrize("what", sorted(REFUSALS))
def test_a_worktree_start_the_gateway_refuses_creates_nothing(rt, fake_gateway, repo, what):
    fake_gateway.errors["create_session"] = REFUSALS[what]
    out = _start(rt, repo, worktree=True, model="m", provider="p", reasoning="high", skills=["no-such-skill"])
    _nothing_created(rt, repo, out)
    assert out["code"] == REFUSALS[what].code and REFUSALS[what].args[0] in out["error"]
    assert fake_gateway.names() == ["create_session"] and fake_gateway.calls[0][1]["hidden"] is True
    del fake_gateway.errors["create_session"]
    again = _start(rt, repo, worktree=True)  # no row was written, so the first number is still free
    assert again["ok"] and again["started"]["branch"] == "ws/w1-fix-login-bug"


def test_a_gateway_that_cannot_be_reached_creates_nothing(rt, fake_gateway, repo, monkeypatch):
    @contextmanager
    def down():
        raise GatewayError("no gateway to attach to (state='stopped', reason='not_running')")
        yield

    monkeypatch.setattr(fake_gateway, "connection", down)
    _nothing_created(rt, repo, _start(rt, repo, worktree=True))


def test_a_socket_that_drops_during_the_check_creates_nothing(rt, fake_gateway, repo):
    fake_gateway.errors["create_session"] = ConnectionError("socket closed")
    _nothing_created(rt, repo, _start(rt, repo, worktree=True))


def test_a_worktree_outside_a_git_repository_is_refused_before_anything_exists(rt, fake_gateway, tmp_path):
    out = _start(rt, tmp_path, worktree=True)
    assert not out["ok"] and "worktree needs a git repository" in out["error"]
    assert fake_gateway.calls == [] and _rows(rt) == 0


def _names_the_check_chat(out: dict) -> bool:
    return any("@session:local-check1" in note and "may still be there" in note for note in out["notes"])


def test_a_launch_check_that_cannot_be_deleted_is_said_and_the_start_goes_on(rt, fake_gateway, repo):
    fake_gateway.fail_on.add("mutate")
    out = _start(rt, repo, worktree=True)
    assert out["ok"] and out["started"]["status"] == "running" and _names_the_check_chat(out)


def test_a_check_chat_whose_delete_went_through_with_an_error_is_not_reported(rt, fake_gateway, repo):
    fake_gateway.delete_answers_error = True
    out = _start(rt, repo, worktree=True)
    assert out["ok"] and not any("@session:" in note for note in out["notes"]), out["notes"]
    assert list(fake_gateway.sessions) == ["local-fake1"]


def test_a_leftover_check_chat_is_still_named_when_the_start_fails_later(rt, fake_gateway, repo, monkeypatch):
    fake_gateway.fail_on.add("mutate")
    git(repo, "branch", "ws/w1-fix-login-bug")  # git refuses the worktree: the branch name is taken
    out = _start(rt, repo, worktree=True)
    assert not out["ok"] and "couldn't create the worktree" in out["error"] and _names_the_check_chat(out)
    _fail_the_workstreams_own_create(fake_gateway, monkeypatch)
    out = _start(rt, repo, worktree=True, title="Other work")
    assert not out["ok"] and "storage_unavailable" in out["error"] and out["ref"] == "W2"
    assert any("@session:local-check2" in note for note in out["notes"]) and any("stays" in n for n in out["notes"])


# -- a start that fails after its row was written ------------------------------------------------------

def test_without_a_worktree_a_refused_start_leaves_a_closed_row_that_points_at_nothing(rt, fake_gateway, tmp_path):
    fake_gateway.errors["create_session"] = REFUSALS["a skill"]
    out = _start(rt, tmp_path, skills=["no-such-skill"])
    assert not out["ok"] and out["code"] == 4001 and out["ref"] == "W1" and out["notes"] == []
    assert fake_gateway.names() == ["create_session"] and not fake_gateway.calls[0][1].get("hidden")
    ws = rt.store.get("W1")
    assert ws.status == "failed" and ws.closed_at is not None and "unknown_skill" in ws.error
    assert (ws.session_id or "", ws.worktree, ws.branch) == ("", "", "")
    assert json.loads(Tools(lambda: rt, lambda: "").work_list({}, session_id=COORD))["workstreams"] == []
    del fake_gateway.errors["create_session"]
    assert _start(rt, tmp_path)["ok"]  # the same title starts afterwards


def _fail_the_workstreams_own_create(fake_gateway, monkeypatch) -> None:
    """The launch check passes; the gateway then fails the create of the workstream's chat."""
    conn_cls = type(fake_gateway.connection().__enter__())
    real_create = conn_cls.create_session

    def create(self, **kw):
        if not kw.get("hidden"):
            raise GatewayError("session.create: storage_unavailable", code=5001)
        return real_create(self, **kw)

    monkeypatch.setattr(conn_cls, "create_session", create)


def _worktree_stays(rt, repo: Path, out: dict) -> None:
    assert not out["ok"] and out["ref"] == "W1"
    assert _left_in(repo) == (["w1-fix-login-bug"], "ws/w1-fix-login-bug")
    ws = rt.store.get("W1")
    assert ws.status == "failed" and ws.closed_at is not None
    assert ws.branch == "ws/w1-fix-login-bug" and Path(ws.worktree).is_dir()
    assert any(f"its worktree {ws.worktree} (branch {ws.branch}) stays" in note for note in out["notes"]), out["notes"]


def test_a_failure_after_the_check_passed_removes_nothing(rt, fake_gateway, repo, monkeypatch):
    _fail_the_workstreams_own_create(fake_gateway, monkeypatch)
    out = _start(rt, repo, worktree=True)
    _worktree_stays(rt, repo, out)
    assert not rt.store.get("W1").session_id and "storage_unavailable" in out["error"]


def test_a_refused_brief_deletes_the_chat_and_takes_it_off_the_row(rt, fake_gateway, repo):
    fake_gateway.fail_on.add("submit")
    out = _start(rt, repo, worktree=True)
    assert ("mutate", {"session_id": "local-fake1", "operation": "delete", "payload": None}) in fake_gateway.calls
    _worktree_stays(rt, repo, out)
    assert not rt.store.get("W1").session_id and fake_gateway.sessions == {}


def test_a_chat_that_could_not_be_deleted_stays_on_the_row(rt, fake_gateway, tmp_path):
    fake_gateway.fail_on.update({"submit", "mutate"})
    out = _start(rt, tmp_path)
    assert not out["ok"] and rt.store.get("W1").session_id == "local-fake1"
    assert out["notes"] == ["the delete of its half-started chat failed, so it may still be there:"
                            " @session:local-fake1"]


def test_a_delete_that_went_through_with_an_error_takes_the_chat_off_the_row(rt, fake_gateway, tmp_path):
    fake_gateway.fail_on.add("submit")
    fake_gateway.delete_answers_error = True
    out = _start(rt, tmp_path)
    assert not out["ok"] and out["notes"] == [] and fake_gateway.sessions == {}
    assert not rt.store.get("W1").session_id  # the row points at no chat that is gone


def test_a_chat_the_gateway_no_longer_has_is_taken_off_the_row(rt, fake_gateway, tmp_path, monkeypatch):
    def gone(self, session_id):
        raise GatewayError("session.resume: not_found", code=4001, data={"reason": "not_found"})

    fake_gateway.fail_on.add("submit")
    monkeypatch.setattr(type(fake_gateway.connection().__enter__()), "resume", gone)
    out = _start(rt, tmp_path)
    assert not out["ok"] and out["notes"] == [] and not rt.store.get("W1").session_id


def test_a_worktree_git_refuses_leaves_a_failed_row_and_removes_nothing(rt, fake_gateway, repo):
    git(repo, "branch", "ws/w1-fix-login-bug")  # the branch name is taken
    out = _start(rt, repo, worktree=True)
    assert not out["ok"] and "couldn't create the worktree" in out["error"]
    assert _left_in(repo)[1] == "ws/w1-fix-login-bug" and rt.store.get("W1").status == "failed"
    assert _creates(fake_gateway) == []  # no chat for a workstream that has no folder
